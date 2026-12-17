//! Adattatore Rustler di EntiaDB.
//!
//! Espone `open`, `prepare`, `execute`, `try_read`, `subscribe`,
//! `unsubscribe` e `close`. Il linguaggio e l'esecutore vivono in
//! `entia_db_core`; qui si convertono solo termini, risorse ed errori.
//! I nomi forniti dagli utenti restano binary: l'adattatore crea atomi solo
//! dall'insieme chiuso dei codici di errore.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use entia_db_core as core;
use rustler::types::tuple::{get_tuple, make_tuple};
use rustler::{Atom, Encoder, Env, LocalPid, MapIterator, Monitor, Resource, ResourceArc, Term, TermType};

mod delivery;
mod limits;
mod raw;
mod read;
use read::{short_read, BatchMaps};

mod atoms {
    rustler::atoms! {
        ok, error, nil, object, snapshot, delta, resync_required, enter, change, exit, event,
        registered, wake, queued, entia_db_commit, command, leased, granted, expecting, basis, actor, infinity, due, take_ready, pending, mail, binary, bytes, demand, aggregate, backup, restore,
        metrics, verify_backup, namespace, persistent_history, compressed, cache, cache_page, cache_sync, retry, durable, buffered, memory,
        delta_mode = "delta", reference, materialized,
        get, fetch, fields, info, read, id, identity, revision, version, projection, instance, db_id,
        log_start, history_capacity, history_count, objects, subscriptions, closed, result, changes, events, before, after,
        params, value, all, unknown, group, groups, mode, validate, simulate, rule, depth, fired,
        execute_mode = "execute"
    }
}

// ---- Risorse ----------------------------------------------------------

struct Subscriber {
    pid: LocalPid,
    monitor: Option<Monitor>,
    window: Option<u64>,
    unacked: u64,
    /// Finestra in byte dei messaggi non confermati (stima codificata).
    byte_window: Option<u64>,
    unacked_bytes: u64,
    /// Dimensioni dei messaggi non confermati, solo con finestra in byte.
    sizes: std::collections::VecDeque<u64>,
    cursor: Option<Box<core::db::CacheCursor>>,
}

/// Contabilità dei sottoscrittori, separata dal database: `demand` e `info`
/// sulle sottoscrizioni non attendono i commit.
struct SubState {
    subscribers: HashMap<u64, Subscriber>,
    /// Messaggi pronti, in ordine di revisione, da inviare dopo il rilascio
    /// del lock del database.
    outbox: Vec<(Outgoing, u64)>,
    outbox_bytes: u64,
}

enum DeliveryJob {
    Notification(core::Message),
    Marker(rustler::OwnedEnv, rustler::env::SavedTerm),
}

struct Outgoing {
    pid: LocalPid,
    id: u64,
    message: DeliveryJob,
}

/// Messaggi di una sottoscrizione in attesa di invio.
#[derive(Default)]
struct Lane {
    queue: std::collections::VecDeque<(Outgoing, u64)>,
    /// Un thread la sta inviando: gli altri non la toccano.
    active: bool,
}

#[derive(Default)]
struct Lanes {
    lanes: HashMap<u64, Lane>,
    /// Corsie con messaggi e nessun mittente, ciascuna una volta sola.
    ready: std::collections::VecDeque<u64>,
    /// Messaggi e byte stimati in coda, per le metriche.
    workers: usize,
    stopping: bool,
    peak: u64,
    backlog: u64,
    bytes: u64,
    /// Thread in attesa che una corsia attiva si liberi.
    sleepers: u64,
}

type DbSlot = Option<core::Database>;

/// Accesso esclusivo al database con consegna differita delle notifiche.
///
/// Ordine dei lock, sempre lo stesso: database, sottoscrittori, coda di
/// consegna. Alla fine della sessione i messaggi entrano nella coda mentre il
/// lock del database è ancora acquisito, quindi nell'ordine delle revisioni.
/// L'invio avviene dopo, senza alcun lock del database: un commit non attende
/// mai la codifica o l'invio di quelli precedenti.
struct Session<'r> {
    resource: &'r DbResource,
    db: Option<RwLockWriteGuard<'r, DbSlot>>,
    subs: Option<MutexGuard<'r, SubState>>,
}

impl<'r> Session<'r> {
    /// Scrittura ordinaria: attende che il lotto di group commit in volo sia
    /// pubblicato, così nessun commit si inserisce fra le sue revisioni.
    fn new(env: Env, resource: &'r DbResource) -> Self {
        loop {
            resource.wait_pipeline();
            let session = Self::lead(env, resource);
            if !resource.pipeline().inflight {
                return session;
            }
            drop(session);
        }
    }

    /// Il leader del group commit: nessuna attesa del lotto, che è il suo.
    fn lead(_env: Env, resource: &'r DbResource) -> Self {
        let mut db = resource.db.write().unwrap_or_else(|e| e.into_inner());
        let mut subs = resource.subs();
        resource.apply_pending_down(&mut db, &mut subs);
        Session {
            resource,
            db: Some(db),
            subs: Some(subs),
        }
    }

    fn parts(&mut self) -> (&mut DbSlot, &mut SubState) {
        (
            &mut **self.db.as_mut().expect("session is open"),
            &mut **self.subs.as_mut().expect("session is open"),
        )
    }
}

impl Drop for Session<'_> {
    fn drop(&mut self) {
        let outbox = match self.subs.as_mut() {
            Some(subs) => {
                subs.outbox_bytes = 0;
                std::mem::take(&mut subs.outbox)
            }
            None => return,
        };
        if !outbox.is_empty() {
            self.resource.delivery.enqueue(outbox);
        }
        self.subs.take();
        self.db.take();
    }
}

pub struct DbResource {
    /// Solo backup e close. Si prende prima del lock del database: close
    /// attende le copie che tengono aperto redb senza bloccare i commit.
    backups: RwLock<()>,
    executions: AtomicU64,
    errors: AtomicU64,
    execute_us: AtomicU64,
    /// Sottoscrizioni chiuse con `resync_required` per finestra superata.
    resyncs: AtomicU64,
    /// Le azioni si propongono in parallelo sotto il lock di lettura; commit,
    /// sottoscrizioni e comandi prendono quello di scrittura.
    db: RwLock<DbSlot>,
    subs: Mutex<SubState>,
    /// Corsie di consegna, una per sottoscrizione: l'ordine delle revisioni
    /// vale dentro la corsia, corsie diverse si inviano in parallelo.
    delivery: Arc<delivery::Pool>,
    /// Group commit: richieste in coda, leader e lotto in volo.
    limits: limits::Commit,
    pipeline: Mutex<Pipeline>,
    pipeline_cv: std::sync::Condvar,
    /// `open(…, max_pending: n)`: finestra predefinita delle sottoscrizioni
    /// dirette senza `max_pending` proprio. Oltre, `resync_required`.
    default_window: Option<u64>,
    /// `open(…, max_pending_bytes: n)`: finestra in byte predefinita.
    default_bytes: Option<u64>,
    /// Istanza del core, letta senza lock da `prepare`.
    instance: u64,
    closed: AtomicBool,
    /// Sottoscrittori morti in attesa di rimozione. Il callback `down` gira
    /// su uno scheduler normale e non deve attendere il lock del database,
    /// che può restare acquisito per tutta la durata di un commit durevole.
    pending_down: Mutex<Vec<Monitor>>,
}

/// Esito di una richiesta di commit: risultato e risveglio del runtime.
type CommitResult = core::Result<(core::Outcome, bool)>;
type ResultSlot = Arc<Mutex<Option<CommitResult>>>;

/// Forma della risposta, come quella di `execute` per la stessa richiesta.
#[derive(Clone, Copy)]
enum ReplyKind {
    Action,
    Write,
}

/// Chi attende l'esito di una richiesta in coda.
enum Waiter {
    /// Il chiamante che guida il lotto: lo legge da qui.
    Leader(ResultSlot),
    /// Un processo tornato subito con `{:queued, n}`: riceve
    /// `{:entia_db_commit, n, risposta}` senza occupare uno scheduler.
    Process { pid: LocalPid, n: u64, kind: ReplyKind },
}

/// Numerazione delle richieste in coda, unica nella VM.
static QUEUED: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
struct Pipeline {
    queue: std::collections::VecDeque<(core::Request, Waiter, u64)>,
    bytes: u64,
    rejected: u64,
    high_water: u64,
    max_batch_bytes: u64,
    waits: u64,
    wait_us: u64,
    due_advances: u64,
    /// Qualcuno guida il group commit: il chiamante o il thread che continua.
    leader: bool,
    /// Un lotto è preparato o in scrittura: le altre scritture attendono.
    inflight: bool,
    /// Thread fermi sulla condvar: senza nessuno il risveglio, che costa una
    /// syscall, si salta.
    sleepers: u64,
}

impl Pipeline {
    fn wake(&self, cv: &std::sync::Condvar) {
        if self.sleepers > 0 {
            cv.notify_all();
        }
    }
}

/// Finestra in byte predefinita di una sottoscrizione con `max_pending`.
const DEFAULT_PENDING_BYTES: u64 = 64 * 1024 * 1024;

fn overloaded(message: &str) -> core::Error {
    core::Error::new("overloaded", core::Phase::Execute, message)
}

impl DbResource {
    fn pipeline(&self) -> MutexGuard<'_, Pipeline> {
        self.pipeline.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait_pipeline(&self) {
        let mut p = self.pipeline();
        if !p.inflight {
            return;
        }
        let started = std::time::Instant::now();
        while p.inflight {
            p.sleepers += 1;
            p = self.pipeline_cv.wait(p).unwrap_or_else(|e| e.into_inner());
            p.sleepers -= 1;
        }
        p.waits += 1;
        p.wait_us += started.elapsed().as_micros() as u64;
    }
}

/// Group commit. Se un lotto è già guidato, la richiesta entra in coda e il
/// chiamante torna subito con `{:queued, n}`: lo scheduler resta libero e
/// l'esito arriva come messaggio. Altrimenti il chiamante guida: prepara le
/// richieste presenti, le scrive in una transazione fuori dal lock e le
/// pubblica in ordine, finché la sua è conclusa. Se intanto altre sono
/// arrivate, un thread continua al suo posto finché la coda si svuota.
/// Nessun ritardo artificiale: a basso carico il lotto ha una richiesta.
fn group_commit<'a>(
    env: Env<'a>,
    db: &ResourceArc<DbResource>,
    request: core::Request,
    kind: ReplyKind,
) -> Res<Term<'a>> {
    let bytes = request.approx_bytes();
    let mut p = db.pipeline();
    if p.queue.len() >= db.limits.max_queue_size
        || bytes > db.limits.max_batch_bytes
        || bytes > db.limits.max_queue_bytes.saturating_sub(p.bytes)
    {
        p.rejected += 1;
        return Err(overloaded("commit queue or batch capacity exceeded"));
    }
    p.bytes += bytes;
    p.high_water = p.high_water.max(p.bytes);
    if p.leader {
        let n = QUEUED.fetch_add(1, Ordering::Relaxed);
        p.queue.push_back((
            request,
            Waiter::Process {
                pid: env.pid(),
                n,
                kind,
            },
            bytes,
        ));
        return Ok((atoms::queued(), n).encode(env));
    }
    p.leader = true;
    let slot: ResultSlot = Arc::new(Mutex::new(None));
    p.queue.push_back((request, Waiter::Leader(Arc::clone(&slot)), bytes));
    drop(p);
    loop {
        // La richiesta resta in coda finché un lotto non la conclude.
        let more = lead_once(env, db);
        let result = slot.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(result) = result {
            if more {
                hand_over(env, db);
            }
            return result.map(|(outcome, wake)| encode_commit(env, kind, outcome, wake));
        }
    }
}

/// Dopo l'esito del chiamante: se la coda è vuota il group commit si ferma,
/// altrimenti continua un thread, che termina quando la coda si svuota.
fn hand_over(env: Env, db: &ResourceArc<DbResource>) {
    {
        let mut p = db.pipeline();
        if p.queue.is_empty() {
            p.leader = false;
            p.wake(&db.pipeline_cv);
            return;
        }
    }
    let shared = db.clone();
    let spawned = std::thread::Builder::new()
        .name("entia_db_commit".into())
        .spawn(move || {
            let mut owned = rustler::OwnedEnv::new();
            while owned.run(|env| lead_once(env, &shared)) {
                owned.clear();
            }
        });
    if spawned.is_err() {
        // Senza thread il chiamante resta leader fino alla coda vuota.
        while lead_once(env, db) {}
    }
}

/// Un lotto. `false` se la coda era vuota: la guida è rilasciata.
fn lead_once(env: Env, db: &ResourceArc<DbResource>) -> bool {
    let batch: Vec<_> = {
        let mut p = db.pipeline();
        if p.queue.is_empty() {
            p.leader = false;
            p.wake(&db.pipeline_cv);
            return false;
        }
        p.inflight = true;
        let mut bytes = 0;
        let n = p
            .queue
            .iter()
            .take(db.limits.max_batch_size)
            .take_while(|(_, _, size)| {
                if *size > db.limits.max_batch_bytes - bytes {
                    return false;
                }
                bytes += *size;
                true
            })
            .count();
        p.bytes -= bytes;
        p.max_batch_bytes = p.max_batch_bytes.max(bytes);
        p.queue.drain(..n).collect()
    };
    let mut waiters = Vec::with_capacity(batch.len());
    let mut published = (Vec::new(), false);
    let mut status = Ok(());
    let mut flush = None;
    {
        let mut state = Session::lead(env, db);
        let (slot, subs) = state.parts();
        if let Some(database) = slot.as_mut() {
            database.begin_group();
            for (request, out, _) in batch {
                waiters.push((out, database.stage_request(request)));
            }
            // Senza scrittura detached si pubblica nella stessa sessione.
            match database.take_group() {
                Ok(Some(f)) => flush = Some(f),
                result => {
                    status = result.map(|_| ());
                    published = publish_group(env, db, slot, subs, status.is_ok());
                }
            }
        } else {
            for (_, out, _) in batch {
                waiters.push((out, core::Staging::Done(Err(closed()))));
            }
        }
    }
    if let Some(flush) = flush {
        status = flush.write();
        let mut state = Session::lead(env, db);
        let (slot, subs) = state.parts();
        published = publish_group(env, db, slot, subs, status.is_ok());
    }
    {
        let mut p = db.pipeline();
        p.inflight = false;
        p.wake(&db.pipeline_cv);
    }
    // Anche un no-op o un errore può rivelare dati del prefisso non ancora
    // confermato. Codifica e invio degli esiti avvengono fuori da tutti i lock.
    let (outcomes, wake) = published;
    let mut outcomes = outcomes.into_iter().enumerate();
    for (out, stage) in waiters {
        let result = status.clone().and_then(|_| match stage {
            core::Staging::Done(result) => result.map(|o| (o, false)),
            core::Staging::Staged(i) => {
                let (index, outcome) = outcomes.next().ok_or_else(closed)?;
                debug_assert_eq!(i, index);
                Ok((outcome, wake))
            }
        });
        fill(env, out, result);
    }
    true
}

fn encode_commit<'a>(env: Env<'a>, kind: ReplyKind, outcome: core::Outcome, wake: bool) -> Term<'a> {
    let rev = outcome.revision.encode(env);
    let first = match kind {
        ReplyKind::Action => encode_output(env, &outcome.output),
        ReplyKind::Write => rev,
    };
    if wake {
        make_tuple(env, &[atoms::ok().encode(env), first, rev, atoms::wake().encode(env)])
    } else {
        make_tuple(env, &[atoms::ok().encode(env), first, rev])
    }
}

fn fill(env: Env, waiter: Waiter, result: CommitResult) {
    match waiter {
        Waiter::Leader(slot) => *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(result),
        Waiter::Process { pid, n, kind } => {
            let reply = match result {
                Ok((outcome, wake)) => encode_commit(env, kind, outcome, wake),
                Err(e) => encode_error(env, &e),
            };
            let _ = env.send(&pid, (atoms::entia_db_commit(), n, reply));
        }
    }
}

/// Pubblica e accoda gli effetti sotto lo stesso lock. Il leader conserva
/// le risposte fino al rilascio del lock.
fn publish_group(
    env: Env,
    db: &ResourceArc<DbResource>,
    slot: &mut DbSlot,
    subs: &mut SubState,
    written: bool,
) -> (Vec<core::Outcome>, bool) {
    let Some(database) = slot.as_mut() else {
        return (Vec::new(), false);
    };
    let mut outcomes = database.end_group(written);
    let wake = database.take_wakeup();
    for outcome in &mut outcomes {
        let notifications = std::mem::take(&mut outcome.notifications);
        deliver(env, db, slot, subs, notifications);
    }
    (outcomes, wake)
}

impl DbResource {
    fn read_db(&self) -> RwLockReadGuard<'_, DbSlot> {
        self.db.read().unwrap_or_else(|e| e.into_inner())
    }

    fn subs(&self) -> MutexGuard<'_, SubState> {
        self.subs.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn apply_pending_down(&self, db: &mut DbSlot, subs: &mut SubState) {
        let monitors = std::mem::take(&mut *self.pending_down.lock().unwrap_or_else(|e| e.into_inner()));
        for monitor in monitors {
            let ids: Vec<u64> = subs
                .subscribers
                .iter()
                .filter(|(_, s)| s.monitor == Some(monitor))
                .map(|(id, _)| *id)
                .collect();
            for id in ids {
                subs.subscribers.remove(&id);
                if let Some(database) = db.as_mut() {
                    database.unsubscribe(id);
                }
            }
        }
    }
}

impl Drop for DbResource {
    /// Una risorsa raccolta senza `close/1` salva comunque le scritture
    /// buffered ancora in attesa.
    fn drop(&mut self) {
        self.delivery.stop();
        let slot = self.db.get_mut().unwrap_or_else(|e| e.into_inner());
        if let Some(database) = slot.as_mut() {
            let _ = database.flush();
        }
    }
}

#[rustler::resource_impl]
impl Resource for DbResource {
    const IMPLEMENTS_DOWN: bool = true;

    /// Alla morte di un sottoscrittore rilascia le sue sottoscrizioni: subito
    /// se il database è libero, altrimenti alla prossima sessione di scrittura.
    fn down<'a>(&'a self, _env: Env<'a>, _pid: LocalPid, monitor: Monitor) {
        self.pending_down
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(monitor);
        if let Ok(mut db) = self.db.try_write() {
            if let Ok(mut subs) = self.subs.try_lock() {
                self.apply_pending_down(&mut db, &mut subs);
            }
        }
    }
}

struct BinaryResource(Arc<Vec<u8>>);
#[rustler::resource_impl]
impl Resource for BinaryResource {}

fn encode_binary<'a>(env: Env<'a>, bytes: Arc<Vec<u8>>) -> Term<'a> {
    ResourceArc::new(BinaryResource(bytes))
        .make_binary(env, |r| r.0.as_slice())
        .encode(env)
}

pub struct PlanResource {
    plan: core::Plan,
}

#[rustler::resource_impl]
impl Resource for PlanResource {}

pub struct RefResource {
    snapshot: Arc<core::ObjectSnapshot>,
    binary: std::sync::OnceLock<Arc<Vec<u8>>>,
}

#[rustler::resource_impl]
impl Resource for RefResource {}

pub struct SubResource {
    db: ResourceArc<DbResource>,
    id: u64,
}

#[rustler::resource_impl]
impl Resource for SubResource {}

// ---- Errori -----------------------------------------------------------

fn encode_error<'a>(env: Env<'a>, err: &core::Error) -> Term<'a> {
    let code = Atom::from_str(env, err.code)
        .map(|a| a.encode(env))
        .unwrap_or_else(|_| atoms::unknown().encode(env));
    let phase = Atom::from_str(env, err.phase.as_str())
        .map(|a| a.encode(env))
        .unwrap_or_else(|_| atoms::unknown().encode(env));
    let position = match err.position {
        Some(p) => (p.line, p.column).encode(env),
        None => atoms::nil().encode(env),
    };
    let path = match &err.path {
        Some(p) => p.encode(env),
        None => atoms::nil().encode(env),
    };
    let details = make_tuple(env, &[code, phase, err.message.encode(env), position, path]);
    (atoms::error(), details).encode(env)
}

fn arg_error(message: impl Into<String>) -> core::Error {
    core::Error::new("invalid_param", core::Phase::Validate, message)
}

type Res<T> = Result<T, core::Error>;

fn reply<'a>(env: Env<'a>, result: Res<Term<'a>>) -> Term<'a> {
    match result {
        Ok(term) => term,
        Err(err) => encode_error(env, &err),
    }
}

// ---- Termini BEAM -> core --------------------------------------------

fn to_core(term: Term, depth: usize) -> Res<core::Term> {
    if depth > 64 {
        return Err(core::Error::new(
            "limit_exceeded",
            core::Phase::Parse,
            "term nested too deeply",
        ));
    }
    Ok(match term.get_type() {
        TermType::Atom => {
            let name = term.atom_to_string().map_err(|_| arg_error("invalid atom"))?;
            match name.as_str() {
                "nil" => core::Term::Nil,
                "true" => core::Term::Bool(true),
                "false" => core::Term::Bool(false),
                _ => core::Term::Atom(name),
            }
        }
        TermType::Binary => core::Term::Str(
            term.decode::<String>()
                .map_err(|_| core::Error::new("type_error", core::Phase::Parse, "binaries must be valid UTF-8"))?,
        ),
        TermType::Integer => {
            core::Term::Int(term.decode::<i64>().map_err(|_| {
                core::Error::new("out_of_range", core::Phase::Parse, "integer outside the 64-bit range")
            })?)
        }
        TermType::Float => core::Term::Float(term.decode::<f64>().map_err(|_| arg_error("invalid float"))?),
        TermType::List => {
            let items: Vec<Term> = term.decode().map_err(|_| arg_error("improper list"))?;
            core::Term::List(items.into_iter().map(|t| to_core(t, depth + 1)).collect::<Res<_>>()?)
        }
        TermType::Tuple => {
            let items = get_tuple(term).map_err(|_| arg_error("invalid tuple"))?;
            if let [tag, data] = items.as_slice() {
                if tag.decode::<Atom>().is_ok_and(|t| t == atoms::bytes()) {
                    return Ok(core::Term::Bytes(raw::decode(*data)?));
                }
            }
            core::Term::Tuple(items.into_iter().map(|t| to_core(t, depth + 1)).collect::<Res<_>>()?)
        }
        TermType::Map => {
            let iter = MapIterator::new(term).ok_or_else(|| arg_error("invalid map"))?;
            core::Term::Map(
                iter.map(|(k, v)| Ok((to_core(k, depth + 1)?, to_core(v, depth + 1)?)))
                    .collect::<Res<_>>()?,
            )
        }
        other => {
            return Err(core::Error::new(
                "type_error",
                core::Phase::Parse,
                format!("unsupported term type {other:?}"),
            ))
        }
    })
}

fn to_value(term: Term) -> Res<core::Value> {
    core::decode::scalar(&to_core(term, 0)?).ok_or_else(|| {
        core::Error::new(
            "type_error",
            core::Phase::Validate,
            "values must be nil, booleans, numbers, strings or {:bytes, binary}",
        )
    })
}

fn to_identity(term: Term) -> Res<Option<core::Identity>> {
    let Ok(items) = get_tuple(term) else { return Ok(None) };
    match items.as_slice() {
        [tag, ty, id] if tag.decode::<Atom>().is_ok_and(|a| a == atoms::object()) => {
            let ty = match to_core(*ty, 0)? {
                core::Term::Str(s) | core::Term::Atom(s) => s,
                _ => return Err(arg_error("object types must be strings or atoms")),
            };
            let key = core::Key::from_value(&to_value(*id)?)?;
            Ok(Some(core::Identity::new(ty, key)))
        }
        [tag, name, id] if tag.decode::<Atom>().is_ok_and(|a| a == atoms::actor()) => {
            let name = match to_core(*name, 0)? {
                core::Term::Str(s) | core::Term::Atom(s) => s,
                _ => return Err(arg_error("actor names must be strings or atoms")),
            };
            let key = core::Key::from_value(&to_value(*id)?)?;
            Ok(Some(core::db::actor_identity(&name, key)))
        }
        _ => Ok(None),
    }
}

fn param_name(term: Term) -> Res<String> {
    match to_core(term, 0)? {
        core::Term::Str(s) | core::Term::Atom(s) => Ok(s),
        _ => Err(arg_error("parameter names must be strings or atoms")),
    }
}

fn to_params(term: Term) -> Res<core::Params> {
    let pairs: Vec<(Term, Term)> = if term.is_map() {
        MapIterator::new(term)
            .ok_or_else(|| arg_error("invalid map"))?
            .collect()
    } else if term.is_list() || term.is_empty_list() {
        let items: Vec<Term> = term.decode().map_err(|_| arg_error("improper list"))?;
        items
            .into_iter()
            .map(|t| match get_tuple(t).ok().as_deref() {
                Some([k, v]) => Ok((*k, *v)),
                _ => Err(arg_error("params must be a map or a keyword list")),
            })
            .collect::<Res<_>>()?
    } else {
        return Err(arg_error("params must be a map or a keyword list"));
    };
    let mut out = core::Params::new();
    for (k, v) in pairs {
        let name = param_name(k)?;
        let param = if let Ok(r) = v.decode::<ResourceArc<RefResource>>() {
            core::Param::Ref(Arc::clone(&r.snapshot))
        } else if let Some(identity) = to_identity(v)? {
            core::Param::Object(identity)
        } else {
            core::Param::Value(to_value(v)?)
        };
        if out.insert(name.clone(), param).is_some() {
            return Err(core::Error::new(
                "duplicate_argument",
                core::Phase::Validate,
                format!("parameter `{name}` given twice"),
            ));
        }
    }
    Ok(out)
}

// ---- core -> termini BEAM --------------------------------------------

fn encode_value<'a>(env: Env<'a>, v: &core::Value) -> Term<'a> {
    match v {
        core::Value::Null => atoms::nil().encode(env),
        core::Value::Bool(b) => b.encode(env),
        core::Value::Int(i) => i.encode(env),
        core::Value::Float(x) => x.encode(env),
        core::Value::Str(s) => (**s).encode(env),
        core::Value::Bytes(bytes) => raw::encode(env, bytes),
    }
}

fn encode_key<'a>(env: Env<'a>, k: &core::Key) -> Term<'a> {
    match k {
        core::Key::Int(i) => i.encode(env),
        core::Key::Str(s) => (**s).encode(env),
    }
}

/// In una cella o in un delta molte identità consecutive condividono il
/// tipo. Riusa la stessa coppia di termini solo per la durata della risposta.
fn identity_encoder<'a, 'b>(env: Env<'a>) -> impl FnMut(&'b core::Identity) -> Term<'a> {
    let mut previous = None;
    move |id| {
        let ty = id.ty.as_str();
        let key = encode_key(env, &id.id);
        if ty == "\0aggregate" {
            return (atoms::aggregate(), key).encode(env);
        }
        let (kind, name) = match previous {
            Some((last, pair)) if last == ty => pair,
            _ => {
                let (kind, name) = if let Some(name) = ty.strip_prefix("\0aggregate\0") {
                    (atoms::aggregate(), name)
                } else if let Some(name) = ty.strip_prefix(core::db::ACTOR) {
                    (atoms::actor(), name)
                } else {
                    (atoms::object(), ty)
                };
                let pair = (kind.encode(env), name.encode(env));
                previous = Some((ty, pair));
                pair
            }
        };
        make_tuple(env, &[kind, name, key])
    }
}

fn encode_identity<'a>(env: Env<'a>, id: &core::Identity) -> Term<'a> {
    identity_encoder(env)(id)
}

fn encode_pairs<'a, 'b, K: AsRef<str> + ?Sized + 'b>(
    env: Env<'a>,
    pairs: impl Iterator<Item = (&'b K, &'b core::Value)>,
) -> Term<'a> {
    let (keys, values): (Vec<_>, Vec<_>) = pairs
        .map(|(k, v)| (k.as_ref().encode(env), encode_value(env, v)))
        .unzip();
    Term::map_from_term_arrays(env, &keys, &values).unwrap_or_else(|_| {
        // Un risultato EAL con nomi duplicati mantiene l'ultimo valore.
        keys.into_iter()
            .zip(values)
            .fold(Term::map_new(env), |map, (key, value)| {
                map.map_put(key, value).expect("map_put on a map")
            })
    })
}

fn encode_ref<'a>(env: Env<'a>, snapshot: &Arc<core::ObjectSnapshot>) -> Term<'a> {
    ResourceArc::new(RefResource {
        snapshot: Arc::clone(snapshot),
        binary: Default::default(),
    })
    .encode(env)
}

fn encode_payload<'a>(env: Env<'a>, p: &core::Payload) -> Term<'a> {
    match p {
        core::Payload::Binary(bytes) => encode_binary(env, bytes.bytes().clone()),
        core::Payload::Fields(f) => encode_pairs(env, f.iter()),
        core::Payload::Ref(r) => encode_ref(env, r),
    }
}

/// Stato di un oggetto in una simulazione: campi, appartenenze e versione.
fn encode_record<'a>(env: Env<'a>, r: &Option<core::Record>) -> Term<'a> {
    match r {
        None => atoms::nil().encode(env),
        Some(r) => {
            let groups: Vec<Term> = r
                .groups
                .iter()
                .filter(|g| !g.name.starts_with('\0'))
                .map(|g| {
                    make_tuple(
                        env,
                        &[atoms::group().encode(env), g.name.encode(env), encode_key(env, &g.key)],
                    )
                })
                .collect();
            let mut m = Term::map_new(env);
            m = m
                .map_put(atoms::fields().encode(env), encode_pairs(env, r.fields.iter()))
                .unwrap();
            m = m.map_put(atoms::groups().encode(env), groups.encode(env)).unwrap();
            m = m.map_put(atoms::version().encode(env), r.version.encode(env)).unwrap();
            m
        }
    }
}

fn encode_event<'a>(env: Env<'a>, e: &core::Event) -> Term<'a> {
    make_tuple(
        env,
        &[
            atoms::event().encode(env),
            e.name.encode(env),
            encode_pairs(env, e.fields.iter().map(|(k, v)| (k, v))),
        ],
    )
}

fn encode_output<'a>(env: Env<'a>, out: &core::Output) -> Term<'a> {
    match out {
        core::Output::None => atoms::nil().encode(env),
        core::Output::Value(v) => encode_value(env, v),
        core::Output::Map(m) => encode_pairs(env, m.iter().map(|(k, v)| (k, v))),
        core::Output::Ref(r) => encode_ref(env, r),
        core::Output::Validation { params } => {
            let mut map = Term::map_new(env);
            for (name, usage) in params {
                let kind = match usage {
                    core::ParamUse::Value => atoms::value(),
                    core::ParamUse::Object => atoms::object(),
                };
                map = map
                    .map_put(name.encode(env), kind.encode(env))
                    .expect("map_put on a map");
            }
            let mut out = Term::map_new(env);
            out = out.map_put(atoms::params().encode(env), map).expect("map_put on a map");
            out
        }
        core::Output::Simulation {
            result,
            changes,
            events,
            fired,
            mail,
            subscriptions,
            basis,
        } => {
            let changes: Vec<Term> = changes
                .iter()
                .map(|c| {
                    let mut m = Term::map_new(env);
                    m = m
                        .map_put(atoms::object().encode(env), encode_identity(env, &c.identity))
                        .unwrap();
                    m = m
                        .map_put(atoms::before().encode(env), encode_record(env, &c.before))
                        .unwrap();
                    m = m
                        .map_put(atoms::after().encode(env), encode_record(env, &c.after))
                        .unwrap();
                    m
                })
                .collect();
            let events: Vec<Term> = events.iter().map(|e| encode_event(env, e)).collect();
            let mut m = Term::map_new(env);
            m = m
                .map_put(atoms::result().encode(env), encode_output(env, result))
                .unwrap();
            m = m.map_put(atoms::changes().encode(env), changes.encode(env)).unwrap();
            m = m.map_put(atoms::events().encode(env), events.encode(env)).unwrap();
            let fired: Vec<Term> = fired
                .iter()
                .map(|f| {
                    let nil = atoms::nil().encode(env);
                    let mut r = Term::map_new(env);
                    r = r.map_put(atoms::rule().encode(env), f.rule.encode(env)).unwrap();
                    r = r
                        .map_put(
                            atoms::object().encode(env),
                            f.subject.as_ref().map_or(nil, |s| encode_identity(env, s)),
                        )
                        .unwrap();
                    r = r
                        .map_put(
                            atoms::event().encode(env),
                            f.event.as_ref().map_or(nil, |e| e.encode(env)),
                        )
                        .unwrap();
                    r = r.map_put(atoms::depth().encode(env), f.depth.encode(env)).unwrap();
                    r
                })
                .collect();
            m = m.map_put(atoms::fired().encode(env), fired.encode(env)).unwrap();
            let mail: Vec<Term> = mail
                .iter()
                .map(|(id, name, delay)| (encode_identity(env, id), name, delay).encode(env))
                .collect();
            m = m.map_put(atoms::mail().encode(env), mail.encode(env)).unwrap();
            m = m
                .map_put(atoms::subscriptions().encode(env), subscriptions.encode(env))
                .unwrap();
            let bytes = basis.to_bytes();
            let mut bin = rustler::OwnedBinary::new(bytes.len());
            bin.as_mut_slice().copy_from_slice(&bytes);
            m = m
                .map_put(atoms::basis().encode(env), bin.release(env).encode(env))
                .unwrap();
            m
        }
    }
}

fn encode_message<'a>(env: Env<'a>, id: u64, message: &core::Message) -> Term<'a> {
    let mut encode_id = identity_encoder(env);
    match message {
        core::Message::Snapshot { revision, rows } => {
            let rows: Vec<Term> = rows
                .iter()
                .map(|(i, p)| make_tuple(env, &[encode_id(i), encode_payload(env, p)]))
                .collect();
            make_tuple(
                env,
                &[
                    atoms::snapshot().encode(env),
                    id.encode(env),
                    revision.encode(env),
                    rows.encode(env),
                ],
            )
        }
        core::Message::Delta { revision, changes } => {
            let changes: Vec<Term> = changes
                .iter()
                .map(|c| match c {
                    core::RowChange::Enter { identity, payload } => make_tuple(
                        env,
                        &[
                            atoms::enter().encode(env),
                            encode_id(identity),
                            encode_payload(env, payload),
                        ],
                    ),
                    core::RowChange::Change {
                        identity,
                        payload,
                        removed,
                    } => make_tuple(
                        env,
                        &[
                            atoms::change().encode(env),
                            encode_id(identity),
                            encode_payload(env, payload),
                            removed.encode(env),
                        ],
                    ),
                    core::RowChange::Exit { identity } => {
                        make_tuple(env, &[atoms::exit().encode(env), encode_id(identity)])
                    }
                    core::RowChange::Event(e) => encode_event(env, e),
                })
                .collect();
            make_tuple(
                env,
                &[
                    atoms::delta().encode(env),
                    id.encode(env),
                    revision.encode(env),
                    changes.encode(env),
                ],
            )
        }
        core::Message::ResyncRequired => make_tuple(env, &[atoms::resync_required().encode(env), id.encode(env)]),
    }
}

/// Contabilità delle consegne, con il lock del database ancora acquisito:
/// aggiorna le finestre, chiude le sottoscrizioni in overflow e accoda i
/// messaggi. L'invio avviene alla fine della sessione, fuori dai lock.
fn deliver(
    env: Env,
    resource: &ResourceArc<DbResource>,
    db: &mut DbSlot,
    subs: &mut SubState,
    notifications: Vec<core::Notification>,
) {
    if notifications.is_empty() {
        return;
    }
    let mut available = resource.delivery.available(subs);
    for n in notifications {
        let Some(sub) = subs.subscribers.get_mut(&n.subscription) else {
            continue;
        };
        let bytes = n.message.approx_bytes();
        // Oltre la finestra, a conteggio o in byte (un messaggio passa sempre
        // se nulla è in attesa), la sottoscrizione deve risincronizzarsi.
        let over_count = sub.window.is_some_and(|max| sub.unacked >= max);
        let over_bytes = sub
            .byte_window
            .is_some_and(|max| sub.unacked > 0 && sub.unacked_bytes + bytes > max);
        if over_count || over_bytes || bytes > available {
            subs.outbox_bytes += delivery::TERMINAL;
            resource.resyncs.fetch_add(1, Ordering::Relaxed);
            let (pid, monitor) = (sub.pid, sub.monitor);
            subs.outbox.push((
                Outgoing {
                    pid,
                    id: n.subscription,
                    message: DeliveryJob::Notification(core::Message::ResyncRequired),
                },
                delivery::TERMINAL,
            ));
            subs.subscribers.remove(&n.subscription);
            if let Some(m) = monitor {
                // Dal thread del group commit l'ambiente non è di un processo.
                resource.demonitor(rustler::thread::is_scheduler_thread().then_some(env), &m);
            }
            if let Some(database) = db.as_mut() {
                database.unsubscribe(n.subscription);
            }
        } else {
            if sub.window.is_some() {
                sub.unacked += 1;
            }
            if sub.byte_window.is_some() {
                sub.unacked_bytes += bytes;
                sub.sizes.push_back(bytes);
            }
            let pid = sub.pid;
            available -= bytes;
            subs.outbox_bytes += bytes;
            subs.outbox.push((
                Outgoing {
                    pid,
                    id: n.subscription,
                    message: DeliveryJob::Notification(n.message),
                },
                bytes,
            ));
        }
    }
}

fn advance(env: Env, resource: &ResourceArc<DbResource>, session: &mut Session) -> Res<()> {
    let (db, subs) = session.parts();
    let events = db.as_mut().ok_or_else(closed)?.advance()?;
    deliver(env, resource, db, subs, events);
    Ok(())
}

/// Esegue i timer dovuti, prendendo il lock di scrittura solo se serve.
fn advance_if_due(env: Env, resource: &ResourceArc<DbResource>) -> Res<()> {
    let due = {
        let guard = resource.read_db();
        let db = guard.as_ref().ok_or_else(closed)?;
        db.check_storage()?;
        db.needs_advance()
    };
    if due {
        resource.pipeline().due_advances += 1;
        let mut session = Session::new(env, resource);
        advance(env, resource, &mut session)?;
    }
    Ok(())
}

fn encode_reply<'a>(env: Env<'a>, reply: core::db::Reply) -> Term<'a> {
    use core::db::Reply;
    match reply {
        Reply::Result(result) => encode_output(env, &result),
        Reply::Actions(names) => names.encode(env),
        Reply::Services(services) => services.encode(env),
        Reply::Schema(version, schema) => (version, schema.into_iter().collect::<HashMap<_, _>>()).encode(env),
        Reply::Jobs(jobs) => jobs
            .into_iter()
            .map(|j| (j.id, j.origin, j.name, j.attempts, j.error, j.failed))
            .collect::<Vec<_>>()
            .encode(env),
        Reply::Done => atoms::ok().encode(env),
        Reply::Policy(policy) => {
            use core::db::catalog::Policy;
            match policy {
                Policy::Memory => atoms::memory().encode(env),
                Policy::Buffered(ms) => (atoms::buffered(), ms).encode(env),
                Policy::Durable => atoms::durable().encode(env),
            }
        }
        Reply::Records(rows) => {
            let mut maps = BatchMaps::default();
            rows.iter()
                .map(|row| match row {
                    Some((id, version, fields)) => {
                        (encode_key(env, &id.id), version, maps.encode(env, fields)).encode(env)
                    }
                    None => atoms::nil().encode(env),
                })
                .collect::<Vec<_>>()
                .encode(env)
        }
        Reply::Identities(ids) => ids.iter().map(identity_encoder(env)).collect::<Vec<_>>().encode(env),
        Reply::Rows(rows) => {
            let mut encode_id = identity_encoder(env);
            rows.iter()
                .map(|(id, p)| (encode_id(id), encode_payload(env, p)).encode(env))
                .collect::<Vec<_>>()
                .encode(env)
        }
        Reply::Lease(token) => token.encode(env),
        Reply::Pending(delay) => (atoms::pending(), delay).encode(env),
        Reply::Mail(n, name, fields) => (atoms::mail(), n, name, encode_pairs(env, fields.iter())).encode(env),
        Reply::Number(n) => n.encode(env),
        Reply::Fields(fields) => encode_pairs(env, fields.iter()),
    }
}

fn closed() -> core::Error {
    core::Error::new("closed", core::Phase::Execute, "the database is closed")
}

// ---- NIF --------------------------------------------------------------

fn decode_opts<'a>(term: Term<'a>) -> Res<HashMap<String, Term<'a>>> {
    let mut out = HashMap::new();
    if term.is_map() {
        for (k, v) in MapIterator::new(term).ok_or_else(|| arg_error("invalid options"))? {
            out.insert(param_name(k)?, v);
        }
    } else if term.is_list() || term.is_empty_list() {
        let items: Vec<Term> = term.decode().map_err(|_| arg_error("improper list"))?;
        for t in items {
            match get_tuple(t).ok().as_deref() {
                Some([k, v]) => {
                    let key = param_name(*k)?;
                    if out.insert(key.clone(), *v).is_some() {
                        return Err(core::Error::new(
                            "duplicate_argument",
                            core::Phase::Validate,
                            format!("option `{key}` given twice"),
                        ));
                    }
                }
                _ => return Err(arg_error("options must be a keyword list or a map")),
            }
        }
    } else {
        return Err(arg_error("options must be a keyword list or a map"));
    }
    Ok(out)
}

fn file_path(term: Term) -> Res<String> {
    term.decode::<String>()
        .ok()
        .filter(|s| !s.is_empty() && !s.contains('\0'))
        .ok_or_else(|| arg_error("expected a non-empty UTF-8 file path without NUL bytes"))
}

#[rustler::nif(schedule = "DirtyIo")]
fn open<'a>(env: Env<'a>, path: Term<'a>, opts: Term<'a>) -> Term<'a> {
    let result = (|| {
        let opts = decode_opts(opts)?;
        let mut options = core::Options::default();
        let mut default_window = None;
        let mut default_bytes = None;
        let mut commit = limits::Commit::default();
        let mut delivery = limits::Delivery::default();
        if opts.contains_key("history") && opts.contains_key("log_retention") {
            return Err(arg_error("use either history or log_retention, not both"));
        }
        for (k, v) in &opts {
            match k.as_str() {
                "commit" => commit = limits::Commit::parse(*v)?,
                "delivery" => delivery = limits::Delivery::parse(*v)?,
                "persistent_history" => {
                    options.persistent_history = Some(
                        v.decode::<bool>()
                            .map_err(|_| arg_error("persistent_history must be boolean"))?,
                    )
                }
                "namespace" => options.namespace = Some(param_name(*v)?),
                "max_pending" => {
                    default_window = Some(
                        v.decode::<u64>()
                            .ok()
                            .filter(|n| *n > 0)
                            .ok_or_else(|| arg_error("max_pending must be positive"))?,
                    )
                }
                "max_pending_bytes" => {
                    default_bytes = Some(
                        v.decode::<u64>()
                            .ok()
                            .filter(|n| *n > 0)
                            .ok_or_else(|| arg_error("max_pending_bytes must be positive"))?,
                    )
                }
                "history" | "log_retention" => {
                    options.log_retention = v
                        .decode::<u64>()
                        .map_err(|_| arg_error("history must be a non-negative integer"))?
                }
                "wal" => {
                    options.wal_checkpoint_bytes =
                        match v.decode::<bool>() {
                            Ok(true) => 4 * 1024 * 1024,
                            Ok(false) => 0,
                            Err(_) => v.decode::<u64>().ok().filter(|n| *n > 0).ok_or_else(|| {
                                arg_error("wal must be boolean or a positive checkpoint size in bytes")
                            })?,
                        }
                }
                "temporal_interval" => {
                    options.temporal_interval = v
                        .decode::<u64>()
                        .map_err(|_| arg_error("temporal_interval must be a non-negative integer"))?
                }
                other => return Err(arg_error(format!("unknown option `{other}`"))),
            }
        }
        let db = match get_tuple(path).ok().as_deref() {
            Some([tag, source, dest]) if tag.decode::<Atom>().is_ok_and(|a| a == atoms::restore()) => {
                core::Database::restore(file_path(*source)?, file_path(*dest)?, options)?
            }
            _ => core::Database::open(file_path(path)?, options)?,
        };
        let resource = new_resource(db, default_window, default_bytes, commit, delivery);
        Ok((atoms::ok(), resource).encode(env))
    })();
    reply(env, result)
}

fn new_resource(
    db: core::Database,
    default_window: Option<u64>,
    default_bytes: Option<u64>,
    limits: limits::Commit,
    delivery: limits::Delivery,
) -> ResourceArc<DbResource> {
    ResourceArc::new(DbResource {
        instance: db.instance(),
        closed: AtomicBool::new(false),
        backups: RwLock::new(()),
        executions: AtomicU64::default(),
        errors: AtomicU64::default(),
        execute_us: AtomicU64::default(),
        resyncs: AtomicU64::default(),
        pending_down: Mutex::new(Vec::new()),
        delivery: delivery::Pool::new(delivery),
        limits,
        pipeline: Mutex::new(Pipeline::default()),
        pipeline_cv: std::sync::Condvar::new(),
        default_window,
        default_bytes,
        db: RwLock::new(Some(db)),
        subs: Mutex::new(SubState {
            subscribers: HashMap::new(),
            outbox: Vec::new(),
            outbox_bytes: 0,
        }),
    })
}

/// Copia isolata in RAM del database: le azioni sul fork non lo toccano.
#[rustler::nif(schedule = "DirtyCpu")]
fn fork(env: Env, db: ResourceArc<DbResource>) -> Term {
    let result = (|| {
        // Il catalogo del fork viene letto da redb. Attendere anche la
        // pubblicazione in RAM impedisce di mescolare revisioni diverse.
        let forked = Session::new(env, &db).parts().0.as_ref().ok_or_else(closed)?.fork()?;
        Ok((
            atoms::ok(),
            new_resource(
                forked,
                db.default_window,
                db.default_bytes,
                db.limits,
                db.delivery.config,
            ),
        )
            .encode(env))
    })();
    reply(env, result)
}

/// Analizza e valida un'azione. Non tocca lo stato del database, quindi non
/// richiede il lock.
fn prepare_input(instance: u64, action: Term) -> Res<core::Plan> {
    let parsed = if action.is_binary() {
        let text: String = action
            .decode()
            .map_err(|_| core::Error::new("type_error", core::Phase::Parse, "action text must be valid UTF-8"))?;
        core::parser::parse_action(&text)?
    } else {
        core::decode::action(&to_core(action, 0)?)?
    };
    core::plan::validate(parsed, instance)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn prepare<'a>(env: Env<'a>, db: ResourceArc<DbResource>, action: Term<'a>) -> Term<'a> {
    let result = (|| {
        if db.closed.load(Ordering::Acquire) {
            return Err(closed());
        }
        let plan = prepare_input(db.instance, action)?;
        Ok((atoms::ok(), ResourceArc::new(PlanResource { plan })).encode(env))
    })();
    reply(env, result)
}

#[rustler::nif]
fn try_read<'a>(env: Env<'a>, target: Term<'a>, op: Atom, ty: Term<'a>, key: Term<'a>) -> Term<'a> {
    short_read(env, target, op, ty, key).unwrap_or_else(|| atoms::retry().encode(env))
}

#[rustler::nif(schedule = "DirtyIo", name = "execute_nif")]
fn execute<'a>(env: Env<'a>, target: Term<'a>, action: Term<'a>, params: Term<'a>) -> Term<'a> {
    let result = if action.decode::<Atom>().is_ok_and(|a| a == atoms::verify_backup()) {
        file_path(target).and_then(core::store::verify_backup).map(|info| {
            let mut m = Term::map_new(env);
            m = m.map_put(atoms::db_id(), format!("{:032x}", info.db_id)).unwrap();
            m = m.map_put(atoms::revision(), info.revision).unwrap();
            m = m.map_put(atoms::objects(), info.objects).unwrap();
            m = m.map_put(atoms::history_count(), info.history_count).unwrap();
            m = m.map_put(atoms::compressed(), info.compressed).unwrap();
            (atoms::ok(), m).encode(env)
        })
    } else if let Ok(db) = target.decode::<ResourceArc<DbResource>>() {
        // Si misurano le azioni dell'applicazione, senza contare tick e letture di diagnostica.
        if action.decode::<Atom>().is_ok() {
            return reply(env, execute_db(env, &db, action, params));
        }
        let start = std::time::Instant::now();
        let result = execute_db(env, &db, action, params);
        db.execute_us
            .fetch_add(start.elapsed().as_micros() as u64, Ordering::Relaxed);
        db.executions.fetch_add(1, Ordering::Relaxed);
        if result.is_err() {
            db.errors.fetch_add(1, Ordering::Relaxed);
        }
        result
    } else if let Ok(r) = target.decode::<ResourceArc<RefResource>>() {
        execute_ref(env, &r, action, params)
    } else if let Ok(sub) = target.decode::<ResourceArc<SubResource>>() {
        execute_sub(env, &sub, action, params)
    } else if let Ok(plan) = target.decode::<ResourceArc<PlanResource>>() {
        execute_plan(env, &plan.plan, action)
    } else {
        Err(arg_error(
            "execute expects a database, a plan, a reference or a subscription",
        ))
    };
    reply(env, result)
}

/// Parametri richiesti e modalità di un piano preparato. Non tocca il database.
fn execute_plan<'a>(env: Env<'a>, plan: &core::Plan, action: Term<'a>) -> Res<Term<'a>> {
    if !action.decode::<Atom>().is_ok_and(|a| a == atoms::info()) {
        return Err(arg_error("plan operations are :info"));
    }
    let mut params = Term::map_new(env);
    for (name, usage) in &plan.params {
        let kind = match usage {
            core::ParamUse::Value => atoms::value(),
            core::ParamUse::Object => atoms::object(),
        };
        params = params.map_put(name.encode(env), kind.encode(env)).unwrap();
    }
    let mode = match plan.action.mode {
        core::ast::Mode::Execute => atoms::execute_mode(),
        core::ast::Mode::Validate => atoms::validate(),
        core::ast::Mode::Simulate => atoms::simulate(),
    };
    let mut m = Term::map_new(env);
    m = m.map_put(atoms::params().encode(env), params).unwrap();
    m = m.map_put(atoms::mode().encode(env), mode.encode(env)).unwrap();
    m = m
        .map_put(atoms::instance().encode(env), plan.instance().encode(env))
        .unwrap();
    Ok((atoms::ok(), m).encode(env))
}

fn execute_db<'a>(env: Env<'a>, db: &ResourceArc<DbResource>, action: Term<'a>, params: Term<'a>) -> Res<Term<'a>> {
    // Identità dell'istanza aperta, senza attendere il lock del database.
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::instance()) {
        if db.closed.load(Ordering::Acquire) {
            return Err(closed());
        }
        return Ok((atoms::ok(), db.instance).encode(env));
    }
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::backup()) {
        let (path, gzip) = match get_tuple(params).ok().as_deref() {
            Some([path, gzip]) => (
                file_path(*path)?,
                gzip.decode::<bool>()
                    .map_err(|_| arg_error("expected boolean compression"))?,
            ),
            _ => (file_path(params)?, false),
        };
        let _copy = db.backups.read().unwrap_or_else(|e| e.into_inner());
        let backup = {
            let mut state = Session::new(env, db);
            advance(env, db, &mut state)?;
            let (slot, _) = state.parts();
            slot.as_mut().ok_or_else(closed)?.begin_backup()?
        };
        // Il lock del database protegge solo flush e apertura della vista redb.
        let revision = backup.write_backup(path.as_ref(), gzip)?;
        return Ok((atoms::ok(), revision).encode(env));
    }
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::metrics()) {
        let lanes = {
            let l = db.delivery.lanes();
            (l.backlog, l.bytes, l.lanes.len() as u64, l.peak, l.workers as u64)
        };
        let guard = db.read_db();
        let database = guard.as_ref().ok_or_else(closed)?;
        let m = database.metrics();
        let queue = {
            let p = db.pipeline();
            (
                p.queue.len() as u64,
                p.bytes,
                p.high_water,
                p.rejected,
                p.max_batch_bytes,
                p.waits,
                p.wait_us,
                p.due_advances,
            )
        };
        let stats = [
            ("executions", db.executions.load(Ordering::Relaxed)),
            ("execution_errors", db.errors.load(Ordering::Relaxed)),
            ("execute_us", db.execute_us.load(Ordering::Relaxed)),
            ("commits", m.commits),
            ("changes", m.changes),
            ("notifications", m.notifications),
            ("retries", m.retries),
            ("persistence_us", m.persistence_us),
            ("commit_us", m.commit_us),
            ("max_commit_us", m.max_commit_us),
            ("p50_commit_us", m.percentile(50)),
            ("p95_commit_us", m.percentile(95)),
            ("p99_commit_us", m.percentile(99)),
            ("publish_us", m.publish_us),
            ("batches", m.batches),
            ("batched_commits", m.batched),
            ("max_batch", m.max_batch),
            ("commit_queue", queue.0),
            ("commit_queue_bytes", queue.1),
            ("commit_queue_peak_bytes", queue.2),
            ("commit_overloaded", queue.3),
            ("max_batch_bytes", queue.4),
            ("pipeline_waits", queue.5),
            ("pipeline_wait_us", queue.6),
            ("due_advances", queue.7),
            ("delivery_backlog", lanes.0),
            ("delivery_bytes", lanes.1),
            ("delivery_lanes", lanes.2),
            ("delivery_peak_bytes", lanes.3),
            ("delivery_workers", lanes.4),
            ("resyncs", db.resyncs.load(Ordering::Relaxed)),
        ];
        let mut map = Term::map_new(env);
        for (key, value) in stats.into_iter().chain(database.diagnostics()) {
            map = map.map_put(Atom::from_str(env, key).unwrap(), value).unwrap();
        }
        return Ok((atoms::ok(), map).encode(env));
    }
    // Il coordinatore del runtime: cosa è dovuto e fra quanto il resto. Nessun
    // avanzamento dei timer, così un risveglio non produce commit.
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::due()) {
        let guard = db.read_db();
        let database = guard.as_ref().ok_or_else(closed)?;
        database.check_storage()?;
        let work = database.due_work();
        return Ok((
            atoms::ok(),
            (
                work.partitions,
                work.mail,
                work.actions,
                work.flush,
                work.leases,
                work.activate,
            ),
        )
            .encode(env));
    }
    // Una partizione del runtime: un lotto di messaggi dovuti, marcati in volo.
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::take_ready()) {
        let (partition, limit): (u32, usize) = params.decode().map_err(|_| arg_error("expected {partition, limit}"))?;
        let mut state = Session::new(env, db);
        advance(env, db, &mut state)?;
        let (slot, _) = state.parts();
        let database = slot.as_mut().ok_or_else(closed)?;
        let (ready, next) = database.take_ready(partition, limit);
        drop(state);
        let messages: Vec<Term> = ready
            .iter()
            .map(|r| {
                (
                    r.token.as_str(),
                    encode_identity(env, &r.identity),
                    r.seq,
                    r.name.as_str(),
                    encode_pairs(env, r.payload.iter()),
                )
                    .encode(env)
            })
            .collect();
        return Ok((atoms::ok(), messages, next).encode(env));
    }
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::read()) {
        let cmd = to_core(params, 0)?;
        advance_if_due(env, db)?;
        let guard = db.read_db();
        let database = guard.as_ref().ok_or_else(closed)?;
        let reply = database.read_command(&cmd)?;
        let rev = database.revision();
        // La risposta conserva Arc immutabili alla revisione appena letta.
        drop(guard);
        return Ok((atoms::ok(), encode_reply(env, reply), rev).encode(env));
    }
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::info()) {
        advance_if_due(env, db)?;
        let guard = db.read_db();
        let database = guard.as_ref().ok_or_else(closed)?;
        let mut m = Term::map_new(env);
        m = m.map_put(atoms::namespace(), database.namespace()).unwrap();
        m = m
            .map_put(atoms::persistent_history(), database.persistent_history())
            .unwrap();
        m = m
            .map_put(
                atoms::db_id().encode(env),
                format!("{:032x}", database.db_id()).encode(env),
            )
            .unwrap();
        m = m
            .map_put(atoms::instance().encode(env), database.instance().encode(env))
            .unwrap();
        m = m
            .map_put(atoms::revision().encode(env), database.revision().encode(env))
            .unwrap();
        m = m
            .map_put(atoms::log_start().encode(env), database.log_start().encode(env))
            .unwrap();
        m = m
            .map_put(
                atoms::history_capacity().encode(env),
                database.history_capacity().encode(env),
            )
            .unwrap();
        m = m
            .map_put(atoms::history_count().encode(env), database.history_count().encode(env))
            .unwrap();
        m = m
            .map_put(atoms::objects().encode(env), database.object_count().encode(env))
            .unwrap();
        m = m
            .map_put(
                atoms::subscriptions().encode(env),
                database.subscription_count().encode(env),
            )
            .unwrap();
        return Ok((atoms::ok(), m).encode(env));
    }
    if action.decode::<Atom>().is_ok_and(|a| a == atoms::command()) {
        let cmd = to_core(params, 0)?;
        // Le scritture in blocco passano dal group commit.
        let write = db.read_db().as_ref().ok_or_else(closed)?.decode_write(&cmd)?;
        if let Some((ops, relaxed, grants)) = write {
            advance_if_due(env, db)?;
            return group_commit(env, db, core::Request::Write { ops, relaxed, grants }, ReplyKind::Write);
        }
        // Lease fast path: claim, rinnovo, rilascio e reset di partizione
        // restano indipendenti tranne quando trasferiscono l'autorità su
        // un'identità interessata dal lotto in volo.
        if matches!(&cmd, core::Term::Tuple(parts)
            if parts.first().is_some_and(|tag| ["claim", "release", "reset_partition"].iter().any(|t| tag.is_atom(t))))
        {
            let mut state = Session::lead(env, db);
            if state.parts().0.as_mut().ok_or_else(closed)?.command_waits(&cmd) {
                drop(state);
                state = Session::new(env, db);
            }
            let (slot, _) = state.parts();
            let database = slot.as_mut().ok_or_else(closed)?;
            let (reply, _) = database.command(&cmd)?;
            let rev = database.revision();
            drop(state);
            return Ok((atoms::ok(), encode_reply(env, reply), rev).encode(env));
        }
        let mut state = Session::new(env, db);
        advance(env, db, &mut state)?;
        let (slot, subs) = state.parts();
        let database = slot.as_mut().ok_or_else(closed)?;
        let (reply, events) = database.command(&cmd)?;
        // Solo il worker di EntiaDB.Runtime esegue il flush delle scritture
        // buffered: lo prepara qui e lo scrive dopo aver rilasciato il lock,
        // così letture e commit buffered non attendono l'fsync.
        let flush = if matches!(&cmd, core::Term::Tuple(parts) if parts.first().is_some_and(|tag| tag.is_atom("persist")))
        {
            database.take_flush()?
        } else {
            None
        };
        let rev = database.revision();
        let wake = flush.is_none() && database.take_wakeup();
        deliver(env, db, slot, subs, events);
        drop(state);
        if let Some(flush) = flush {
            // In caso di errore le scritture tornano in coda per il prossimo tentativo.
            flush.write()?;
        }
        let reply = encode_reply(env, reply);
        if wake {
            return Ok((atoms::ok(), reply, rev, atoms::wake()).encode(env));
        }
        return Ok((atoms::ok(), reply, rev).encode(env));
    }
    // `{:expecting, base, azione}`: esegue solo se lo stato letto dalla
    // simulazione non è cambiato.
    let mut expected = None;
    let mut action = action;
    if let Ok(parts) = get_tuple(action) {
        if let [head, basis, inner] = parts.as_slice() {
            if head.decode::<Atom>().is_ok_and(|a| a == atoms::expecting()) {
                let bin = basis
                    .decode::<rustler::Binary>()
                    .map_err(|_| arg_error("expected a simulation basis"))?;
                expected = Some(core::Basis::from_bytes(bin.as_slice())?);
                action = *inner;
            }
        }
    }
    // `{:leased, identità, token, azione}` oppure `{:granted, [{identità, token}], azione}`.
    let mut grants = core::Grants::default();
    if let Ok(parts) = get_tuple(action) {
        match parts.as_slice() {
            [head, id, token, inner] if head.decode::<Atom>().is_ok_and(|a| a == atoms::leased()) => {
                grants.0.push((
                    to_identity(*id)?.ok_or_else(|| arg_error("expected lease identity"))?,
                    token.decode::<String>().map_err(|_| arg_error("invalid token"))?,
                ));
                action = *inner;
            }
            [head, list, inner] if head.decode::<Atom>().is_ok_and(|a| a == atoms::granted()) => {
                for item in list
                    .decode::<Vec<Term>>()
                    .map_err(|_| arg_error("expected a list of leases"))?
                {
                    match get_tuple(item).ok().as_deref() {
                        Some([id, token]) => grants.0.push((
                            to_identity(*id)?.ok_or_else(|| arg_error("expected lease identity"))?,
                            token.decode::<String>().map_err(|_| arg_error("invalid token"))?,
                        )),
                        _ => return Err(arg_error("expected {identity, token}")),
                    }
                }
                action = *inner;
            }
            _ => {}
        }
    }
    // Le dichiarazioni del catalogo sono serializzate insieme ai commit.
    if grants.0.is_empty() && action.is_binary() {
        let text: String = action
            .decode()
            .map_err(|_| core::Error::new("type_error", core::Phase::Parse, "action text must be valid UTF-8"))?;
        if core::parser::is_catalog(&text) {
            if !to_params(params)?.is_empty() {
                return Err(arg_error("catalog statements take no parameters"));
            }
            let mut state = Session::new(env, db);
            advance(env, db, &mut state)?;
            let (slot, subs) = state.parts();
            let database = slot.as_mut().ok_or_else(closed)?;
            let mut outcome = database.catalog_text(&text)?;
            let wake = database.take_wakeup();
            let notifications = std::mem::take(&mut outcome.notifications);
            deliver(env, db, slot, subs, notifications);
            drop(state);
            if wake {
                return Ok((atoms::ok(), atoms::ok(), outcome.revision, atoms::wake()).encode(env));
            }
            return Ok((atoms::ok(), atoms::ok(), outcome.revision).encode(env));
        }
    }
    let params = to_params(params)?;
    let registered = match get_tuple(action).ok().as_deref() {
        Some([tag, n, mode]) if tag.decode::<Atom>().is_ok_and(|a| a == atoms::registered()) => {
            Some((param_name(*n)?, param_name(*mode)?))
        }
        _ => None,
    };
    let resource = action.decode::<ResourceArc<PlanResource>>().ok();
    let prepared = if resource.is_none() && registered.is_none() {
        Some(prepare_input(db.instance, action)?)
    } else {
        None
    };
    advance_if_due(env, db)?;
    let stored = match registered {
        Some((name, mode)) => {
            let mut stored = db.read_db().as_ref().ok_or_else(closed)?.registered(&name)?;
            match mode.as_str() {
                "validate" => Arc::make_mut(&mut stored).action.mode = core::ast::Mode::Validate,
                "simulate" => Arc::make_mut(&mut stored).action.mode = core::ast::Mode::Simulate,
                "execute" => {}
                _ => return Err(arg_error("invalid action mode")),
            }
            Some(stored)
        }
        None => None,
    };
    let plan: &core::Plan = if let Some(stored) = &stored {
        stored
    } else if let Some(r) = &resource {
        &r.plan
    } else {
        prepared.as_ref().unwrap()
    };
    // Fase parallela: l'azione gira sotto il lock di lettura, insieme alle
    // altre. Solo se ha effetti si prende il lock di scrittura per il commit.
    let proposal = db
        .read_db()
        .as_ref()
        .ok_or_else(closed)?
        .propose(plan, params, &grants)?;
    match proposal {
        core::db::Proposal::Done(outcome) => {
            if let Some(basis) = &expected {
                db.read_db().as_ref().ok_or_else(closed)?.check_basis(basis)?;
            }
            Ok(encode_commit(env, ReplyKind::Action, outcome, false))
        }
        // Group commit: il controllo della base e la riesecuzione di una
        // proposta superata avvengono nella preparazione del lotto.
        core::db::Proposal::Commit(pending) => {
            let plan = stored.clone().unwrap_or_else(|| Arc::new(plan.clone()));
            group_commit(
                env,
                db,
                core::Request::Action {
                    plan,
                    pending: Box::new(pending),
                    grants,
                    expected,
                },
                ReplyKind::Action,
            )
        }
    }
}

fn execute_ref<'a>(env: Env<'a>, resource: &RefResource, action: Term<'a>, params: Term<'a>) -> Res<Term<'a>> {
    let snapshot = &resource.snapshot;
    let op: Atom = action
        .decode()
        .map_err(|_| arg_error("reference operations are :fetch, :fields and :info"))?;
    if op == atoms::fetch() {
        let field = param_name(params)?;
        Ok(match snapshot.fetch(&field)? {
            Some(v) => (atoms::ok(), encode_value(env, v)).encode(env),
            None => atoms::error().encode(env),
        })
    } else if op == atoms::binary() {
        let bytes = resource
            .binary
            .get_or_init(|| Arc::new(core::binary::encode(snapshot.fields(), None)));
        Ok((atoms::ok(), encode_binary(env, bytes.clone())).encode(env))
    } else if op == atoms::fields() {
        Ok((atoms::ok(), encode_pairs(env, snapshot.fields().iter())).encode(env))
    } else if op == atoms::info() {
        let mut m = Term::map_new(env);
        m = m
            .map_put(atoms::identity().encode(env), encode_identity(env, &snapshot.identity))
            .unwrap();
        m = m
            .map_put(atoms::revision().encode(env), snapshot.revision.encode(env))
            .unwrap();
        m = m
            .map_put(atoms::version().encode(env), snapshot.version.encode(env))
            .unwrap();
        let projection = match snapshot.projection() {
            Some(p) => p.encode(env),
            None => atoms::all().encode(env),
        };
        m = m.map_put(atoms::projection().encode(env), projection).unwrap();
        Ok((atoms::ok(), m).encode(env))
    } else {
        Err(arg_error("reference operations are :fetch, :fields and :info"))
    }
}

// Il marcatore occupa la stessa coda ordinata dei delta. Il worker applica
// la pagina al marcatore, dopo i commit inclusi nella lettura e prima dei
// successivi. La pagina stessa torna come risultato della NIF, senza una
// seconda copia nella mailbox. La codifica avviene fuori da tutti i lock.
fn cache_read<'a>(env: Env<'a>, sub: &SubResource, op: Atom, params: Term<'a>) -> Res<Term<'a>> {
    let page = {
        let guard = sub.db.read_db();
        let db = guard.as_ref().ok_or_else(closed)?;
        db.check_storage()?;
        let mut state = sub.db.subs();
        let owner = state.subscribers.get_mut(&sub.id).ok_or_else(closed)?;
        if owner.pid != env.pid() {
            return Err(arg_error("only the cache worker can advance its cursor"));
        }
        let (page, marker) = if op == atoms::cache_page() {
            let limit = params
                .decode::<usize>()
                .map_err(|_| arg_error("invalid cache batch_size"))?;
            let mut cursor = owner.cursor.take().ok_or_else(|| arg_error("no active cache cursor"))?;
            // Il lock di lettura stabilizza la sottoscrizione. Le altre
            // cache possono avanzare e confermare delta in parallelo.
            drop(state);
            let page = db.cache_page(&mut cursor, limit)?;
            if !page.done {
                sub.db.subs().subscribers.get_mut(&sub.id).ok_or_else(closed)?.cursor = Some(cursor);
            }
            (Some(page), (op, sub.id).encode(env))
        } else {
            drop(state);
            (None, (op, sub.id, db.revision(), params).encode(env))
        };
        let subscribers = sub.db.subs();
        if !sub.db.delivery.queue_marker(&subscribers, sub.id, env.pid(), marker) {
            drop(subscribers);
            // Corsia vuota o budget esaurito. Non accodare oltre il limite.
            sub.db.delivery.drain_lane(sub.id);
            env.send(&env.pid(), marker).map_err(|_| closed())?;
        }
        page
    };
    let Some(page) = page else {
        return Ok(atoms::ok().encode(env));
    };
    let mut maps = BatchMaps::default();
    let mut encode_id = identity_encoder(env);
    let rows = page
        .rows
        .iter()
        .map(|(id, fields)| ((sub.id, encode_id(id)), maps.encode(env, fields)).encode(env))
        .collect::<Vec<_>>();
    Ok((atoms::ok(), (page.revision, rows, page.done)).encode(env))
}

fn execute_sub<'a>(env: Env<'a>, sub: &ResourceArc<SubResource>, action: Term<'a>, params: Term<'a>) -> Res<Term<'a>> {
    let op: Atom = action
        .decode()
        .map_err(|_| arg_error("subscription operations are :info"))?;
    if op == atoms::cache_page() || op == atoms::cache_sync() {
        return cache_read(env, sub, op, params);
    }
    if op == atoms::demand() {
        let n = params
            .decode::<u64>()
            .map_err(|_| arg_error("expected an acknowledgement count"))?;
        let mut state = sub.db.subs();
        let s = state.subscribers.get_mut(&sub.id).ok_or_else(closed)?;
        if s.window.is_none() || n == 0 || n > s.unacked {
            return Err(arg_error("invalid acknowledgement count"));
        }
        s.unacked -= n;
        if s.byte_window.is_some() {
            let freed: u64 = s.sizes.drain(..n as usize).sum();
            s.unacked_bytes -= freed;
        }
        return Ok((atoms::ok(), s.unacked).encode(env));
    }
    if op != atoms::info() {
        return Err(arg_error("subscription operations are :info"));
    }
    let active = sub.db.subs().subscribers.contains_key(&sub.id);
    let mut m = Term::map_new(env);
    m = m.map_put(atoms::id().encode(env), sub.id.encode(env)).unwrap();
    m = m.map_put(atoms::closed().encode(env), (!active).encode(env)).unwrap();
    Ok((atoms::ok(), m).encode(env))
}

/// `selector` è un testo `WATCH` oppure un selettore strutturato.
/// `opts`: `fields`, `where`, `on`, `delivery` e `since`.
#[rustler::nif(schedule = "DirtyIo")]
fn subscribe<'a>(env: Env<'a>, db: ResourceArc<DbResource>, selector: Term<'a>, opts: Term<'a>) -> Term<'a> {
    let result = (|| {
        let (cache, opts) = match opts.decode::<(Atom, Term)>() {
            Ok((tag, opts)) if tag == atoms::cache() => (true, opts),
            _ => (false, opts),
        };
        let mut opts = decode_opts(opts)?;
        // `max_pending: :infinity` esclude la finestra predefinita del database.
        let window = match opts.remove("max_pending") {
            None => db.default_window,
            Some(t) if t.decode::<Atom>().is_ok_and(|a| a == atoms::infinity()) => None,
            Some(t) => Some(
                t.decode::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| arg_error("max_pending must be positive or :infinity"))?,
            ),
        };
        // La finestra in byte vale solo con conferme (`demand`): senza
        // indicazioni una finestra a conteggio ha un limite sicuro in byte.
        let byte_window = match opts.remove("max_pending_bytes") {
            None => window.and(Some(db.default_bytes.unwrap_or(DEFAULT_PENDING_BYTES))),
            Some(t) if t.decode::<Atom>().is_ok_and(|a| a == atoms::infinity()) => None,
            Some(t) => Some(
                t.decode::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| arg_error("max_pending_bytes must be positive or :infinity"))?,
            ),
        };
        if byte_window.is_some() && window.is_none() {
            return Err(arg_error("max_pending_bytes requires max_pending"));
        }
        let delivery = match opts.remove("delivery") {
            None => core::Delivery::Delta,
            Some(t) => match t.decode::<Atom>() {
                Ok(a) if a == atoms::delta_mode() => core::Delivery::Delta,
                Ok(a) if a == atoms::binary() => core::Delivery::Binary,
                Ok(a) if a == atoms::reference() => core::Delivery::Reference,
                Ok(a) if a == atoms::materialized() => core::Delivery::Materialized,
                _ => {
                    return Err(core::Error::new(
                        "invalid_selector",
                        core::Phase::Subscribe,
                        "delivery must be :delta, :reference, :binary or :materialized",
                    ))
                }
            },
        };
        let since = match opts.remove("since") {
            None => None,
            Some(t) if t.decode::<Atom>().is_ok_and(|a| a == atoms::nil()) => None,
            Some(t) => Some(t.decode::<u64>().map_err(|_| arg_error("since must be a revision"))?),
        };
        let spec = if selector.is_binary() {
            if !opts.is_empty() {
                return Err(core::Error::new(
                    "invalid_selector",
                    core::Phase::Subscribe,
                    "a WATCH text accepts only the delivery and since options",
                ));
            }
            let text: String = selector
                .decode()
                .map_err(|_| arg_error("WATCH text must be valid UTF-8"))?;
            core::Database::parse_watch(&text)?
        } else {
            let rest: Vec<(core::Term, core::Term)> = opts
                .into_iter()
                .map(|(k, v)| Ok((core::Term::Atom(k), to_core(v, 0)?)))
                .collect::<Res<_>>()?;
            core::decode::watch(&to_core(selector, 0)?, &core::Term::Map(rest))?
        };
        let pid = env.pid();
        let mut state = Session::new(env, &db);
        advance(env, &db, &mut state)?;
        let (slot, subs) = state.parts();
        let database = slot.as_mut().ok_or_else(closed)?;
        if db.delivery.available(subs) < delivery::TERMINAL {
            return Err(overloaded("delivery queue has no room for a subscription"));
        }
        db.delivery.start()?;
        let (id, messages, cursor) = if cache {
            if since.is_some() || delivery != core::Delivery::Delta {
                return Err(arg_error("cache requires a complete delta stream"));
            }
            let (id, cursor) = database.subscribe_cache(spec)?;
            (id, Vec::new(), Some(Box::new(cursor)))
        } else {
            let (id, messages) = database.subscribe(spec, delivery, since)?;
            (id, messages, None)
        };
        let registered = !matches!(
            messages.first(),
            Some(core::Notification {
                message: core::Message::ResyncRequired,
                ..
            })
        );
        if registered {
            let monitor = db.monitor(Some(env), &pid);
            subs.subscribers.insert(
                id,
                Subscriber {
                    pid,
                    monitor,
                    window,
                    unacked: 0,
                    byte_window,
                    unacked_bytes: 0,
                    sizes: std::collections::VecDeque::new(),
                    cursor,
                },
            );
            deliver(env, &db, slot, subs, messages);
        } else {
            subs.outbox_bytes += delivery::TERMINAL;
            subs.outbox.push((
                Outgoing {
                    pid,
                    id,
                    message: DeliveryJob::Notification(core::Message::ResyncRequired),
                },
                delivery::TERMINAL,
            ));
        }
        let sub = ResourceArc::new(SubResource { db: db.clone(), id });
        Ok((atoms::ok(), (id, sub)).encode(env))
    })();
    reply(env, result)
}

#[rustler::nif(schedule = "DirtyIo")]
fn unsubscribe(env: Env, sub: ResourceArc<SubResource>) -> Atom {
    let mut state = Session::new(env, &sub.db);
    let (slot, subs) = state.parts();
    if let Some(s) = subs.subscribers.remove(&sub.id) {
        if let Some(m) = s.monitor {
            sub.db.demonitor(Some(env), &m);
        }
    }
    if let Some(db) = slot.as_mut() {
        db.unsubscribe(sub.id);
    }
    atoms::ok()
}

#[rustler::nif(schedule = "DirtyIo")]
fn close<'a>(env: Env<'a>, db: ResourceArc<DbResource>) -> Term<'a> {
    let _exclusive = db.backups.write().unwrap_or_else(|e| e.into_inner());
    let mut state = Session::new(env, &db);
    let (slot, subs) = state.parts();
    // Dopo un errore incerto già restituito si può solo rilasciare il file.
    // Se l'incertezza nasce invece dal flush di close, segnalarla al chiamante.
    if let Some(database) = slot.as_mut().filter(|db| db.check_storage().is_ok()) {
        if let Err(e) = database.flush() {
            return encode_error(env, &e);
        }
    }
    db.closed.store(true, Ordering::Release);
    db.delivery.stop();
    for (_, s) in subs.subscribers.drain() {
        if let Some(m) = s.monitor {
            db.demonitor(Some(env), &m);
        }
    }
    // Il drop chiude redb e rilascia il file. Riferimenti e binary già
    // consegnati restano leggibili perché non dipendono dall'istanza.
    *slot = None;
    atoms::ok().encode(env)
}

rustler::init!("Elixir.EntiaDB.Native");
