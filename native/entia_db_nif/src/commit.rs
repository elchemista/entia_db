//! Group commit: coda, leader, scrittura fuori dal lock e pubblicazione.
use super::*;

/// Esito di una richiesta di commit: risultato e risveglio del runtime.
pub(super) type CommitResult = core::Result<(core::Outcome, bool)>;
pub(super) type ResultSlot = Arc<Mutex<Option<CommitResult>>>;

/// Forma della risposta, come quella di `execute` per la stessa richiesta.
#[derive(Clone, Copy)]
pub(super) enum ReplyKind {
    Action,
    Write,
}

/// Chi attende l'esito di una richiesta in coda.
pub(super) enum Waiter {
    /// Il chiamante che guida il lotto: lo legge da qui.
    Leader(ResultSlot),
    /// Un processo tornato subito con `{:queued, n}`: riceve
    /// `{:entia_db_commit, n, risposta}` senza occupare uno scheduler.
    Process { pid: LocalPid, n: u64, kind: ReplyKind },
}

/// Numerazione delle richieste in coda, unica nella VM.
pub(super) static QUEUED: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
pub(super) struct Pipeline {
    pub(super) queue: std::collections::VecDeque<(core::Request, Waiter, u64)>,
    pub(super) bytes: u64,
    pub(super) rejected: u64,
    pub(super) high_water: u64,
    pub(super) max_batch_bytes: u64,
    pub(super) waits: u64,
    pub(super) wait_us: u64,
    pub(super) due_advances: u64,
    /// Qualcuno guida il group commit: il chiamante o il thread che continua.
    pub(super) leader: bool,
    /// Un lotto è preparato o in scrittura: le altre scritture attendono.
    pub(super) inflight: bool,
    /// Thread fermi sulla condvar: senza nessuno il risveglio, che costa una
    /// syscall, si salta.
    pub(super) sleepers: u64,
}

impl Pipeline {
    pub(super) fn wake(&self, cv: &std::sync::Condvar) {
        if self.sleepers > 0 {
            cv.notify_all();
        }
    }
}

impl DbResource {
    pub(super) fn pipeline(&self) -> MutexGuard<'_, Pipeline> {
        self.pipeline.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn wait_pipeline(&self) {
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
pub(super) fn group_commit<'a>(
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
pub(super) fn hand_over(env: Env, db: &ResourceArc<DbResource>) {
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

pub(super) fn crashed() -> core::Error {
    core::Error::new(
        "storage_uncertain",
        core::Phase::Storage,
        "internal error during the commit, close and reopen the database",
    )
}

/// Un lotto. `false` se la coda era vuota: la guida è rilasciata.
pub(super) fn lead_once(env: Env, db: &ResourceArc<DbResource>) -> bool {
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
                let stage = guarded(|| database.stage_request(request)).unwrap_or_else(|| {
                    database.poison();
                    core::Staging::Done(Err(crashed()))
                });
                waiters.push((out, stage));
            }
            // Senza scrittura detached si pubblica nella stessa sessione.
            match guarded(|| database.take_group()).unwrap_or_else(|| Err(crashed())) {
                Ok(Some(f)) => flush = Some(f),
                result => {
                    status = result.map(|_| ());
                    published = publish_guarded(env, db, slot, subs, &mut status);
                }
            }
        } else {
            for (_, out, _) in batch {
                waiters.push((out, core::Staging::Done(Err(closed()))));
            }
        }
    }
    if let Some(flush) = flush {
        status = guarded(|| flush.write()).unwrap_or_else(|| Err(crashed()));
        let mut state = Session::lead(env, db);
        let (slot, subs) = state.parts();
        published = publish_guarded(env, db, slot, subs, &mut status);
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

pub(super) fn encode_commit<'a>(env: Env<'a>, kind: ReplyKind, outcome: core::Outcome, wake: bool) -> Term<'a> {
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

pub(super) fn fill(env: Env, waiter: Waiter, result: CommitResult) {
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

pub(super) fn publish_guarded(
    env: Env,
    db: &ResourceArc<DbResource>,
    slot: &mut DbSlot,
    subs: &mut SubState,
    status: &mut Res<()>,
) -> (Vec<core::Outcome>, bool) {
    let written = status.is_ok();
    guarded(|| publish_group(env, db, slot, subs, written)).unwrap_or_else(|| {
        if let Some(database) = slot.as_ref() {
            database.poison();
        }
        *status = Err(crashed());
        (Vec::new(), false)
    })
}

/// Pubblica e accoda gli effetti sotto lo stesso lock. Il leader conserva
/// le risposte fino al rilascio del lock.
pub(super) fn publish_group(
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
