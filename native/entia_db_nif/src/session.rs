//! Risorse condivise con la BEAM, sessioni esclusive e consegna differita.
use super::*;

pub(super) struct Subscriber {
    pub(super) pid: LocalPid,
    pub(super) monitor: Option<Monitor>,
    pub(super) window: Option<u64>,
    pub(super) unacked: u64,
    /// Finestra in byte dei messaggi non confermati (stima codificata).
    pub(super) byte_window: Option<u64>,
    pub(super) unacked_bytes: u64,
    /// Dimensioni dei messaggi non confermati, solo con finestra in byte.
    pub(super) sizes: std::collections::VecDeque<u64>,
    pub(super) cursor: Option<Box<core::db::CacheCursor>>,
}

/// Contabilità dei sottoscrittori, separata dal database: `demand` e `info`
/// sulle sottoscrizioni non attendono i commit.
pub(super) struct SubState {
    pub(super) subscribers: HashMap<u64, Subscriber>,
    /// Messaggi pronti, in ordine di revisione, da inviare dopo il rilascio
    /// del lock del database.
    pub(super) outbox: Vec<(Outgoing, u64)>,
    pub(super) outbox_bytes: u64,
}

pub(super) enum DeliveryJob {
    Notification(core::Message),
    Marker(rustler::OwnedEnv, rustler::env::SavedTerm),
}

pub(super) struct Outgoing {
    pub(super) pid: LocalPid,
    pub(super) id: u64,
    pub(super) message: DeliveryJob,
}

pub(super) type DbSlot = Option<core::Database>;

/// Accesso esclusivo al database con consegna differita delle notifiche.
///
/// Ordine dei lock, sempre lo stesso: database, sottoscrittori, coda di
/// consegna. Alla fine della sessione i messaggi entrano nella coda mentre il
/// lock del database è ancora acquisito, quindi nell'ordine delle revisioni.
/// L'invio avviene dopo, senza alcun lock del database: un commit non attende
/// mai la codifica o l'invio di quelli precedenti.
pub(super) struct Session<'r> {
    pub(super) resource: &'r DbResource,
    pub(super) db: Option<RwLockWriteGuard<'r, DbSlot>>,
    pub(super) subs: Option<MutexGuard<'r, SubState>>,
}

impl<'r> Session<'r> {
    /// Scrittura ordinaria: attende che il lotto di group commit in volo sia
    /// pubblicato, così nessun commit si inserisce fra le sue revisioni.
    pub(super) fn new(env: Env, resource: &'r DbResource) -> Self {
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
    pub(super) fn lead(_env: Env, resource: &'r DbResource) -> Self {
        resource.writers.fetch_add(1, Ordering::AcqRel);
        let mut db = resource.db.write().unwrap_or_else(|e| e.into_inner());
        resource.writers.fetch_sub(1, Ordering::AcqRel);
        let mut subs = resource.subs();
        resource.apply_pending_down(&mut db, &mut subs);
        Session {
            resource,
            db: Some(db),
            subs: Some(subs),
        }
    }

    pub(super) fn parts(&mut self) -> (&mut DbSlot, &mut SubState) {
        (
            &mut **self.db.as_mut().expect("session is open"),
            &mut **self.subs.as_mut().expect("session is open"),
        )
    }
}

impl Drop for Session<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Some(database) = self.db.as_ref().and_then(|slot| slot.as_ref()) {
                database.poison();
            }
        }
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
    pub(super) backups: RwLock<()>,
    pub(super) executions: AtomicU64,
    pub(super) errors: AtomicU64,
    pub(super) execute_us: AtomicU64,
    /// Sottoscrizioni chiuse con `resync_required` per finestra superata.
    pub(super) resyncs: AtomicU64,
    /// Le azioni si propongono in parallelo sotto il lock di lettura; commit,
    /// sottoscrizioni e comandi prendono quello di scrittura.
    pub(super) db: RwLock<DbSlot>,
    /// Chi attende il lock di scrittura.
    pub(super) writers: std::sync::atomic::AtomicUsize,
    pub(super) subs: Mutex<SubState>,
    /// Corsie di consegna, una per sottoscrizione: l'ordine delle revisioni
    /// vale dentro la corsia, corsie diverse si inviano in parallelo.
    pub(super) delivery: Arc<delivery::Pool>,
    /// Group commit: richieste in coda, leader e lotto in volo.
    pub(super) limits: limits::Commit,
    pub(super) pipeline: Mutex<Pipeline>,
    pub(super) pipeline_cv: std::sync::Condvar,
    /// `open(…, max_pending: n)`: finestra predefinita delle sottoscrizioni
    /// dirette senza `max_pending` proprio. Oltre, `resync_required`.
    pub(super) default_window: Option<u64>,
    /// `open(…, max_pending_bytes: n)`: finestra in byte predefinita.
    pub(super) default_bytes: Option<u64>,
    /// Istanza del core, letta senza lock da `prepare`.
    pub(super) instance: u64,
    pub(super) closed: AtomicBool,
    /// Sottoscrittori morti in attesa di rimozione. Il callback `down` gira
    /// su uno scheduler normale e non deve attendere il lock del database,
    /// che può restare acquisito per tutta la durata di un commit durevole.
    pub(super) pending_down: Mutex<Vec<Monitor>>,
}

/// Un panic non deve lasciare il lotto in volo: gli altri scrittori, e chi
/// attende l'esito con `receive`, resterebbero fermi per sempre.
pub(super) fn guarded<T>(work: impl FnOnce() -> T) -> Option<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).ok()
}

impl DbResource {
    pub(super) fn read_db(&self) -> RwLockReadGuard<'_, DbSlot> {
        self.db.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Una lettura a fette riprenderebbe il lock prima che uno scrittore in
    /// attesa si svegli. Il limite evita che scritture continue la fermino.
    pub(super) fn yield_to_writers(&self) {
        let started = std::time::Instant::now();
        while self.writers.load(Ordering::Acquire) > 0 && started.elapsed().as_millis() < 5 {
            std::thread::yield_now();
        }
    }

    pub(super) fn subs(&self) -> MutexGuard<'_, SubState> {
        self.subs.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn apply_pending_down(&self, db: &mut DbSlot, subs: &mut SubState) {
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

pub(super) struct BinaryResource(pub(super) Arc<Vec<u8>>);
#[rustler::resource_impl]
impl Resource for BinaryResource {}

pub struct PlanResource {
    pub(super) plan: core::Plan,
}

#[rustler::resource_impl]
impl Resource for PlanResource {}

pub struct RefResource {
    pub(super) snapshot: Arc<core::ObjectSnapshot>,
    pub(super) binary: std::sync::OnceLock<Arc<Vec<u8>>>,
}

#[rustler::resource_impl]
impl Resource for RefResource {}

pub struct SubResource {
    pub(super) db: ResourceArc<DbResource>,
    pub(super) id: u64,
}

#[rustler::resource_impl]
impl Resource for SubResource {}

/// Contabilità delle consegne, con il lock del database ancora acquisito:
/// aggiorna le finestre, chiude le sottoscrizioni in overflow e accoda i
/// messaggi. L'invio avviene alla fine della sessione, fuori dai lock.
pub(super) fn deliver(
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
        if over_count || over_bytes || bytes > available || matches!(n.message, core::Message::ResyncRequired) {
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

pub(super) fn advance(env: Env, resource: &ResourceArc<DbResource>, session: &mut Session) -> Res<()> {
    let (db, subs) = session.parts();
    let events = db.as_mut().ok_or_else(closed)?.advance()?;
    deliver(env, resource, db, subs, events);
    Ok(())
}

/// Esegue i timer dovuti, prendendo il lock di scrittura solo se serve.
pub(super) fn advance_if_due(env: Env, resource: &ResourceArc<DbResource>) -> Res<()> {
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

pub(super) fn new_resource(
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
        writers: Default::default(),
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
