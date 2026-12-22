//! Pool privato dell'istanza. I worker non trattengono il database e
//! codificano solo messaggi immutabili, senza lock del core o dei subscriber.
use super::*;
use std::collections::VecDeque;

/// Messaggi di una sottoscrizione in attesa di invio.
#[derive(Default)]
pub(super) struct Lane {
    pub(super) queue: std::collections::VecDeque<(Outgoing, u64)>,
    /// Un thread la sta inviando: gli altri non la toccano.
    pub(super) active: bool,
}

#[derive(Default)]
pub(super) struct Lanes {
    pub(super) lanes: HashMap<u64, Lane>,
    /// Corsie con messaggi e nessun mittente, ciascuna una volta sola.
    pub(super) ready: std::collections::VecDeque<u64>,
    /// Messaggi e byte stimati in coda, per le metriche.
    pub(super) workers: usize,
    pub(super) stopping: bool,
    pub(super) peak: u64,
    pub(super) backlog: u64,
    pub(super) bytes: u64,
    /// Thread in attesa che una corsia attiva si liberi.
    pub(super) sleepers: u64,
}

type Batch = VecDeque<(Outgoing, u64)>;
pub(super) const TERMINAL: u64 = 16;

pub(super) struct Pool {
    pub config: limits::Delivery,
    state: Mutex<Lanes>,
    cv: std::sync::Condvar,
}

impl Pool {
    pub fn new(config: limits::Delivery) -> Arc<Self> {
        Arc::new(Self {
            config,
            state: Mutex::new(Lanes::default()),
            cv: std::sync::Condvar::new(),
        })
    }

    pub fn lanes(&self) -> MutexGuard<'_, Lanes> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    // Avvio pigro: nessun thread per istanze senza sottoscrizioni.
    pub fn start(self: &Arc<Self>) -> Res<()> {
        let mut state = self.lanes();
        if state.workers > 0 {
            return Ok(());
        }
        for _ in 0..self.config.workers {
            let pool = self.clone();
            let spawn = std::thread::Builder::new()
                .name("entia_db_delivery".into())
                .spawn(move || {
                    let mut env = rustler::OwnedEnv::new();
                    while let Some((id, batch)) = pool.next() {
                        let mut bytes = 0;
                        let count = batch.len() as u64;
                        for (out, size) in batch {
                            bytes += size;
                            // Un messaggio che non si codifica non deve
                            // fermare il worker né lasciare attiva la corsia.
                            let sent = guarded(|| match out.message {
                                DeliveryJob::Notification(message) => {
                                    env.run(|e| {
                                        let _ = e.send(&out.pid, encode_message(e, out.id, &message));
                                    });
                                    env.clear();
                                }
                                DeliveryJob::Marker(mut saved, term) => {
                                    let _ = saved.send_and_clear(&out.pid, |e| term.load(e));
                                }
                            });
                            if sent.is_none() {
                                env = rustler::OwnedEnv::new();
                            }
                        }
                        pool.finish(id, count, bytes);
                    }
                });
            if spawn.is_err() {
                if state.workers == 0 {
                    return Err(overloaded("cannot start delivery workers"));
                }
                break;
            }
            state.workers += 1;
        }
        Ok(())
    }

    pub fn stop(&self) {
        self.lanes().stopping = true;
        self.cv.notify_all();
    }

    /// Un solo produttore per istanza alla volta (lock del database). Il
    /// budget include gli invii in corso e un segnale di resync per iscritto.
    pub fn available(&self, subs: &SubState) -> u64 {
        self.config
            .max_queue_bytes
            .saturating_sub(self.lanes().bytes)
            .saturating_sub(subs.outbox_bytes)
            .saturating_sub(subs.subscribers.len() as u64 * TERMINAL)
    }

    pub fn enqueue(&self, outbox: Vec<(Outgoing, u64)>) {
        let mut state = self.lanes();
        for (out, size) in outbox {
            state.backlog += 1;
            state.bytes += size;
            state.peak = state.peak.max(state.bytes);
            let id = out.id;
            let lane = state.lanes.entry(id).or_default();
            let idle = lane.queue.is_empty() && !lane.active;
            lane.queue.push_back((out, size));
            if idle {
                state.ready.push_back(id);
            }
        }
        // Con qualcuno in `drain_lane` un solo segnale potrebbe andare a lui.
        if state.ready.len() == 1 && state.sleepers == 0 {
            self.cv.notify_one();
        } else {
            self.cv.notify_all();
        }
    }

    fn next(&self) -> Option<(u64, Batch)> {
        let mut state = self.lanes();
        loop {
            if let Some(id) = state.ready.pop_front() {
                let lane = state.lanes.get_mut(&id).expect("ready lane");
                lane.active = true;
                let mut batch = VecDeque::new();
                let mut bytes = 0;
                while let Some((_, size)) = lane.queue.front() {
                    if batch.len() >= self.config.max_lane_batch
                        || (!batch.is_empty() && *size > self.config.max_lane_bytes.saturating_sub(bytes))
                    {
                        break;
                    }
                    bytes += *size;
                    batch.push_back(lane.queue.pop_front().unwrap());
                }
                return Some((id, batch));
            }
            if state.stopping {
                return None;
            }
            state = self.cv.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn finish(&self, id: u64, count: u64, bytes: u64) {
        let mut state = self.lanes();
        state.bytes -= bytes;
        state.backlog -= count;
        let lane = state.lanes.get_mut(&id).expect("active lane");
        lane.active = false;
        if lane.queue.is_empty() {
            state.lanes.remove(&id);
        } else {
            state.ready.push_back(id);
            self.cv.notify_one();
        }
        if state.sleepers > 0 {
            self.cv.notify_all();
        }
    }

    /// Quando i delta sono ancora in volo, inserisce il marcatore sulla
    /// corsia stessa. Il chiamante può rilasciare subito il lock di lettura.
    pub fn queue_marker(&self, subs: &SubState, id: u64, pid: LocalPid, marker: Term) -> bool {
        const MARKER_BYTES: u64 = 128;
        if !self.lanes().lanes.contains_key(&id) || self.available(subs) < MARKER_BYTES {
            return false;
        }
        let saved = rustler::OwnedEnv::new();
        let term = saved.save(marker);
        self.enqueue(vec![(
            Outgoing {
                pid,
                id,
                message: DeliveryJob::Marker(saved, term),
            },
            MARKER_BYTES,
        )]);
        true
    }

    // Il marcatore snapshot-to-live deve seguire tutti i delta già accodati.
    pub fn drain_lane(&self, id: u64) {
        let mut state = self.lanes();
        while state.lanes.contains_key(&id) {
            state.sleepers += 1;
            state = self.cv.wait(state).unwrap_or_else(|e| e.into_inner());
            state.sleepers -= 1;
        }
    }
}
