use super::*;
use catalog::Clock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(super) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub(super) struct Lease {
    pub token: String,
    pub epoch: u64,
    pub deadline: Instant,
    pub inflight: Option<(i64, u64)>,
}

#[derive(Default)]
pub(super) struct Actors {
    pub sequence: u64,
    /// Istante dell'ultimo campionamento dei campi temporali.
    pub last_sample: i64,
    pub leases: HashMap<Identity, Lease>,
    /// Epoca dell'ultimo lease concesso e limite già riservato su disco:
    /// le epoche crescono anche attraverso le riaperture.
    pub epoch: u64,
    pub epoch_reserved: u64,
    pub queues: HashMap<Identity, BTreeMap<(i64, u64), Definition>>,
    pub clocks: HashMap<Identity, BTreeMap<String, Clock>>,
    expires: HashMap<Identity, i64>,
    expiry: BTreeSet<(i64, Identity)>,
    ticks: BTreeSet<(i64, Identity, String)>,
    next: HashMap<(Identity, String), i64>,
}

impl Actors {
    pub fn authorize(&self, id: &Identity, token: &str) -> Result<()> {
        if self
            .leases
            .get(id)
            .is_some_and(|l| l.token == token && l.deadline > Instant::now())
        {
            Ok(())
        } else {
            Err(fail("lease_expired", "lease has expired or was replaced"))
        }
    }

    /// Il token porta l'epoca nei primi 16 caratteri esadecimali. Senza
    /// epoche riservate restituisce `None`: il chiamante ne riserva altre.
    pub fn claim(&mut self, id: Identity, ms: u64, renew: Option<&str>) -> Result<Option<String>> {
        if let Some(token) = renew {
            self.authorize(&id, token)?;
        } else {
            self.guard(&id, None)?;
            if self.epoch >= self.epoch_reserved {
                return Ok(None);
            }
        }
        let epoch = if renew.is_some() {
            self.leases[&id].epoch
        } else {
            self.epoch + 1
        };
        let token = renew
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{epoch:016x}{:032x}", crate::store::random_u128()));
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(ms))
            .ok_or_else(|| fail("overflow", "lease duration"))?;
        if renew.is_some() {
            self.leases.get_mut(&id).unwrap().deadline = deadline;
            return Ok(Some(token));
        }
        self.epoch = epoch;
        self.leases.insert(
            id,
            Lease {
                token: token.clone(),
                epoch,
                deadline,
                inflight: None,
            },
        );
        Ok(Some(token))
    }

    /// Con un token presentato lo verifica; senza, rifiuta un lease attivo.
    pub fn guard(&self, id: &Identity, token: Option<&str>) -> Result<()> {
        if let Some(token) = token {
            return self.authorize(id, token);
        }
        if self.active(id) {
            return Err(fail(
                "lease_busy",
                format!("{} has an active lease", super::ownership::describe(id)),
            ));
        }
        Ok(())
    }

    pub fn active(&self, id: &Identity) -> bool {
        self.leases.get(id).is_some_and(|l| l.deadline > Instant::now())
    }

    pub fn release(&mut self, id: &Identity) {
        self.leases.remove(id);
    }

    pub fn has_persistent_state(&self, id: &Identity) -> bool {
        self.queues.contains_key(id) || self.clocks.contains_key(id) || self.expires.contains_key(id)
    }

    pub fn cleanup(&self, id: &Identity, edits: &mut Edits) {
        if let Some(queue) = self.queues.get(id) {
            for (_, n) in queue.keys() {
                edits.insert(Slot::Message(id.clone(), *n), None);
            }
        }
        if let Some(clocks) = self.clocks.get(id) {
            for field in clocks.keys() {
                edits.insert(Slot::Temporal(id.clone(), field.clone()), None);
            }
        }
        if self.expires.contains_key(id) {
            edits.insert(Slot::Expires(id.clone()), None);
        }
    }

    // Una scrittura esplicita sul campo rimpiazza la funzione temporale.
    pub fn overrides(&self, ch: &Change, edits: &mut Edits) {
        let (Some(a), Some(b)) = (&ch.before, &ch.after) else {
            return;
        };
        if let Some(clocks) = self.clocks.get(&ch.identity) {
            for field in clocks.keys() {
                if a.fields.get(field) != b.fields.get(field) {
                    edits
                        .entry(Slot::Temporal(ch.identity.clone(), field.clone()))
                        .or_insert(None);
                }
            }
        }
    }

    pub fn install(&mut self, slot: Slot, def: Definition) {
        match (slot, def) {
            (Slot::Message(id, n), msg @ Definition::Message { due, .. }) => {
                self.sequence = self.sequence.max(n);
                self.queues.entry(id).or_default().insert((due, n), msg);
            }
            (Slot::Temporal(id, field), Definition::Temporal(clock)) => {
                self.schedule(&id, &field, clock.start);
                self.clocks.entry(id).or_default().insert(field, clock);
            }
            (Slot::Expires(id), Definition::Expires(t)) => {
                self.expires.insert(id.clone(), t);
                self.expiry.insert((t, id));
            }
            _ => unreachable!("validated timer or message"),
        }
    }

    fn schedule(&mut self, id: &Identity, field: &str, time: i64) {
        self.ticks.insert((time, id.clone(), field.to_string()));
        self.next.insert((id.clone(), field.to_string()), time);
    }

    pub fn remove(&mut self, slot: &Slot) {
        match slot {
            Slot::Message(id, n) => {
                if let Some(lease) = self.leases.get_mut(id) {
                    if lease.inflight.is_some_and(|(_, seq)| seq == *n) {
                        lease.inflight = None;
                    }
                }
                if let Some(q) = self.queues.get_mut(id) {
                    if let Some((&(_, first), _)) = q.first_key_value() {
                        if first == *n {
                            q.pop_first();
                        } else {
                            q.retain(|(_, num), _| num != n);
                        }
                    }
                    if q.is_empty() {
                        self.queues.remove(id);
                    }
                }
            }
            Slot::Temporal(id, field) => {
                if let Some(t) = self.next.remove(&(id.clone(), field.clone())) {
                    self.ticks.remove(&(t, id.clone(), field.clone()));
                }
                if let Some(clocks) = self.clocks.get_mut(id) {
                    clocks.remove(field);
                    if clocks.is_empty() {
                        self.clocks.remove(id);
                    }
                }
            }
            Slot::Expires(id) => {
                if let Some(t) = self.expires.remove(id) {
                    self.expiry.remove(&(t, id.clone()));
                }
            }
            _ => {}
        }
    }
}

impl Actors {
    /// C'è una scadenza o un campionamento dovuto all'istante `t`?
    pub fn due(&self, t: i64) -> bool {
        self.expiry.first().is_some_and(|(due, _)| *due <= t) || self.ticks.first().is_some_and(|(due, _, _)| *due <= t)
    }
}

impl Clock {
    pub(super) fn sample(&self, t: i64) -> (Value, Option<i64>) {
        let n = t.saturating_sub(self.start).max(0) / self.step;
        let rate = views::number(&self.rate).unwrap();
        let mut v = match (&self.initial, &self.rate) {
            (Value::Int(i), Value::Int(r)) => {
                Value::Int((*i as i128 + *r as i128 * n as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64)
            }
            _ => Value::Float((views::number(&self.initial).unwrap() + rate * n as f64).clamp(f64::MIN, f64::MAX)),
        };
        let mut next = self.start.checked_add(self.step.saturating_mul(n.saturating_add(1)));
        if rate == 0.0 {
            next = None;
        }
        if let Some(min) = &self.min {
            if views::matches(&v, "le", min) {
                v = min.clone();
                if rate < 0.0 {
                    next = None;
                }
            }
        }
        if let Some(max) = &self.max {
            if views::matches(&v, "ge", max) {
                v = max.clone();
                if rate > 0.0 {
                    next = None;
                }
            }
        }
        (v, next)
    }
}

impl Database {
    /// Token delle lease con un messaggio già dovuto e ritardo in ms del
    /// prossimo: il runtime consegna solo a questi proprietari. Sola lettura,
    /// non campiona i campi temporali.
    pub fn ready_mail(&self) -> (Vec<String>, Option<u64>) {
        let (t, instant) = (now(), Instant::now());
        let mut ready = Vec::new();
        let mut next: Option<u64> = None;
        for (id, lease) in &self.actors.leases {
            if lease.inflight.is_some() || lease.deadline <= instant {
                continue;
            }
            let Some(((due, _), _)) = self.actors.queues.get(id).and_then(|q| q.first_key_value()) else {
                continue;
            };
            if *due <= t {
                ready.push(lease.token.clone());
            } else {
                let delay = (*due - t) as u64;
                next = Some(next.map_or(delay, |n| n.min(delay)));
            }
        }
        (ready, next)
    }

    // Solo le scadenze e le viste osservate richiedono un risveglio.
    pub fn delay(&self) -> Option<u64> {
        let t = now();
        let expiry = self.actors.expiry.first().map(|(due, _)| *due);
        // Il timer non campiona più spesso di `temporal_interval`: un campo con
        // passo di 1 ms produrrebbe altrimenti un commit al millisecondo.
        let floor = self
            .actors
            .last_sample
            .saturating_add(i64::try_from(self.options.temporal_interval).unwrap_or(i64::MAX));
        let sample = if self.subs.is_empty() {
            None
        } else {
            self.actors.ticks.first().map(|(due, _, _)| (*due).max(floor))
        };
        expiry
            .into_iter()
            .chain(sample)
            .chain(self.next_job().map(|(due, _)| due))
            .chain(self.next_schedule())
            .min()
            .map(|at| at.saturating_sub(t).max(0) as u64)
            .into_iter()
            .chain(self.persistence.delay())
            .min()
    }

    pub fn advance(&mut self) -> Result<Vec<Notification>> {
        let t = now();
        if self.actors.expiry.first().is_none_or(|(due, _)| *due > t)
            && self.actors.ticks.first().is_none_or(|(due, _, _)| *due > t)
        {
            return Ok(Vec::new());
        }
        let mut edits = Edits::new();
        let mut deleted = BTreeSet::new();
        let mut writes = BTreeMap::new();
        for (_, id) in self.actors.expiry.iter().take_while(|(due, _)| *due <= t) {
            deleted.insert(id.clone());
            self.actors.cleanup(id, &mut edits);
            writes.insert(id.clone(), None);
        }
        // Elimina anche gli archi dei vicini, nella stessa revisione.
        for id in &deleted {
            for group in &self.objects[id].groups {
                if let Some((peer, g)) = crate::relation::reverse(group, id) {
                    if let Some(r) = writes
                        .entry(peer.clone())
                        .or_insert_with(|| self.objects.get(&peer).cloned())
                    {
                        r.groups.remove(&g);
                    }
                }
            }
        }
        let mut next = Vec::new();
        if self.actors.ticks.first().is_some_and(|(due, _, _)| *due <= t) {
            self.actors.last_sample = t;
        }
        for (due, id, field) in self.actors.ticks.iter().take_while(|(due, _, _)| *due <= t) {
            if deleted.contains(id) {
                continue;
            }
            let (v, at) = self.actors.clocks[id][field].sample(t);
            next.push((*due, id.clone(), field.clone(), at));
            if self.objects[id].fields.get(field) != Some(&v) {
                let row = writes
                    .entry(id.clone())
                    .or_insert_with(|| Some(self.objects[id].clone()));
                if let Some(r) = row {
                    Arc::make_mut(&mut r.fields).insert(field.clone(), v);
                }
            }
        }
        let changes: Vec<_> = writes
            .into_iter()
            .map(|(identity, after)| Change {
                before: self.objects.get(&identity).cloned(),
                identity,
                after,
            })
            .collect();
        let messages = if changes.is_empty() {
            Vec::new()
        } else {
            self.commit(
                changes,
                Vec::new(),
                edits,
                Output::None,
                if deleted.is_empty() {
                    CommitKind::Sample
                } else {
                    CommitKind::Strongest
                },
            )?
            .notifications
        };
        for id in deleted {
            self.actors.release(&id);
        }
        for (due, id, field, at) in next {
            self.actors.ticks.remove(&(due, id.clone(), field.clone()));
            self.actors.next.remove(&(id.clone(), field.clone()));
            if let Some(time) = at {
                self.actors.schedule(&id, &field, time);
            }
        }
        Ok(messages)
    }
}
