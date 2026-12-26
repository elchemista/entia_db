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
    /// Partizione del runtime che consegna i messaggi di questa lease.
    pub partition: u32,
}

/// Messaggio preso da `take_ready`, già marcato in volo.
pub struct Ready {
    pub token: String,
    pub identity: Identity,
    pub seq: u64,
    pub name: String,
    pub payload: crate::value::Fields,
}

/// Lavoro disponibile, per il coordinatore del runtime.
pub struct DueWork {
    /// Partizioni con almeno un messaggio già dovuto.
    pub partitions: Vec<u32>,
    /// Famiglie osservate con messaggi dovuti senza lease.
    pub activate: Vec<String>,
    /// Ritardo in ms del prossimo messaggio non ancora dovuto.
    pub mail: Option<u64>,
    /// Azioni pianificate, lavori AFTER COMMIT, TTL e campi temporali.
    pub actions: Option<u64>,
    /// Scritture buffered da portare su disco.
    pub flush: Option<u64>,
    /// Lease attive: finché ce n'è una, il runtime resta in vita.
    pub leases: usize,
}

/// Solo per le famiglie osservate. Una voce per destinatario, senza payload.
/// Il secondo istante è il prossimo avviso, anche in caso di callback fallita.
#[derive(Default)]
struct Unclaimed {
    waiting: BTreeSet<(i64, crate::Key)>,
    deadlines: HashMap<crate::Key, (i64, i64)>,
}

impl Unclaimed {
    fn update(&mut self, key: &crate::Key, due: Option<i64>) {
        if let Some(&(head, at)) = self.deadlines.get(key) {
            if due == Some(head) {
                return;
            }
            self.waiting.remove(&(at, key.clone()));
            self.deadlines.remove(key);
        }
        if let Some(due) = due {
            self.waiting.insert((due, key.clone()));
            self.deadlines.insert(key.clone(), (due, due));
        }
    }

    fn take(&mut self, family: &str, limit: usize, t: i64) -> Vec<Identity> {
        let mut ids = Vec::new();
        while ids.len() < limit && self.waiting.first().is_some_and(|(due, _)| *due <= t) {
            let (_, key) = self.waiting.pop_first().unwrap();
            let retry = t.saturating_add(1_000);
            self.deadlines.get_mut(&key).unwrap().1 = retry;
            self.waiting.insert((retry, key.clone()));
            ids.push(actor_identity(family, key));
        }
        ids
    }
}

pub(super) enum FieldTimer {
    Linear(Clock),
    Remove(Expiry),
}

pub(super) enum Expiry {
    At(i64),
    On(Arc<catalog::EventKey>),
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
    /// Indice delle mailbox consegnabili, per partizione: lease attiva, nessun
    /// messaggio in volo e coda non vuota, ordinate per scadenza della testa.
    /// Si aggiorna a ogni cambiamento: il runtime non scandisce mai le lease.
    mail_ready: HashMap<u32, BTreeSet<(i64, Identity)>>,
    mail_key: HashMap<Identity, (u32, i64)>,
    unclaimed: HashMap<String, Unclaimed>,
    pub clocks: HashMap<Identity, BTreeMap<String, FieldTimer>>,
    pub(super) expires: HashMap<Identity, Expiry>,
    // Una sola voce per tipo di attore. I campi e gli oggetti con durata
    // individuale hanno invece un indice per la chiave esatta dell'evento.
    pub(super) event_families: HashMap<String, Vec<(String, String)>>,
    pub(super) ephemeral_by_type: HashMap<String, String>,
    pub(super) event_targets: HashMap<Arc<catalog::EventKey>, BTreeSet<Slot>>,
    expiry: BTreeSet<(i64, Identity, Option<String>)>,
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
    /// Aggiorna la posizione di `id` nell'indice delle mailbox consegnabili.
    pub fn reindex(&mut self, id: &Identity) {
        if let Some((partition, due)) = self.mail_key.remove(id) {
            if let Some(set) = self.mail_ready.get_mut(&partition) {
                set.remove(&(due, id.clone()));
                if set.is_empty() {
                    self.mail_ready.remove(&partition);
                }
            }
        }
        let head = self.queues.get(id).and_then(|q| q.keys().next()).map(|&(due, _)| due);
        let lease = self.leases.get(id);
        if let Some(index) = ownership::actor_name(id).and_then(|name| self.unclaimed.get_mut(name)) {
            index.update(&id.id, head.filter(|_| lease.is_none()));
        }
        let (Some(lease), Some(due)) = (lease.filter(|l| l.inflight.is_none()), head) else {
            return;
        };
        self.mail_ready
            .entry(lease.partition)
            .or_default()
            .insert((due, id.clone()));
        self.mail_key.insert(id.clone(), (lease.partition, due));
    }

    /// Toglie le lease scadute.
    pub fn sweep(&mut self) {
        let now = Instant::now();
        let expired: Vec<Identity> = self
            .leases
            .iter()
            .filter(|(_, l)| l.deadline <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            self.release(&id);
        }
    }

    /// Fino a `limit` messaggi dovuti della partizione, marcati in volo, e il
    /// ritardo del prossimo. Costa in proporzione ai messaggi presi.
    pub fn take_ready(&mut self, partition: u32, limit: usize, t: i64) -> (Vec<Ready>, Option<u64>) {
        let instant = Instant::now();
        let mut out = Vec::new();
        while out.len() < limit {
            let Some((due, id)) = self.mail_ready.get(&partition).and_then(|set| set.first()).cloned() else {
                break;
            };
            if due > t {
                break;
            }
            if self.leases.get(&id).is_none_or(|l| l.deadline <= instant) {
                self.release(&id);
                continue;
            }
            let (&(due, seq), def) = self.queues[&id].first_key_value().expect("indexed queue");
            let Definition::Message { name, payload, .. } = def else {
                unreachable!("message queue")
            };
            let (name, payload) = (name.clone(), payload.clone());
            let lease = self.leases.get_mut(&id).unwrap();
            lease.inflight = Some((due, seq));
            let token = lease.token.clone();
            self.reindex(&id);
            out.push(Ready {
                token,
                identity: id,
                seq,
                name,
                payload,
            });
        }
        let next = self
            .mail_ready
            .get(&partition)
            .and_then(|set| set.first())
            .map(|(due, _)| due.saturating_sub(t).max(0) as u64);
        (out, next)
    }

    /// Rilascia le lease di una partizione il cui worker è ripartito: i suoi
    /// proprietari non sono più monitorati. I messaggi, anche quelli in volo,
    /// restano in coda per il prossimo proprietario.
    pub fn reset_partition(&mut self, partition: u32) {
        let ids: Vec<Identity> = self
            .leases
            .iter()
            .filter(|(_, l)| l.partition == partition)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.release(&id);
        }
    }

    /// Partizioni con messaggi dovuti e ritardo del prossimo messaggio.
    pub fn mail_due(&self, t: i64) -> (Vec<u32>, Option<u64>) {
        let mut ready = Vec::new();
        let mut next: Option<u64> = None;
        for (partition, set) in &self.mail_ready {
            if let Some((due, _)) = set.first() {
                if *due <= t {
                    ready.push(*partition);
                } else {
                    let delay = (*due - t) as u64;
                    next = Some(next.map_or(delay, |n| n.min(delay)));
                }
            }
        }
        ready.sort_unstable();
        (ready, next)
    }

    pub fn claim(&mut self, id: Identity, ms: u64, renew: Option<&str>, partition: u32) -> Result<Option<String>> {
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
            id.clone(),
            Lease {
                token: token.clone(),
                epoch,
                deadline,
                inflight: None,
                partition,
            },
        );
        self.reindex(&id);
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
        self.reindex(id);
    }

    pub(super) fn event_expiry(&self, slot: &Slot) -> bool {
        match slot {
            Slot::Temporal(id, field) => matches!(
                self.clocks.get(id).and_then(|t| t.get(field)),
                Some(FieldTimer::Remove(Expiry::On(_)))
            ),
            Slot::Expires(id) => matches!(self.expires.get(id), Some(Expiry::On(_))),
            _ => false,
        }
    }

    pub(super) fn unexpired(&self, id: &Identity) -> bool {
        !matches!(self.expires.get(id), Some(Expiry::At(t)) if *t <= now())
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
            // DELETE e nuova creazione nella stessa transazione hanno già
            // fissato la scadenza della nuova istanza.
            edits.entry(Slot::Expires(id.clone())).or_insert(None);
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
                self.queues.entry(id.clone()).or_default().insert((due, n), msg);
                self.reindex(&id);
            }
            (Slot::Temporal(id, field), Definition::Temporal(clock)) => {
                self.schedule(&id, &field, clock.start);
                self.clocks
                    .entry(id)
                    .or_default()
                    .insert(field, FieldTimer::Linear(clock));
            }
            (Slot::Temporal(id, field), Definition::FieldExpiry(at)) => {
                self.expiry.insert((at, id.clone(), Some(field.clone())));
                self.clocks
                    .entry(id)
                    .or_default()
                    .insert(field, FieldTimer::Remove(Expiry::At(at)));
            }
            (Slot::Expires(id), Definition::Expires(t)) => {
                self.expires.insert(id.clone(), Expiry::At(t));
                self.expiry.insert((t, id, None));
            }
            (slot, Definition::UntilEvent(key)) => {
                let key = Arc::new(key);
                self.event_targets.entry(key.clone()).or_default().insert(slot.clone());
                let expiry = Expiry::On(key);
                match slot {
                    Slot::Temporal(id, field) => {
                        self.clocks
                            .entry(id)
                            .or_default()
                            .insert(field, FieldTimer::Remove(expiry));
                    }
                    Slot::Expires(id) => {
                        self.expires.insert(id, expiry);
                    }
                    _ => unreachable!("validated event expiry"),
                }
            }
            _ => unreachable!("validated timer or message"),
        }
    }

    fn schedule(&mut self, id: &Identity, field: &str, time: i64) {
        self.ticks.insert((time, id.clone(), field.to_string()));
        self.next.insert((id.clone(), field.to_string()), time);
    }

    fn remove_expiry(&mut self, expiry: Expiry, slot: &Slot, id: &Identity, field: Option<String>) {
        match expiry {
            Expiry::At(t) => {
                self.expiry.remove(&(t, id.clone(), field));
            }
            Expiry::On(key) => {
                if let Some(targets) = self.event_targets.get_mut(&key) {
                    targets.remove(slot);
                    if targets.is_empty() {
                        self.event_targets.remove(&key);
                    }
                }
            }
        }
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
                self.reindex(id);
            }
            Slot::Temporal(id, field) => {
                if let Some(t) = self.next.remove(&(id.clone(), field.clone())) {
                    self.ticks.remove(&(t, id.clone(), field.clone()));
                }
                if let Some(clocks) = self.clocks.get_mut(id) {
                    let old = clocks.remove(field);
                    if clocks.is_empty() {
                        self.clocks.remove(id);
                    }
                    if let Some(FieldTimer::Remove(expiry)) = old {
                        self.remove_expiry(expiry, slot, id, Some(field.clone()));
                    }
                }
            }
            Slot::Expires(id) => {
                if let Some(expiry) = self.expires.remove(id) {
                    self.remove_expiry(expiry, slot, id, None);
                }
            }
            _ => {}
        }
    }
}

impl Actors {
    /// C'è una scadenza o un campionamento dovuto all'istante `t`?
    pub fn due(&self, t: i64) -> bool {
        self.expiry.first().is_some_and(|(due, ..)| *due <= t)
            || self.ticks.first().is_some_and(|(due, _, _)| *due <= t)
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
    /// Cosa è dovuto ora e fra quanto il resto: per il coordinatore del
    /// runtime. Sola lettura, non campiona i campi temporali.
    pub fn due_work(&self) -> DueWork {
        let t = now();
        let (partitions, mut mail) = self.actors.mail_due(t);
        let mut activate = Vec::new();
        for (family, index) in &self.actors.unclaimed {
            if let Some((at, _)) = index.waiting.first() {
                if *at <= t {
                    activate.push(family.clone());
                } else {
                    let delay = (*at - t) as u64;
                    mail = Some(mail.map_or(delay, |ms| ms.min(delay)));
                }
            }
        }
        DueWork {
            partitions,
            activate,
            mail,
            actions: self.action_delay(),
            flush: self.flush_delay(),
            leases: self.actors.leases.len(),
        }
    }

    /// Ricostruzione all'apertura dell'osservatore, anche dopo un riavvio.
    /// Da qui in poi `reindex` aggiorna solo la mailbox modificata.
    pub fn watch_ready(&mut self, family: &str, enabled: bool) -> Result<()> {
        if !self.views.actors.contains_key(family) {
            return Err(fail("not_found", format!("unknown actor family `{family}`")));
        }
        if !enabled {
            self.actors.unclaimed.remove(family);
            return Ok(());
        }
        let mut index = Unclaimed::default();
        for (id, queue) in &self.actors.queues {
            if ownership::actor_name(id) == Some(family) && !self.actors.leases.contains_key(id) {
                index.update(&id.id, queue.keys().next().map(|&(due, _)| due));
            }
        }
        self.actors.unclaimed.insert(family.to_owned(), index);
        Ok(())
    }

    /// Avvisi temporanei. Non acquisisce lease e non conferma messaggi.
    pub fn ready_actors(&mut self, family: &str, limit: usize) -> Result<Vec<Identity>> {
        let index = self
            .actors
            .unclaimed
            .get_mut(family)
            .ok_or_else(|| fail("not_found", "family is not watched"))?;
        Ok(index.take(family, limit, now()))
    }

    /// Fino a `limit` messaggi dovuti della partizione, marcati in volo.
    pub fn take_ready(&mut self, partition: u32, limit: usize) -> (Vec<Ready>, Option<u64>) {
        self.actors.take_ready(partition, limit, now())
    }

    pub(super) fn partition_waits(&mut self, partition: u32) -> bool {
        if self.staged.is_empty() {
            return false;
        }
        self.prepare_owners();
        self.inflight_owners.as_ref().is_some_and(|ids| {
            ids.iter().any(|id| {
                self.actors
                    .leases
                    .get(id)
                    .is_some_and(|lease| lease.partition == partition)
            })
        })
    }

    pub fn reset_partition(&mut self, partition: u32) -> Result<()> {
        self.check_storage()?;
        if self.partition_waits(partition) {
            return Err(fail("lease_busy", "pending batch owns this partition"));
        }
        self.actors.reset_partition(partition);
        Ok(())
    }

    // Solo le scadenze e le viste osservate richiedono un risveglio.
    /// Prossima azione pianificata, lavoro, TTL o campionamento.
    pub fn action_delay(&self) -> Option<u64> {
        let t = now();
        let expiry = self.actors.expiry.first().map(|(due, ..)| *due);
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
    }

    pub fn delay(&self) -> Option<u64> {
        self.action_delay().into_iter().chain(self.flush_delay()).min()
    }

    pub fn advance(&mut self) -> Result<Vec<Notification>> {
        self.check_storage()?;
        let t = now();
        if self.actors.expiry.first().is_none_or(|(due, ..)| *due > t)
            && self.actors.ticks.first().is_none_or(|(due, _, _)| *due > t)
        {
            return Ok(Vec::new());
        }
        let mut edits = Edits::new();
        let mut deleted = BTreeSet::new();
        let mut writes = BTreeMap::new();
        for (_, id, field) in self.actors.expiry.iter().take_while(|(due, ..)| *due <= t) {
            if let Some(field) = field {
                let row = writes
                    .entry(id.clone())
                    .or_insert_with(|| self.row(id).map(|r| r.into_owned()));
                if let Some(r) = row {
                    Arc::make_mut(&mut r.fields).remove(field);
                }
                edits.insert(Slot::Temporal(id.clone(), field.clone()), None);
                continue;
            }
            deleted.insert(id.clone());
            if let Some((actor, _)) = self.ephemeral(id) {
                deleted.insert(actor);
            }
            writes.insert(id.clone(), None);
        }
        self.view().cleanup_deleted(&deleted, &mut edits);
        // Elimina anche gli archi dei vicini, nella stessa revisione.
        for id in deleted.iter().filter(|id| ownership::actor_name(id).is_none()) {
            for group in &self.objects[id].groups {
                if let Some((peer, g)) = crate::relation::reverse(group, id) {
                    if let Some(r) = writes
                        .entry(peer.clone())
                        .or_insert_with(|| self.row(&peer).map(|r| r.into_owned()))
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
            let FieldTimer::Linear(clock) = &self.actors.clocks[id][field] else {
                unreachable!("only linear clocks have ticks")
            };
            let (v, at) = clock.sample(t);
            next.push((*due, id.clone(), field.clone(), at));
            if self.objects[id].fields.get(field) != Some(&v) {
                let row = writes
                    .entry(id.clone())
                    .or_insert_with(|| self.row(id).map(|r| r.into_owned()));
                if let Some(r) = row {
                    Arc::make_mut(&mut r.fields).insert(field.clone(), v);
                }
            }
        }
        let changes: Vec<_> = writes
            .into_iter()
            .map(|(identity, after)| Change {
                before: self.row(&identity).map(|r| r.into_owned()),
                identity,
                after,
            })
            .collect();
        let messages = if changes.is_empty() && edits.is_empty() {
            Vec::new()
        } else {
            let kind = if edits.is_empty() {
                CommitKind::Sample
            } else {
                CommitKind::Strongest
            };
            self.commit(changes, Vec::new(), edits, Output::None, kind)?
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
