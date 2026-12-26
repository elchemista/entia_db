//! Fork virtuali, per `SIMULATE DO … END` e per copiare lo stato in un
//! database separato.
//!
//! Un fork virtuale tiene in memoria solo gli oggetti che modifica e legge gli altri
//! dal database con accesso condiviso, a piccole fette: chi scrive passa fra
//! una e l'altra. Vede sempre lo stato di quando è nato: ogni commit consegna ai
//! fork aperti il valore precedente degli oggetti che cambia ([`Past`]).
use super::*;
use crate::exec::{Fired, Planned, Scans};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// Effetti di un passo, comprese le regole `AFTER COMMIT` che ha attivato.
#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub result: Output,
    pub changes: Vec<Change>,
    pub events: Vec<Event>,
    pub fired: Vec<Fired>,
    pub mail: Vec<(Identity, String, i64)>,
    pub schedules: Vec<PlannedSchedule>,
    /// Regole `AFTER COMMIT` fallite, con l'errore.
    pub failed: Vec<(String, String)>,
}

/// `SCHEDULE` o `CANCEL SCHEDULE` di un'azione simulata.
#[derive(Debug, Clone, PartialEq)]
pub enum PlannedSchedule {
    Set {
        action: String,
        target: Identity,
        after_ms: i64,
    },
    Cancel(String),
}

impl PlannedSchedule {
    pub(super) fn list(planned: &[Planned]) -> Vec<PlannedSchedule> {
        planned
            .iter()
            .map(|p| match p {
                Planned::Set(decl, _) => PlannedSchedule::Set {
                    action: decl.action.clone(),
                    target: decl.target.clone(),
                    after_ms: decl.after_ms,
                },
                Planned::Cancel(key) => PlannedSchedule::Cancel(key.clone()),
            })
            .collect()
    }
}

/// Primo e ultimo stato di ogni oggetto modificato.
#[derive(Default)]
struct Net(BTreeMap<Identity, (Option<Record>, Option<Record>)>);

impl Net {
    fn add(&mut self, changes: &[Change]) {
        for ch in changes {
            self.0
                .entry(ch.identity.clone())
                .and_modify(|(_, after)| *after = ch.after.clone())
                .or_insert_with(|| (ch.before.clone(), ch.after.clone()));
        }
    }

    fn changes(&self) -> Vec<Change> {
        self.0
            .iter()
            .filter(|(_, pair)| match pair {
                (Some(before), Some(after)) => !before.same_content(after),
                (None, None) => false,
                _ => true,
            })
            .map(|(id, (before, after))| Change {
                identity: id.clone(),
                before: before.clone(),
                after: after.clone(),
            })
            .collect()
    }
}

type Replaced = (Option<Record>, BTreeSet<Group>);

/// Ciò che i commit veri hanno sostituito dall'ultimo passo del fork: il
/// valore precedente di ogni oggetto e i gruppi in cui è entrato o uscito.
#[derive(Default)]
struct Past {
    changed: Mutex<HashMap<Identity, Replaced>>,
}

impl Past {
    fn record(&self, changes: &[Change]) {
        let mut changed = lock(&self.changed);
        for ch in changes {
            let (_, groups) = changed
                .entry(ch.identity.clone())
                .or_insert_with(|| (ch.before.clone(), BTreeSet::new()));
            for row in ch.before.iter().chain(&ch.after) {
                groups.extend(row.groups.iter().cloned());
            }
        }
    }
}

pub struct Fork {
    instance: u64,
    overlay: BatchOverlay,
    revision: u64,
    net: Net,
    past: Arc<Past>,
    scans: RefCell<Scans>,
}

impl Fork {
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Riporta nel livello privato il passato consegnato dai commit veri.
    fn catch_up(&mut self, db: &Database) {
        let changed = std::mem::take(&mut *lock(&self.past.changed));
        for (id, (before, mut groups)) in changed {
            if !self.overlay.objects.contains_key(&id) {
                if let Some(row) = &before {
                    db.views.keep_keys(&id, row, &mut self.overlay.unique);
                }
                self.overlay.objects.insert(id.clone(), before);
            }
            let row = self.overlay.objects[&id].as_ref();
            groups.extend(row.into_iter().flat_map(|r| r.groups.iter().cloned()));
            for group in groups {
                let member = row.is_some_and(|r| r.groups.contains(&group));
                self.overlay.groups.entry(group).or_default().insert(id.clone(), member);
            }
        }
    }

    fn accept(&mut self, db: &Database, preview: &Preview) {
        if preview.changes.is_empty() && preview.events.is_empty() && preview.edits.is_empty() {
            return;
        }
        self.revision += 1;
        self.overlay
            .extend(&preview.changes, &preview.edits, preview.deleted.iter(), &db.views);
        self.net.add(&preview.changes);
    }
}

/// Fork virtuali aperti, a cui consegnare i valori sostituiti.
#[derive(Default)]
pub(super) struct Forks(Vec<Weak<Past>>);

impl Forks {
    fn register(&mut self, past: &Arc<Past>) {
        // Anche senza commit le letture concluse non devono accumularsi.
        if self.0.len() == self.0.capacity() {
            self.0.retain(|past| past.strong_count() > 0);
        }
        self.0.push(Arc::downgrade(past));
    }

    /// Prima della pubblicazione: senza fork aperti non costa nulla.
    pub(super) fn record(&mut self, changes: &[Change]) {
        self.0.retain(|past| past.strong_count() > 0);
        for past in self.0.iter().filter_map(Weak::upgrade) {
            past.record(changes);
        }
    }
}

/// Presta il database per il tempo di una chiamata, con accesso condiviso.
pub type Lend<'a> = &'a mut dyn FnMut(&mut dyn FnMut(&Database)) -> Result<()>;

/// Lavoro da eseguire in una transazione del fork.
enum Unit<'a> {
    Action(&'a Plan, &'a Params, &'a Grants),
    Job(Slot, Box<catalog::Job>),
}

/// Esegue un'unità. Una lettura lunga si interrompe spesso: fra una ripresa e
/// l'altra il database è libero per chi scrive.
fn run_unit(fork: &mut Fork, unit: &Unit<'_>, lend: Lend<'_>) -> Result<Preview> {
    loop {
        let mut out = None;
        lend(&mut |db| out = Some(db.fork_unit(fork, unit)))?;
        match out {
            Some(Err(e)) if e.code == "interrupted" => fork.scans.get_mut().arrange(),
            Some(done) => {
                fork.scans.get_mut().clear();
                return done;
            }
            None => return Err(fail("closed", "the database is closed")),
        }
    }
}

fn run_step(fork: &mut Fork, unit: Unit<'_>, lend: Lend<'_>) -> Result<Step> {
    let mut preview = run_unit(fork, &unit, lend)?;
    let mut changes = Net::default();
    changes.add(&preview.changes);
    let mut jobs = queued(&preview.edits);
    let mut failed = Vec::new();
    // Le regole `AFTER COMMIT` partono subito, senza ritentare.
    while let Some(job) = jobs.pop_front() {
        let Unit::Job(_, saved) = &job else { continue };
        match run_unit(fork, &job, lend) {
            Ok(job) => {
                changes.add(&job.changes);
                jobs.extend(queued(&job.edits));
                preview.events.extend(job.events);
                preview.fired.extend(job.fired);
                preview.mail.extend(job.mail);
                preview.schedules.extend(job.schedules);
            }
            Err(e) if e.phase == Phase::Storage => return Err(e),
            Err(e) => failed.push((saved.name.clone(), e.to_string())),
        }
    }
    Ok(Step {
        result: preview.output,
        changes: changes.changes(),
        events: preview.events,
        fired: preview.fired,
        mail: preview.mail,
        schedules: preview.schedules,
        failed,
    })
}

/// Esegue i passi su un fork, uno dopo l'altro.
pub fn run_steps(
    fork: &mut Fork,
    steps: Vec<Action>,
    params: &Params,
    grants: &Grants,
    lend: Lend<'_>,
) -> Result<Output> {
    let label = |i: usize| {
        move |e: Error| Error {
            message: format!("step {}: {}", i + 1, e.message),
            ..e
        }
    };
    let plans = steps
        .into_iter()
        .enumerate()
        .map(|(i, action)| plan::validate(action, fork.instance).map_err(label(i)))
        .collect::<Result<Vec<_>>>()?;
    if let Some(name) = params
        .keys()
        .find(|name| !plans.iter().any(|p| p.params.contains_key(*name)))
    {
        return Err(Error::new(
            "unknown_param",
            Phase::Validate,
            format!("parameter `${name}` is not used by any step"),
        ));
    }
    let mut steps = Vec::with_capacity(plans.len());
    for (i, plan) in plans.iter().enumerate() {
        let params: Params = params
            .iter()
            .filter(|(name, _)| plan.params.contains_key(*name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        steps.push(run_step(fork, Unit::Action(plan, &params, grants), lend).map_err(label(i))?);
    }
    Ok(Output::Steps {
        steps,
        changes: fork.net.changes(),
    })
}

impl Database {
    /// Un fork vuoto sullo stato corrente. Non copia nulla.
    pub fn virtual_fork(&self) -> Result<Fork> {
        self.check_storage()?;
        let past = Arc::new(Past::default());
        lock(&self.forks).register(&past);
        Ok(Fork {
            instance: self.instance,
            overlay: BatchOverlay::default(),
            revision: self.revision,
            net: Net::default(),
            past,
            scans: RefCell::default(),
        })
    }

    /// Prepara la copia dello stato in un database separato, solo in RAM.
    pub fn begin_fork(&self) -> Result<Snapshot> {
        let types: BTreeSet<String> = self.views.types.keys().cloned().collect();
        Ok(Snapshot {
            catalog: self.fork_catalog()?,
            fork: self.virtual_fork()?,
            types: types.into_iter().collect(),
            cursor: None,
            objects: Vec::with_capacity(self.objects.len()),
            db_id: self.db_id,
            options: Options {
                persistent_history: Some(false),
                namespace: None,
                ..self.options.clone()
            },
        })
    }

    /// Copia isolata dello stato corrente: oggetti, gruppi, indici, regole,
    /// azioni e attori. I due database non condividono più nulla.
    pub fn fork(&self) -> Result<Database> {
        let mut snapshot = self.begin_fork()?;
        while snapshot.advance(self)? {}
        snapshot.finish()
    }

    fn fork_unit(&self, fork: &mut Fork, unit: &Unit<'_>) -> Result<Preview> {
        self.check_storage()?;
        fork.catch_up(self);
        fork.scans.get_mut().start();
        let view = View::new(self, &fork.overlay, fork.revision, &fork.scans);
        let preview = match unit {
            Unit::Action(plan, params, grants) => view.preview(plan, (*params).clone(), grants, &Edits::new())?,
            Unit::Job(slot, job) => {
                let body = self.job_body(job)?;
                let done = Edits::from([(slot.clone(), None)]);
                view.preview(&body, job.bindings.clone(), &Grants::default(), &done)?
            }
        };
        fork.accept(self, &preview);
        Ok(preview)
    }
}

/// Una lettura che può visitare molti oggetti, da eseguire a fette. Le altre
/// durano meno di quanto costerebbe prepararsi a interromperle.
pub fn is_long_read(plan: &Plan) -> bool {
    use crate::ast::{Expr, Select, StmtKind};
    fn long(select: &Select) -> bool {
        // Il limite riguarda le righe restituite. Un filtro residuo può
        // scartare anche tutti i candidati prima di raggiungerlo.
        select.scan
            || select.filter.is_some()
            || select.group.is_some()
            || (select.limit.is_none() && select.page.is_none())
    }
    fn within(e: &Expr) -> bool {
        match e {
            Expr::Aggregate { select, .. } => long(select),
            Expr::Not(a) | Expr::Neg(a) => within(a),
            Expr::Bin(_, a, b) => within(a) || within(b),
            _ => false,
        }
    }
    let mut found = false;
    let reads = plan.action.stmts.iter().all(|stmt| match &stmt.kind {
        StmtKind::Find { select, .. } => {
            found |= long(select);
            true
        }
        StmtKind::Return(items) => {
            found |= items.iter().any(|item| within(&item.expr));
            true
        }
        StmtKind::Require(e) => {
            found |= within(e);
            true
        }
        StmtKind::Get { as_ref, .. } => !as_ref,
        _ => false,
    });
    plan.action.mode == Mode::Execute && reads && found
}

/// Esegue una sola lettura a fette. Vede il database com'era all'inizio.
pub fn read_long(fork: &mut Fork, plan: &Plan, params: &Params, lend: Lend<'_>) -> Result<Outcome> {
    plan.check_instance(fork.instance)?;
    let revision = fork.revision;
    let seen = run_unit(fork, &Unit::Action(plan, params, &Grants::default()), lend)?;
    Ok(Outcome {
        output: seen.output,
        revision,
        committed: false,
        notifications: Vec::new(),
    })
}

/// Copia in corso. Procede a fette: fra una e l'altra il database accetta
/// scritture, ma la copia resta quella dell'istante iniziale.
pub struct Snapshot {
    fork: Fork,
    catalog: Vec<(Slot, Definition)>,
    types: VecDeque<String>,
    cursor: Option<crate::exec::Cursor>,
    objects: Vec<(Identity, Record)>,
    db_id: u128,
    options: Options,
}

impl Snapshot {
    /// Copia una fetta. `false` quando non resta altro.
    pub fn advance(&mut self, db: &Database) -> Result<bool> {
        const CHECK: usize = 256;
        let deadline = Instant::now() + Duration::from_micros(500);
        self.fork.catch_up(db);
        let view = View::new(db, &self.fork.overlay, self.fork.revision, &self.fork.scans);
        let state = view.committed();
        let query = members::Query::Ids {
            lower: None,
            upper: None,
            descending: false,
        };
        while let Some(ty) = self.types.front() {
            let cursor = self.cursor.take();
            for (i, (_, id, row)) in state.matching(ty, &query, cursor.as_ref())?.enumerate() {
                self.objects.push((id.clone(), row.clone()));
                if i % CHECK == CHECK - 1 && Instant::now() >= deadline {
                    self.cursor = Some((Vec::new(), id.clone()));
                    return Ok(true);
                }
            }
            self.types.pop_front();
        }
        Ok(false)
    }

    /// Costruisce il nuovo database, senza più bisogno dell'originale.
    pub fn finish(self) -> Result<Database> {
        let storage = crate::store::MemoryStorage::new(self.db_id, self.fork.revision, self.objects, self.catalog);
        Database::with_storage(Box::new(storage), self.options)
    }
}

fn queued(edits: &Edits) -> VecDeque<Unit<'static>> {
    edits
        .iter()
        .filter_map(|(slot, def)| match def {
            Some(Definition::Job(job)) => Some(Unit::Job(slot.clone(), job.clone())),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_only_traffic_reclaims_dead_forks_and_keeps_live_ones() {
        let mut forks = Forks::default();
        let active = Arc::new(Past::default());
        forks.register(&active);
        for _ in 0..10_000 {
            forks.register(&Arc::new(Past::default()));
        }
        assert!(forks.0.len() < 32);
        assert!(forks.0[0].ptr_eq(&Arc::downgrade(&active)));
    }
}
