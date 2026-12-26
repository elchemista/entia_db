//! Fork virtuali: `SIMULATE DO … END`, `FORK nome` e `IN FORK nome DO … END`.
//!
//! Un fork tiene in memoria solo gli oggetti che modifica e legge gli altri
//! dal database con accesso condiviso, a piccole fette: chi scrive passa fra
//! una e l'altra. Vede sempre lo stato di quando è nato: ogni commit consegna ai
//! fork aperti il valore precedente degli oggetti che cambia ([`Past`]).
use super::*;
use crate::exec::{Fired, Planned, Scans};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize};
use std::sync::{Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

/// Oltre questo tempo una sequenza si interrompe.
const MAX_TIME: Duration = Duration::from_secs(10);
/// Fork con nome aperti insieme.
const MAX_FORKS: usize = 32;
/// Un fork con nome dimenticato si chiude da solo.
const IDLE_MS: i64 = 15 * 60_000;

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
    used: AtomicI64,
    objects: AtomicUsize,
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
        self.past.objects.store(self.net.0.len(), Ordering::Relaxed);
    }
}

struct Named {
    past: Arc<Past>,
    fork: Arc<Mutex<Fork>>,
}

#[derive(Default)]
pub(super) struct Forks {
    open: Vec<Weak<Past>>,
    named: BTreeMap<String, Named>,
}

impl Forks {
    fn sweep(&mut self) {
        let oldest = actors::now() - IDLE_MS;
        self.named
            .retain(|_, fork| Arc::strong_count(&fork.fork) > 1 || fork.past.used.load(Ordering::Relaxed) >= oldest);
        self.open.retain(|past| past.strong_count() > 0);
    }

    /// Prima della pubblicazione: senza fork aperti non costa nulla.
    pub(super) fn record(&mut self, changes: &[Change]) {
        if self.open.is_empty() {
            return;
        }
        self.sweep();
        for past in self.open.iter().filter_map(Weak::upgrade) {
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
fn run_unit(fork: &mut Fork, unit: &Unit<'_>, started: Instant, lend: Lend<'_>) -> Result<Preview> {
    loop {
        if started.elapsed() > MAX_TIME {
            return Err(fail("limit_exceeded", "the simulation takes too long"));
        }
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

fn run_step(fork: &mut Fork, unit: Unit<'_>, started: Instant, lend: Lend<'_>) -> Result<Step> {
    let preview = run_unit(fork, &unit, started, lend)?;
    let mut changes = Net::default();
    changes.add(&preview.changes);
    let mut events = preview.events;
    let mut jobs = queued(&preview.edits);
    let mut failed = Vec::new();
    // Le regole `AFTER COMMIT` partono subito, senza ritentare.
    while let Some(job) = jobs.pop_front() {
        let Unit::Job(_, saved) = &job else { continue };
        match run_unit(fork, &job, started, lend) {
            Ok(preview) => {
                changes.add(&preview.changes);
                jobs.extend(queued(&preview.edits));
                events.extend(preview.events);
            }
            Err(e) if e.phase == Phase::Storage || started.elapsed() > MAX_TIME => return Err(e),
            Err(e) => failed.push((saved.name.clone(), e.to_string())),
        }
    }
    Ok(Step {
        result: preview.output,
        changes: changes.changes(),
        events,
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
    let started = Instant::now();
    let mut steps = Vec::with_capacity(plans.len());
    for (i, plan) in plans.iter().enumerate() {
        let params: Params = params
            .iter()
            .filter(|(name, _)| plan.params.contains_key(*name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        steps.push(run_step(fork, Unit::Action(plan, &params, grants), started, lend).map_err(label(i))?);
    }
    Ok(Output::Steps {
        steps,
        changes: fork.net.changes(),
    })
}

impl Database {
    fn forks(&self) -> MutexGuard<'_, Forks> {
        lock(&self.forks)
    }

    /// Un fork vuoto sullo stato corrente. Non copia nulla.
    pub fn virtual_fork(&self) -> Result<Fork> {
        self.check_storage()?;
        let past = Arc::new(Past::default());
        past.used.store(actors::now(), Ordering::Relaxed);
        let mut forks = self.forks();
        forks.sweep();
        forks.open.push(Arc::downgrade(&past));
        Ok(Fork {
            instance: self.instance,
            overlay: BatchOverlay::default(),
            revision: self.revision,
            net: Net::default(),
            past,
            scans: RefCell::default(),
        })
    }

    pub fn create_fork(&self, name: &str) -> Result<()> {
        let fork = self.virtual_fork()?;
        let mut forks = self.forks();
        if forks.named.contains_key(name) {
            return Err(fail("already_exists", format!("fork `{name}` already exists")));
        }
        if forks.named.len() == MAX_FORKS {
            return Err(fail(
                "limit_exceeded",
                format!("at most {MAX_FORKS} forks can be open: use DROP FORK"),
            ));
        }
        forks.named.insert(
            name.to_string(),
            Named {
                past: Arc::clone(&fork.past),
                fork: Arc::new(Mutex::new(fork)),
            },
        );
        Ok(())
    }

    pub fn drop_fork(&self, name: &str) -> Result<()> {
        match self.forks().named.remove(name) {
            Some(_) => Ok(()),
            None => Err(unknown_fork(name)),
        }
    }

    /// Il fork con questo nome, da usare fuori dal lock del database.
    pub fn named_fork(&self, name: &str) -> Result<Arc<Mutex<Fork>>> {
        let forks = self.forks();
        let named = forks.named.get(name).ok_or_else(|| unknown_fork(name))?;
        named.past.used.store(actors::now(), Ordering::Relaxed);
        Ok(Arc::clone(&named.fork))
    }

    pub(super) fn show_forks(&self) -> Vec<Vec<(&'static str, Info)>> {
        let mut forks = self.forks();
        forks.sweep();
        forks
            .named
            .iter()
            .map(|(name, fork)| {
                let objects = fork.past.objects.load(Ordering::Relaxed) as u64;
                vec![("name", Info::Text(name.clone())), ("changed", Info::Number(objects))]
            })
            .collect()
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

fn unknown_fork(name: &str) -> Error {
    fail(
        "not_found",
        format!("fork `{name}` does not exist or was closed after 15 idle minutes"),
    )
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
