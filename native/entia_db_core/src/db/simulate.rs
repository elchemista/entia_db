//! `SIMULATE DO … END`: più passi eseguiti in memoria e poi annullati.
//!
//! I passi usano lo stesso lotto privato del group commit, che si chiude
//! senza scrivere né pubblicare. Il costo dipende dagli oggetti toccati, non
//! dalla dimensione del database.
use super::*;
use crate::exec::{Fired, Planned};

/// Oltre questo tempo la simulazione si interrompe: trattiene il database
/// come una scrittura.
const MAX_TIME: std::time::Duration = std::time::Duration::from_secs(2);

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

/// Differenza fra il primo e l'ultimo stato di ogni oggetto.
fn net<'a>(changes: impl Iterator<Item = &'a Change>) -> Vec<Change> {
    let mut out: BTreeMap<&Identity, (&Option<Record>, &Option<Record>)> = BTreeMap::new();
    for ch in changes {
        out.entry(&ch.identity)
            .and_modify(|(_, after)| *after = &ch.after)
            .or_insert((&ch.before, &ch.after));
    }
    out.into_iter()
        .filter(|(_, (before, after))| match (before, after) {
            (Some(b), Some(a)) => !b.same_content(a),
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

impl Database {
    /// Esegue `f` sulla vista privata del lotto aperto, che comprende le
    /// revisioni già preparate. Nessun lettore esterno la vede.
    pub(super) fn in_batch<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        for staged in &self.staged[self.overlay.indexed..] {
            self.overlay.extend(staged, &self.views);
        }
        self.overlay.active = true;
        let out = f(self);
        self.overlay.active = false;
        out
    }

    /// Esegue i passi uno dopo l'altro e scarta ogni modifica.
    pub fn simulate(&mut self, steps: Vec<Action>, params: &Params, grants: &Grants) -> Result<Output> {
        self.check_storage()?;
        if self.persistence.grouping() {
            return Err(fail("invalid_param", "cannot simulate inside an open batch"));
        }
        let label = |i: usize| {
            move |e: Error| Error {
                message: format!("step {}: {}", i + 1, e.message),
                ..e
            }
        };
        let mut plans = Vec::with_capacity(steps.len());
        for (i, action) in steps.into_iter().enumerate() {
            plans.push(self.prepare(action).map_err(label(i))?);
        }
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
        let wake = self.persistence.wake;
        self.begin_group();
        let started = std::time::Instant::now();
        let steps = plans
            .iter()
            .enumerate()
            .map(|(i, plan)| {
                if started.elapsed() > MAX_TIME {
                    return Err(label(i)(fail("limit_exceeded", "the simulation takes too long")));
                }
                self.simulate_step(plan, params, grants).map_err(label(i))
            })
            .collect::<Result<Vec<_>>>();
        let changes = net(self.staged.iter().flat_map(|s| &s.entry.changes[..s.object_count]));
        self.end_group(false);
        self.persistence.wake = wake;
        Ok(Output::Steps { steps: steps?, changes })
    }

    fn simulate_step(&mut self, plan: &Plan, params: &Params, grants: &Grants) -> Result<Step> {
        let first = self.staged.len();
        let params: Params = params
            .iter()
            .filter(|(name, _)| plan.params.contains_key(*name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let mut preview = plan.clone();
        preview.action.mode = Mode::Simulate;
        let seen = self.in_batch(|db| db.propose(&preview, params.clone(), grants))?;
        let Proposal::Done(Outcome {
            output:
                Output::Simulation {
                    result,
                    fired,
                    mail,
                    schedules,
                    ..
                },
            ..
        }) = seen
        else {
            return Err(fail("invalid_param", "expected an action"));
        };
        self.in_batch(|db| db.run(plan, params, grants))?;
        let failed = self.simulate_jobs(first)?;
        let staged = &self.staged[first..];
        Ok(Step {
            result: *result,
            changes: net(staged.iter().flat_map(|s| &s.entry.changes[..s.object_count])),
            events: staged.iter().flat_map(|s| s.entry.events.clone()).collect(),
            fired,
            mail,
            schedules,
            failed,
        })
    }

    /// Esegue subito le regole `AFTER COMMIT` accodate dal passo, e quelle
    /// che esse accodano. Un errore si riporta senza ritentare.
    fn simulate_jobs(&mut self, first: usize) -> Result<Vec<(String, String)>> {
        let mut failed = Vec::new();
        let mut at = first;
        while at < self.staged.len() {
            let jobs: Vec<_> = self.staged[at]
                .edits
                .iter()
                .filter_map(|(slot, def)| match (slot, def) {
                    (Slot::Job(rev, i), Some(Definition::Job(job))) => Some(((*rev, *i), job.clone())),
                    _ => None,
                })
                .collect();
            for (id, job) in jobs {
                // I lavori figli ereditano profondità e budget da questa voce.
                self.jobs.insert(id, job.clone());
                let out = self.in_batch(|db| db.execute_job(Slot::Job(id.0, id.1), &job));
                self.jobs.remove(&id);
                match out {
                    Ok(_) => {}
                    Err(e) if e.phase == Phase::Storage => return Err(e),
                    Err(e) => failed.push((job.name.clone(), e.to_string())),
                }
            }
            at += 1;
        }
        Ok(failed)
    }
}
