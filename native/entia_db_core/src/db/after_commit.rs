//! Coda durevole delle regole asincrone. Il commit del corpo elimina la
//! voce nella stessa transazione redb, anche quando il corpo non ha effetti.
use super::*;
use crate::ast::CatalogStmt;
use catalog::Job;

pub(super) const MAX_ATTEMPTS: u32 = 3;
/// Attesa prima di riprovare un lavoro il cui bersaglio ha una lease attiva.
pub(super) const LEASED_RETRY_MS: i64 = 250;

pub struct JobInfo {
    pub id: (u64, u32),
    pub origin: u64,
    pub name: String,
    pub attempts: u32,
    pub error: Option<String>,
    pub failed: bool,
}

impl Database {
    pub(super) fn job_info(&self) -> Vec<JobInfo> {
        self.jobs
            .iter()
            .map(|(id, j)| JobInfo {
                id: *id,
                origin: j.origin,
                name: j.name.clone(),
                attempts: j.attempts,
                error: j.error.clone(),
                failed: j.attempts >= MAX_ATTEMPTS,
            })
            .collect()
    }

    pub(super) fn next_job(&self) -> Option<(i64, (u64, u32))> {
        self.ready_jobs.first().copied()
    }

    /// Piano del corpo salvato con il lavoro.
    pub(super) fn job_body(&self, job: &Job) -> Result<Plan> {
        let CatalogStmt::DefineRule(def) = parser::parse_stored_catalog(&job.source)? else {
            return Err(Error::storage("invalid job source"));
        };
        Ok(self.compile_rule(&def, &job.source)?.body)
    }

    fn execute_job(&mut self, slot: Slot, job: &Job) -> Result<Outcome> {
        let body = self.job_body(job)?;
        self.run_with(
            &body,
            job.bindings.clone(),
            &Grants::default(),
            Edits::from([(slot, None)]),
        )
    }

    pub(super) fn process_job(&mut self) -> Result<(Reply, Vec<Notification>)> {
        self.actors.sweep();
        // Prima l'azione pianificata più vecchia, se precede il prossimo lavoro.
        let job_due = self.next_job().map(|(due, _)| due);
        if self.next_schedule().is_some_and(|s| job_due.is_none_or(|j| s <= j)) {
            if let Some(out) = self.run_due_schedule()? {
                return Ok((Reply::Pending(self.action_delay()), out.notifications));
            }
        }
        let Some((_, id)) = self.next_job().filter(|(due, _)| *due <= actors::now()) else {
            return Ok((Reply::Pending(self.action_delay()), vec![]));
        };
        let mut job = self.jobs[&id].clone();
        let slot = Slot::Job(id.0, id.1);
        let out = match self.execute_job(slot.clone(), &job) {
            Ok(out) => out,
            Err(e) if e.phase == Phase::Storage => return Err(e),
            // Come per le pianificazioni: attendere una lease non è un errore.
            Err(e) if e.code == "lease_busy" => {
                self.ready_jobs.remove(&(job.due, id));
                job.due = actors::now() + LEASED_RETRY_MS;
                self.ready_jobs.insert((job.due, id));
                self.jobs.insert(id, job);
                return Ok((Reply::Pending(self.action_delay()), vec![]));
            }
            Err(e) => {
                job.attempts += 1;
                job.due = actors::now() + 100 * (1i64 << job.attempts);
                job.error = Some(e.to_string());
                let edits = Edits::from([(slot, Some(Definition::Job(job)))]);
                self.commit(vec![], vec![], edits, Output::None, CommitKind::Strongest)?
            }
        };
        Ok((Reply::Pending(self.action_delay()), out.notifications))
    }
}

impl<'a> View<'a> {
    pub(super) fn schedule_jobs(&self, jobs: Vec<Job>, edits: &mut Edits) -> Result<()> {
        if jobs.is_empty() {
            return Ok(());
        }
        let revision = self
            .working_revision()
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        let parent = edits.keys().find_map(|s| match s {
            Slot::Job(r, i) => match self.overlay.and_then(|o| o.catalog.get(s)) {
                Some(Some(Definition::Job(job))) => Some(job),
                _ => self.jobs.get(&(*r, *i)),
            },
            _ => None,
        });
        let (origin, depth) = parent.map_or((revision, 1), |j| (j.origin, j.depth + 1));
        // Ogni figlio eredita una frazione del budget residuo. Anche una
        // regola che emette molti eventi non può generare una coda illimitata.
        let budget = parent.map_or(MAX_FIRINGS, |p| p.budget);
        if jobs.len() > budget {
            return Err(fail("limit_exceeded", "AFTER COMMIT activation budget exhausted"));
        }
        let remaining = (budget - jobs.len()) / jobs.len();
        if depth > MAX_CASCADE {
            return Err(fail("limit_exceeded", "AFTER COMMIT cascade limit reached"));
        }
        let due = actors::now();
        for (i, mut job) in jobs.into_iter().enumerate() {
            job.due = due;
            job.origin = origin;
            job.depth = depth;
            job.budget = remaining;
            edits.insert(Slot::Job(revision, i as u32), Some(Definition::Job(Box::new(job))));
        }
        Ok(())
    }
}
