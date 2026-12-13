use super::*;
use catalog::Policy;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct Persistence {
    pub policies: HashMap<String, Policy>,
    pending: BTreeMap<Identity, Option<Record>>,
    due: Option<Instant>,
    pub wake: bool,
}

impl Persistence {
    pub fn delay(&self) -> Option<u64> {
        self.due
            .map(|due| due.saturating_duration_since(Instant::now()).as_millis() as u64)
    }

    pub fn policy(&self, ty: &str) -> Policy {
        self.policies.get(ty).copied().unwrap_or(Policy::Durable)
    }

    pub fn batch(&self, changes: &[Change], edits: &Edits) -> Result<Policy> {
        let policy = changes.first().map_or(Policy::Durable, |c| self.policy(&c.identity.ty));
        if changes.iter().any(|c| self.policy(&c.identity.ty) != policy)
            || (!edits.is_empty() && policy != Policy::Durable)
        {
            return Err(fail(
                "mixed_persistence",
                "a transaction requires one persistence policy",
            ));
        }
        for slot in edits.keys() {
            if let Slot::Temporal(id, _) | Slot::Expires(id) | Slot::Message(id, _) = slot {
                if self.policy(&id.ty) != Policy::Durable {
                    return Err(fail(
                        "mixed_persistence",
                        "persistent timers and mail require durable objects",
                    ));
                }
            }
        }
        Ok(policy)
    }
}

impl Database {
    pub fn take_wakeup(&mut self) -> bool {
        std::mem::take(&mut self.persistence.wake)
    }

    pub fn flush(&mut self) -> Result<()> {
        if self.persistence.pending.is_empty() && self.reserved == self.revision {
            return Ok(());
        }
        // Solo l'ultima versione per identità, anche dopo molte scritture.
        let batch: Vec<_> = self
            .persistence
            .pending
            .iter()
            .map(|(id, r)| Change {
                identity: id.clone(),
                before: None,
                after: r.clone(),
            })
            .collect();
        self.storage.commit(self.revision, &batch)?;
        self.reserved = self.revision;
        self.persistence.pending.clear();
        self.persistence.due = None;
        Ok(())
    }

    pub(super) fn persist(
        &mut self,
        revision: u64,
        changes: &[Change],
        edits: &Edits,
        virtual_time: bool,
    ) -> Result<()> {
        let policy = if virtual_time {
            Policy::Memory
        } else {
            self.persistence.batch(changes, edits)?
        };
        if policy == Policy::Durable {
            self.storage.commit_all(revision, changes, edits)?;
            self.reserved = revision;
            return Ok(());
        }
        // Prenota solo il numero di revisione. Nessun campo volatile va su disco.
        if revision > self.reserved {
            let ceiling = revision.saturating_add(4095);
            self.storage.commit(ceiling, &[])?;
            self.reserved = ceiling;
        }
        if let Policy::Buffered(ms) = policy {
            let deadline = Instant::now() + Duration::from_millis(ms);
            if self.persistence.due.is_none_or(|t| deadline < t) {
                self.persistence.wake = true;
                self.persistence.due = Some(deadline);
            }
            for ch in changes {
                self.persistence.pending.insert(ch.identity.clone(), ch.after.clone());
            }
        }
        Ok(())
    }
}
