use super::*;
use catalog::Policy;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct Persistence {
    pub policies: HashMap<String, Policy>,
    pending: BTreeMap<Identity, Option<Record>>,
    buffered_history: Edits,
    replay_len: u64,
    due: Option<Instant>,
    pub wake: bool,
}

impl Persistence {
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }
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

impl Options {
    pub(super) fn file_path(&self, base: &Path) -> Result<std::path::PathBuf> {
        let Some(name) = &self.namespace else {
            return Ok(base.to_owned());
        };
        if name.is_empty() || name.len() > 96 || name.contains('\0') || base.file_name().is_none() {
            return Err(Error::new(
                "invalid_param",
                Phase::Validate,
                "namespace must have 1..96 UTF-8 bytes and a valid base path",
            ));
        }
        // Un solo componente, anche su filesystem case-insensitive.
        let mut directory = base.as_os_str().to_owned();
        directory.push(".namespaces");
        let key: String = name.bytes().map(|b| format!("{b:02x}")).collect();
        Ok(Path::new(&directory).join(format!("{key}.redb")))
    }
}

impl Database {
    pub fn persistent_history(&self) -> bool {
        self.options.persistent_history == Some(true)
    }

    pub(super) fn load_replay(&mut self, saved: bool, mut rows: BTreeMap<u64, LogEntry>) -> Result<()> {
        let enabled = self.options.persistent_history.unwrap_or(saved);
        self.options.persistent_history = Some(enabled);
        let mut edits = Edits::new();
        if enabled != saved {
            edits.insert(Slot::HistoryMode, enabled.then_some(Definition::HistoryMode));
            for (group, revision) in &self.views.created {
                edits.insert(
                    Slot::ViewSince(group.clone()),
                    enabled.then_some(Definition::Version(*revision)),
                );
            }
        }
        // Mai ricucire una lacuna (per esempio dopo un arresto prima del flush).
        if enabled {
            let mut cursor = self.revision;
            while self.history_count() < self.history_capacity() {
                let Some(entry) = rows.remove(&cursor) else {
                    break;
                };
                self.history.push_front(entry);
                cursor -= 1;
            }
        }
        self.persistence.replay_len = self.history_count();
        for rev in rows.keys() {
            edits.insert(Slot::History(*rev), None);
        }
        if !edits.is_empty() {
            self.storage.commit_all(self.revision, &[], &edits)?;
        }
        Ok(())
    }

    fn log_edits(entry: &LogEntry, capacity: u64, edits: &mut Edits) {
        if capacity == 0 {
            return;
        }
        edits.insert(
            Slot::History(entry.revision),
            Some(Definition::History(Box::new(entry.clone()))),
        );
        if entry.revision > capacity {
            edits.insert(Slot::History(entry.revision - capacity), None);
        }
    }

    /// Fissa la revisione da copiare, comprese le modifiche buffered in attesa.
    /// La copia può proseguire mentre l'istanza esegue altri commit.
    pub fn begin_backup(&mut self) -> Result<Box<dyn crate::store::Backup>> {
        self.flush()?;
        self.storage.begin_backup()
    }

    /// Salva lo stato persistente in un nuovo file redb.
    pub fn backup(&mut self, path: impl AsRef<Path>) -> Result<u64> {
        self.begin_backup()?.write_to(path.as_ref())
    }

    /// Verifica il backup e apre una copia indipendente in un nuovo file.
    pub fn restore(backup: impl AsRef<Path>, path: impl AsRef<Path>, options: Options) -> Result<Self> {
        RedbStorage::restore(backup.as_ref(), &options.file_path(path.as_ref())?, |storage| {
            Self::with_storage(Box::new(storage), options)
        })
    }

    pub fn take_wakeup(&mut self) -> bool {
        std::mem::take(&mut self.persistence.wake)
    }

    pub fn flush(&mut self) -> Result<()> {
        if self.persistence.pending.is_empty()
            && self.persistence.buffered_history.is_empty()
            && self.reserved == self.revision
        {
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
        self.storage
            .commit_all(self.revision, &batch, &self.persistence.buffered_history)?;
        self.persistence.buffered_history.clear();
        self.reserved = self.revision;
        self.persistence.pending.clear();
        self.persistence.due = None;
        Ok(())
    }

    pub(super) fn persist(
        &mut self,
        entry: &LogEntry,
        object_count: usize,
        edits: &Edits,
        virtual_time: bool,
    ) -> Result<()> {
        let revision = entry.revision;
        let changes = &entry.changes[..object_count];
        // Con replay durevole anche i campioni temporali devono restare
        // ricostruibili. Gli oggetti memory non vanno mai nel registro.
        let policy = if virtual_time && !self.persistent_history() {
            Policy::Memory
        } else {
            self.persistence.batch(changes, edits)?
        };
        if policy == Policy::Durable {
            if self.persistent_history() {
                self.flush()?;
                let mut logged = edits.clone();
                Self::log_edits(entry, self.history_capacity(), &mut logged);
                for slot in edits.keys() {
                    let group = match slot {
                        Slot::Dynamic(name) => views::named(views::DYNAMIC, name),
                        Slot::Aggregate(name) => views::named(views::TOTAL, name),
                        _ => continue,
                    };
                    logged.insert(Slot::ViewSince(group), Some(Definition::Version(revision)));
                }
                self.storage.commit_all(revision, changes, &logged)?;
                self.persistence.replay_len = self.history_capacity().min(self.persistence.replay_len + 1);
            } else {
                self.storage.commit_all(revision, changes, edits)?;
            }
            self.reserved = revision;
            return Ok(());
        }
        if self.persistent_history()
            && !self.persistence.pending.is_empty()
            && !self.persistence.buffered_history.is_empty()
            && self.persistence.buffered_history.len() as u64 >= self.history_capacity().saturating_mul(2)
        {
            self.flush()?;
        }
        // Prenota solo il numero di revisione. Nessun campo volatile va su disco.
        if revision > self.reserved {
            let ceiling = revision.saturating_add(4095);
            self.storage.commit(ceiling, &[])?;
            self.reserved = ceiling;
        }
        if policy == Policy::Memory && self.persistence.replay_len > 0 {
            // Le revisioni precedenti la lacuna non sono più riproducibili.
            // Rimuovile al prossimo flush senza serializzare i dati volatili.
            for rev in revision - self.persistence.replay_len..revision {
                self.persistence.buffered_history.insert(Slot::History(rev), None);
            }
            self.persistence.replay_len = 0;
        }
        if let Policy::Buffered(ms) = policy {
            if self.persistent_history() {
                Self::log_edits(entry, self.history_capacity(), &mut self.persistence.buffered_history);
                self.persistence.replay_len = self.history_capacity().min(self.persistence.replay_len + 1);
            }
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
