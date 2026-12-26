use super::*;
use crate::ast::PolicyDecl;
use catalog::{GroupMode, Policy};
use std::borrow::Cow;
use std::time::{Duration, Instant};

pub(super) enum CommitKind {
    Strongest,
    Relaxed,
    Sample,
    // Migrazione solo su disco. Gli oggetti in RAM conservano la versione.
    Policies(Vec<Change>),
}

impl CommitKind {
    pub fn transaction(relaxed: bool) -> Self {
        if relaxed {
            Self::Relaxed
        } else {
            Self::Strongest
        }
    }
}

#[derive(Default, Clone)]
pub(super) struct Policies {
    pub types: HashMap<String, Policy>,
    pub worlds: HashMap<String, Policy>,
    pub groups: HashMap<String, (Policy, GroupMode)>,
}

impl Policies {
    fn effective(&self, id: &Identity, row: &Record) -> Policy {
        let mut replacement: Option<Policy> = None;
        let mut floor = Policy::Memory;
        if !self.groups.is_empty() {
            for group in &row.groups {
                // Relazioni, aggregati e gruppi dinamici usano nomi riservati.
                if group.name.starts_with('\0') {
                    continue;
                }
                match self.groups.get(group.name.as_str()) {
                    Some((p, GroupMode::Override)) => {
                        replacement = Some(replacement.map_or(*p, |old| old.strongest(*p)));
                    }
                    Some((p, GroupMode::AtLeast)) => floor = floor.strongest(*p),
                    None => {}
                }
            }
        }
        let base = replacement.unwrap_or_else(|| self.base(&id.ty));
        base.strongest(floor)
    }

    fn base(&self, ty: &str) -> Policy {
        self.types
            .get(ty)
            .or_else(|| self.worlds.get(ty))
            .copied()
            .unwrap_or(Policy::Durable)
    }

    fn for_change(&self, change: &Change) -> Policy {
        // Per DELETE vale l'ultima appartenenza confermata.
        change
            .after
            .as_ref()
            .or(change.before.as_ref())
            .map_or(Policy::Durable, |row| self.effective(&change.identity, row))
    }

    // AT LEAST può solo rafforzare una di queste policy di partenza.
    pub fn base_policies(&self) -> impl Iterator<Item = Policy> + '_ {
        self.types.values().chain(self.worlds.values()).copied().chain(
            self.groups
                .values()
                .filter_map(|(p, mode)| (*mode == GroupMode::Override).then_some(*p)),
        )
    }
}

/// Numeri di revisione riservati su disco a ogni flush: le scritture
/// buffered e memory successive li usano senza toccare il disco. Saltarne
/// fino a tanti dopo un arresto è innocuo.
const RESERVE_WINDOW: u64 = 1 << 20;

#[derive(Default)]
pub(super) struct Persistence {
    pub policies: Policies,
    pending: BTreeMap<Identity, Option<Record>>,
    buffered_history: Edits,
    replay_len: u64,
    due: Option<Instant>,
    pub wake: bool,
    /// Ultima revisione i cui dati sono su disco (chiave `revision`).
    written: u64,
    /// Flush in background in corso e suoi esiti, condivisi con il thread
    /// che scrive fuori dal lock del motore.
    gate: Arc<Gate>,
    /// Group commit in corso: le scritture immediate si accumulano qui.
    group: Option<GroupWrite>,
}

/// Una revisione preparata in attesa di pubblicazione.
pub(super) struct Staged {
    pub entry: LogEntry,
    pub object_count: usize,
    pub edits: Edits,
    pub output: Output,
    pub derived: bool,
    pub started: Instant,
    /// Oggetti cancellati: i loro lease si rilasciano alla pubblicazione.
    pub released: Vec<Identity>,
}

/// Scritture di un lotto, in una sola transazione redb, e lo stato della
/// persistenza da ripristinare se la scrittura fallisce.
#[derive(Default)]
struct GroupWrite {
    /// Almeno una scrittura immediata, anche della sola revisione.
    dirty: bool,
    revision: u64,
    reserved: u64,
    rows: BTreeMap<Identity, Option<Record>>,
    edits: Edits,
    restore: Option<Box<Snapshot>>,
    confirmed: Arc<std::sync::atomic::AtomicBool>,
    submitted: bool,
    sealed: bool,
    /// Modifiche ai buffer fatte dal lotto, da annullare in ordine inverso se
    /// la scrittura fallisce: costano quanto le modifiche, non quanto i buffer.
    undo: Vec<Undo>,
}

enum Undo {
    /// Riga buffered sostituita: il valore precedente, se c'era.
    Pending(Identity, Option<Option<Record>>),
    History(Slot, Option<Option<Definition>>),
    /// Buffer svuotati da un commit durevole che li ha portati con sé.
    Cleared(BTreeMap<Identity, Option<Record>>, Edits),
}

/// Valori scalari della persistenza all'inizio di un lotto.
struct Snapshot {
    replay_len: u64,
    due: Option<Instant>,
    written: u64,
    reserved: u64,
}

/// Il lotto da scrivere fuori dal lock: una transazione e un fsync.
pub struct GroupFlush {
    storage: Option<Box<dyn Storage>>,
    revision: u64,
    reserved: u64,
    changes: Vec<Change>,
    edits: Edits,
    gate: Arc<Gate>,
    done: bool,
    confirmed: Arc<std::sync::atomic::AtomicBool>,
}

impl GroupFlush {
    /// Scrive il lotto. L'esito va riportato con `Database::end_group`.
    pub fn write(mut self) -> Result<()> {
        let storage = self.storage.as_mut().expect("detached storage");
        let result = self
            .gate
            .write(|| storage.commit_reserved(self.revision, self.reserved, &self.changes, &self.edits));
        self.done = true;
        match result {
            Ok(()) => {
                self.confirmed.store(true, std::sync::atomic::Ordering::Release);
                self.gate.finish(Some(self.reserved), None);
                Ok(())
            }
            Err(e) => {
                // Il ripristino dello stato avviene in end_group(false).
                self.gate.finish(None, None);
                Err(e)
            }
        }
    }
}

impl Drop for GroupFlush {
    fn drop(&mut self) {
        if !self.done {
            self.gate.finish(None, None);
        }
    }
}

impl Persistence {
    pub(super) fn accepting(&self) -> bool {
        self.group.as_ref().is_some_and(|group| !group.sealed)
    }

    pub(super) fn grouping(&self) -> bool {
        self.group.is_some()
    }

    pub(super) fn written(revision: u64) -> Self {
        Persistence {
            written: revision,
            ..Default::default()
        }
    }
    pub(super) fn mark_written(&mut self, revision: u64) {
        self.written = revision;
    }
    pub(super) fn writes(&self) -> u64 {
        self.gate.writes.load(Ordering::Relaxed)
    }

    pub(super) fn storage_us(&self) -> u64 {
        self.gate.storage_ns.load(Ordering::Relaxed) / 1000
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }
    pub fn delay(&self) -> Option<u64> {
        self.due
            .map(|due| due.saturating_duration_since(Instant::now()).as_millis() as u64)
    }

    // Chiamato solo per righe la cui policy finale è MEMORY: la sola copia
    // su disco possibile viene da una policy precedente più forte, cambiata
    // da JOIN o LEAVE in questa stessa azione.
    fn was_stored(&self, change: &Change) -> bool {
        let (Some(before), Some(after)) = (&change.before, &change.after) else {
            return false;
        };
        !self.policies.groups.is_empty()
            && before.groups != after.groups
            && self.policies.effective(&change.identity, before) != Policy::Memory
    }
}

/// Scritture tolte dal buffer per un flush che non è riuscito: tornano in
/// coda, più vecchie di quelle arrivate nel frattempo.
type Orphan = (BTreeMap<Identity, Option<Record>>, Edits);

#[derive(Default)]
struct GateState {
    busy: bool,
    /// Limite `reserved` confermato su disco dall'ultimo flush riuscito.
    confirmed: u64,
    orphan: Option<Orphan>,
}

/// Coordina il flush in background con le scritture sotto lock: finché un
/// flush è in volo nessun'altra scrittura su disco può partire, così l'ordine
/// delle revisioni sul file resta quello dei commit.
#[derive(Default)]
pub struct Gate {
    uncertain: std::sync::atomic::AtomicBool,
    writes: AtomicU64,
    storage_ns: AtomicU64,
    state: std::sync::Mutex<GateState>,
    idle: std::sync::Condvar,
}

impl Gate {
    /// Conta una volta ogni scrittura, inclusi i lotti e i flush fuori dal lock.
    fn write(&self, commit: impl FnOnce() -> Result<()>) -> Result<()> {
        let start = Instant::now();
        let result = commit();
        self.storage_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        if result.is_ok() {
            self.writes.fetch_add(1, Ordering::Relaxed);
        } else if result.as_ref().is_err_and(|e| e.code == "storage_uncertain") {
            self.uncertain.store(true, Ordering::Release);
        }
        result
    }
    fn check(&self) -> Result<()> {
        if self.uncertain.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::new(
                "storage_uncertain",
                Phase::Storage,
                "commit outcome unknown, close and reopen the database",
            ));
        }
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn begin(&self) -> bool {
        let mut st = self.lock();
        !std::mem::replace(&mut st.busy, true)
    }
    fn wait(&self) {
        let mut st = self.lock();
        while st.busy {
            st = self.idle.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }
    fn busy(&self) -> bool {
        self.lock().busy
    }
    fn finish(&self, confirmed: Option<u64>, orphan: Option<Orphan>) {
        let mut st = self.lock();
        if let Some(r) = confirmed {
            st.confirmed = st.confirmed.max(r);
        }
        if let Some((pending, edits)) = orphan {
            // Un orfano precedente non ancora ripreso è ancora più vecchio.
            st.orphan = Some(match st.orphan.take() {
                Some((mut older, mut older_edits)) => {
                    older.extend(pending);
                    older_edits.extend(edits);
                    (older, older_edits)
                }
                None => (pending, edits),
            });
        }
        st.busy = false;
        self.idle.notify_all();
    }
    fn take(&self) -> (u64, Option<Orphan>) {
        let mut st = self.lock();
        // Una scrittura durevole successiva può abbassare esplicitamente
        // la riserva. Non riapplicare un limite vecchio al prossimo lotto.
        (std::mem::take(&mut st.confirmed), st.orphan.take())
    }
}

/// Un flush preparato sotto il lock del motore, da scrivere fuori dal lock
/// con [`PendingFlush::write`]. Finché esiste, le altre scritture su disco
/// attendono; se viene scartato senza scrittura i dati tornano in coda.
pub struct PendingFlush {
    checkpoint: bool,
    storage: Box<dyn Storage>,
    revision: u64,
    reserved: u64,
    changes: Vec<Change>,
    edits: Edits,
    gate: Arc<Gate>,
    done: bool,
}

impl PendingFlush {
    /// Scrive su disco, in una transazione e un fsync. In caso di errore le
    /// scritture tornano in coda per il flush successivo.
    pub fn write(mut self) -> Result<()> {
        if self.checkpoint {
            let result = self
                .gate
                .write(|| self.storage.checkpoint().map_err(crate::store::uncertain));
            self.done = true;
            self.gate.finish(None, None);
            return result;
        }
        let result = self.gate.write(|| {
            self.storage
                .commit_reserved(self.revision, self.reserved, &self.changes, &self.edits)
        });
        self.done = true;
        match result {
            Ok(()) => {
                self.gate.finish(Some(self.reserved), None);
                Ok(())
            }
            Err(e) => {
                let orphan = self.orphan();
                self.gate.finish(None, Some(orphan));
                Err(e)
            }
        }
    }

    fn orphan(&mut self) -> Orphan {
        (
            std::mem::take(&mut self.changes)
                .into_iter()
                .map(|c| (c.identity, c.after))
                .collect(),
            std::mem::take(&mut self.edits),
        )
    }
}

impl Drop for PendingFlush {
    fn drop(&mut self) {
        if !self.done && self.checkpoint {
            self.gate.finish(None, None);
        } else if !self.done {
            let orphan = self.orphan();
            self.gate.finish(None, Some(orphan));
        }
    }
}

impl Database {
    pub(super) fn fork_catalog(&self) -> Result<Vec<(Slot, Definition)>> {
        self.persistence.gate.wait();
        self.check_storage()?;
        self.checkpoint()?;
        let mut catalog: BTreeMap<_, _> = self.storage.catalog()?.into_iter().collect();
        let mut merge = |edits: &Edits| {
            for (slot, def) in edits {
                if let Some(def) = def {
                    catalog.insert(slot.clone(), def.clone());
                } else {
                    catalog.remove(slot);
                }
            }
        };
        if let Some((_, edits)) = &self.persistence.gate.lock().orphan {
            merge(edits);
        }
        merge(&self.persistence.buffered_history);
        Ok(catalog
            .into_iter()
            .filter(|(slot, _)| !matches!(slot, Slot::History(_) | Slot::HistoryMode | Slot::Job(..)))
            .collect())
    }

    pub fn object_policy(&self, id: &Identity) -> Result<Policy> {
        self.objects
            .get(id)
            .map(|r| self.persistence.policies.effective(id, r))
            .ok_or_else(|| fail("not_found", format!("missing object {id}")))
    }

    /// Valida l'intero piano prima di modificare il catalogo. Confronta le
    /// policy finali, così l'ordine delle dichiarazioni non cambia il risultato.
    pub(super) fn define_policies(&mut self, declarations: Vec<PolicyDecl>) -> Result<Outcome> {
        let mut next = self.persistence.policies.clone();
        let mut seen = BTreeSet::new();
        // Una FORCE su una famiglia estranea non autorizza altre rimozioni.
        let mut unconfirmed = next.clone();
        let mut edits = Edits::new();
        for PolicyDecl {
            name,
            policy,
            group,
            force,
        } in declarations
        {
            if !seen.insert((group.is_some(), name.clone())) {
                return Err(fail("duplicate_argument", format!("duplicate policy for {name}")));
            }
            if force && policy != Policy::Memory {
                return Err(fail("invalid_param", "FORCE is valid only for MEMORY"));
            }
            if let Some(mode) = group {
                if !force {
                    unconfirmed.groups.insert(name.clone(), (policy, mode));
                }
                if next.groups.insert(name.clone(), (policy, mode)) != Some((policy, mode)) {
                    edits.insert(Slot::GroupPolicy(name), Some(Definition::GroupPolicy(policy, mode)));
                }
            } else {
                if !force {
                    unconfirmed.types.insert(name.clone(), policy);
                }
                if next.types.insert(name.clone(), policy) != Some(policy) {
                    edits.insert(Slot::Policy(name), Some(Definition::Policy(policy)));
                }
            }
        }
        if edits.is_empty() {
            return Ok(Outcome {
                output: Output::None,
                revision: self.revision,
                committed: false,
                notifications: Vec::new(),
            });
        }
        let mut disk = Vec::new();
        for (id, row) in &self.objects {
            let from = self.persistence.policies.effective(id, row);
            let to = next.effective(id, row);
            if from == to {
                continue;
            }
            self.view().check_downgrade(id, to)?;
            if to == Policy::Memory {
                if unconfirmed.effective(id, row) == Policy::Memory {
                    return Err(fail("invalid_param", format!("demoting {id} to MEMORY requires FORCE")));
                }
                disk.push(removal(id));
            } else if from == Policy::Memory {
                disk.push(Change {
                    identity: id.clone(),
                    before: None,
                    after: Some(row.clone()),
                });
            }
        }
        self.commit(Vec::new(), Vec::new(), edits, Output::None, CommitKind::Policies(disk))
    }
}

fn removal(id: &Identity) -> Change {
    Change {
        identity: id.clone(),
        before: None,
        after: None,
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
            Self::with_storage(Box::new(storage.with_wal(options.wal_checkpoint_bytes)), options)
        })
    }

    pub fn take_wakeup(&mut self) -> bool {
        std::mem::take(&mut self.persistence.wake) || self.storage.checkpoint_due()
    }

    /// Riprende senza attendere l'esito dei flush in background: il limite
    /// confermato e le scritture di un flush fallito, di nuovo in coda.
    fn reclaim(&mut self) {
        let (confirmed, orphan) = self.persistence.gate.take();
        self.reserved = self.reserved.max(confirmed);
        if let Some((pending, edits)) = orphan {
            for (id, after) in pending {
                self.persistence.pending.entry(id).or_insert(after);
            }
            let newer = std::mem::replace(&mut self.persistence.buffered_history, edits);
            self.persistence.buffered_history.extend(newer);
            // Riprova presto, ma senza un ciclo stretto su un disco in errore.
            let retry = Instant::now() + Duration::from_millis(100);
            self.persistence.due = Some(self.persistence.due.map_or(retry, |d| d.min(retry)));
            self.persistence.wake = true;
        }
    }

    /// Attende il flush in volo prima di una scrittura su disco sotto lock.
    fn settle(&mut self) {
        self.persistence.gate.wait();
        self.reclaim();
    }

    // La chiave `reserved` si riscrive solo per abbassarla: un valore uguale
    // o già superato dalla revisione resta valido così com'è su disco.
    fn write_at(&mut self, revision: u64, reserved: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        // In un lotto la scrittura si accumula: una transazione per tutte.
        if let Some(group) = &mut self.persistence.group {
            group.dirty = true;
            group.revision = revision;
            group.reserved = reserved;
            for ch in changes {
                group.rows.insert(ch.identity.clone(), ch.after.clone());
            }
            for (slot, def) in edits {
                group.edits.insert(slot.clone(), def.clone());
            }
            return Ok(());
        }
        self.persistence.gate.write(|| {
            if reserved < self.reserved || reserved > self.reserved.max(revision) {
                self.storage.commit_reserved(revision, reserved, changes, edits)
            } else {
                self.storage.commit_all(revision, changes, edits)
            }
        })
    }

    /// Un esito incerto del commit fisico richiede il ripristino da disco.
    pub fn check_storage(&self) -> Result<()> {
        self.persistence.gate.check()
    }

    /// Un panic ha interrotto una scrittura: lo stato in RAM può essere a
    /// metà. Rifiuta ogni altra operazione finché il database non si riapre.
    pub fn poison(&self) {
        self.persistence.gate.uncertain.store(true, Ordering::Release);
    }

    /// Apre un lotto e trattiene le revisioni fino alla pubblicazione.
    pub fn begin_group(&mut self) {
        if self.persistence.grouping() {
            return;
        }
        self.reclaim();
        let snapshot = Snapshot {
            replay_len: self.persistence.replay_len,
            due: self.persistence.due,
            written: self.persistence.written,
            reserved: self.reserved,
        };
        self.persistence.group = Some(GroupWrite {
            restore: Some(Box::new(snapshot)),
            ..Default::default()
        });
        self.overlay = BatchOverlay::default();
    }

    /// Chiude l'accumulo e restituisce la scrittura del lotto da eseguire
    /// fuori dal lock (`None` se nulla va su disco). Senza un secondo
    /// accesso allo storage la scrive subito.
    pub fn take_group(&mut self) -> Result<Option<GroupFlush>> {
        self.check_storage()?;
        self.overlay = BatchOverlay::default();
        let Some(group) = self.persistence.group.as_mut() else {
            return Ok(None);
        };
        group.sealed = true;
        if !group.dirty {
            return Ok(None);
        }
        group.dirty = false;
        group.submitted = true;
        let confirmed = Arc::clone(&group.confirmed);
        let changes: Vec<Change> = std::mem::take(&mut group.rows)
            .into_iter()
            .map(|(identity, after)| Change {
                identity,
                before: None,
                after,
            })
            .collect();
        let edits = std::mem::take(&mut group.edits);
        let (revision, reserved) = (group.revision, group.reserved);
        self.settle();
        self.check_storage()?;
        let detached = self.storage.detach();
        if detached.is_none() || !self.persistence.gate.begin() {
            self.persistence
                .gate
                .write(|| self.storage.commit_reserved(revision, reserved, &changes, &edits))?;
            confirmed.store(true, std::sync::atomic::Ordering::Release);
            return Ok(None);
        }
        Ok(Some(GroupFlush {
            confirmed,
            storage: detached,
            revision,
            reserved,
            changes,
            edits,
            gate: Arc::clone(&self.persistence.gate),
            done: false,
        }))
    }

    /// Pubblica il lotto in ordine se la scrittura è riuscita; altrimenti lo
    /// scarta e ripristina lo stato della persistenza: nessuna revisione del
    /// lotto diventa visibile e nessuna notifica parte.
    pub fn end_group(&mut self, written: bool) -> Vec<Outcome> {
        let group = self.persistence.group.take();
        let confirmed = group
            .as_ref()
            .is_some_and(|g| g.confirmed.load(std::sync::atomic::Ordering::Acquire));
        let outstanding = group
            .as_ref()
            .is_some_and(|g| g.submitted && Arc::strong_count(&g.confirmed) > 1);
        if (!written && confirmed) || (outstanding && !confirmed) {
            // Le revisioni esistono già sul disco. Non riutilizzarle neppure
            // se il chiamante ha perso la conferma prima della pubblicazione.
            self.persistence
                .gate
                .uncertain
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let written = written && group.as_ref().is_some_and(|g| !g.dirty && (!g.submitted || confirmed));
        let staged = std::mem::take(&mut self.staged);
        self.inflight_owners = None;
        self.overlay = BatchOverlay::default();
        if !written {
            if let Some(mut group) = group {
                let p = &mut self.persistence;
                while let Some(undo) = group.undo.pop() {
                    match undo {
                        Undo::Pending(id, Some(prev)) => {
                            p.pending.insert(id, prev);
                        }
                        Undo::Pending(id, None) => {
                            p.pending.remove(&id);
                        }
                        Undo::History(slot, Some(prev)) => {
                            p.buffered_history.insert(slot, prev);
                        }
                        Undo::History(slot, None) => {
                            p.buffered_history.remove(&slot);
                        }
                        // Ciò che resta sono righe più vecchie rimesse in coda
                        // da un flush fallito: valgono solo dove manca il buffer.
                        Undo::Cleared(pending, history) => {
                            let reclaimed = std::mem::replace(&mut p.pending, pending);
                            for (id, row) in reclaimed {
                                p.pending.entry(id).or_insert(row);
                            }
                            let reclaimed = std::mem::replace(&mut p.buffered_history, history);
                            for (slot, def) in reclaimed {
                                p.buffered_history.entry(slot).or_insert(def);
                            }
                        }
                    }
                }
                if let Some(snapshot) = group.restore {
                    self.persistence.replay_len = snapshot.replay_len;
                    self.persistence.due = snapshot.due;
                    self.persistence.written = snapshot.written;
                    self.reserved = snapshot.reserved;
                }
            }
            self.views.rollback(0);
            self.views.clear_staged();
            return Vec::new();
        }
        self.metrics.record_batch(staged.len());
        staged.into_iter().map(|s| self.publish(s)).collect()
    }

    fn buffer_empty(&self) -> bool {
        self.persistence.pending.is_empty() && self.persistence.buffered_history.is_empty()
    }

    // Le scritture buffered in attesa, solo l'ultima versione per identità.
    fn pending_changes(&self) -> Vec<Change> {
        self.persistence
            .pending
            .iter()
            .map(|(id, r)| Change {
                identity: id.clone(),
                before: None,
                after: r.clone(),
            })
            .collect()
    }

    /// Scrive subito le modifiche in attesa e chiude la riserva di revisioni:
    /// alla riapertura numerazione e replay persistente proseguono senza
    /// salti. Lo usano close, backup e il comando esplicito.
    pub fn flush(&mut self) -> Result<()> {
        if self.persistence.grouping() {
            return Err(fail("invalid_param", "cannot flush an unpublished batch"));
        }
        self.flush_with(true)?;
        self.checkpoint()
    }

    fn checkpoint(&self) -> Result<()> {
        if self.storage.wal_stats().0 != 0 {
            self.persistence
                .gate
                .write(|| self.storage.checkpoint().map_err(crate::store::uncertain))?;
        }
        Ok(())
    }

    fn flush_with(&mut self, exact: bool) -> Result<()> {
        self.settle();
        self.check_storage()?;
        let reserved = if exact {
            self.revision
        } else {
            self.reserved.max(self.revision.saturating_add(RESERVE_WINDOW))
        };
        if self.buffer_empty()
            && self.persistence.written == self.revision
            && (!exact || self.reserved == self.revision)
        {
            return Ok(());
        }
        let batch = self.pending_changes();
        self.persistence.gate.write(|| {
            self.storage
                .commit_reserved(self.revision, reserved, &batch, &self.persistence.buffered_history)
        })?;
        self.persistence.buffered_history.clear();
        self.persistence.pending.clear();
        self.persistence.due = None;
        self.persistence.written = self.revision;
        self.reserved = reserved;
        Ok(())
    }

    /// Se il flush è dovuto, toglie dal buffer le modifiche e le prepara per
    /// una scrittura fuori dal lock (vedi [`PendingFlush`]). I commit buffered
    /// proseguono intanto senza attendere; quelli durevoli attendono la fine.
    /// Senza un backend separabile il flush avviene qui, in modo sincrono.
    pub fn take_flush(&mut self) -> Result<Option<PendingFlush>> {
        self.check_storage()?;
        if self.persistence.grouping() {
            return Ok(None);
        }
        self.reclaim();
        if self.buffer_empty() {
            self.persistence.due = None;
        }
        let checkpoint = self.storage.checkpoint_due();
        if !checkpoint && self.persistence.delay() != Some(0) {
            return Ok(None);
        }
        let Some(storage) = self.storage.detach() else {
            self.flush()?;
            return Ok(None);
        };
        if !self.persistence.gate.begin() {
            return Ok(None);
        }
        let flush = PendingFlush {
            storage,
            revision: self.revision,
            reserved: self.reserved.max(self.revision.saturating_add(RESERVE_WINDOW)),
            checkpoint,
            changes: if checkpoint { Vec::new() } else { self.pending_changes() },
            edits: if checkpoint {
                Edits::new()
            } else {
                std::mem::take(&mut self.persistence.buffered_history)
            },
            gate: Arc::clone(&self.persistence.gate),
            done: false,
        };
        if !checkpoint {
            self.persistence.pending.clear();
            self.persistence.due = None;
            self.persistence.written = self.revision;
        }
        Ok(Some(flush))
    }

    // Stesso confine di persistenza per oggetti, timer e messaggi. Un cambio
    // di destinazione di una pianificazione rispetta entrambi i destinatari.
    fn edit_policy(&self, slot: &Slot, def: &Option<Definition>) -> Policy {
        let policies = &self.persistence.policies;
        let object = |id: &Identity| {
            let p = self
                .view()
                .working_object(id)
                .map_or_else(|| policies.base(&id.ty), |row| policies.effective(id, row));
            // Una rimozione deve cancellare anche una vecchia copia su disco.
            if p == Policy::Memory {
                Policy::Durable
            } else {
                p
            }
        };
        match slot {
            Slot::Message(id, _) => self.mailbox_policy(id).unwrap_or_else(|| object(id)),
            Slot::Temporal(id, _) | Slot::Expires(id) => object(id),
            Slot::Scheduled(key) => {
                let prior = match self.view().overlay.and_then(|o| o.catalog.get(slot)) {
                    Some(Some(Definition::Scheduled(s))) => Some(&s.target),
                    Some(_) => None,
                    None => self.schedules.get(key).map(|s| &s.target),
                };
                let current = match def {
                    Some(Definition::Scheduled(s)) => Some(&s.target),
                    _ => None,
                };
                prior
                    .into_iter()
                    .chain(current)
                    .map(object)
                    .reduce(Policy::strongest)
                    .unwrap_or(Policy::Durable)
            }
            _ => Policy::Durable,
        }
    }

    fn split_edits<'e>(&self, edits: &'e Edits) -> (Cow<'e, Edits>, Edits, u64) {
        if edits.iter().all(|(k, v)| self.edit_policy(k, v) == Policy::Durable) {
            return (Cow::Borrowed(edits), Edits::new(), 0);
        }
        let (mut kept, mut buffered, mut delay) = (Edits::new(), Edits::new(), u64::MAX);
        for (slot, def) in edits {
            match self.edit_policy(slot, def) {
                Policy::Memory => (),
                Policy::Buffered(ms) => {
                    delay = delay.min(ms);
                    buffered.insert(slot.clone(), def.clone());
                }
                Policy::Durable => {
                    kept.insert(slot.clone(), def.clone());
                }
            }
        }
        (Cow::Owned(kept), buffered, delay)
    }

    /// Salva il limite delle epoche dei lease nel catalogo, alla revisione già
    /// scritta: nessuna revisione nuova, nessun dato in attesa coinvolto.
    pub(super) fn reserve_epochs(&mut self, limit: u64) -> Result<()> {
        self.settle();
        let edits = Edits::from([(Slot::LeaseEpoch, Some(Definition::Version(limit)))]);
        self.check_storage()?;
        self.persistence.gate.write(|| {
            self.storage
                .commit_reserved(self.persistence.written, self.reserved, &[], &edits)
        })?;
        self.actors.epoch_reserved = limit;
        Ok(())
    }

    /// Se un flush è dovuto (per il worker che lo esegue fuori dal lock).
    pub fn flush_due(&self) -> bool {
        self.flush_delay() == Some(0) && !self.persistence.gate.busy()
    }

    pub(super) fn flush_delay(&self) -> Option<u64> {
        if self.check_storage().is_err() {
            return None;
        }
        if self.storage.checkpoint_due() {
            Some(0)
        } else {
            self.persistence.delay()
        }
    }

    pub(super) fn persist(
        &mut self,
        entry: &LogEntry,
        object_count: usize,
        edits: &Edits,
        kind: CommitKind,
    ) -> Result<()> {
        self.check_storage()?;
        self.reclaim();
        let changes = &entry.changes[..object_count];
        self.view().validate_persistence(changes, edits)?;
        let (edits, buffered, edit_delay) = self.split_edits(edits);
        let edits = edits.as_ref();
        let revision = entry.revision;
        let logging = self.persistent_history();
        let mut batch = match &kind {
            CommitKind::Policies(rows) => Batch {
                durable: Cow::Borrowed(rows),
                volatile: rows.iter().any(|c| c.after.is_none()),
                ..Default::default()
            },
            CommitKind::Sample if !logging => Batch {
                volatile: true,
                ..Default::default()
            },
            _ => self
                .persistence
                .batch(changes, !edits.is_empty(), matches!(kind, CommitKind::Relaxed)),
        };
        // Senza replay persistente un commit di soli eventi non ha nulla da
        // salvare se la sua revisione è già riservata su disco.
        let mut immediate = !batch.durable.is_empty()
            || !edits.is_empty()
            || (changes.is_empty() && buffered.is_empty() && (logging || revision > self.reserved));
        if !buffered.is_empty() && (!immediate || batch.delay.is_some()) {
            batch.delay = Some(batch.delay.map_or(edit_delay, |ms| ms.min(edit_delay)));
        }
        let capacity = self.history_capacity();

        // In un lotto solo la prima revisione può svuotare lo storico in
        // anticipo: dopo, il buffer contiene righe non ancora pubblicate.
        if !immediate
            && logging
            && self.staged.is_empty()
            && !self.persistence.buffered_history.is_empty()
            && self.persistence.buffered_history.len() as u64 >= capacity.saturating_mul(2)
        {
            if self.persistence.grouping() {
                // Il buffer precedente entra nella transazione detached.
                // La parte buffered della richiesta corrente resta differita.
                immediate = true;
            } else {
                self.flush_with(false)?;
            }
        }

        // I cambiamenti ai buffer diventano visibili solo dopo il successo
        // della parte su disco. Un errore non lascia metà operazione in RAM.
        let mut disk_edits = Cow::Borrowed(edits);
        let mut deferred = Edits::new();
        // In RELAXED le scadenze e le mailbox buffered devono aspettare
        // le loro righe anche se altre righe vanno a disco subito.
        if immediate && batch.delay.is_none() {
            disk_edits.to_mut().extend(buffered);
        } else {
            deferred = buffered;
        }
        let mut replay_len = self.persistence.replay_len;
        if logging {
            if batch.volatile {
                // Il replay non può attraversare una lacuna né memorizzare
                // il contenuto di righe rimaste esclusivamente in memoria.
                for rev in revision - replay_len..revision {
                    if immediate {
                        disk_edits.to_mut().insert(Slot::History(rev), None);
                    } else {
                        deferred.insert(Slot::History(rev), None);
                    }
                }
                replay_len = 0;
            } else {
                // RELAXED con una parte buffered: il registro completo si
                // pubblica solo al flush della parte ancora mancante.
                let log = if batch.delay.is_some() {
                    &mut deferred
                } else {
                    disk_edits.to_mut()
                };
                Self::log_edits(entry, capacity, log);
                replay_len = capacity.min(replay_len + 1);
            }
            for slot in edits.keys() {
                let group = match slot {
                    Slot::Dynamic(name) => views::named(views::DYNAMIC, name),
                    Slot::Aggregate(name) => views::named(views::TOTAL, name),
                    _ => continue,
                };
                disk_edits
                    .to_mut()
                    .insert(Slot::ViewSince(group), Some(Definition::Version(revision)));
            }
        }
        if immediate {
            self.settle();
            self.check_storage()?;
            // Con replay persistente e nulla che resti in attesa il disco è
            // completo fino a questa revisione: la riserva si chiude, così la
            // riapertura prosegue il replay senza salti.
            // La dichiarazione riserva già la prima finestra. Così la prima
            // azione del mondo non deve sincronizzare il disco per un contatore.
            let new_world = edits
                .values()
                .any(|d| matches!(d, Some(Definition::WorldPolicy(_, Policy::Buffered(_)))));
            let reserved = if new_world && !logging {
                self.reserved.max(revision.saturating_add(RESERVE_WINDOW))
            } else if logging && batch.delay.is_none() {
                revision
            } else {
                self.reserved.max(revision)
            };
            // Un commit durevole porta con sé, nella stessa transazione e con
            // un solo fsync, le scritture buffered precedenti: sul disco non
            // può mai comparire senza ciò che lo precede.
            if self.buffer_empty() {
                self.write_at(revision, reserved, &batch.durable, &disk_edits)?;
            } else {
                let mut rows = self.persistence.pending.clone();
                for ch in batch.durable.iter() {
                    rows.insert(ch.identity.clone(), ch.after.clone());
                }
                let rows: Vec<Change> = rows
                    .into_iter()
                    .map(|(identity, after)| Change {
                        identity,
                        before: None,
                        after,
                    })
                    .collect();
                let mut all = self.persistence.buffered_history.clone();
                all.extend(disk_edits.iter().map(|(k, v)| (k.clone(), v.clone())));
                self.write_at(revision, reserved, &rows, &all)?;
                let pending = std::mem::take(&mut self.persistence.pending);
                let history = std::mem::take(&mut self.persistence.buffered_history);
                if let Some(group) = &mut self.persistence.group {
                    group.undo.push(Undo::Cleared(pending, history));
                }
                self.persistence.due = None;
            }
            self.persistence.written = revision;
            self.reserved = reserved;
        } else if revision > self.reserved {
            // Raro: un flush riserva già una finestra ampia di revisioni.
            self.settle();
            self.check_storage()?;
            if revision > self.reserved {
                let ceiling = revision.saturating_add(RESERVE_WINDOW);
                if self.persistence.grouping() {
                    self.write_at(self.persistence.written, ceiling, &[], &Edits::new())?;
                } else {
                    self.persistence.gate.write(|| {
                        self.storage
                            .commit_reserved(self.persistence.written, ceiling, &[], &Edits::new())
                    })?;
                }
                self.reserved = ceiling;
            }
        }
        if let Some(group) = &mut self.persistence.group {
            for (slot, def) in deferred {
                let prev = self.persistence.buffered_history.insert(slot.clone(), def);
                group.undo.push(Undo::History(slot, prev));
            }
        } else {
            self.persistence.buffered_history.extend(deferred);
        }
        self.persistence.replay_len = replay_len;
        if let Some(ms) = batch.delay {
            let deadline = Instant::now() + Duration::from_millis(ms);
            if self.persistence.due.is_none_or(|t| deadline < t) {
                self.persistence.wake = true;
                self.persistence.due = Some(deadline);
            }
            for ch in batch.buffered.iter() {
                let prev = self.persistence.pending.insert(ch.identity.clone(), ch.after.clone());
                if let Some(group) = &mut self.persistence.group {
                    group.undo.push(Undo::Pending(ch.identity.clone(), prev));
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Batch<'a> {
    durable: Cow<'a, [Change]>,
    buffered: Cow<'a, [Change]>,
    delay: Option<u64>,
    volatile: bool,
}

impl Persistence {
    fn batch<'a>(&self, changes: &'a [Change], catalog: bool, relaxed: bool) -> Batch<'a> {
        if changes.is_empty()
            || (self.policies.types.is_empty() && self.policies.groups.is_empty() && self.policies.worlds.is_empty())
        {
            return Batch {
                durable: Cow::Borrowed(changes),
                ..Default::default()
            };
        }
        let mut batch = Batch::default();
        if !relaxed {
            // MEMORY resta fuori dal disco anche in un commit più forte: dopo
            // un riavvio non esisterebbe comunque, quindi non serve
            // all'atomicità. Gli altri oggetti seguono la policy più forte.
            let mut strongest = catalog.then_some(Policy::Durable);
            let mut memory = false;
            for change in changes {
                match self.policies.for_change(change) {
                    Policy::Memory => memory = true,
                    p => strongest = Some(strongest.map_or(p, |s: Policy| s.strongest(p))),
                }
            }
            // Nel caso ordinario si prestano le righe originali allo storage.
            let mut stored: Cow<'a, [Change]> = Cow::Borrowed(changes);
            if memory {
                batch.volatile = true;
                let mut kept = Vec::with_capacity(changes.len());
                for ch in changes {
                    if self.policies.for_change(ch) != Policy::Memory {
                        kept.push(ch.clone());
                    } else if self.was_stored(ch) {
                        kept.push(removal(&ch.identity));
                    }
                }
                stored = Cow::Owned(kept);
            }
            match strongest {
                Some(Policy::Buffered(ms)) => {
                    batch.buffered = stored;
                    batch.delay = Some(ms);
                }
                // Durevole, oppure solo righe MEMORY con una copia da togliere.
                _ => batch.durable = stored,
            }
            return batch;
        }
        for change in changes {
            match self.policies.for_change(change) {
                Policy::Durable => batch.durable.to_mut().push(change.clone()),
                Policy::Buffered(ms) => {
                    batch.buffered.to_mut().push(change.clone());
                    batch.delay = Some(batch.delay.map_or(ms, |old| old.min(ms)));
                }
                Policy::Memory => {
                    batch.volatile = true;
                    // JOIN/LEAVE verso MEMORY: non lasciare una versione
                    // obsoleta che riapparirebbe al riavvio.
                    if self.was_stored(change) {
                        batch.durable.to_mut().push(removal(&change.identity));
                    }
                }
            }
        }
        batch
    }
}

impl<'a> View<'a> {
    fn check_downgrade(&self, id: &Identity, policy: Policy) -> Result<()> {
        if policy != Policy::Memory {
            return Ok(());
        }
        let has_state = match self.overlay.filter(|o| !o.catalog.is_empty()) {
            None => self.actors.has_persistent_state(id),
            Some(o) => {
                let remains = |slot: Slot| o.catalog.get(&slot).is_none_or(Option::is_some);
                o.catalog.iter().any(|(slot, def)| {
                    def.is_some()
                        && matches!(slot,
                    Slot::Message(owner,_) | Slot::Temporal(owner,_) | Slot::Expires(owner) if owner==id)
                }) || self
                    .actors
                    .queues
                    .get(id)
                    .is_some_and(|q| q.keys().any(|(_, seq)| remains(Slot::Message(id.clone(), *seq))))
                    || self
                        .actors
                        .clocks
                        .get(id)
                        .is_some_and(|c| c.keys().any(|f| remains(Slot::Temporal(id.clone(), f.clone()))))
                    || (self.actors.expires.contains_key(id) && remains(Slot::Expires(id.clone())))
            }
        };
        if has_state || self.actors.ephemeral_by_type.contains_key(id.ty.as_str()) {
            return Err(fail(
                "mixed_persistence",
                format!("{id} has persistent mail or timers and requires DURABLE or BUFFERED"),
            ));
        }
        Ok(())
    }

    pub(super) fn validate_persistence(&self, changes: &[Change], edits: &Edits) -> Result<()> {
        if !self.persistence.policies.groups.is_empty() || !self.actors.event_families.is_empty() {
            for ch in changes {
                if let Some(after) = &ch.after {
                    let check = match &ch.before {
                        Some(before) => before.groups != after.groups && !self.persistence.policies.groups.is_empty(),
                        None => self.actors.ephemeral_by_type.contains_key(ch.identity.ty.as_str()),
                    };
                    if check {
                        self.check_downgrade(&ch.identity, self.persistence.policies.effective(&ch.identity, after))?;
                    }
                }
            }
        }
        // Un lotto di attori effimeri introduce una scadenza per ogni riga.
        // Evita una ricerca lineare per ciascuna scadenza.
        let mut rows = None;
        for (slot, value) in edits {
            if value.is_none() {
                continue;
            }
            // La mailbox di un attore ha la propria policy (`MAILBOX`).
            if let Slot::Message(id, _) = slot {
                if self.mailbox_policy(id).is_some() {
                    continue;
                }
            }
            if let Slot::Temporal(id, _) | Slot::Expires(id) | Slot::Message(id, _) = slot {
                let changed = if changes.len() > 16 && edits.len() > 1 {
                    rows.get_or_insert_with(|| changes.iter().map(|ch| (&ch.identity, ch)).collect::<HashMap<_, _>>())
                        .get(id)
                        .copied()
                } else {
                    changes.iter().find(|c| &c.identity == id)
                };
                let row = changed.map_or_else(|| self.working_object(id), |c| c.after.as_ref());
                if !row.is_some_and(|r| self.persistence.policies.effective(id, r) != Policy::Memory) {
                    return Err(fail(
                        "mixed_persistence",
                        "persistent timers and mail require DURABLE or BUFFERED objects",
                    ));
                }
            }
        }
        Ok(())
    }
}
