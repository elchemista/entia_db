//! Persistenza tramite [`Storage`]. [`RedbStorage`] scrive direttamente
//! in redb oppure sincronizza il WAL e aggiorna redb al checkpoint.
//!
//! Formato su disco (versione [`FORMAT_VERSION`], redb 5):
//!
//! | Tabella   | Chiave                        | Valore                         |
//! |-----------|-------------------------------|--------------------------------|
//! | `meta`    | `format`, `db_id`, `revision`, `reserved` | intero little-endian |
//! | `objects` | `Identity` in postcard        | `Record` in postcard           |
//! | `catalog` | `Slot` in postcard            | `Definition` in postcard       |
//!
//! Stato corrente e revisione sono scritti nella stessa transazione redb.
//! Il catalogo può includere la finestra persistente di replay.
//!
//! `revision` è l'ultima revisione i cui dati sono su disco. `reserved`, se
//! presente, è il limite delle revisioni già pubblicate in RAM (scritture
//! buffered o memory): alla riapertura la numerazione riparte da lì, così una
//! revisione persa in un arresto non viene mai riusata.

use std::path::Path;
use std::sync::Arc;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use crate::db::catalog::{Definition, Edits, Slot};
use crate::error::{Error, Phase, Result};
use crate::subscription::Change;
use crate::value::{Identity, Record};

mod backup;
mod memory;
mod wal;
pub(crate) use backup::check_catalog_copy;
pub use backup::{verify_backup, BackupInfo};
pub use memory::MemoryStorage;

pub const FORMAT_VERSION: u64 = 2;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const CATALOG: TableDefinition<&[u8], &[u8]> = TableDefinition::new("catalog");
const OBJECTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("objects");
const LEGACY_LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");

/// Contenuto caricato all'apertura.
#[derive(Debug, Default)]
pub struct Loaded {
    pub db_id: u128,
    pub revision: u64,
    /// Limite delle revisioni pubblicate, almeno `revision`.
    pub reserved: u64,
    /// Byte dell'ultimo frame WAL, incompleto o alterato, scartati.
    pub wal_discarded: u64,
    pub objects: Vec<(Identity, Record)>,
}

/// Vista consistente da salvare anche dopo il rilascio del lock del motore.
pub trait Backup: Send {
    /// Crea un file nuovo e restituisce la revisione salvata.
    fn write_to(self: Box<Self>, path: &Path) -> Result<u64> {
        self.write_backup(path, false)
    }
    fn write_backup(self: Box<Self>, path: &Path, gzip: bool) -> Result<u64>;
}

pub trait Storage: Send + Sync {
    /// Carica lo stato confermato, inizializzando un database vuoto.
    fn load(&mut self) -> Result<Loaded>;
    /// Salva atomicamente la revisione e lo stato finale degli oggetti toccati.
    fn commit(&mut self, revision: u64, changes: &[Change]) -> Result<()>;
    fn begin_backup(&self) -> Result<Box<dyn Backup>> {
        Err(Error::storage("backend does not support backups"))
    }
    fn catalog(&self) -> Result<Vec<(Slot, Definition)>> {
        Ok(Vec::new())
    }
    fn commit_all(&mut self, revision: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        if edits.is_empty() {
            self.commit(revision, changes)
        } else {
            Err(Error::storage("backend does not support a catalog"))
        }
    }
    /// Come `commit_all`, annotando nella stessa transazione anche il limite
    /// `reserved` delle revisioni pubblicate. Un backend senza la chiave
    /// separata salva il limite come revisione: sicuro, ma interrompe il
    /// replay alla riapertura.
    fn commit_reserved(&mut self, revision: u64, reserved: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        self.commit_all(revision.max(reserved), changes, edits)
    }
    /// Un secondo accesso in scrittura allo stesso file, usabile da un altro
    /// thread fuori dal lock del motore (flush in background). `None` se il
    /// backend non lo consente: il flush resta sincrono.
    fn detach(&self) -> Option<Box<dyn Storage>> {
        None
    }
    fn checkpoint_due(&self) -> bool {
        false
    }
    fn checkpoint(&self) -> Result<()> {
        Ok(())
    }
    /// Byte in attesa di checkpoint, numero di checkpoint eseguiti.
    fn wal_stats(&self) -> (u64, u64) {
        (0, 0)
    }
}

#[derive(Clone)]
pub struct RedbStorage {
    db: Arc<Database>,
    path: std::path::PathBuf,
    checkpoint_bytes: u64,
    wal: Option<Arc<wal::Log>>,
}

fn storage_err(e: impl std::fmt::Display) -> Error {
    Error::storage(e)
}

fn corrupt(what: &str) -> Error {
    Error::new("storage_error", Phase::Storage, format!("corrupt data: {what}"))
}

pub(crate) fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    postcard::to_stdvec(value).map_err(storage_err)
}

pub(crate) fn decode<'a, T: serde::Deserialize<'a>>(bytes: &'a [u8], what: &str) -> Result<T> {
    postcard::from_bytes(bytes).map_err(|_| corrupt(what))
}

fn read_u64(bytes: &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(bytes.try_into().ok()?))
}

/// Identificatore casuale senza dipendenze esterne.
pub(crate) fn random_u128() -> u128 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut words = [0u64; 2];
    for (i, w) in words.iter_mut().enumerate() {
        let mut h = RandomState::new().build_hasher();
        h.write_u128(nanos);
        h.write_usize(i);
        h.write_u32(std::process::id());
        *w = h.finish();
    }
    ((words[0] as u128) << 64) | words[1] as u128
}

/// Every object already lives in memory and the file is read in full only at
/// startup. The default page cache (1 GiB) would keep a second copy of it.
const PAGE_CACHE_BYTES: usize = 8 << 20;

impl RedbStorage {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(storage_err)?;
            }
        }
        let db = Database::builder()
            .set_cache_size(PAGE_CACHE_BYTES)
            .create(path)
            .map_err(storage_err)?;
        Ok(Self::new(db, path))
    }

    fn new(db: Database, path: &Path) -> Self {
        Self {
            db: Arc::new(db),
            path: path.to_owned(),
            checkpoint_bytes: 0,
            wal: None,
        }
    }

    pub(crate) fn with_wal(mut self, bytes: u64) -> Self {
        self.checkpoint_bytes = bytes;
        self
    }
}

impl Storage for RedbStorage {
    fn begin_backup(&self) -> Result<Box<dyn Backup>> {
        self.checkpoint()?;
        backup::begin(&self.db)
    }

    fn load(&mut self) -> Result<Loaded> {
        let txn = self.db.begin_write().map_err(storage_err)?;
        let mut loaded = Loaded::default();
        {
            let mut meta = txn.open_table(META).map_err(storage_err)?;
            let format = meta.get("format").map_err(storage_err)?.map(|v| read_u64(v.value()));
            match format {
                None => {
                    let db_id = random_u128();
                    meta.insert("format", FORMAT_VERSION.to_le_bytes().as_slice())
                        .map_err(storage_err)?;
                    meta.insert("db_id", db_id.to_le_bytes().as_slice())
                        .map_err(storage_err)?;
                    meta.insert("revision", 0u64.to_le_bytes().as_slice())
                        .map_err(storage_err)?;
                    loaded.db_id = db_id;
                }
                Some(Some(version @ (1 | FORMAT_VERSION | wal::FORMAT))) => {
                    let get = |k: &str| -> Result<Vec<u8>> {
                        Ok(meta
                            .get(k)
                            .map_err(storage_err)?
                            .ok_or_else(|| corrupt(k))?
                            .value()
                            .to_vec())
                    };
                    let id_bytes = get("db_id")?;
                    loaded.db_id = u128::from_le_bytes(id_bytes.as_slice().try_into().map_err(|_| corrupt("db_id"))?);
                    loaded.revision = read_u64(&get("revision")?).ok_or_else(|| corrupt("revision"))?;
                    loaded.reserved = match meta.get("reserved").map_err(storage_err)? {
                        Some(v) => read_u64(v.value()).ok_or_else(|| corrupt("reserved"))?,
                        None => loaded.revision,
                    };
                    if version == 1 {
                        // Aggiornamento atomico. Un errore di lettura degli oggetti
                        // annulla anche la rimozione del vecchio registro di replay.
                        txn.delete_table(LEGACY_LOG).map_err(storage_err)?;
                        meta.remove("log_start").map_err(storage_err)?;
                        meta.insert("format", FORMAT_VERSION.to_le_bytes().as_slice())
                            .map_err(storage_err)?;
                    }
                }
                Some(other) => {
                    return Err(Error::new(
                        "unsupported_format",
                        Phase::Storage,
                        format!("on-disk format {other:?} is not supported (expected {FORMAT_VERSION})"),
                    ))
                }
            }
            drop(meta);
            let active = format == Some(Some(wal::FORMAT));
            if active || self.checkpoint_bytes != 0 {
                let log = wal::Log::open(&self.path, &txn, active, self.checkpoint_bytes)?;
                log.recover(&txn, &mut loaded)?;
                self.wal = Some(Arc::new(log));
            }
            txn.open_table(CATALOG).map_err(storage_err)?;
            let objects = txn.open_table(OBJECTS).map_err(storage_err)?;
            for row in objects.iter().map_err(storage_err)? {
                let (k, v) = row.map_err(storage_err)?;
                let identity: Identity = decode(k.value(), "object key")?;
                let record: Record = decode(v.value(), "object record")?;
                loaded.objects.push((identity, record));
            }
        }
        txn.commit().map_err(storage_err)?;
        if let Some(log) = &self.wal {
            log.reset()?;
            if self.checkpoint_bytes == 0 {
                self.wal = None;
            }
        }
        Ok(loaded)
    }

    fn catalog(&self) -> Result<Vec<(Slot, Definition)>> {
        self.checkpoint()?;
        let tx = self.db.begin_read().map_err(storage_err)?;
        let table = tx.open_table(CATALOG).map_err(storage_err)?;
        let mut rows = Vec::new();
        for row in table.iter().map_err(storage_err)? {
            let (k, v) = row.map_err(storage_err)?;
            rows.push((decode(k.value(), "catalog key")?, decode(v.value(), "catalog entry")?));
        }
        Ok(rows)
    }

    fn commit(&mut self, revision: u64, changes: &[Change]) -> Result<()> {
        self.commit_all(revision, changes, &Edits::new())
    }

    fn commit_all(&mut self, revision: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        self.write(revision, None, changes, edits)
    }

    fn commit_reserved(&mut self, revision: u64, reserved: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        self.write(revision, Some(reserved.max(revision)), changes, edits)
    }

    fn detach(&self) -> Option<Box<dyn Storage>> {
        Some(Box::new(self.clone()))
    }
    fn checkpoint_due(&self) -> bool {
        self.wal.as_ref().is_some_and(|log| log.due())
    }
    fn checkpoint(&self) -> Result<()> {
        self.wal.as_ref().map_or(Ok(()), |log| log.checkpoint(&self.db))
    }
    fn wal_stats(&self) -> (u64, u64) {
        self.wal.as_ref().map_or((0, 0), |log| log.stats())
    }
}

impl RedbStorage {
    fn write(&mut self, revision: u64, reserved: Option<u64>, changes: &[Change], edits: &Edits) -> Result<()> {
        let objects = changes.iter().map(|ch| {
            let value = ch
                .after
                .as_ref()
                .map(|record| {
                    // Le appartenenze calcolate si ricostruiscono dal catalogo.
                    if record.groups.iter().any(|g| g.name == crate::db::views::DYNAMIC) {
                        let mut raw = record.clone();
                        raw.groups.retain(|g| g.name != crate::db::views::DYNAMIC);
                        encode(&raw)
                    } else {
                        encode(record)
                    }
                })
                .transpose()?;
            Ok((encode(&ch.identity)?, value))
        });
        let catalog = edits
            .iter()
            .map(|(slot, v)| Ok((encode(slot)?, v.as_ref().map(encode).transpose()?)));
        if let Some(log) = &self.wal {
            return log.append(&self.db, revision, reserved, objects, catalog);
        }
        let txn = self.db.begin_write().map_err(storage_err)?;
        apply(&txn, revision, reserved, objects, catalog)?;
        txn.commit().map_err(uncertain)
    }
}

type Row = (Vec<u8>, Option<Vec<u8>>);

fn apply(
    txn: &redb::WriteTransaction,
    revision: u64,
    reserved: Option<u64>,
    objects: impl Iterator<Item = Result<Row>>,
    catalog: impl Iterator<Item = Result<Row>>,
) -> Result<()> {
    fn update(
        txn: &redb::WriteTransaction,
        table: TableDefinition<&[u8], &[u8]>,
        rows: impl Iterator<Item = Result<Row>>,
    ) -> Result<()> {
        if rows.size_hint().1 == Some(0) {
            return Ok(());
        }
        let mut table = txn.open_table(table).map_err(storage_err)?;
        for row in rows {
            let (k, v) = row?;
            if let Some(v) = v {
                table.insert(k.as_slice(), v.as_slice()).map_err(storage_err)?;
            } else {
                table.remove(k.as_slice()).map_err(storage_err)?;
            }
        }
        Ok(())
    }
    update(txn, OBJECTS, objects)?;
    update(txn, CATALOG, catalog)?;
    let mut meta = txn.open_table(META).map_err(storage_err)?;
    meta.insert("revision", revision.to_le_bytes().as_slice())
        .map_err(storage_err)?;
    if let Some(r) = reserved {
        meta.insert("reserved", r.to_le_bytes().as_slice())
            .map_err(storage_err)?;
    }
    Ok(())
}

pub(crate) fn uncertain(e: impl std::fmt::Display) -> Error {
    Error::new(
        "storage_uncertain",
        Phase::Storage,
        format!("storage outcome unknown, reopen the database: {e}"),
    )
}
