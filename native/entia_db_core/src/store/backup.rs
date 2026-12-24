//! Backup e ripristino usano lo stesso formato redb del database. Si copiano
//! solo le righe visibili in una singola transazione di lettura.
use super::*;
use flate2::{read::MultiGzDecoder, write::GzEncoder, Compression};
use redb::{backends::FileBackend, ReadTransaction};
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Seek};
use tempfile::NamedTempFile;

struct RedbBackup {
    read: ReadTransaction,
    // La chiusura dell'istanza durante la copia non deve invalidare la lettura.
    _source: Arc<Database>,
}

pub(super) fn begin(db: &Arc<Database>) -> Result<Box<dyn Backup>> {
    Ok(Box::new(RedbBackup {
        read: db.begin_read().map_err(storage_err)?,
        _source: db.clone(),
    }))
}

impl Backup for RedbBackup {
    fn write_backup(self: Box<Self>, path: &Path, gzip: bool) -> Result<u64> {
        copy_to(&self.read, path, gzip, |db, revision| {
            db.close().map_err(storage_err)?;
            Ok(revision)
        })
    }
}

impl RedbStorage {
    pub(crate) fn restore<T>(source: &Path, path: &Path, open: impl FnOnce(Self) -> Result<T>) -> Result<T> {
        let (db, _) = open_backup(source)?;
        let read = db.begin_read().map_err(storage_err)?;
        // Carica gli oggetti e ricompila il catalogo prima di pubblicare il file.
        copy_to(&read, path, false, |db, _| open(Self::new(db, path)))
    }
}

fn open_backup(source: &Path) -> Result<(redb::ReadOnlyDatabase, bool)> {
    let mut file = File::open(source).map_err(|e| match e.kind() {
        ErrorKind::NotFound => Error::new("not_found", Phase::Storage, "backup file not found"),
        _ => storage_err(e),
    })?;
    let mut magic = [0; 2];
    file.read_exact(&mut magic).map_err(storage_err)?;
    file.rewind().map_err(storage_err)?;
    let gzip = magic == [0x1f, 0x8b];
    if gzip {
        // redb usa accesso casuale. Il file anonimo viene eliminato anche su errore.
        let mut raw = tempfile::tempfile().map_err(storage_err)?;
        io::copy(&mut MultiGzDecoder::new(file), &mut raw).map_err(storage_err)?;
        raw.rewind().map_err(storage_err)?;
        file = raw;
    }
    let db = Database::builder()
        .set_check_integrity_on_open(true)
        .open_read_only_with_backend(FileBackend::new(file))
        .map_err(storage_err)?;
    // Un database con WAL attivo non è un backup autonomo.
    let read = db.begin_read().map_err(storage_err)?;
    let meta = read.open_table(META).map_err(storage_err)?;
    if meta
        .get("format")
        .map_err(storage_err)?
        .is_some_and(|v| read_u64(v.value()) == Some(wal::FORMAT))
    {
        return Err(storage_err("use a standalone backup, not a live WAL database"));
    }
    drop(meta);
    drop(read);
    Ok((db, gzip))
}

pub struct BackupInfo {
    pub db_id: u128,
    pub revision: u64,
    pub objects: u64,
    pub history_count: u64,
    pub compressed: bool,
}

/// Verifica le pagine redb e decodifica le righe senza creare un'istanza scrivibile.
pub fn verify_backup(source: impl AsRef<Path>) -> Result<BackupInfo> {
    let (db, compressed) = open_backup(source.as_ref())?;
    let read = db.begin_read().map_err(storage_err)?;
    verify(&read, compressed)
}

fn verify(read: &ReadTransaction, compressed: bool) -> Result<BackupInfo> {
    let (db_id, revision) = metadata(read)?;
    let mut objects = 0;
    let mut history_count = 0;
    for row in read
        .open_table(OBJECTS)
        .map_err(storage_err)?
        .iter()
        .map_err(storage_err)?
    {
        let (k, v) = row.map_err(storage_err)?;
        let _: Identity = decode(k.value(), "object key")?;
        let r: Record = decode(v.value(), "object record")?;
        if r.version > revision {
            return Err(corrupt("object version"));
        }
        objects += 1;
    }
    for row in read
        .open_table(CATALOG)
        .map_err(storage_err)?
        .iter()
        .map_err(storage_err)?
    {
        let (k, v) = row.map_err(storage_err)?;
        let slot: Slot = decode(k.value(), "catalog key")?;
        let def: Definition = decode(v.value(), "catalog entry")?;
        def.validate_slot(&slot)?;
        match (&slot, def) {
            (Slot::History(rev), Definition::History(entry)) => {
                if *rev == 0 || *rev > revision || *rev != entry.revision {
                    return Err(corrupt("history revision"));
                }
                history_count += 1;
            }
            (_, Definition::Rule(src)) => {
                crate::parser::parse_stored_catalog(&src)?;
            }
            (_, Definition::Action(src) | Definition::Reaction { src, .. }) => {
                crate::plan::validate(crate::parser::parse_stored_action(&src)?, 0)?;
            }
            (_, Definition::Job(job)) => {
                crate::parser::parse_stored_catalog(&job.source)?;
            }
            _ => {}
        }
    }
    Ok(BackupInfo {
        db_id,
        revision,
        objects,
        history_count,
        compressed,
    })
}

/// Una sola vista della sorgente, anche per gzip. Nessun accesso in scrittura
/// al backup, nessuna dipendenza dal nome del file dopo l'apertura.
pub(crate) fn check_catalog_copy(source: &Path, run: impl FnOnce(&Path) -> Result<u64>) -> Result<(u64, u64)> {
    let (db, compressed) = open_backup(source)?;
    let read = db.begin_read().map_err(storage_err)?;
    let original = verify(&read, compressed)?;
    let dir = tempfile::tempdir().map_err(storage_err)?;
    let path = dir.path().join("check.redb");
    copy_to(&read, &path, false, |copy, _| copy.close().map_err(storage_err))?;
    let count = run(&path)?;
    let (checked, _) = open_backup(&path)?;
    let after = checked.begin_read().map_err(storage_err)?;
    let info = verify(&after, false)?;
    if original.db_id != info.db_id || original.objects != info.objects || original.revision > info.revision {
        return Err(corrupt("unexpected migration metadata"));
    }

    // Stesso numero di record e stesso ordinamento redb. Si confrontano
    // anche versione, gruppi e rappresentazione fisica dei valori.
    let before_rows = read.open_table(OBJECTS).map_err(storage_err)?;
    let after_rows = after.open_table(OBJECTS).map_err(storage_err)?;
    let rows = before_rows.iter().map_err(storage_err)?;
    for (before, current) in rows.zip(after_rows.iter().map_err(storage_err)?) {
        let (key, value) = before.map_err(storage_err)?;
        let (new_key, new_value) = current.map_err(storage_err)?;
        if key.value() != new_key.value() || value.value() != new_value.value() {
            return Err(corrupt("migration changed an existing object"));
        }
    }
    let before_catalog = read.open_table(CATALOG).map_err(storage_err)?;
    let after_catalog = after.open_table(CATALOG).map_err(storage_err)?;
    for entry in before_catalog.iter().map_err(storage_err)? {
        let (key, value) = entry.map_err(storage_err)?;
        // Gli schemi possono crescere e la finestra di replay può avanzare.
        let slot: Slot = decode(key.value(), "catalog key")?;
        if matches!(slot, Slot::History(_)) {
            continue;
        }
        let kept = after_catalog
            .get(key.value())
            .map_err(storage_err)?
            .ok_or_else(|| corrupt("migration removed a catalog entry"))?;
        if kept.value() != value.value() && !schema_extension(&slot, value.value(), kept.value())? {
            return Err(corrupt("migration changed a protected catalog entry"));
        }
    }
    Ok((count, info.objects))
}

fn schema_extension(slot: &Slot, before: &[u8], after: &[u8]) -> Result<bool> {
    let original = decode(before, "catalog entry")?;
    let updated = decode(after, "catalog entry")?;
    Ok(match (slot, original, updated) {
        (Slot::Schema(_), Definition::Schema(old), Definition::Schema(new)) => {
            old.iter().all(|(field, kind)| new.get(field) == Some(kind))
        }
        (Slot::SchemaVersion(_), Definition::Version(old), Definition::Version(new)) => new > old,
        _ => false,
    })
}

fn exists(path: &Path) -> Error {
    Error::new(
        "already_exists",
        Phase::Storage,
        format!("destination already exists: {}", path.display()),
    )
}

fn metadata(read: &ReadTransaction) -> Result<(u128, u64)> {
    // Rifiuta file estranei o incompleti: load() inizializzerebbe un meta vuoto.
    let meta = read.open_table(META).map_err(storage_err)?;
    let get = |key: &str| meta.get(key).map_err(storage_err)?.ok_or_else(|| corrupt(key));
    let format = get("format")?;
    if !matches!(read_u64(format.value()), Some(FORMAT_VERSION | wal::FORMAT)) {
        return Err(Error::new(
            "unsupported_format",
            Phase::Storage,
            "unsupported EntiaDB backup format",
        ));
    }
    let db_id = get("db_id")?;
    let revision = get("revision")?;
    let rev = read_u64(revision.value()).ok_or_else(|| corrupt("revision"))?;

    Ok((
        u128::from_le_bytes(db_id.value().try_into().map_err(|_| corrupt("db_id"))?),
        rev,
    ))
}

fn copy_to<T>(
    read: &ReadTransaction,
    path: &Path,
    gzip: bool,
    finish: impl FnOnce(Database, u64) -> Result<T>,
) -> Result<T> {
    if path.try_exists().map_err(storage_err)? {
        return Err(exists(path));
    }

    let (db_id, rev) = metadata(read)?;
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(dir).map_err(storage_err)?;
    let (file, temp) = NamedTempFile::new_in(dir).map_err(storage_err)?.into_parts();
    let db = Database::builder()
        .create_with_backend(FileBackend::new(file))
        .map_err(storage_err)?;
    let write = db.begin_write().map_err(storage_err)?;
    {
        let mut dest = write.open_table(META).map_err(storage_err)?;
        dest.insert("format", FORMAT_VERSION.to_le_bytes().as_slice())
            .map_err(storage_err)?;
        dest.insert("db_id", db_id.to_le_bytes().as_slice())
            .map_err(storage_err)?;
        dest.insert("revision", rev.to_le_bytes().as_slice())
            .map_err(storage_err)?;
    }
    for table in [OBJECTS, CATALOG] {
        let src = read.open_table(table).map_err(storage_err)?;
        let mut dest = write.open_table(table).map_err(storage_err)?;
        for row in src.iter().map_err(storage_err)? {
            let (key, value) = row.map_err(storage_err)?;
            dest.insert(key.value(), value.value()).map_err(storage_err)?;
        }
    }
    write.commit().map_err(storage_err)?;
    let result = finish(db, rev)?;
    let temp = if gzip {
        let mut compressed = NamedTempFile::new_in(dir).map_err(storage_err)?;
        let mut encoder = GzEncoder::new(compressed.as_file_mut(), Compression::default());
        io::copy(&mut File::open(&temp).map_err(storage_err)?, &mut encoder).map_err(storage_err)?;
        encoder.finish().map_err(storage_err)?.sync_all().map_err(storage_err)?;
        compressed.into_temp_path()
    } else {
        temp
    };
    // Anche se un altro processo ha creato la destinazione durante la copia,
    // non la sostituiamo. TempPath elimina il provvisorio in caso di errore.
    temp.persist_noclobber(path).map_err(|e| match e.error.kind() {
        ErrorKind::AlreadyExists => exists(path),
        _ => storage_err(e.error),
    })?;
    #[cfg(unix)]
    File::open(dir).and_then(|d| d.sync_all()).map_err(storage_err)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{db::WriteOp, Database as Engine, Key, Options, Value};

    #[test]
    fn rehearsal_detects_an_object_rewrite_even_when_the_count_is_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let backup = dir.path().join("old.redb");
        let put = |n| {
            let id = Identity::new("player", Key::Int(7));
            WriteOp::Put(id, [("hp".to_string(), Value::Int(n))].into_iter().collect())
        };
        let mut db = Engine::open(dir.path().join("db.redb"), Options::default()).unwrap();
        db.write(&[put(10)]).unwrap();
        db.backup(&backup).unwrap();
        let original = fs::read(&backup).unwrap();
        let error = check_catalog_copy(&backup, |copy| {
            let mut probe = Engine::open(copy, Options::default())?;
            probe.write(&[put(11)])?;
            Ok(1)
        })
        .unwrap_err();
        assert!(error.message.contains("changed an existing object"));
        assert_eq!(fs::read(&backup).unwrap(), original);
    }

    #[test]
    fn existing_schema_fields_cannot_disappear_or_change_type_in_a_rehearsal() {
        let slot = Slot::Schema("player".into());
        let schema = |kind: &str| encode(&Definition::Schema([("hp".into(), kind.into())].into())).unwrap();
        let old = schema("integer");
        let missing = encode(&Definition::Schema(Default::default())).unwrap();
        assert!(!schema_extension(&slot, &old, &missing).unwrap());
        assert!(!schema_extension(&slot, &old, &schema("string")).unwrap());
    }
}
