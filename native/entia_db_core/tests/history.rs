mod common;

use std::path::Path;

use common::*;
use entia_db_core::store::{Loaded, Storage, FORMAT_VERSION};
use entia_db_core::*;
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, TableHandle};

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const OBJECTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("objects");
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
const CATALOG: TableDefinition<&[u8], &[u8]> = TableDefinition::new("catalog");

fn check_disk(path: &Path, revision: u64) {
    let file = redb::Database::open(path).unwrap();
    let txn = file.begin_read().unwrap();
    let mut names: Vec<_> = txn.list_tables().unwrap().map(|t| t.name().to_owned()).collect();
    names.sort();
    // `catalog` contiene solo definizioni correnti (indici, viste, azioni,
    // timer e messaggi). Il registro di replay `log` non esiste più su disco.
    assert_eq!(names, ["catalog", "meta", "objects"]);
    assert_eq!(txn.open_table(CATALOG).unwrap().len().unwrap(), 0);
    assert_eq!(txn.open_table(OBJECTS).unwrap().len().unwrap(), 1);
    let meta = txn.open_table(META).unwrap();
    assert_eq!(meta.len().unwrap(), 3);
    assert_eq!(meta.get("revision").unwrap().unwrap().value(), revision.to_le_bytes());
    assert_eq!(
        meta.get("format").unwrap().unwrap().value(),
        FORMAT_VERSION.to_le_bytes()
    );
    assert!(meta.get("log_start").unwrap().is_none());
}

#[test]
fn disk_only_contains_current_state_and_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.redb");
    let mut db = Database::open(
        &path,
        Options {
            log_retention: 1,
            ..Options::default()
        },
    )
    .unwrap();
    run(&mut db, "CREATE item(1) WITH n = 0");
    for _ in 0..10 {
        run(&mut db, "INCREASE item(1).n BY 1");
    }
    run(&mut db, r#"EMIT "done""#);
    assert_eq!(db.history_count(), 1);
    let spec = || Database::parse_watch("WATCH EVENTS").unwrap();
    let (_, entries) = db.subscribe(spec(), Delivery::Delta, Some(11)).unwrap();
    assert!(matches!(&entries[0].message, Message::Delta { revision: 12, changes }
        if matches!(&changes[..], [RowChange::Event(e)] if e.name == "done")));
    drop(db);
    check_disk(&path, 12);
    let mut db = open(&dir);
    assert_eq!(db.revision(), 12);
    assert_eq!(value(&run(&mut db, "RETURN item(1).n")), Value::Int(10));
    let (_, entries) = db.subscribe(spec(), Delivery::Delta, Some(11)).unwrap();
    assert_eq!(entries[0].message, Message::ResyncRequired);
}

// Il formato v1 usa gli stessi Record di v2. Il vecchio log non va decodificato.
fn legacy_file(path: &Path, corrupt_object: bool) -> u128 {
    let mut db = Database::open(path, Options::default()).unwrap();
    seed_atlas(&mut db);
    let id = db.db_id();
    drop(db);
    let file = redb::Database::open(path).unwrap();
    let txn = file.begin_write().unwrap();
    {
        let mut meta = txn.open_table(META).unwrap();
        meta.insert("format", 1u64.to_le_bytes().as_slice()).unwrap();
        meta.insert("log_start", 1u64.to_le_bytes().as_slice()).unwrap();
        txn.open_table(LOG).unwrap().insert(1, b"legacy".as_slice()).unwrap();
        if corrupt_object {
            txn.open_table(OBJECTS).unwrap().insert(&[][..], &[][..]).unwrap();
        }
    }
    txn.commit().unwrap();
    id
}

#[test]
fn v1_upgrade_preserves_database_identity_objects_memberships_and_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.redb");
    let id = legacy_file(&path, false);
    let mut db = open(&dir);
    assert_eq!(db.db_id(), id);
    assert_eq!(db.revision(), 1);
    assert_eq!(db.history_count(), 0);
    assert_eq!(
        db.members(&Group::new("sector", Key::Int(12))),
        [fleet_id("fleet", "F6")]
    );
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(500));
    run(&mut db, r#"DECREASE fleet("F6").fuel BY 50"#);
    drop(db);
    check_disk(&path, 2);
}

#[test]
fn failed_v1_upgrade_keeps_the_original_file_format_and_log() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.redb");
    legacy_file(&path, true);
    assert!(Database::open(&path, Options::default()).is_err());
    let file = redb::Database::open(&path).unwrap();
    let txn = file.begin_read().unwrap();
    let meta = txn.open_table(META).unwrap();
    assert_eq!(meta.get("format").unwrap().unwrap().value(), 1u64.to_le_bytes());
    assert!(meta.get("log_start").unwrap().is_some());
    assert_eq!(txn.open_table(LOG).unwrap().get(1).unwrap().unwrap().value(), b"legacy");
}

#[test]
fn failed_commit_does_not_evict_a_retained_revision() {
    struct FailSecond;
    impl Storage for FailSecond {
        fn load(&mut self) -> Result<Loaded> {
            Ok(Loaded::default())
        }

        fn commit(&mut self, revision: u64, _: &[Change]) -> Result<()> {
            if revision == 2 {
                return Err(Error::storage("commit failed"));
            }
            Ok(())
        }
    }
    let mut db = Database::with_storage(
        Box::new(FailSecond),
        Options {
            log_retention: 1,
            ..Options::default()
        },
    )
    .unwrap();
    run(&mut db, "CREATE item(1) WITH n = 1");
    assert!(db.execute_text("SET item(1).n TO 2", Params::new()).is_err());
    assert_eq!(db.revision(), 1);
    let spec = Database::parse_watch("WATCH item(1)").unwrap();
    let (_, messages) = db.subscribe(spec, Delivery::Delta, Some(0)).unwrap();
    assert_eq!(messages.len(), 1);
    assert!(matches!(messages[0].message, Message::Delta { revision: 1, .. }));
    assert_eq!(value(&run(&mut db, "RETURN item(1).n")), Value::Int(1));
}
