mod common;

use common::*;
use entia_db_core::{Database, Options, Phase, Value};
use redb::TableDefinition;
use std::fs;

#[test]
fn pinned_backup_survives_later_commits_and_close() {
    let dir = tempfile::tempdir().unwrap();
    let backup = dir.path().join("backup.redb");
    let target = dir.path().join("restored.redb");
    let mut db = open(&dir);
    seed_atlas(&mut db);
    let id = db.db_id();
    let snapshot = db.begin_backup().unwrap();

    run(&mut db, r#"DELETE fleet("F6")"#);
    db.catalog_text("DEFINE RULE later ON item CREATE DO SET $self.new TO true END")
        .unwrap();
    drop(db);
    assert_eq!(snapshot.write_to(&backup).unwrap(), 1);
    let mut restored = Database::restore(&backup, &target, Options::default()).unwrap();
    assert_eq!(restored.db_id(), id);
    assert_eq!(restored.revision(), 1);
    assert!(restored.rules().is_empty());
    assert_eq!(
        value(&run(&mut restored, r#"RETURN fleet("F6").fuel"#)),
        Value::Int(500)
    );
    assert_eq!(open(&dir).object_count(), 0);
}

#[test]
fn simultaneous_backups_cannot_replace_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("backup.redb");
    let mut db = open(&dir);
    let first = db.begin_backup().unwrap();
    seed_atlas(&mut db);
    let second = db.begin_backup().unwrap();
    let (a, b) = std::thread::scope(|s| {
        let a = s.spawn(|| first.write_to(&path));
        let b = second.write_to(&path);
        (a.join().unwrap(), b)
    });
    let revision = match (a, b) {
        (Ok(0), Err(e)) if e.code == "already_exists" => 0,
        (Err(e), Ok(1)) if e.code == "already_exists" => 1,
        other => panic!("expected exactly one backup: {other:?}"),
    };
    let saved = Database::open(&path, Options::default()).unwrap();
    assert_eq!(saved.revision(), revision);
    assert_eq!(saved.object_count() as u64, revision);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
}

#[test]
fn restore_verifies_checksums_even_for_a_decodable_record() {
    let dir = tempfile::tempdir().unwrap();
    let backup = dir.path().join("backup.redb");
    let target = dir.path().join("restored.redb");
    let mut db = open(&dir);
    run(&mut db, r#"CREATE item(1) WITH label = "entia-checksum-test""#);
    db.backup(&backup).unwrap();
    let mut data = fs::read(&backup).unwrap();
    let marker = b"entia-checksum-test";
    let pos = data.windows(marker.len()).position(|s| s == marker).unwrap();
    data[pos] ^= 1;
    fs::write(&backup, &data).unwrap();

    let error = Database::restore(&backup, &target, Options::default()).err().unwrap();
    assert_eq!(error.phase, Phase::Storage);
    assert!(!target.exists());
    assert_eq!(fs::read(&backup).unwrap(), data);
}

#[test]
fn invalid_entia_rows_and_unknown_versions_leave_no_destination_or_temp_file() {
    const OBJECTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("objects");
    const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
    let dir = tempfile::tempdir().unwrap();
    let backup = dir.path().join("backup.redb");
    let target = dir.path().join("restored.redb");
    open(&dir).backup(&backup).unwrap();
    for code in ["storage_error", "unsupported_format"] {
        let raw = redb::Database::open(&backup).unwrap();
        let writer = raw.begin_write().unwrap();
        if code == "storage_error" {
            writer.open_table(OBJECTS).unwrap().insert(&[][..], &[][..]).unwrap();
        } else {
            writer
                .open_table(META)
                .unwrap()
                .insert("format", 999u64.to_le_bytes().as_slice())
                .unwrap();
        }
        writer.commit().unwrap();
        raw.close().unwrap();

        let error = Database::restore(&backup, &target, Options::default()).err().unwrap();
        assert_eq!(error.code, code);
        assert!(!target.exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}
