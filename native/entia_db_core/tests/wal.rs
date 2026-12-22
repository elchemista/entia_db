mod common;
use common::*;
use entia_db_core::*;
use std::fs;
use tempfile::TempDir;

fn wal(dir: &TempDir, threshold: u64) -> Database {
    Database::open(
        dir.path().join("db.redb"),
        Options {
            wal_checkpoint_bytes: threshold,
            ..Options::default()
        },
    )
    .unwrap()
}

fn bytes(db: &Database) -> u64 {
    db.diagnostics().into_iter().find(|(k, _)| *k == "wal_bytes").unwrap().1
}

fn has(db: &Database, ty: &str, n: i64) -> bool {
    db.object(&Identity::new(ty, Key::Int(n))).is_some()
}

#[test]
fn replay_after_crash_is_atomic_and_does_not_run_rules_twice() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = wal(&dir, 65536);
    run(
        &mut db,
        "DEFINE WORLD scene BY map FOR fleet SPATIAL USING x,y CELL 32 PERSIST BUFFERED 60000 MS END",
    );
    run(
        &mut db,
        "DEFINE RULE track ON log CREATE DO CREATE trace($self.id) WITH n = 1 END",
    );
    run(&mut db, "CREATE fleet(1) WITH map = 1, x = 4, y = 5");
    let rev = run(&mut db, "CREATE log(1) WITH n = 1").revision;
    assert!(bytes(&db) > 0);
    run(&mut db, "CREATE fleet(2) WITH map = 1, x = 4, y = 5");
    let lost = db.revision();
    drop(db);
    let mut db = open(&dir); // L'apertura diretta deve recuperare anche il WAL.
    assert!(db.revision() > lost && lost > rev);
    for ty in ["trace", "log", "fleet"] {
        assert!(has(&db, ty, 1));
    }
    assert!(!has(&db, "fleet", 2));
    run(&mut db, "DELETE log(1)");
    drop(db);
    let db = wal(&dir, 65536);
    assert!(!has(&db, "log", 1));
    assert!(has(&db, "trace", 1));
}

#[test]
fn only_an_incomplete_last_frame_is_discarded() {
    for (cut, padded) in [
        (1, false),
        (15, false),
        (25, false),
        (30, false),
        (1, true),
        (15, true),
        (25, true),
        (30, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("db.redb.wal");
        let mut db = wal(&dir, 65536);
        let header = fs::metadata(&log).unwrap().len();
        let rev = run(&mut db, "CREATE item(1) WITH n = 1").revision;
        let boundary = header + bytes(&db);
        run(&mut db, "ATOMIC CREATE item(2) WITH n = 2 DELETE item(1) END");
        drop(db);
        let file = fs::OpenOptions::new().write(true).open(&log).unwrap();
        let size = file.metadata().unwrap().len();
        file.set_len(boundary + cut).unwrap();
        if padded {
            file.set_len(size).unwrap();
        }
        drop(file);
        let db = wal(&dir, 65536);
        assert!(has(&db, "item", 1));
        assert!(!has(&db, "item", 2));
        assert_eq!(db.revision(), rev);
        assert_eq!(bytes(&db), 0);
    }
}

#[test]
fn corruption_or_missing_wal_cannot_silently_drop_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = wal(&dir, 65536);
    let log = dir.path().join("db.redb.wal");
    let path = dir.path().join("db.redb");
    let start = fs::metadata(&log).unwrap().len() as usize;
    run(&mut db, "CREATE item(1) WITH n = 1");
    run(&mut db, "CREATE item(2) WITH n = 2");
    drop(db);
    let good = fs::read(&log).unwrap();
    fs::remove_file(&log).unwrap();
    assert!(Database::open(&path, Options::default()).is_err());
    for i in [8, start + 8, start + 24] {
        let mut bad = good.clone();
        bad[i] ^= 1;
        fs::write(&log, &bad).unwrap();
        assert!(Database::open(&path, Options::default()).is_err());
        assert_eq!(fs::read(&log).unwrap(), bad);
    }
    fs::write(&log, good).unwrap();
    let db = open(&dir);
    assert!(has(&db, "item", 1) && has(&db, "item", 2));
}

#[test]
fn checkpoint_cursor_skips_old_frames_and_keeps_new_buffered_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = wal(&dir, 1);
    let log = dir.path().join("db.redb.wal");
    run(
        &mut db,
        "DEFINE WORLD scene BY map FOR ship PERSIST BUFFERED 60000 MS END",
    );
    db.flush().unwrap();
    run(&mut db, "CREATE item(1) WITH n = 1");
    let old = fs::read(&log).unwrap();
    assert!(db.flush_due());
    let pending = db.take_flush().unwrap().unwrap();
    pending.write().unwrap();
    assert_eq!(bytes(&db), 0);
    run(&mut db, "DELETE item(1)");
    db.flush().unwrap();
    drop(db);
    // Arresto fra il commit di redb e il riuso dello spazio nel WAL.
    fs::write(&log, old).unwrap();
    let mut db = wal(&dir, 1);
    assert!(!has(&db, "item", 1));
    run(&mut db, "CREATE ship(1) WITH map = 1");
    assert!(db.flush_due());
    db.take_flush().unwrap().unwrap().write().unwrap();
    assert_eq!(bytes(&db), 0);
    db.flush().unwrap();
    drop(db);
    assert!(has(&open(&dir), "ship", 1));
}

#[test]
fn relaxed_recovers_the_buffered_actor_deadline_and_mail_together() {
    use entia_db_core::db::{actor_identity, WriteOp};
    for flush in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = wal(&dir, 65536);
        run(
            &mut db,
            "DEFINE WORLD scene BY map FOR ship PERSIST BUFFERED 60000 MS END
                     DEFINE ACTOR pilot STATE ship EPHEMERAL 1 MINUTES END",
        );
        let before = bytes(&db);
        run(&mut db, "CREATE ship(2) WITH map = 1");
        assert_eq!(bytes(&db), before);
        db.write_with(
            &[
                WriteOp::Put(Identity::new("log", Key::Int(1)), Fields::new()),
                WriteOp::Put(
                    Identity::new("ship", Key::Int(1)),
                    [("map", Value::Int(1))].into_iter().collect(),
                ),
                WriteOp::Send(actor_identity("pilot", Key::Int(1)), "go".into(), Fields::new(), 0),
            ],
            true,
            &Grants::default(),
        )
        .unwrap();
        if flush {
            db.flush().unwrap();
        }
        drop(db);
        let db = open(&dir);
        assert!(has(&db, "log", 1) && has(&db, "ship", 2));
        assert_eq!(has(&db, "ship", 1), flush);
        assert!(db.diagnostics().contains(&("queued_messages", u64::from(flush))));
    }
}

#[test]
fn independent_restores_cannot_replay_each_others_wal() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = wal(&dir, 65536);
    let backup = dir.path().join("backup");
    db.backup(&backup).unwrap();
    let copy = dir.path().join("copy");
    let other = Database::restore(
        &backup,
        &copy,
        Options {
            wal_checkpoint_bytes: 65536,
            ..Options::default()
        },
    )
    .unwrap();
    drop(other);
    run(&mut db, "CREATE item(1) WITH n = 1");
    drop(db);
    fs::copy(dir.path().join("db.redb.wal"), dir.path().join("copy.wal")).unwrap();
    assert!(Database::open(&copy, Options::default()).is_err());
}

#[test]
fn pages_of_the_last_frame_can_reach_the_disk_in_any_order() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("db.redb.wal");
    let mut db = wal(&dir, 1 << 20);
    let header = fs::metadata(&log).unwrap().len();
    let rev = run(&mut db, "CREATE item(1) WITH n = 1").revision;
    let start = (header + bytes(&db)) as usize;
    let text = "z".repeat(40_000);
    run(&mut db, &format!("CREATE item(2) WITH v = \"{text}\""));
    let end = (header + bytes(&db)) as usize;
    run(&mut db, "CREATE item(3) WITH n = 3");
    drop(db);
    let good = fs::read(&log).unwrap();
    let disk = fs::read(dir.path().join("db.redb")).unwrap();
    let holes = [(start, 4096), (8192, 12288), (8192, end), (start, start + 10)];
    for (from, to) in holes {
        // Un frame successivo dimostra che quello alterato era confermato.
        let mut bad = good.clone();
        bad[from..to].fill(0);
        fs::write(&log, &bad).unwrap();
        assert!(Database::open(dir.path().join("db.redb"), Options::default()).is_err());

        bad[end..].fill(0);
        let torn = tempfile::tempdir().unwrap();
        fs::write(torn.path().join("db.redb"), &disk).unwrap();
        fs::write(torn.path().join("db.redb.wal"), &bad).unwrap();
        let mut db = wal(&torn, 1 << 20);
        assert!(has(&db, "item", 1) && !has(&db, "item", 2));
        assert_eq!(db.revision(), rev);
        let lost = db.diagnostics().into_iter().find(|(k, _)| *k == "wal_discarded_bytes");
        assert!(lost.unwrap().1 > 0);
        run(&mut db, "CREATE item(4) WITH n = 4");
        drop(db);
        assert!(has(&wal(&torn, 1 << 20), "item", 4));
    }
}
