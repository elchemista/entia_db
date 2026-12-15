mod common;
use common::*;
use entia_db_core::db::catalog::{Edits, Policy, Slot};
use entia_db_core::store::{Loaded, RedbStorage, Storage};
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

const PLAN: &str = "
    -- type defaults and explicit group families
    DEFINE TYPE fleet PERSIST DURABLE
    DEFINE TYPE journey PERSIST BUFFERED 60000 MS
    DEFINE TYPE presence PERSIST MEMORY
    DEFINE GROUP fleet PERSIST BUFFERED 30000 MS OVERRIDE
    DEFINE GROUP payments PERSIST DURABLE AT LEAST
";

#[test]
fn strongest_flushes_older_commits_and_never_stores_memory_rows() {
    for replay in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db.redb");
        let mut db = Database::open(
            db_path,
            Options {
                persistent_history: Some(replay),
                ..Options::default()
            },
        )
        .unwrap();
        run(&mut db, PLAN);
        run(&mut db, "CREATE journey(90) WITH n = 1");
        run(
            &mut db,
            "ATOMIC CREATE fleet(1) WITH n = 2 CREATE journey(1) WITH n = 2 CREATE presence(1) WITH n = 2 END",
        );
        run(
            &mut db,
            "ATOMIC CREATE fleet(2) WITH n = 3 JOIN fleet(2) TO group fleet(2) CREATE journey(2) WITH n = 3 END",
        );
        drop(db); // Simula un arresto senza il flush di close/1.
        let db = open(&dir);
        assert!(db.object(&id("journey", 90)).is_some());
        for ty in ["fleet", "journey"] {
            assert!(db.object(&id(ty, 1)).is_some());
        }
        // MEMORY non va mai su disco, nemmeno in un commit durevole.
        assert!(db.object(&id("presence", 1)).is_none());
        for ty in ["fleet", "journey"] {
            assert!(db.object(&id(ty, 2)).is_none());
        }
    }
}

#[test]
fn relaxed_only_exposes_the_durable_part_before_flush_and_never_replays_a_partial_commit() {
    for flush in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.redb");
        let mut db = Database::open(
            path,
            Options {
                persistent_history: Some(true),
                ..Options::default()
            },
        )
        .unwrap();
        run(&mut db, "DEFINE TYPE journey PERSIST BUFFERED 60000 MS");
        let rev = run(
            &mut db,
            "ATOMIC RELAXED CREATE fleet(1) WITH n = 1 CREATE journey(1) WITH n = 1 END",
        )
        .revision;
        assert!(db.object(&id("journey", 1)).is_some());
        if flush {
            db.flush().unwrap();
        }
        drop(db);
        let db = open(&dir);
        assert!(db.object(&id("fleet", 1)).is_some());
        assert_eq!(db.object(&id("journey", 1)).is_some(), flush);
        if flush {
            assert!(db.history_count() >= 1);
            assert_eq!(db.revision(), rev);
        } else {
            assert_eq!(db.history_count(), 0);
            assert!(db.revision() > rev);
        }
    }
}

#[test]
fn group_overrides_then_floors_choose_the_shortest_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, PLAN);
    run(
        &mut db,
        "DEFINE GROUP weak PERSIST MEMORY OVERRIDE;
      DEFINE GROUP fast PERSIST BUFFERED 12000 MS OVERRIDE;
      DEFINE GROUP floor PERSIST BUFFERED 8000 MS;
      DEFINE GROUP ignored PERSIST MEMORY",
    );
    run(
        &mut db,
        "ATOMIC CREATE fleet(1) WITH n = 1
        JOIN fleet(1) TO group weak(99)
        JOIN fleet(1) TO group fast(2)
        JOIN fleet(1) TO group fleet(27)
        JOIN fleet(1) TO group ignored(2) END",
    );
    let fleet = id("fleet", 1);
    assert_eq!(db.object_policy(&fleet).unwrap(), Policy::Buffered(12000));
    run(&mut db, "JOIN fleet(1) TO group floor(8)");
    assert_eq!(db.object_policy(&fleet).unwrap(), Policy::Buffered(8000));
    assert!(db.delay().unwrap() <= 8000);
    run(&mut db, "JOIN fleet(1) TO group payments(17)");
    assert_eq!(db.object_policy(&fleet).unwrap(), Policy::Durable);
    drop(db);
    let mut db = open(&dir);
    assert_eq!(db.object_policy(&fleet).unwrap(), Policy::Durable);
    run(&mut db, "LEAVE fleet(1) FROM group payments(17)");
    assert_eq!(db.object_policy(&fleet).unwrap(), Policy::Buffered(8000));
}

#[test]
fn delete_uses_previous_memberships_and_a_durable_delete_flushes_older_work() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, PLAN);
    run(
        &mut db,
        "ATOMIC CREATE fleet(1) WITH n = 1 JOIN fleet(1) TO group fleet(7)
         CREATE journey(2) WITH n = 2 JOIN journey(2) TO group payments(3) END",
    );
    run(&mut db, "DELETE fleet(1)");
    drop(db);
    let mut db = open(&dir);
    assert!(db.object(&id("fleet", 1)).is_some());
    run(&mut db, "DELETE fleet(1)");
    run(&mut db, "DELETE journey(2)");
    drop(db);
    let db = open(&dir);
    assert!(db.object(&id("fleet", 1)).is_none());
    assert!(db.object(&id("journey", 2)).is_none());
}

#[test]
fn an_event_without_object_changes_keeps_a_contiguous_log() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(
        dir.path().join("db.redb"),
        Options {
            persistent_history: Some(true),
            ..Options::default()
        },
    )
    .unwrap();
    run(&mut db, "DEFINE TYPE journey PERSIST BUFFERED 60000 MS");
    run(&mut db, "CREATE journey(1) WITH n = 1");
    let rev = run(&mut db, r#"EMIT "started" WITH n = 1"#).revision;
    drop(db);
    let db = open(&dir);
    assert_eq!(db.revision(), rev);
    assert_eq!(db.history_count(), 3);
    assert!(db.object(&id("journey", 1)).is_some());
}

struct Failure(RedbStorage);
impl Storage for Failure {
    fn load(&mut self) -> Result<Loaded> {
        self.0.load()
    }
    fn commit(&mut self, rev: u64, changes: &[Change]) -> Result<()> {
        self.0.commit(rev, changes)
    }
    fn commit_all(&mut self, rev: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        if edits.contains_key(&Slot::GroupPolicy("failed".into())) || changes.iter().any(|c| c.identity.ty == "fault") {
            return Err(Error::storage("injected policy failure"));
        }
        self.0.commit_all(rev, changes, edits)
    }
}

#[test]
fn failed_storage_publishes_neither_policy_edits_nor_a_relaxed_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Failure(RedbStorage::open(dir.path().join("db.redb")).unwrap());
    let mut db = Database::with_storage(Box::new(disk), Options::default()).unwrap();
    run(&mut db, PLAN);
    let rev = run(
        &mut db,
        "ATOMIC CREATE fleet(1) WITH n = 1 JOIN fleet(1) TO group failed(1) END",
    )
    .revision;
    assert!(db
        .execute_text("DEFINE GROUP failed PERSIST MEMORY OVERRIDE FORCE", Params::new())
        .is_err());
    assert_eq!(db.object_policy(&id("fleet", 1)).unwrap(), Policy::Durable);
    assert!(db
        .execute_text(
            "ATOMIC RELAXED CREATE journey(1) WITH n = 1 CREATE fault(1) WITH n = 1 END",
            Params::new()
        )
        .is_err());
    assert_eq!(db.revision(), rev);
    assert!(db.object(&id("journey", 1)).is_none());
    db.flush().unwrap();
    drop(db);
    let db = open(&dir);
    assert!(db.object(&id("journey", 1)).is_none());
    assert!(db.object(&id("fleet", 1)).is_some());
}
