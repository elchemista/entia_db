mod common;

use common::*;
use entia_db_core::{db::Reply, Database, Delivery, Message, Options, Term, Value};
use std::process::Command;

fn tick(db: &mut Database) {
    db.command(&Term::tuple(vec![Term::atom("after_commit")])).unwrap();
}

#[test]
#[ignore]
fn terminate_between_commits() {
    let Some(path) = std::env::var_os("ENTIA_JOB_TEST_PATH") else {
        return;
    };
    let mut db = Database::open(
        path,
        Options {
            persistent_history: Some(true),
            ..Options::default()
        },
    )
    .unwrap();
    if db.revision() == 0 {
        run(&mut db, "CREATE item(1) WITH n = 2, total = 0");
        db.catalog_text(
            "DEFINE RULE log_change ON item CHANGE n AFTER COMMIT DO INCREASE $self.total BY $new.n - $old.n END",
        )
        .unwrap();
        run(&mut db, "SET item(1).n TO 7");
    } else {
        tick(&mut db);
    }
    // Termina senza eseguire alcun Drop (prima e dopo il commit del lavoro).
    std::process::exit(42);
}

#[test]
fn crash_replays_the_trigger_and_never_reexecutes_an_acknowledged_job() {
    let dir = tempfile::tempdir().unwrap();
    let crash = || {
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "terminate_between_commits"])
            .env("ENTIA_JOB_TEST_PATH", dir.path().join("db.redb"))
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(42));
    };
    crash();
    {
        let mut db = open(&dir);
        assert!(db.persistent_history());
        assert_eq!(db.revision(), 3);
        assert_eq!(db.history_count(), 3);
        let (Reply::Jobs(jobs), _) = db.command(&Term::tuple(vec![Term::atom("jobs")])).unwrap() else {
            panic!()
        };
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].origin, 3);
        assert_eq!(value(&run(&mut db, "RETURN item(1).total")), Value::Int(0));
        // Il lavoro già confermato conserva sorgente e binding originali.
        db.catalog_text("DROP RULE log_change").unwrap();
    }
    crash();
    let mut db = open(&dir);
    assert_eq!(db.revision(), 5);
    assert_eq!(value(&run(&mut db, "RETURN item(1).total")), Value::Int(5));
    let (_, events) = db
        .subscribe(
            Database::parse_watch("WATCH item(1)").unwrap(),
            Delivery::Delta,
            Some(2),
        )
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].message, Message::Delta { revision: 3, .. }));
    assert!(matches!(events[1].message, Message::Delta { revision: 5, .. }));
    tick(&mut db);
    assert_eq!(db.revision(), 5);
}

#[test]
fn replay_capacity_can_shrink_and_grow_without_recovering_evicted_commits() {
    let dir = tempfile::tempdir().unwrap();
    let db_at = |cap| {
        Database::open(
            dir.path().join("db.redb"),
            Options {
                persistent_history: Some(true),
                log_retention: cap,
                ..Options::default()
            },
        )
        .unwrap()
    };
    let mut db = db_at(5);
    run(&mut db, "CREATE item(1) WITH n = 0");
    for _ in 0..10 {
        run(&mut db, "INCREASE item(1).n BY 1");
    }
    drop(db);
    assert_eq!(db_at(2).log_start(), 10);
    assert_eq!(db_at(20).history_count(), 2);
    assert_eq!(db_at(0).history_count(), 0);
    assert_eq!(db_at(5).history_count(), 0);
}
