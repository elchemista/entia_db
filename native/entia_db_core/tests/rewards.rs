//! Accredito punti asincrono. Il test fa avanzare la coda un lavoro alla volta.

mod common;

use common::*;
use entia_db_core::db::catalog::{Edits, Slot};
use entia_db_core::db::Reply;
use entia_db_core::store::{Loaded, RedbStorage, Storage};
use entia_db_core::*;

fn start_rewards(db: &mut Database) {
    run(
        db,
        "ATOMIC CREATE card(1) WITH points = 10 CREATE card(2) WITH points = 50 END",
    );
    db.catalog_text(
        r#"DEFINE RULE award ON EVENT "sale" AS $sale
             WHERE $sale.points > 0 AFTER COMMIT DO
                INCREASE card($sale.customer).points BY $sale.points
           END"#,
    )
    .unwrap();
}

fn process_one(db: &mut Database) -> Result<()> {
    db.command(&Term::tuple(vec![Term::atom("after_commit")]))?;
    Ok(())
}

fn pending(db: &mut Database) -> Vec<((u64, u32), u32)> {
    let (Reply::Jobs(jobs), _) = db.command(&Term::tuple(vec![Term::atom("jobs")])).unwrap() else {
        panic!("atteso elenco lavori")
    };
    jobs.into_iter().map(|j| (j.id, j.attempts)).collect()
}

fn points(db: &mut Database) -> [Value; 2] {
    [1, 2].map(|id| value(&run(db, &format!("RETURN card({id}).points"))))
}

#[test]
fn backup_mid_batch_restores_only_outstanding_rewards_with_their_original_amounts() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    start_rewards(&mut db);
    let origin = run(
        &mut db,
        r#"ATOMIC
            EMIT "sale" WITH customer = 1, points = 7
            EMIT "sale" WITH customer = 2, points = 0
            EMIT "sale" WITH customer = 2, points = 4
        END"#,
    )
    .revision;
    assert_eq!(pending(&mut db), [((origin, 0), 0), ((origin, 1), 0)]);
    process_one(&mut db).unwrap();
    assert_eq!(points(&mut db), [Value::Int(17), Value::Int(50)]);
    let backup = dir.path().join("mid-batch.redb");
    let checkpoint = db.backup(&backup).unwrap();

    process_one(&mut db).unwrap();
    run(&mut db, r#"EMIT "sale" WITH customer = 1, points = 8"#);
    process_one(&mut db).unwrap();
    assert_eq!(points(&mut db), [Value::Int(25), Value::Int(54)]);

    let path = dir.path().join("copy.redb");
    let mut copy = Database::restore(&backup, &path, Options::default()).unwrap();
    assert_eq!(copy.revision(), checkpoint);
    assert_eq!(pending(&mut copy), [((origin, 1), 0)]);
    process_one(&mut copy).unwrap();
    assert_eq!(copy.revision(), checkpoint + 1);
    drop(copy);
    let mut copy = Database::open(path, Options::default()).unwrap();
    assert!(pending(&mut copy).is_empty());
    process_one(&mut copy).unwrap();
    assert_eq!(copy.revision(), checkpoint + 1);
    assert_eq!(points(&mut copy), [Value::Int(17), Value::Int(54)]);
}

// Guasto mirato al commit che dovrebbe salvare insieme punti e conferma.
// Tutti gli altri commit arrivano al vero file redb.
struct FailRewardCommit(RedbStorage);

impl Storage for FailRewardCommit {
    fn load(&mut self) -> Result<Loaded> {
        self.0.load()
    }

    fn commit(&mut self, revision: u64, changes: &[Change]) -> Result<()> {
        self.0.commit(revision, changes)
    }

    fn commit_all(&mut self, revision: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        if edits
            .iter()
            .any(|(slot, def)| matches!(slot, Slot::Job(..)) && def.is_none())
        {
            return Err(Error::storage("spazio esaurito"));
        }
        self.0.commit_all(revision, changes, edits)
    }
}

#[test]
fn storage_failure_keeps_the_reward_pending_without_spending_a_retry() {
    let dir = tempfile::tempdir().unwrap();
    let storage = FailRewardCommit(RedbStorage::open(dir.path().join("db.redb")).unwrap());
    let mut db = Database::with_storage(Box::new(storage), Options::default()).unwrap();
    start_rewards(&mut db);
    let origin = run(&mut db, r#"EMIT "sale" WITH customer = 1, points = 7"#).revision;
    assert_eq!(process_one(&mut db).unwrap_err().phase, Phase::Storage);
    assert_eq!(db.revision(), origin);
    assert_eq!(points(&mut db), [Value::Int(10), Value::Int(50)]);
    assert_eq!(pending(&mut db), [((origin, 0), 0)]);
    drop(db);

    let mut db = open(&dir);
    assert_eq!(pending(&mut db), [((origin, 0), 0)]);
    process_one(&mut db).unwrap();
    assert_eq!(db.revision(), origin + 1);
    drop(db);

    let mut db = open(&dir);
    assert!(pending(&mut db).is_empty());
    assert_eq!(points(&mut db), [Value::Int(17), Value::Int(50)]);
}
