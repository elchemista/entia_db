//! Mailbox degli attori: `DEFINE ACTOR nome MAILBOX policy END`.
mod common;
use common::*;
use entia_db_core::db::{actor_identity, WriteOp};
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

fn courier(n: i64) -> Identity {
    actor_identity("courier", Key::Int(n))
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (*k, v.clone())).collect()
}

fn depart(db: &mut Database, n: i64) {
    db.write(&[
        WriteOp::Put(id("trip", n), fields(&[("courier_id", Value::Int(1))])),
        WriteOp::Send(courier(1), "arrive".into(), fields(&[("trip", Value::Int(n))]), 60_000),
    ])
    .unwrap();
}

fn pending(db: &Database) -> i64 {
    db.diagnostics()
        .into_iter()
        .find(|(k, _)| *k == "queued_messages")
        .map_or(-1, |(_, v)| v as i64)
}

#[test]
fn a_buffered_mailbox_goes_to_disk_with_the_buffered_rows_that_sent_it() {
    for flush in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut db = open(&dir);
            run(
                &mut db,
                "DEFINE TYPE trip PERSIST BUFFERED 60000 MS
                 DEFINE ACTOR courier MAILBOX BUFFERED 60000 MS END",
            );
            depart(&mut db, 1);
            assert_eq!(pending(&db), 1, "visible in RAM at once");
            if flush {
                db.flush().unwrap();
            }
        } // Senza flush: un arresto perde riga e messaggio insieme.
        let db = open(&dir);
        assert_eq!(db.object(&id("trip", 1)).is_some(), flush);
        assert_eq!(pending(&db), i64::from(flush));
    }
}

#[test]
fn a_durable_mailbox_makes_the_whole_commit_durable() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = open(&dir);
        run(
            &mut db,
            "DEFINE TYPE trip PERSIST BUFFERED 60000 MS
             DEFINE ACTOR courier END",
        );
        depart(&mut db, 1);
    }
    let db = open(&dir);
    assert!(db.object(&id("trip", 1)).is_some());
    assert_eq!(pending(&db), 1);
}

#[test]
fn a_memory_mailbox_never_reaches_the_disk() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = open(&dir);
        run(&mut db, "DEFINE ACTOR courier MAILBOX MEMORY END");
        depart(&mut db, 1);
        assert_eq!(pending(&db), 1);
        db.flush().unwrap();
    }
    let db = open(&dir);
    assert!(db.object(&id("trip", 1)).is_some());
    assert_eq!(pending(&db), 0);
}

#[test]
fn messages_need_a_declared_actor_and_acks_need_its_lease() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let err = db
        .write(&[WriteOp::Send(courier(1), "arrive".into(), Fields::new(), 0)])
        .unwrap_err();
    assert_eq!(err.code, "not_found");
    run(&mut db, "DEFINE ACTOR courier MAILBOX BUFFERED 50 MS END");
    depart(&mut db, 1);
    let err = db.write(&[WriteOp::Ack(courier(1), 1)]).unwrap_err();
    assert_eq!(err.code, "lease_expired", "no lease presented");
    let token = db.claim(courier(1), 60_000, None).unwrap();
    let grants = Grants::one(courier(1), token);
    let err = db
        .write_with(&[WriteOp::Ack(courier(1), 999_999)], false, &grants)
        .unwrap_err();
    assert_eq!(err.code, "not_found", "unknown or already acknowledged message");
}
