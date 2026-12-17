//! Indice delle mailbox pronte: il runtime non scandisce le lease.
mod common;
use common::*;
use entia_db_core::db::{actor_identity, WriteOp};
use entia_db_core::*;

fn courier(n: i64) -> Identity {
    actor_identity("courier", Key::Int(n))
}

fn send(db: &mut Database, n: i64, name: &str, delay: i64) {
    db.write(&[WriteOp::Send(courier(n), name.into(), Fields::new(), delay)])
        .unwrap();
}

#[test]
fn take_ready_returns_only_due_messages_of_its_partition_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE ACTOR courier MAILBOX MEMORY END");
    let mut tokens = Vec::new();
    for n in 0..1_000 {
        tokens.push(db.claim_in(courier(n), 60_000, None, (n % 4) as u32).unwrap());
    }
    send(&mut db, 1, "now", 0);
    send(&mut db, 5, "now", 0);
    send(&mut db, 2, "later", 60_000);

    let due = db.due_work();
    assert_eq!(due.partitions, vec![1]);
    assert!(due.mail.is_some_and(|ms| ms > 59_000));
    assert_eq!(due.leases, 1_000);

    let (none, _) = db.take_ready(0, 10);
    assert!(none.is_empty(), "partition 0 has nothing due");
    let (ready, next) = db.take_ready(1, 10);
    let ids: Vec<_> = ready.iter().map(|r| r.identity.clone()).collect();
    assert_eq!(ids, vec![courier(1), courier(5)]);
    assert!(next.is_none());
    // In volo: non si riprendono.
    assert!(db.take_ready(1, 10).0.is_empty());
    assert!(db.due_work().partitions.is_empty());

    // La conferma rende pronto il messaggio successivo della stessa mailbox.
    send(&mut db, 1, "second", 0);
    assert!(db.take_ready(1, 10).0.is_empty(), "the first is still in flight");
    let grants = Grants::one(courier(1), tokens[1].clone());
    db.write_with(&[WriteOp::Ack(courier(1), ready[0].seq)], false, &grants)
        .unwrap();
    let (next_batch, _) = db.take_ready(1, 10);
    assert_eq!(next_batch.len(), 1);
    assert_eq!(next_batch[0].name, "second");
}

#[test]
fn a_reset_partition_releases_its_leases_and_requeues_messages() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE ACTOR courier MAILBOX MEMORY END");
    db.claim_in(courier(1), 60_000, None, 2).unwrap();
    db.claim_in(courier(2), 60_000, None, 3).unwrap();
    send(&mut db, 1, "job", 0);
    assert_eq!(db.take_ready(2, 10).0.len(), 1);

    db.reset_partition(2).unwrap();
    assert_eq!(db.due_work().leases, 1, "partition 3 keeps its lease");
    // Senza lease il messaggio aspetta il prossimo proprietario.
    assert!(db.due_work().partitions.is_empty());
    db.claim_in(courier(1), 60_000, None, 0).unwrap();
    let (again, _) = db.take_ready(0, 10);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].name, "job");
}

#[test]
fn activation_hints_are_bounded_by_destination_and_leave_the_queue_intact() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE ACTOR courier MAILBOX MEMORY END");
    send(&mut db, 1, "arrival", 0);
    send(&mut db, 1, "other", 0);
    send(&mut db, 2, "arrival", 0);
    assert!(db.due_work().activate.is_empty());
    db.watch_ready("courier", true).unwrap();
    assert_eq!(db.due_work().activate, vec!["courier"]);
    assert_eq!(db.ready_actors("courier", 1).unwrap(), vec![courier(1)]);
    assert_eq!(db.ready_actors("courier", 10).unwrap(), vec![courier(2)]);
    assert!(db.ready_actors("courier", 10).unwrap().is_empty());
    db.claim_in(courier(1), 60_000, None, 2).unwrap();
    let (ready, _) = db.take_ready(2, 1);
    assert_eq!(ready[0].name, "arrival");
    db.watch_ready("courier", false).unwrap();
    db.reset_partition(2).unwrap();
    assert!(db.due_work().activate.is_empty());
    db.watch_ready("courier", true).unwrap();
    assert_eq!(db.ready_actors("courier", 10).unwrap(), vec![courier(1), courier(2)]);
}
