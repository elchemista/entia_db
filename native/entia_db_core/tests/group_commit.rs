//! Group commit: più revisioni in una transazione fisica, visibili solo
//! dopo la scrittura, scartate per intero se la scrittura fallisce.
mod common;

use common::*;
use entia_db_core::db::WriteOp;
use entia_db_core::*;

fn id(n: i64) -> Identity {
    Identity::new("item", Key::Int(n))
}

fn put(n: i64, v: i64) -> Request {
    Request::Write {
        ops: vec![WriteOp::Put(id(n), [("v", Value::Int(v))].into_iter().collect())],
        relaxed: false,
        grants: Grants::default(),
    }
}

fn staged(s: Staging) -> usize {
    match s {
        Staging::Staged(i) => i,
        Staging::Done(r) => panic!("expected staged, got done: {:?}", r.err()),
        Staging::Deferred(_) => panic!("expected staged, got deferred"),
    }
}

fn metric(db: &Database, name: &str) -> u64 {
    db.diagnostics().iter().find(|(k, _)| *k == name).unwrap().1
}

#[test]
fn a_batch_is_one_physical_write_and_becomes_visible_only_when_published() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let start = db.revision();
    let writes = metric(&db, "physical_writes");

    db.begin_group();
    for n in 0..5 {
        assert_eq!(staged(db.stage_request(put(n, n))), n as usize);
    }
    // Preparate, non pubblicate: lettori e revisione vedono lo stato di prima.
    assert_eq!(db.revision(), start);
    assert!(db.object(&id(0)).is_none());
    let flush = db.take_group().unwrap().expect("written outside the lock");
    assert!(db.object(&id(4)).is_none());
    flush.write().unwrap();
    assert!(db.object(&id(4)).is_none(), "written but not yet published");
    let outcomes = db.end_group(true);

    let revisions: Vec<u64> = outcomes.iter().map(|o| o.revision).collect();
    assert_eq!(revisions, (start + 1..=start + 5).collect::<Vec<_>>());
    assert_eq!(db.revision(), start + 5);
    assert_eq!(metric(&db, "physical_writes"), writes + 1);
    assert_eq!(db.metrics().max_batch, 5);

    drop(db);
    let db = open(&dir);
    assert_eq!(db.revision(), start + 5);
    for n in 0..5 {
        assert_eq!(db.object(&id(n)).unwrap().fields.get("v"), Some(&Value::Int(n)));
    }
}

#[test]
fn a_failed_write_discards_the_whole_batch_and_reuses_its_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE TYPE item PERSIST BUFFERED 60000 MS");
    run(&mut db, "DEFINE TYPE doc PERSIST DURABLE");
    db.write(&[WriteOp::Put(id(1), [("v", Value::Int(1))].into_iter().collect())])
        .unwrap();
    let start = db.revision();
    assert_eq!(metric(&db, "buffered_objects"), 1);

    db.begin_group();
    staged(db.stage_request(put(1, 2)));
    staged(db.stage_request(put(2, 2)));
    // Un commit durevole porta con sé il buffer: viene svuotato.
    staged(db.stage_request(Request::Write {
        ops: vec![WriteOp::Put(Identity::new("doc", Key::Int(1)), Fields::new())],
        relaxed: false,
        grants: Grants::default(),
    }));
    staged(db.stage_request(put(3, 3)));
    let flush = db.take_group().unwrap().expect("durable write");
    // La scrittura non avviene: come un fsync fallito.
    drop(flush);
    assert!(db.end_group(false).is_empty());

    assert_eq!(db.revision(), start);
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(1)));
    assert!(db.object(&id(2)).is_none());
    assert_eq!(metric(&db, "buffered_objects"), 1, "buffer restored exactly");

    let out = db.write(&[WriteOp::Put(id(9), Fields::new())]).unwrap();
    assert_eq!(out.revision, start + 1, "discarded revisions are reused");
    db.flush().unwrap();
    drop(db);
    let db = open(&dir);
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(1)));
    assert!(db.object(&id(2)).is_none());
    assert!(db.object(&Identity::new("doc", Key::Int(1))).is_none());
}

#[test]
fn dependent_requests_wait_for_the_next_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.write(&[WriteOp::Put(id(1), [("v", Value::Int(0))].into_iter().collect())])
        .unwrap();

    db.begin_group();
    staged(db.stage_request(put(1, 1)));
    // Stesso oggetto: dipende dal lotto.
    let again = match db.stage_request(put(1, 2)) {
        Staging::Deferred(r) => r,
        _ => panic!("same object must be deferred"),
    };
    // Un messaggio tocca il catalogo: solo come prima richiesta.
    let mail = Request::Write {
        ops: vec![WriteOp::Send(id(2), "ping".into(), Fields::new(), 0)],
        relaxed: false,
        grants: Grants::default(),
    };
    let mail = match db.stage_request(mail) {
        Staging::Deferred(r) => r,
        _ => panic!("catalog edits must be deferred"),
    };
    staged(db.stage_request(put(2, 2)));
    let flush = db.take_group().unwrap();
    if let Some(f) = flush {
        f.write().unwrap();
    }
    assert_eq!(db.end_group(true).len(), 2);

    db.begin_group();
    staged(db.stage_request(again));
    let flush = db.take_group().unwrap();
    if let Some(f) = flush {
        f.write().unwrap();
    }
    db.end_group(true);
    db.begin_group();
    staged(db.stage_request(mail));
    if let Some(f) = db.take_group().unwrap() {
        f.write().unwrap();
    }
    db.end_group(true);
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(2)));
}

#[test]
fn a_unique_key_repeated_inside_a_batch_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.command(&Term::Tuple(vec![
        Term::Atom("index".into()),
        Term::Atom("item".into()),
        Term::Atom("code".into()),
        Term::Bool(true),
    ]))
    .unwrap();
    let code = |n: i64| Request::Write {
        ops: vec![WriteOp::Put(id(n), [("code", Value::str("x"))].into_iter().collect())],
        relaxed: false,
        grants: Grants::default(),
    };
    db.begin_group();
    staged(db.stage_request(code(1)));
    match db.stage_request(code(2)) {
        Staging::Done(Err(_)) => {}
        _ => panic!("the second holder of the key must fail"),
    }
    if let Some(f) = db.take_group().unwrap() {
        f.write().unwrap();
    }
    assert_eq!(db.end_group(true).len(), 1);
    assert!(db.object(&id(2)).is_none());
}

/// Costo del lotto nel core rispetto al commit diretto, con scritture
/// buffered (nessun fsync): `cargo test --release -- --ignored --nocapture`.
#[test]
#[ignore]
fn group_overhead_against_direct_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE TYPE item PERSIST BUFFERED 60000 MS");
    let n = 200_000i64;
    let t = std::time::Instant::now();
    for k in 0..n {
        db.write(&[WriteOp::Put(id(k), [("v", Value::Int(k))].into_iter().collect())])
            .unwrap();
    }
    let direct = t.elapsed();
    let t = std::time::Instant::now();
    for k in 0..n {
        db.begin_group();
        staged(db.stage_request(put(n + k, k)));
        assert!(db.take_group().unwrap().is_none());
        db.end_group(true);
    }
    let grouped = t.elapsed();
    println!(
        "direct {:.2} µs/commit, group of one {:.2} µs/commit",
        direct.as_secs_f64() * 1e6 / n as f64,
        grouped.as_secs_f64() * 1e6 / n as f64
    );
}
