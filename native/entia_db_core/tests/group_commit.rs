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

fn action(db: &Database, text: &str) -> Request {
    let plan = std::sync::Arc::new(db.prepare_text(text).unwrap());
    let db::Proposal::Commit(pending) = db.propose(&plan, Params::new(), &Grants::default()).unwrap() else {
        panic!("expected a proposal")
    };
    Request::Action {
        plan,
        pending: Box::new(pending),
        grants: Grants::default(),
        expected: None,
    }
}

#[test]
fn three_dependent_revisions_one_write_and_a_failed_guard() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE item(1) WITH v = 0");
    let start = db.revision();
    let writes = metric(&db, "physical_writes");
    let [a, b, c] = std::array::from_fn(|_| {
        action(
            &db,
            r#"ATOMIC INCREASE item(1).v BY 1 EMIT "bump" WITH n = item(1).v RETURN item(1).v END"#,
        )
    });
    let guard = action(&db, "ATOMIC REQUIRE item(1).v = 0 SET item(1).v TO 99 END");
    db.begin_group();
    staged(db.stage_request(a));
    assert!(matches!(db.stage_request(guard), Staging::Done(Err(_))));
    staged(db.stage_request(b));
    staged(db.stage_request(c));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(0)));
    let out = db.end_group(true);
    assert_eq!(out.len(), 3);
    for (i, o) in out.iter().enumerate() {
        assert_eq!(o.revision, start + 1 + i as u64);
        assert_eq!(value(o), Value::Int(1 + i as i64));
    }
    assert_eq!(metric(&db, "physical_writes"), writes + 1);
    drop(db);
    let db = open(&dir);
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(3)));
}

fn points() -> WatchSpec {
    let mut spec = Database::parse_watch("WATCH item").unwrap();
    spec.selector = Selector::Group {
        ty: None,
        group: Group::new("\0aggregate", Key::Str("points".into())),
    };
    spec
}

fn total(db: &Database) -> Value {
    let rows = db.snapshot(points(), Delivery::Materialized).unwrap();
    let Payload::Fields(fields) = &rows[0].1 else { panic!() };
    fields.get("value").unwrap().clone()
}

#[test]
fn staged_aggregate_reversals_are_isolated_and_replayed_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(
        dir.path().join("db.redb"),
        Options {
            persistent_history: Some(true),
            ..Options::default()
        },
    )
    .unwrap();
    run(&mut db, "DEFINE GROUP team BY team_id FOR item");
    run(&mut db, "DEFINE AGGREGATE points SUM v OVER GROUP team(*)");
    run(&mut db, "CREATE item(1) WITH team_id = 1, v = 5");
    run(&mut db, "CREATE item(2) WITH team_id = 1, v = 5");
    let start = db.revision();
    for commit in [false, true] {
        let a = action(&db, "INCREASE item(1).v BY 1");
        let b = action(&db, "DECREASE item(2).v BY 1");
        db.begin_group();
        staged(db.stage_request(a));
        assert_eq!(total(&db), Value::Int(10));
        staged(db.stage_request(b));
        let flush = db.take_group().unwrap().expect("aggregate I/O must detach");
        assert_eq!(total(&db), Value::Int(10));
        if commit {
            flush.write().unwrap()
        } else {
            drop(flush)
        }
        assert_eq!(db.end_group(commit).len(), if commit { 2 } else { 0 });
        assert_eq!(total(&db), Value::Int(10));
    }
    drop(db);
    let mut db = open(&dir);
    assert_eq!(total(&db), Value::Int(10));
    let (_, events) = db.subscribe(points(), Delivery::Materialized, Some(start)).unwrap();
    assert_eq!(events.len(), 2);
    for (i, event) in events.iter().enumerate() {
        let Message::Delta { revision, changes } = &event.message else {
            panic!()
        };
        assert_eq!(*revision, start + i as u64 + 1);
        let RowChange::Change {
            payload: Payload::Fields(fields),
            ..
        } = &changes[0]
        else {
            panic!()
        };
        assert_eq!(fields.get("value"), Some(&Value::Int(11 - i as i64)));
    }
}

#[test]
fn keyed_membership_changes_are_visible_to_a_prepared_loop() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE GROUP team BY team_id FOR item");
    run(&mut db, "CREATE item(1) WITH team_id = 1, v = 5");
    run(&mut db, "CREATE item(2) WITH team_id = 2, v = 5");
    let inc = action(&db, "FOR EACH item $i IN group team(1) DO INCREASE $i.v BY 1 END");
    let add = action(&db, "SET item(2).team_id TO 1");
    db.begin_group();
    staged(db.stage_request(add));
    staged(db.stage_request(inc));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), 2);
    for n in 1..=2 {
        assert_eq!(db.object(&id(n)).unwrap().fields.get("v"), Some(&Value::Int(6)));
    }
}

#[test]
fn confirmed_but_unpublished_revisions_require_recovery() {
    for lost_ack in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(&dir);
        let start = db.revision();
        db.begin_group();
        staged(db.stage_request(put(1, 1)));
        staged(db.stage_request(put(1, 2)));
        db.take_group().unwrap().unwrap().write().unwrap();
        if lost_ack {
            assert!(db.end_group(false).is_empty());
            assert_eq!(
                db.write(&[WriteOp::Put(id(2), Fields::new())]).err().unwrap().code,
                "storage_uncertain"
            );
        }
        // Arresto deterministico dopo il commit redb e prima di publish().
        drop(db);
        let mut db = open(&dir);
        assert_eq!(db.revision(), start + 2);
        assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(2)));
        assert_eq!(
            db.write(&[WriteOp::Put(id(2), Fields::new())]).unwrap().revision,
            start + 3
        );
    }
}

#[test]
fn lease_transfer_waits_only_for_affected_owners_and_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE item(1) WITH v = 0");
    run(&mut db, "CREATE item(2) WITH v = 0");
    let token = db.claim_in(id(1), 60000, None, 7).unwrap();
    let mut change = put(1, 2);
    let Request::Write { grants, .. } = &mut change else {
        panic!()
    };
    grants.0.push((id(1), token.clone()));
    let actor = Term::Tuple(vec![
        Term::Atom("object".into()),
        Term::Atom("item".into()),
        Term::Int(1),
    ]);
    let claim = Term::Tuple(vec![
        Term::Atom("claim".into()),
        actor.clone(),
        Term::Int(60000),
        Term::Nil,
        Term::Int(7),
    ]);
    let release = Term::Tuple(vec![Term::Atom("release".into()), actor, Term::Str(token)]);
    let reset = |part| Term::Tuple(vec![Term::Atom("reset_partition".into()), Term::Int(part)]);
    db.begin_group();
    staged(db.stage_request(change));
    let flush = db.take_group().unwrap().unwrap();
    let worker = std::thread::spawn(move || flush.write());
    assert!(db.command_waits(&claim));
    assert!(db.command_waits(&release));
    assert!(db.command_waits(&reset(7)));
    assert_eq!(db.reset_partition(7).unwrap_err().code, "lease_busy");
    assert!(!db.command_waits(&reset(8)));
    assert!(db.claim_in(id(2), 60000, None, 8).is_ok());
    worker.join().unwrap().unwrap();
    assert!(db.claim_waits(&id(1)));
    db.end_group(true);
    assert!(!db.command_waits(&release));
    db.command(&release).unwrap();
    db.claim(id(1), 60000, None).unwrap();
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
    staged(db.stage_request(put(1, 7)));
    staged(db.stage_request(code(2)));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), 3);
    assert_eq!(db.object(&id(2)).unwrap().fields.get("code"), Some(&Value::str("x")));
}

// Lo storage di prova inietta i guasti nel percorso detached effettivo.
// La transazione e la riapertura usano il vero file redb.
struct Fault {
    inner: Box<dyn store::Storage>,
    after: bool,
}

impl store::Storage for Fault {
    fn load(&mut self) -> Result<store::Loaded> {
        self.inner.load()
    }
    fn commit(&mut self, rev: u64, changes: &[Change]) -> Result<()> {
        self.inner.commit(rev, changes)
    }
    fn commit_reserved(
        &mut self,
        rev: u64,
        reserved: u64,
        changes: &[Change],
        edits: &db::catalog::Edits,
    ) -> Result<()> {
        if !self.after {
            return Err(Error::storage("injected before write"));
        }
        self.inner.commit_reserved(rev, reserved, changes, edits)?;
        Err(Error::new("storage_uncertain", Phase::Storage, "injected after commit"))
    }
    fn detach(&self) -> Option<Box<dyn store::Storage>> {
        Some(Box::new(Self {
            inner: self.inner.detach()?,
            after: self.after,
        }))
    }
}

#[test]
fn injected_storage_error_before_write_and_after_physical_commit() {
    for after in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let storage = store::RedbStorage::open(dir.path().join("db.redb")).unwrap();
        let mut db = Database::with_storage(
            Box::new(Fault {
                inner: Box::new(storage),
                after,
            }),
            Options::default(),
        )
        .unwrap();
        let start = db.revision();
        db.begin_group();
        staged(db.stage_request(put(1, 1)));
        staged(db.stage_request(put(1, 2)));
        let failure = db.take_group().unwrap().unwrap().write().unwrap_err();
        assert_eq!(failure.code == "storage_uncertain", after);
        assert!(db.end_group(false).is_empty());
        assert_eq!(db.revision(), start);
        assert_eq!(db.check_storage().is_err(), after);
        if after {
            assert_eq!(db.flush().err().unwrap().code, "storage_uncertain");
            assert_eq!(db.claim(id(1), 100, None).err().unwrap().code, "storage_uncertain");
        }
        drop(db);
        let db = open(&dir);
        assert_eq!(db.revision(), start + if after { 2 } else { 0 });
        assert_eq!(db.object(&id(1)).is_some(), after);
    }
}

#[test]
fn three_sends_and_one_ack_share_the_same_catalog_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE item(1) WITH v = 0");
    let token = db.claim(id(1), 60000, None).unwrap();
    let start = db.revision();
    let ack = || Request::Write {
        ops: vec![WriteOp::Ack(id(1), start + 1)],
        relaxed: false,
        grants: Grants(vec![(id(1), token.clone())]),
    };
    db.begin_group();
    for i in 1..=3 {
        staged(db.stage_request(Request::Write {
            ops: vec![WriteOp::Send(id(1), format!("m{i}"), Fields::new(), 0)],
            relaxed: false,
            grants: Grants::default(),
        }));
    }
    staged(db.stage_request(ack()));
    assert!(matches!(db.stage_request(ack()), Staging::Done(Err(_))));
    assert!(db.claim_waits(&id(1)));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), 4);
    drop(db);
    let mut db = open(&dir);
    let token = db.claim_in(id(1), 60000, None, 3).unwrap();
    for i in 2..=3 {
        let (ready, _) = db.take_ready(3, 10);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, format!("m{i}"));
        assert_eq!(ready[0].seq, start + i);
        db.write_with(
            &[WriteOp::Ack(id(1), ready[0].seq)],
            false,
            &Grants(vec![(id(1), token.clone())]),
        )
        .unwrap();
    }
    assert!(db.take_ready(3, 10).0.is_empty());
}

#[test]
fn transfer_fences_old_and_new_actor_during_io() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE GROUP team BY team_id FOR item");
    run(&mut db, "DEFINE ACTOR org OWNS GROUP team MAILBOX DURABLE END");
    run(&mut db, "CREATE item(1) WITH team_id = 1");
    let actor = |key| db::actor_identity("org", Key::Int(key));
    let token = db.claim(actor(1), 60000, None).unwrap();
    db.begin_group();
    staged(db.stage_request(Request::Write {
        ops: vec![WriteOp::Patch(
            id(1),
            [("team_id", Value::Int(2))].into_iter().collect(),
        )],
        relaxed: false,
        grants: Grants(vec![(actor(1), token)]),
    }));
    let flush = db.take_group().unwrap().unwrap();
    assert!(db.claim_waits(&actor(1)));
    assert!(db.claim_waits(&actor(2)));
    assert_eq!(db.claim(actor(2), 60000, None).unwrap_err().code, "lease_busy");
    db.claim(actor(3), 60000, None).unwrap();
    assert_eq!(db.owner_of(&id(1)).unwrap(), Some(actor(1)));
    flush.write().unwrap();
    db.end_group(true);
    db.claim(actor(2), 60000, None).unwrap();
    assert_eq!(db.owner_of(&id(1)).unwrap(), Some(actor(2)));
}

#[test]
fn rejected_downgrade_restores_just_its_aggregate_contribution() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(
        dir.path().join("db.redb"),
        Options {
            persistent_history: Some(true),
            ..Options::default()
        },
    )
    .unwrap();
    run(&mut db, "DEFINE GROUP transient PERSIST MEMORY OVERRIDE");
    run(&mut db, "DEFINE GROUP team BY team_id FOR item");
    run(&mut db, "DEFINE AGGREGATE points SUM v OVER GROUP team(*)");
    run(&mut db, "CREATE item(1) WITH team_id = 1, v = 10");
    let send = action(&db, r#"ATOMIC INCREASE item(1).v BY 1 SEND "receipt" TO item(1) END"#);
    let invalid = action(&db, "ATOMIC SET item(1).v TO 90 JOIN item(1) TO group transient(1) END");
    let inc = action(&db, "INCREASE item(1).v BY 1");
    db.begin_group();
    staged(db.stage_request(send));
    let Staging::Done(Err(error)) = db.stage_request(invalid) else {
        panic!("pending mail requires durable state")
    };
    assert_eq!(error.code, "mixed_persistence");
    staged(db.stage_request(inc));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), 2);
    assert_eq!(total(&db), Value::Int(12));
    assert_eq!(metric(&db, "queued_messages"), 1);
    drop(db);
    let db = open(&dir);
    assert_eq!(total(&db), Value::Int(12));
    assert_eq!(metric(&db, "queued_messages"), 1);
}

#[test]
fn lease_expiry_during_detached_write_does_not_expose_an_old_version_to_a_new_owner() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE item(1) WITH v = 1");
    let token = db.claim(id(1), 60000, None).unwrap();
    db.begin_group();
    staged(db.stage_request(Request::Write {
        ops: vec![WriteOp::Patch(id(1), [("v", Value::Int(2))].into_iter().collect())],
        relaxed: false,
        grants: Grants::one(id(1), token.clone()),
    }));
    let flush = db.take_group().unwrap().unwrap();
    // Scadenza immediata dopo la validazione, senza dipendere da uno sleep.
    db.claim(id(1), 0, Some(&token)).unwrap();
    assert_eq!(db.claim(id(1), 60000, None).unwrap_err().code, "lease_busy");
    flush.write().unwrap();
    assert_eq!(db.claim(id(1), 60000, None).unwrap_err().code, "lease_busy");
    db.end_group(true);
    let next = db.claim(id(1), 60000, None).unwrap();
    assert_ne!(token, next);
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(2)));
}

#[test]
fn exact_flush_replaces_the_prior_revision_reservation_even_after_a_group() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE TYPE item PERSIST BUFFERED 60000 MS");
    db.begin_group();
    staged(db.stage_request(put(1, 1)));
    if let Some(flush) = db.take_group().unwrap() {
        flush.write().unwrap();
    }
    db.end_group(true);
    db.flush().unwrap();
    db.begin_group();
    staged(db.stage_request(put(1, 2)));
    if let Some(flush) = db.take_group().unwrap() {
        flush.write().unwrap();
    }
    let rev = db.end_group(true)[0].revision;
    drop(db);
    let db = open(&dir);
    assert!(db.revision() >= rev);
}

#[test]
fn scheduled_work_can_be_cancelled_before_physical_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE item(1) WITH v = 0");
    db.command(&Term::Tuple(vec![
        Term::Atom("define".into()),
        Term::Atom("post".into()),
        Term::Str("INCREASE item(1).v BY 1".into()),
    ]))
    .unwrap();
    let schedule = action(
        &db,
        r#"SCHEDULE ACTION post FOR item(1) AFTER 60000 MILLISECONDS KEY "run""#,
    );
    let cancel = action(&db, r#"CANCEL SCHEDULE "run""#);
    db.begin_group();
    staged(db.stage_request(schedule));
    staged(db.stage_request(cancel));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), 2);
    assert!(db.schedules().is_empty());
    drop(db);
    assert!(open(&dir).schedules().is_empty());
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

#[test]
fn relational_routes_change_only_when_each_revision_is_published() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "ATOMIC CREATE ship(1) WITH hp = 5 CREATE pilot(1) WITH v = 1 CREATE pilot(2) WITH v = 2 LINK ship(1) TO pilot(1) AS commander END");
    let mut spec = Database::parse_watch("WATCH ship").unwrap();
    spec.related.push(subscription::Related {
        alias: "leader".into(),
        kind: "commander".into(),
        outgoing: true,
        fields: vec!["v".into()],
    });
    db.subscribe(spec, Delivery::Delta, None).unwrap();
    let switch = "ATOMIC UNLINK ship(1) FROM pilot(1) AS commander LINK ship(1) TO pilot(2) AS commander END";
    let sim = run(&mut db, &format!("SIMULATE {switch}"));
    assert!(matches!(sim.output, Output::Simulation { subscriptions: 1, .. }));
    let req = action(&db, switch);
    db.begin_group();
    staged(db.stage_request(req));
    drop(db.take_group().unwrap().unwrap());
    assert!(db.end_group(false).is_empty());
    assert_eq!(metric(&db, "related_candidates"), 0);
    assert_eq!(run(&mut db, "SET pilot(1).v TO 3").notifications.len(), 1);
    assert!(run(&mut db, "SET pilot(2).v TO 4").notifications.is_empty());

    let requests = [switch, "SET pilot(2).v TO 5", "SET pilot(1).v TO 6"].map(|s| action(&db, s));
    db.begin_group();
    for req in requests {
        staged(db.stage_request(req));
    }
    db.take_group().unwrap().unwrap().write().unwrap();
    let outcomes = db.end_group(true);
    assert_eq!(
        outcomes.iter().map(|o| o.notifications.len()).collect::<Vec<_>>(),
        [1, 1, 0]
    );
    assert_eq!(metric(&db, "related_candidates"), 3);
    assert_eq!(metric(&db, "related_dependencies"), 1);
}

#[test]
fn ephemeral_state_mail_and_deadline_share_the_batch_overlay() {
    use entia_db_core::db::actor_identity;
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE ACTOR session STATE item EPHEMERAL 1 MINUTES END");
    let actor = actor_identity("session", Key::Int(7));
    let write = |op| Request::Write {
        ops: vec![op],
        relaxed: false,
        grants: Grants::default(),
    };
    let send = |name: &str| write(WriteOp::Send(actor.clone(), name.into(), Fields::new(), 0));

    db.begin_group();
    staged(db.stage_request(put(7, 1)));
    staged(db.stage_request(send("old")));
    staged(db.stage_request(write(WriteOp::Delete(id(7)))));
    assert!(matches!(db.stage_request(send("missing")), Staging::Done(Err(_))));
    staged(db.stage_request(put(7, 2)));
    staged(db.stage_request(send("new")));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), 5);
    drop(db);

    let mut db = open(&dir);
    db.claim(actor.clone(), 30_000, None).unwrap();
    let (ready, _) = db.take_ready(0, 10);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "new");
    assert!(db.action_delay().is_some());
}

#[test]
fn scheduled_work_cannot_follow_an_ephemeral_key_to_another_instance() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE ACTOR session STATE item EPHEMERAL 1 MINUTES END");
    run(&mut db, "CREATE item(1) WITH v = 1");
    run(&mut db, "CREATE item(2) WITH v = 2");
    db.command(&Term::Tuple(vec![
        Term::Atom("define".into()),
        Term::Atom("touch".into()),
        Term::Str("SET $self.v TO 3".into()),
    ]))
    .unwrap();
    run(
        &mut db,
        r#"SCHEDULE ACTION touch FOR item(1) AFTER 5 SECONDS KEY "one""#,
    );
    run(
        &mut db,
        r#"SCHEDULE ACTION touch FOR item(1) AFTER 5 SECONDS KEY "two""#,
    );
    run(
        &mut db,
        r#"SCHEDULE ACTION touch FOR item(2) AFTER 5 SECONDS KEY "two""#,
    );
    drop(db);
    let mut db = open(&dir);
    db.write(&[WriteOp::Delete(id(1)), WriteOp::Put(id(1), Fields::new())])
        .unwrap();
    assert_eq!(db.schedules().len(), 1);
    assert_eq!(db.schedules()[0].0, "two");
    db.claim(entia_db_core::db::actor_identity("session", Key::Int(1)), 30_000, None)
        .unwrap();
    db.write(&[WriteOp::Delete(id(2))]).unwrap();
    assert!(db.schedules().is_empty());
}

#[test]
fn event_expiry_revalidates_unchanged_fields_and_staged_instances() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        r#"DEFINE ACTOR session STATE item EPHEMERAL UNTIL EVENT "done" BY job END"#,
    );
    run(&mut db, "CREATE item(1) WITH v = 7");
    let field_event = action(&db, r#"EMIT "clear" WITH job = 1"#);
    let actor_event = action(&db, r#"EMIT "done" WITH job = 2"#);
    // Nessun cambiamento del valore o della versione del record.
    let version = db.object(&id(1)).unwrap().version;
    db.command(&Term::tuple(vec![
        Term::atom("temporary"),
        Term::tuple(vec![Term::atom("object"), Term::atom("item"), Term::Int(1)]),
        Term::atom("v"),
        Term::Int(7),
        Term::tuple(vec![Term::atom("event"), Term::str("clear"), Term::atom("job")]),
    ]))
    .unwrap();
    assert_eq!(db.object(&id(1)).unwrap().version, version);
    assert_eq!(db.action_delay(), None);
    db.begin_group();
    staged(db.stage_request(put(2, 8)));
    staged(db.stage_request(actor_event));
    staged(db.stage_request(field_event));
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), 3);
    drop(db);
    let db = open(&dir);
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), None);
    assert!(db.object(&id(2)).is_none());
    assert_eq!(db.action_delay(), None);
}

#[test]
fn replacing_a_temporary_field_in_the_batch_cancels_the_old_event() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE item(1) WITH v = 1");
    db.command(&Term::tuple(vec![
        Term::atom("temporary"),
        Term::tuple(vec![Term::atom("object"), Term::atom("item"), Term::Int(1)]),
        Term::atom("v"),
        Term::Int(1),
        Term::tuple(vec![Term::atom("event"), Term::str("clear"), Term::atom("job")]),
    ]))
    .unwrap();
    let old = action(&db, r#"EMIT "clear" WITH job = 1"#);
    db.begin_group();
    staged(db.stage_request(put(1, 2)));
    staged(db.stage_request(old));
    db.take_group().unwrap().unwrap().write().unwrap();
    db.end_group(true);
    assert_eq!(db.object(&id(1)).unwrap().fields.get("v"), Some(&Value::Int(2)));
}

#[test]
fn a_poisoned_database_refuses_work_and_publishes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.write(&[WriteOp::Put(id(1), [("v", Value::Int(1))].into_iter().collect())])
        .unwrap();
    db.begin_group();
    db.poison();
    assert_eq!(db.take_group().err().unwrap().code, "storage_uncertain");
    assert!(db.end_group(false).is_empty());
    assert_eq!(
        db.write(&[WriteOp::Delete(id(1))]).err().unwrap().code,
        "storage_uncertain"
    );
}
