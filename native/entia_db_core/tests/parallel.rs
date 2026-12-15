//! Esecuzione ottimistica in parallelo e notifiche condivise.

mod common;

use std::sync::{Arc, RwLock};

use common::*;
use entia_db_core::db::Proposal;
use entia_db_core::*;

fn counter(db: &Database, id: i64) -> Value {
    db.object(&Identity::new("counter", Key::Int(id)))
        .unwrap()
        .fields
        .get("n")
        .cloned()
        .unwrap()
}

fn pending(db: &Database, plan: &Plan, params: Params) -> entia_db_core::db::PendingCommit {
    match db.propose(plan, params, &Grants::default()).unwrap() {
        Proposal::Commit(p) => p,
        Proposal::Done(o) => panic!("expected a commit, got {o:?}"),
    }
}

#[test]
fn a_stale_proposal_is_executed_again_without_losing_updates() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE counter(1) WITH n = 0");
    let plan = db
        .prepare_text("ATOMIC INCREASE counter(1).n BY 1 RETURN counter(1).n END")
        .unwrap();
    let stale = pending(&db, &plan, Params::new());
    run(&mut db, "INCREASE counter(1).n BY 10");
    let out = db.finish(&plan, stale, &Grants::default()).unwrap();
    assert_eq!(value(&out), Value::Int(11), "re-executed on the committed state");
    assert_eq!(counter(&db, 1), Value::Int(11));
}

#[test]
fn a_proposal_on_untouched_objects_commits_as_is() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "ATOMIC CREATE counter(1) WITH n = 0 CREATE counter(2) WITH n = 0 END",
    );
    let plan = db.prepare_text("INCREASE counter(1).n BY 1").unwrap();
    let p = pending(&db, &plan, Params::new());
    run(&mut db, "INCREASE counter(2).n BY 5");
    db.finish(&plan, p, &Grants::default()).unwrap();
    assert_eq!((counter(&db, 1), counter(&db, 2)), (Value::Int(1), Value::Int(5)));
}

#[test]
fn a_catalog_change_between_proposal_and_commit_is_honoured() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let plan = db.prepare_text("CREATE item(1) WITH stock = 3").unwrap();
    let p = pending(&db, &plan, Params::new());
    db.catalog_text("DEFINE RULE mark ON item CREATE DO SET $self.marked TO true END")
        .unwrap();
    db.finish(&plan, p, &Grants::default()).unwrap();
    let item = db.object(&Identity::new("item", Key::Int(1))).unwrap();
    assert_eq!(item.fields.get("marked"), Some(&Value::Bool(true)));
}

#[test]
fn read_only_actions_finish_during_the_proposal() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE counter(1) WITH n = 7");
    let rev = db.revision();
    for text in [
        "RETURN counter(1).n",
        "SIMULATE INCREASE counter(1).n BY 1",
        "VALIDATE RETURN $x",
    ] {
        let plan = db.prepare_text(text).unwrap();
        assert!(
            matches!(
                db.propose(&plan, Params::new(), &Grants::default()).unwrap(),
                Proposal::Done(_)
            ),
            "{text}"
        );
    }
    assert_eq!(db.revision(), rev);
}

#[test]
fn parallel_writers_on_one_object_are_serializable() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    // Senza fsync per commit: la prova misura la concorrenza, non il disco.
    run(&mut db, "CREATE counter(0) WITH n = 0");
    let plan = Arc::new(db.prepare_text("INCREASE counter(0).n BY 1").unwrap());
    let db = Arc::new(RwLock::new(db));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (db, plan) = (Arc::clone(&db), Arc::clone(&plan));
            std::thread::spawn(move || {
                for _ in 0..50 {
                    let proposal = db
                        .read()
                        .unwrap()
                        .propose(&plan, Params::new(), &Grants::default())
                        .unwrap();
                    if let Proposal::Commit(p) = proposal {
                        db.write().unwrap().finish(&plan, p, &Grants::default()).unwrap();
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let db = db.read().unwrap();
    assert_eq!(counter(&db, 0), Value::Int(400), "no lost update");
}

#[test]
fn identical_subscriptions_share_one_computed_payload() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE doc(1) WITH n = 0, body = \"x\"");
    let watch = |db: &mut Database, text: &str, delivery| {
        db.subscribe(Database::parse_watch(text).unwrap(), delivery, None)
            .unwrap()
            .0
    };
    let mut same = Vec::new();
    for _ in 0..50 {
        same.push(watch(&mut db, "WATCH doc(1) RETURN n", Delivery::Reference));
    }
    let other = watch(&mut db, "WATCH doc(1) RETURN body", Delivery::Reference);
    let out = run(&mut db, "SET doc(1).n TO 1");
    let ids: Vec<u64> = out.notifications.iter().map(|n| n.subscription).collect();
    assert_eq!(ids, same, "ascending subscription order, unrelated projection silent");
    assert!(!ids.contains(&other));
    let refs: Vec<Arc<ObjectSnapshot>> = out
        .notifications
        .iter()
        .map(|n| match &n.message {
            Message::Delta { changes, .. } => match &changes[..] {
                [RowChange::Change {
                    payload: Payload::Ref(r),
                    ..
                }] => Arc::clone(r),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(
        refs.windows(2).all(|w| Arc::ptr_eq(&w[0], &w[1])),
        "one snapshot for all 50"
    );
}

#[test]
fn many_distinct_subscriptions_keep_their_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE doc(1) WITH n = 0");
    let mut expected = Vec::new();
    for i in 0..300 {
        // Filtri diversi: 300 gruppi distinti, calcolati in parallelo.
        let spec = Database::parse_watch(&format!(
            "WATCH doc(1) WHERE n = 1 RETURN n ON ENTER{}",
            if i % 2 == 0 { ", CHANGE" } else { "" }
        ))
        .unwrap();
        let mut spec = spec;
        spec.fields = Some(vec!["n".into(), format!("f{i}")]);
        let (id, _) = db.subscribe(spec, Delivery::Delta, None).unwrap();
        expected.push(id);
    }
    let out = run(&mut db, "SET doc(1).n TO 1");
    let ids: Vec<u64> = out.notifications.iter().map(|n| n.subscription).collect();
    assert_eq!(ids, expected);
}
