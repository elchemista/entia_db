//! Confronta le notifiche indicizzate con il replay dagli archi storici.
mod common;

use common::*;
use entia_db_core::{subscription::Related, *};

fn watch(query: &str, outgoing: bool) -> WatchSpec {
    let mut spec = Database::parse_watch(query).unwrap();
    spec.related.push(Related {
        alias: "peer".into(),
        kind: "commander".into(),
        outgoing,
        fields: vec!["name".into(), "status".into()],
    });
    spec
}

fn metric(db: &Database, name: &str) -> u64 {
    db.diagnostics().iter().find(|(k, _)| *k == name).unwrap().1
}

const SEED: &str = r#"ATOMIC
    CREATE pilot(1) WITH name = "Ada", status = "resting"
    CREATE pilot(2) WITH name = "Max", status = "active"
    CREATE ship(1) WITH name = "Red", hp = 5
    JOIN ship(1) TO group sector(7)
    LINK ship(1) TO pilot(1) AS commander
END"#;

#[test]
fn shared_views_visit_each_affected_row_once_and_release_their_links() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, SEED);
    run(
        &mut db,
        r#"ATOMIC CREATE ship(2) WITH hp = 5 LINK ship(2) TO pilot(1) AS commander END"#,
    );
    let mut spec = watch("WATCH ship", true);
    let mut second = spec.related[0].clone();
    second.alias = "second".into();
    spec.related.push(second);
    let (a, _) = db.subscribe(spec.clone(), Delivery::Delta, None).unwrap();
    let (b, _) = db
        .subscribe(spec.clone(), Delivery::Delta, Some(db.revision()))
        .unwrap();
    assert_eq!(metric(&db, "related_objects"), 1);
    assert_eq!(metric(&db, "related_dependencies"), 2);
    assert!(run(&mut db, r#"SET pilot(2).name TO "Sam""#).notifications.is_empty());
    assert_eq!(metric(&db, "related_candidates"), 0);

    let out = run(&mut db, r#"ATOMIC SET pilot(1).name TO "Ann" SET ship(1).hp TO 6 END"#);
    assert_eq!(metric(&db, "related_candidates"), 1);
    assert_eq!(metric(&db, "related_rows"), 2);
    assert_eq!(out.notifications.len(), 2);
    assert_eq!(out.notifications[0].subscription, a);
    assert_eq!(out.notifications[1].subscription, b);
    assert_eq!(out.notifications[0].message, out.notifications[1].message);
    assert!(matches!(&out.notifications[0].message, Message::Delta {changes, ..} if changes.len() == 2));

    assert!(db.unsubscribe(a));
    assert!(!db.unsubscribe(a));
    let out = run(&mut db, "UNLINK ship(1) FROM pilot(1) AS commander");
    assert_eq!(out.notifications.len(), 1);
    assert_eq!(out.notifications[0].subscription, b);
    assert_eq!(metric(&db, "related_dependencies"), 1);
    assert!(db.unsubscribe(b));
    let (_, resync) = db.subscribe(spec, Delivery::Delta, Some(db.revision() + 1)).unwrap();
    assert_eq!(resync[0].message, Message::ResyncRequired);
    assert_eq!(metric(&db, "related_objects"), 0);
    assert_eq!(metric(&db, "related_dependencies"), 0);
}

#[test]
fn live_routing_matches_exhaustive_replay_after_each_graph_edit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, SEED);
    let mut selected = watch("WATCH ship IN group sector(7)", true);
    selected.filter = Some(("peer.status".into(), Value::str("active")));
    let mut local = watch("WATCH ship", true);
    local.filter = Some(("hp".into(), Value::Int(5)));
    let specs = [
        selected,
        local,
        watch("WATCH ship(1)", true),
        watch("WATCH pilot", false),
        watch("WATCH ship", false),
    ];
    let ids = specs
        .each_ref()
        .map(|s| db.subscribe(s.clone(), Delivery::Delta, Some(db.revision())).unwrap().0);

    for statement in [
        r#"SET pilot(1).status TO "active""#,
        "SET ship(1).hp TO 3",
        "MOVE ship(1) FROM group sector(7) TO group sector(8)",
        r#"SET pilot(1).name TO "Nick""#,
        "LINK ship(1) TO pilot(2) AS commander",
        r#"SET pilot(2).name TO "Vega""#,
        "ATOMIC UNLINK ship(1) FROM pilot(1) AS commander SET ship(1).hp TO 5 END",
        "MOVE ship(1) FROM group sector(8) TO group sector(7)",
        r#"ATOMIC SET ship(1).name TO "Blue" SET pilot(2).name TO "Ada" END"#,
        r#"ATOMIC CREATE ship(2) WITH name = "Gold" LINK ship(2) TO pilot(2) AS commander END"#,
        "LINK ship(2) TO ship(1) AS commander",
        "DELETE pilot(2)",
        r#"SET ship(1).name TO "Silver""#,
        "DELETE ship(2)",
        "DELETE ship(1)",
        r#"CREATE ship(1) WITH name = "Nova", hp = 5"#,
        "LINK ship(1) TO pilot(1) AS commander",
        "UNLINK ship(1) FROM pilot(1) AS commander",
    ] {
        let cursor = db.revision();
        let out = run(&mut db, statement);
        for (spec, id) in specs.iter().zip(ids) {
            let (temp, replay) = db.subscribe(spec.clone(), Delivery::Delta, Some(cursor)).unwrap();
            let live: Vec<_> = out
                .notifications
                .iter()
                .filter(|n| n.subscription == id)
                .map(|n| &n.message)
                .collect();
            let replay: Vec<_> = replay.iter().map(|n| &n.message).collect();
            assert_eq!(live, replay, "{statement} for {spec:?}");
            assert!(db.unsubscribe(temp));
        }
    }
    assert_eq!(metric(&db, "related_objects"), 0);
    assert_eq!(metric(&db, "related_dependencies"), 0);
}
