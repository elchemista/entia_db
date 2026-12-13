mod common;

use std::collections::BTreeMap;

use common::*;
use entia_db_core::*;

fn watch(db: &mut Database, text: &str, delivery: Delivery) -> (u64, Vec<Notification>) {
    db.subscribe(Database::parse_watch(text).unwrap(), delivery, None)
        .unwrap()
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()
}

fn travel_params() -> Params {
    params(vec![
        ("ship", obj("fleet", "F6")),
        ("cost", int(50)),
        ("from", int(12)),
        ("to", int(13)),
    ])
}

fn by_sub(notifications: Vec<Notification>) -> BTreeMap<u64, Vec<Message>> {
    let mut out: BTreeMap<u64, Vec<Message>> = BTreeMap::new();
    for n in notifications {
        out.entry(n.subscription).or_default().push(n.message);
    }
    out
}

#[test]
fn atlas_acceptance() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    seed_atlas(&mut db);
    let f6 = fleet_id("fleet", "F6");

    let reference = match run(&mut db, r#"GET REF fleet("F6") FIELDS fuel"#).output {
        Output::Ref(r) => r,
        other => panic!("{other:?}"),
    };
    let (s12, snap12) = watch(&mut db, "WATCH fleet IN group sector(12)", Delivery::Delta);
    let (s13, snap13) = watch(&mut db, "WATCH fleet IN group sector(13)", Delivery::Delta);
    let (sa, _) = watch(&mut db, r#"WATCH IN group empire("A") RETURN fuel"#, Delivery::Delta);
    let (shealth, _) = watch(&mut db, r#"WATCH fleet("F6") RETURN health"#, Delivery::Delta);
    let (sev, _) = watch(&mut db, r#"WATCH EVENTS "fleet_departed""#, Delivery::Delta);
    let cursor = db.revision();
    match &snap12[0].message {
        Message::Snapshot { rows, .. } => assert_eq!(rows.len(), 1),
        other => panic!("{other:?}"),
    }
    assert!(matches!(&snap13[0].message, Message::Snapshot { rows, .. } if rows.is_empty()));

    let plan = db.prepare_text(TRAVEL).unwrap();
    let out = db.execute(&plan, travel_params()).unwrap();
    assert_eq!(value(&out), Value::Int(450));
    let rev = out.revision;
    let msgs = by_sub(out.notifications);

    assert_eq!(
        msgs[&s12],
        vec![Message::Delta {
            revision: rev,
            changes: vec![RowChange::Exit { identity: f6.clone() }]
        }]
    );
    match &msgs[&s13][..] {
        [Message::Delta { revision, changes }] => {
            assert_eq!(*revision, rev);
            match &changes[..] {
                [RowChange::Enter {
                    identity,
                    payload: Payload::Fields(f),
                }] => {
                    assert_eq!(identity, &f6);
                    assert_eq!(f.get("fuel"), Some(&Value::Int(450)));
                    assert_eq!(f.get("status"), Some(&Value::Str("moving".into())));
                }
                other => panic!("{other:?}"),
            }
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        msgs[&sa],
        vec![Message::Delta {
            revision: rev,
            changes: vec![RowChange::Change {
                identity: f6.clone(),
                payload: Payload::Fields(fields(&[("fuel", Value::Int(450))])),
                removed: vec![],
            }]
        }]
    );
    assert!(!msgs.contains_key(&shealth), "health did not change");
    match &msgs[&sev][..] {
        [Message::Delta { revision, changes }] => {
            assert_eq!(*revision, rev);
            assert!(
                matches!(&changes[..], [RowChange::Event(e)] if e.name == "fleet_departed"
                && e.fields == vec![("fleet".into(), Value::Str("F6".into())), ("destination".into(), Value::Int(13))])
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(db.members(&Group::new("mission", Key::Int(5))), vec![f6.clone()]);
    assert_eq!(reference.fetch("fuel").unwrap(), Some(&Value::Int(500)));
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(450));

    // Il vecchio riferimento produce un conflitto senza effetti.
    let mut stale = travel_params();
    stale.insert("ship".into(), Param::Ref(reference));
    stale.insert("from".into(), int(13));
    stale.insert("to".into(), int(14));
    assert_eq!(db.execute(&plan, stale).unwrap_err().code, "revision_conflict");

    // Riferimento aggiornato ma origine errata: rollback anche del decremento.
    let fresh = match run(&mut db, r#"GET REF fleet("F6")"#).output {
        Output::Ref(r) => r,
        other => panic!("{other:?}"),
    };
    let mut wrong_origin = travel_params();
    wrong_origin.insert("ship".into(), Param::Ref(fresh));
    assert_eq!(db.execute(&plan, wrong_origin).unwrap_err().code, "not_member");
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(450));
    assert_eq!(db.revision(), rev);

    // L'anello contiene il viaggio, ma non le due transazioni fallite.
    let (_, replay) = db
        .subscribe(
            Database::parse_watch("WATCH fleet IN group sector(13)").unwrap(),
            Delivery::Delta,
            Some(cursor),
        )
        .unwrap();
    assert_eq!(replay.len(), 1, "exactly one confirmed transfer");
    assert!(matches!(&replay[0].message, Message::Delta { revision, changes }
        if *revision == rev && matches!(&changes[..], [RowChange::Enter { .. }])));

    drop(db);
    let mut db = open(&dir);
    assert_eq!(db.revision(), rev);
    assert_eq!(db.history_count(), 0);
    assert_eq!(db.members(&Group::new("sector", Key::Int(13))), vec![f6]);
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(450));
}

#[test]
fn predicate_fields_drive_enter_and_exit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        r#"ATOMIC CREATE fleet(1) WITH status = "idle", health = 80, fuel = 10 JOIN fleet(1) TO group sector(13) END"#,
    );
    let (sub, snap) = watch(
        &mut db,
        r#"WATCH fleet IN group sector(13) WHERE status = "moving" RETURN id, health ON ENTER, CHANGE, EXIT"#,
        Delivery::Delta,
    );
    assert!(matches!(&snap[0].message, Message::Snapshot { rows, .. } if rows.is_empty()));

    let out = run(&mut db, r#"SET fleet(1).status TO "moving""#);
    match &out.notifications[..] {
        [Notification {
            subscription,
            message: Message::Delta { changes, .. },
        }] => {
            assert_eq!(*subscription, sub);
            assert!(
                matches!(&changes[..], [RowChange::Enter { payload: Payload::Fields(f), .. }]
                if *f == fields(&[("health", Value::Int(80))]))
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(
        run(&mut db, "SET fleet(1).fuel TO 5").notifications.is_empty(),
        "fuel is invisible"
    );
    let out = run(&mut db, r#"SET fleet(1).status TO "idle""#);
    assert!(matches!(&out.notifications[0].message, Message::Delta { changes, .. }
        if matches!(&changes[..], [RowChange::Exit { .. }])));
}

#[test]
fn delivery_modes_share_revisions_and_replay_history() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        r#"ATOMIC CREATE fleet(1) WITH fuel = 10, tag = "x" JOIN fleet(1) TO group sector(1) END"#,
    );
    let cursor = db.revision();
    let (dsub, _) = watch(&mut db, "WATCH IN group sector(1)", Delivery::Delta);
    let (rsub, _) = watch(&mut db, "WATCH IN group sector(1)", Delivery::Reference);
    let (msub, _) = watch(&mut db, "WATCH IN group sector(1)", Delivery::Materialized);
    let out = run(&mut db, "ATOMIC SET fleet(1).fuel TO 9 REMOVE fleet(1).tag END");
    let msgs = by_sub(out.notifications);
    let rev = out.revision;
    let change_of = |m: &Vec<Message>| match &m[..] {
        [Message::Delta { revision, changes }] => {
            assert_eq!(*revision, rev);
            match &changes[..] {
                [RowChange::Change { payload, removed, .. }] => (payload.clone(), removed.clone()),
                other => panic!("{other:?}"),
            }
        }
        other => panic!("{other:?}"),
    };
    let (dp, dr) = change_of(&msgs[&dsub]);
    assert_eq!(dp, Payload::Fields(fields(&[("fuel", Value::Int(9))])));
    assert_eq!(dr, vec!["tag".to_string()]);
    let (mp, _) = change_of(&msgs[&msub]);
    assert_eq!(mp, Payload::Fields(fields(&[("fuel", Value::Int(9))])));
    let (rp, _) = change_of(&msgs[&rsub]);
    let Payload::Ref(r) = rp else { panic!() };
    assert_eq!((r.revision, r.version), (rev, rev));

    // Modifica ulteriore e cancellazione: il replay mostra lo stato storico.
    run(&mut db, "SET fleet(1).fuel TO 1");
    run(&mut db, "DELETE fleet(1)");
    let (_, replay) = db
        .subscribe(
            Database::parse_watch("WATCH IN group sector(1)").unwrap(),
            Delivery::Reference,
            Some(cursor),
        )
        .unwrap();
    assert_eq!(replay.len(), 3);
    match &replay[0].message {
        Message::Delta { changes, .. } => match &changes[..] {
            [RowChange::Change {
                payload: Payload::Ref(r),
                ..
            }] => {
                assert_eq!(r.fetch("fuel").unwrap(), Some(&Value::Int(9)));
            }
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
    assert!(matches!(&replay[2].message, Message::Delta { changes, .. }
        if matches!(&changes[..], [RowChange::Exit { .. }])));
}

#[test]
fn cursor_beyond_the_log_window_requires_resync() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(
        dir.path().join("db.redb"),
        Options {
            log_retention: 3,
            ..Options::default()
        },
    )
    .unwrap();
    run(&mut db, "CREATE item(1) WITH n = 0");
    for i in 1..=5 {
        run(&mut db, &format!("SET item(1).n TO {i}"));
    }
    assert_eq!(db.revision(), 6);
    assert_eq!(db.log_start(), 4);
    let spec = || Database::parse_watch("WATCH item(1)").unwrap();
    let (_, msgs) = db.subscribe(spec(), Delivery::Delta, Some(1)).unwrap();
    assert_eq!(
        msgs.iter().map(|n| &n.message).collect::<Vec<_>>(),
        vec![&Message::ResyncRequired]
    );
    assert_eq!(db.subscription_count(), 0);
    let (_, msgs) = db.subscribe(spec(), Delivery::Delta, Some(3)).unwrap();
    assert_eq!(msgs.len(), 3);
    let (_, msgs) = db.subscribe(spec(), Delivery::Delta, Some(99)).unwrap();
    assert_eq!(msgs[0].message, Message::ResyncRequired);

    // La revisione sopravvive alla riapertura, lo storico riparte vuoto.
    drop(db);
    let mut db = Database::open(
        dir.path().join("db.redb"),
        Options {
            log_retention: 3,
            ..Options::default()
        },
    )
    .unwrap();
    assert_eq!(db.log_start(), 7);
    let (_, msgs) = db.subscribe(spec(), Delivery::Delta, Some(5)).unwrap();
    assert_eq!(msgs[0].message, Message::ResyncRequired);
    assert_eq!(db.subscription_count(), 0);
    let (_, msgs) = db.subscribe(spec(), Delivery::Delta, Some(6)).unwrap();
    assert!(msgs.is_empty(), "already up to date");
    let next = run(&mut db, "INCREASE item(1).n BY 1");
    assert_eq!(next.notifications.len(), 1);
    assert_eq!(db.log_start(), 7);
    assert_eq!(db.history_count(), 1);
    let (_, msgs) = db.subscribe(spec(), Delivery::Delta, Some(6)).unwrap();
    assert_eq!(msgs[0].message, next.notifications[0].message);
}

#[test]
fn view_rebuilt_from_deltas_matches_a_fresh_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let (sub, first) = watch(
        &mut db,
        r#"WATCH ship IN group zone(1) WHERE alive = true RETURN hp"#,
        Delivery::Delta,
    );
    let mut view: BTreeMap<Identity, Fields> = BTreeMap::new();
    let apply = |m: &Message, view: &mut BTreeMap<Identity, Fields>| match m {
        Message::Snapshot { rows, .. } => {
            view.clear();
            for (i, p) in rows {
                let Payload::Fields(f) = p else { panic!() };
                view.insert(i.clone(), f.clone());
            }
        }
        Message::Delta { changes, .. } => {
            for c in changes {
                match c {
                    RowChange::Enter {
                        identity,
                        payload: Payload::Fields(f),
                    } => {
                        view.insert(identity.clone(), f.clone());
                    }
                    RowChange::Change {
                        identity,
                        payload: Payload::Fields(f),
                        removed,
                    } => {
                        let row = view.get_mut(identity).expect("change on a visible row");
                        row.extend(f.clone());
                        for r in removed {
                            row.remove(r);
                        }
                    }
                    RowChange::Exit { identity } => {
                        view.remove(identity);
                    }
                    other => panic!("{other:?}"),
                }
            }
        }
        Message::ResyncRequired => panic!("unexpected resync"),
    };
    apply(&first[0].message, &mut view);
    let mut x = 7u64;
    for _ in 0..300 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = (x >> 40) % 6;
        let text = match (x >> 20) % 7 {
            0 => format!("CREATE ship({id}) WITH hp = {}, alive = true", (x >> 8) % 100),
            1 => format!("DELETE ship({id})"),
            2 => format!("JOIN ship({id}) TO group zone(1)"),
            3 => format!("LEAVE ship({id}) FROM group zone(1)"),
            4 => format!("SET ship({id}).alive TO {}", (x >> 3).is_multiple_of(2)),
            5 => format!("REMOVE ship({id}).hp"),
            _ => format!("SET ship({id}).hp TO {}", (x >> 5) % 100),
        };
        if let Ok(out) = db.execute_text(&text, Params::new()) {
            for n in out.notifications.iter().filter(|n| n.subscription == sub) {
                apply(&n.message, &mut view);
            }
        }
        let (other, fresh) = watch(
            &mut db,
            r#"WATCH ship IN group zone(1) WHERE alive = true RETURN hp"#,
            Delivery::Delta,
        );
        let mut expected = BTreeMap::new();
        apply(&fresh[0].message, &mut expected);
        assert_eq!(view, expected, "after {text}");
        db.unsubscribe(other);
    }
}

#[test]
fn event_subscriptions_reject_options_they_cannot_apply() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    for text in [
        r#"WATCH EVENTS "ping" WHERE kind = 1"#,
        r#"WATCH EVENTS "ping" RETURN kind"#,
        r#"WATCH EVENTS ON ENTER"#,
    ] {
        let err = db
            .subscribe(Database::parse_watch(text).unwrap(), Delivery::Delta, None)
            .unwrap_err();
        assert_eq!(err.code, "invalid_selector", "{text}");
    }
    assert_eq!(db.subscription_count(), 0);
    assert!(db
        .subscribe(
            Database::parse_watch(r#"WATCH EVENTS "ping""#).unwrap(),
            Delivery::Delta,
            None
        )
        .is_ok());
}
