mod common;

use std::sync::Arc;

use common::*;
use entia_db_core::*;

fn get_ref(db: &mut Database, text: &str) -> Arc<ObjectSnapshot> {
    match run(db, text).output {
        Output::Ref(r) => r,
        other => panic!("expected a reference, got {other:?}"),
    }
}

#[test]
fn create_read_update_remove_delete() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let out = run(&mut db, r#"CREATE fleet("F1") WITH fuel = 10, note = null"#);
    assert_eq!(out.revision, 1);
    let out = run(&mut db, r#"GET fleet("F1")"#);
    assert_eq!(
        out.output,
        Output::Map(vec![("fuel".into(), Value::Int(10)), ("note".into(), Value::Null)])
    );
    run(&mut db, r#"UPDATE fleet("F1") SET fuel = 12, name = "Aurora""#);
    run(&mut db, r#"REMOVE fleet("F1").note"#);
    let out = run(&mut db, r#"GET fleet("F1") FIELDS fuel, note, name"#);
    assert_eq!(
        out.output,
        Output::Map(vec![
            ("fuel".into(), Value::Int(12)),
            ("name".into(), Value::Str("Aurora".into()))
        ]),
        "a removed field is absent, not null"
    );
    run(&mut db, r#"DELETE fleet("F1")"#);
    let err = db.execute_text(r#"GET fleet("F1")"#, Params::new()).unwrap_err();
    assert_eq!(err.code, "not_found");
    let err = db.execute_text(r#"DELETE fleet("F1")"#, Params::new()).unwrap_err();
    assert_eq!(err.code, "not_found");
    run(&mut db, r#"CREATE fleet("F1")"#);
    let err = db.execute_text(r#"CREATE fleet("F1")"#, Params::new()).unwrap_err();
    assert_eq!(err.code, "already_exists");
    // Stesso ID con tipo diverso: identità distinta.
    run(&mut db, r#"CREATE colony("F1")"#);
}

#[test]
fn no_op_actions_leave_revision_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        r#"ATOMIC CREATE fleet(1) WITH fuel = 5 JOIN fleet(1) TO group sector(1) END"#,
    );
    let rev = db.revision();
    let out = run(
        &mut db,
        r#"ATOMIC SET fleet(1).fuel TO 5 JOIN fleet(1) TO group sector(1) LEAVE fleet(1) FROM group sector(2) END"#,
    );
    assert!(!out.committed);
    assert_eq!(out.revision, rev);
    assert_eq!(db.revision(), rev);
    let _ = db
        .execute_text(r#"SET fleet(99).fuel TO 1"#, Params::new())
        .unwrap_err();
    assert_eq!(db.revision(), rev, "errors do not advance the revision");
    let out = run(&mut db, r#"EMIT "ping""#);
    assert!(out.committed, "an explicit event is a commit");
    assert_eq!(db.revision(), rev + 1);
}

#[test]
fn errors_roll_back_the_whole_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        r#"ATOMIC CREATE colony("A") WITH stock = 100 CREATE colony("B") WITH stock = "lots" END"#,
    );
    let err = db
        .execute_text(
            r#"ATOMIC
                DECREASE colony("A").stock BY 40
                INCREASE colony("B").stock BY 40
            END"#,
            Params::new(),
        )
        .unwrap_err();
    assert_eq!(err.code, "type_error");
    assert_eq!(err.position.unwrap().line, 3);
    let out = run(&mut db, r#"RETURN colony("A").stock"#);
    assert_eq!(value(&out), Value::Int(100));

    let err = db
        .execute_text(r#"INCREASE colony("A").stock BY 9223372036854775807"#, Params::new())
        .unwrap_err();
    assert_eq!(err.code, "overflow");
    let err = db
        .execute_text(r#"INCREASE colony("A").missing BY 1"#, Params::new())
        .unwrap_err();
    assert_eq!(err.code, "missing_field");
}

#[test]
fn statements_see_previous_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let out = run(
        &mut db,
        r#"ATOMIC
            CREATE fleet(1) WITH fuel = 10
            INCREASE fleet(1).fuel BY 5
            REQUIRE fleet(1).fuel = 15
            RETURN fleet(1).fuel * 2 AS double, fleet(1).id
        END"#,
    );
    assert_eq!(
        out.output,
        Output::Map(vec![("double".into(), Value::Int(30)), ("id".into(), Value::Int(1))])
    );
}

#[test]
fn params_are_checked() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    seed_atlas(&mut db);
    let plan = db.prepare_text(TRAVEL).unwrap();
    let base = || {
        params(vec![
            ("ship", obj("fleet", "F6")),
            ("cost", int(50)),
            ("from", int(12)),
            ("to", int(13)),
        ])
    };
    let mut missing = base();
    missing.remove("to");
    assert_eq!(db.execute(&plan, missing).unwrap_err().code, "missing_param");
    let mut extra = base();
    extra.insert("other".into(), int(1));
    assert_eq!(db.execute(&plan, extra).unwrap_err().code, "unknown_param");
    let mut wrong = base();
    wrong.insert("ship".into(), int(1));
    assert_eq!(db.execute(&plan, wrong).unwrap_err().code, "invalid_param");
    let mut zero = base();
    zero.insert("cost".into(), int(0));
    assert_eq!(db.execute(&plan, zero).unwrap_err().code, "requirement_failed");
    assert_eq!(db.revision(), 1);
}

#[test]
fn prepared_plan_is_reusable_and_bound_to_its_instance() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    seed_atlas(&mut db);
    let plan = db.prepare_text(TRAVEL).unwrap();
    let p = |from, to| {
        params(vec![
            ("ship", obj("fleet", "F6")),
            ("cost", int(50)),
            ("from", int(from)),
            ("to", int(to)),
        ])
    };
    assert_eq!(value(&db.execute(&plan, p(12, 13)).unwrap()), Value::Int(450));
    assert_eq!(value(&db.execute(&plan, p(13, 14)).unwrap()), Value::Int(400));
    let err = db.execute(&plan, p(13, 15)).unwrap_err();
    assert_eq!(err.code, "not_member");
    let err = db.execute(&plan, p(14, 14)).unwrap_err();
    assert_eq!(err.code, "same_group");

    let other_dir = tempfile::tempdir().unwrap();
    let mut other = open(&other_dir);
    assert_eq!(other.execute(&plan, p(14, 15)).unwrap_err().code, "foreign_plan");
}

#[test]
fn text_ast_and_plan_have_identical_effects() {
    let run_with = |prepare: &dyn Fn(&Database) -> Plan| {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(&dir);
        seed_atlas(&mut db);
        let plan = prepare(&db);
        let p = params(vec![
            ("ship", obj("fleet", "F6")),
            ("cost", int(50)),
            ("from", int(12)),
            ("to", int(13)),
        ]);
        let out = db.execute(&plan, p).unwrap();
        let bad = params(vec![
            ("ship", obj("fleet", "F6")),
            ("cost", int(5000)),
            ("from", int(13)),
            ("to", int(12)),
        ]);
        let err = db.execute(&plan, bad).unwrap_err();
        let state = db.object(&fleet_id("fleet", "F6")).cloned();
        (out.output, out.revision, err.code, state)
    };
    let text = run_with(&|db| db.prepare_text(TRAVEL).unwrap());
    let ast = run_with(&|db| {
        db.prepare(entia_db_core::parser::parse_action(TRAVEL).unwrap())
            .unwrap()
    });
    assert_eq!(text, ast);
}

#[test]
fn references_are_immutable_and_guard_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    seed_atlas(&mut db);
    let r42 = get_ref(&mut db, r#"GET REF fleet("F6") FIELDS fuel"#);
    assert_eq!(r42.fetch("fuel").unwrap(), Some(&Value::Int(500)));
    assert_eq!(r42.fetch("health").unwrap_err().code, "field_not_projected");
    assert!(r42.fields().get("health").is_none(), "projection is a compact copy");

    run(&mut db, r#"DECREASE fleet("F6").fuel BY 100"#);
    assert_eq!(
        r42.fetch("fuel").unwrap(),
        Some(&Value::Int(500)),
        "a reference never changes"
    );
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(400));

    let stale = params(vec![("ship", Param::Ref(r42.clone()))]);
    let err = db.execute_text("DECREASE $ship.fuel BY 1", stale).unwrap_err();
    assert_eq!(err.code, "revision_conflict");
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(400));

    // Anche in sola lettura un riferimento afferma la versione osservata:
    // non legge mai uno stato diverso da quello dello snapshot.
    let read = params(vec![("ship", Param::Ref(r42.clone()))]);
    assert_eq!(
        db.execute_text("RETURN $ship.fuel", read).unwrap_err().code,
        "revision_conflict"
    );
    let current = params(vec![("ship", Param::Object(r42.identity.clone()))]);
    assert_eq!(
        value(&db.execute_text("RETURN $ship.fuel", current).unwrap()),
        Value::Int(400)
    );

    let fresh = get_ref(&mut db, r#"GET REF fleet("F6")"#);
    let ok = params(vec![("ship", Param::Ref(fresh.clone()))]);
    let out = db
        .execute_text("ATOMIC DECREASE $ship.fuel BY 1 RETURN REF $ship FIELDS fuel END", ok)
        .unwrap();
    match out.output {
        Output::Ref(r) => {
            assert_eq!(r.fetch("fuel").unwrap(), Some(&Value::Int(399)));
            assert_eq!(r.version, out.revision);
        }
        other => panic!("{other:?}"),
    }

    // Due versioni diverse dello stesso oggetto nella stessa richiesta.
    let two = params(vec![("a", Param::Ref(fresh)), ("b", Param::Ref(r42))]);
    assert_eq!(
        db.execute_text("RETURN $a.fuel + $b.fuel AS total", two)
            .unwrap_err()
            .code,
        "revision_conflict"
    );
}

#[test]
fn delete_and_recreate_invalidates_old_references() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, r#"CREATE fleet(7) WITH fuel = 1"#);
    let old = get_ref(&mut db, "GET REF fleet(7)");
    run(&mut db, "DELETE fleet(7)");
    run(&mut db, r#"CREATE fleet(7) WITH fuel = 1"#);
    let err = db
        .execute_text("SET $s.fuel TO 2", params(vec![("s", Param::Ref(old))]))
        .unwrap_err();
    assert_eq!(err.code, "revision_conflict");
}

#[test]
fn only_one_writer_with_the_same_expected_version_wins() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, r#"CREATE colony("A") WITH stock = 100"#);
    let r = get_ref(&mut db, r#"GET REF colony("A")"#);
    let plan = db.prepare_text("DECREASE $c.stock BY 10").unwrap();
    let first = db.execute(&plan, params(vec![("c", Param::Ref(r.clone()))]));
    let second = db.execute(&plan, params(vec![("c", Param::Ref(r))]));
    assert!(first.is_ok());
    assert_eq!(second.unwrap_err().code, "revision_conflict");
    assert_eq!(value(&run(&mut db, r#"RETURN colony("A").stock"#)), Value::Int(90));
}

#[test]
fn validate_and_simulate_do_not_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    seed_atlas(&mut db);
    let (sub, _) = db
        .subscribe(
            Database::parse_watch("WATCH IN group sector(12)").unwrap(),
            Delivery::Delta,
            None,
        )
        .unwrap();
    let rev = db.revision();

    let v = db.execute_text(&format!("VALIDATE {TRAVEL}"), Params::new()).unwrap();
    match v.output {
        Output::Validation { params } => {
            let names: Vec<_> = params.iter().map(|(n, _)| n.as_str()).collect();
            assert_eq!(names, ["cost", "from", "ship", "to"]);
        }
        other => panic!("{other:?}"),
    }

    let p = || {
        params(vec![
            ("ship", obj("fleet", "F6")),
            ("cost", int(50)),
            ("from", int(12)),
            ("to", int(13)),
        ])
    };
    let sim = db.execute_text(&format!("SIMULATE {TRAVEL}"), p()).unwrap();
    assert!(sim.notifications.is_empty());
    match sim.output {
        Output::Simulation {
            result,
            changes,
            events,
            ..
        } => {
            assert_eq!(*result, Output::Value(Value::Int(450)));
            assert_eq!(changes.len(), 1);
            assert_eq!(events[0].name, "fleet_departed");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(db.revision(), rev);
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(500));

    // Lo stato cambia tra anteprima ed esecuzione: le condizioni vengono rivalutate.
    run(&mut db, r#"SET fleet("F6").fuel TO 20"#);
    assert_eq!(db.execute_text(TRAVEL, p()).unwrap_err().code, "requirement_failed");
    assert!(db.unsubscribe(sub));
}

#[test]
fn memberships_are_multiple_and_cleaned_up() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    seed_atlas(&mut db);
    let f6 = fleet_id("fleet", "F6");
    let sector12 = Group::new("sector", Key::Int(12));
    let mission5 = Group::new("mission", Key::Int(5));
    assert_eq!(db.members(&sector12), vec![f6.clone()]);
    run(&mut db, r#"LEAVE fleet("F6") FROM group sector(12)"#);
    assert!(db.members(&sector12).is_empty());
    assert_eq!(
        db.members(&mission5),
        vec![f6.clone()],
        "leaving one group keeps the others"
    );
    assert!(matches!(
        value(&run(&mut db, r#"RETURN fleet("F6") IN group mission(5)"#)),
        Value::Bool(true)
    ));
    run(&mut db, r#"DELETE fleet("F6")"#);
    assert!(db.members(&mission5).is_empty());
}

#[test]
fn reopen_preserves_committed_state() {
    let dir = tempfile::tempdir().unwrap();
    let (db_id, rev) = {
        let mut db = open(&dir);
        seed_atlas(&mut db);
        run(&mut db, r#"DECREASE fleet("F6").fuel BY 50"#);
        (db.db_id(), db.revision())
    };
    let mut db = open(&dir);
    assert_eq!(db.db_id(), db_id);
    assert_eq!(db.revision(), rev);
    assert_eq!(value(&run(&mut db, r#"RETURN fleet("F6").fuel"#)), Value::Int(450));
    assert_eq!(db.members(&Group::new("empire", Key::Str("A".into()))).len(), 1);
}

/// Processo figlio per la prova di arresto improvviso: scrive e termina
/// senza chiudere il database.
#[test]
#[ignore]
fn crash_child() {
    let Ok(path) = std::env::var("ENTIA_CRASH_PATH") else {
        return;
    };
    let mut db = Database::open(&path, Options::default()).unwrap();
    for i in 0..20 {
        run(&mut db, &format!("CREATE item({i}) WITH n = {i}"));
    }
    std::process::abort();
}

#[test]
fn reopen_after_abrupt_termination() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("crash.redb");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "crash_child", "--nocapture"])
        .env("ENTIA_CRASH_PATH", &path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(!status.success(), "the child must abort");
    let mut db = Database::open(&path, Options::default()).unwrap();
    assert_eq!(db.revision(), 20);
    assert_eq!(db.object_count(), 20);
    assert_eq!(value(&run(&mut db, "RETURN item(19).n")), Value::Int(19));
}

/// Generatore deterministico per le sequenze casuali.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

#[test]
fn group_index_matches_a_full_scan_after_random_commits_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let mut rng = Lcg(42);
    let mut db = open(&dir);
    for step in 0..400 {
        let id = rng.next(12);
        let g = rng.next(4);
        let text = match rng.next(6) {
            0 => format!("CREATE ship({id}) WITH hp = {}", rng.next(50)),
            1 => format!("DELETE ship({id})"),
            2 => format!("JOIN ship({id}) TO group fleet({g})"),
            3 => format!("LEAVE ship({id}) FROM group fleet({g})"),
            4 => format!("MOVE ship({id}) FROM group fleet({g}) TO group fleet({})", (g + 1) % 4),
            _ => format!("ATOMIC JOIN ship({id}) TO group fleet({g}) REQUIRE ship({id}).hp > 1000 END"),
        };
        let _ = db.execute_text(&text, Params::new());
        if step % 97 == 0 {
            drop(db);
            db = open(&dir);
        }
        for g in 0..4 {
            let group = Group::new("fleet", Key::Int(g));
            let indexed = db.members(&group);
            let scanned: Vec<Identity> = (0..12)
                .map(|i| Identity::new("ship", Key::Int(i)))
                .filter(|i| db.object(i).is_some_and(|r| r.groups.contains(&group)))
                .collect();
            assert_eq!(indexed, scanned, "step {step}: {text}");
        }
    }
}

#[test]
fn recreating_in_the_same_transaction_invalidates_old_references() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE fleet(1) WITH fuel = 500");
    let old = get_ref(&mut db, "GET REF fleet(1)");
    let out = run(&mut db, "ATOMIC DELETE fleet(1) CREATE fleet(1) WITH fuel = 500 END");
    assert!(out.committed, "a recreation is a change even with identical data");
    assert_ne!(db.object(&old.identity).unwrap().version, old.version);
    let err = db
        .execute_text("SET $s.fuel TO 1", params(vec![("s", Param::Ref(old))]))
        .unwrap_err();
    assert_eq!(err.code, "revision_conflict");
}

#[test]
fn integers_and_floats_compare_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let check = |db: &mut Database, expr: &str| value(&run(db, &format!("RETURN {expr}")));
    // 2^53 + 1 non è rappresentabile come float: non deve risultare uguale a 2^53.
    assert_eq!(
        check(&mut db, "9007199254740993 = 9007199254740992.0"),
        Value::Bool(false)
    );
    assert_eq!(
        check(&mut db, "9007199254740993 > 9007199254740992.0"),
        Value::Bool(true)
    );
    assert_eq!(
        check(&mut db, "9007199254740992 = 9007199254740992.0"),
        Value::Bool(true)
    );
    assert_eq!(
        check(&mut db, "9223372036854775807 < 9223372036854775808.0"),
        Value::Bool(true)
    );
    assert_eq!(
        check(&mut db, "-9223372036854775808 = -9223372036854775808.0"),
        Value::Bool(true)
    );
    assert_eq!(check(&mut db, "3 < 3.5"), Value::Bool(true));
    assert_eq!(check(&mut db, "-3 > -3.5"), Value::Bool(true));
    assert_eq!(check(&mut db, "2.5 > 2"), Value::Bool(true));
    assert_eq!(check(&mut db, "7 = 7.0"), Value::Bool(true));
}
