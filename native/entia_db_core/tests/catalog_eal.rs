//! `DEFINE EVENT`, `SHOW` ed `EXECUTE … WITH`.

mod common;
use common::*;
use entia_db_core::db::Info;
use entia_db_core::*;

fn define(db: &mut Database, name: &str, source: &str) {
    db.command(&Term::tuple(vec![
        Term::atom("define"),
        Term::str(name),
        Term::str(source),
    ]))
    .unwrap();
}

fn fails(db: &mut Database, text: &str, code: &str, hint: &str) {
    let revision = db.revision();
    let e = db.execute_text(text, Params::new()).expect_err(text);
    assert_eq!(e.code, code, "{text}: {e}");
    assert!(e.message.contains(hint), "{text}: {e}");
    assert_eq!(db.revision(), revision, "{text}");
}

fn show(db: &Database, what: &str) -> Vec<Vec<(&'static str, Info)>> {
    match db.show(&format!("SHOW {what}")).unwrap() {
        Output::Catalog(rows) => rows,
        other => panic!("expected a catalog, got {other:?}"),
    }
}

fn get<'a>(row: &'a [(&'static str, Info)], key: &str) -> &'a Info {
    &row.iter().find(|(k, _)| *k == key).unwrap().1
}

fn list(items: &[&str]) -> Info {
    Info::List(items.iter().map(|s| s.to_string()).collect())
}

fn map(items: &[(&str, &str)]) -> Info {
    Info::Map(items.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())
}

#[test]
fn a_declared_event_checks_its_fields() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "DEFINE EVENT ship_order WITH id integer, weight float, note string OPTIONAL",
    );
    for reopened in [false, true] {
        if reopened {
            drop(db);
            db = open(&dir);
        }
        for text in [
            "EMIT \"ship_order\" WITH id = 1, weight = 2.5",
            "EMIT ship_order WITH id = 1, weight = 2, note = \"x\"",
            "EMIT ship_order WITH id = 1, weight = 2, note = null",
            "EMIT anything WITH id = 1",
        ] {
            run(&mut db, text);
        }
        for (text, code, hint) in [
            ("EMIT ship_order WITH id = 1", "missing_field", "`weight`"),
            ("EMIT ship_order", "missing_field", "`id`"),
            (
                "EMIT ship_order WITH id = \"1\", weight = 1",
                "type_error",
                "must be integer",
            ),
            (
                "EMIT ship_order WITH id = 1.5, weight = 1",
                "type_error",
                "must be integer",
            ),
            ("EMIT ship_order WITH id = null, weight = 1", "type_error", "null"),
            (
                "EMIT ship_order WITH id = 1, weight = 1, idd = 2",
                "unknown_param",
                "no field `idd`",
            ),
            ("SIMULATE EMIT ship_order", "missing_field", "`id`"),
            ("SIMULATE DO EMIT ship_order END", "missing_field", "step 1"),
        ] {
            fails(&mut db, text, code, hint);
        }
    }
    // Anche fuori dal testo EAL.
    let op = db::WriteOp::Emit("ship_order".into(), Default::default());
    assert_eq!(db.write(&[op]).unwrap_err().code, "missing_field");
    run(&mut db, "DROP EVENT ship_order");
    run(&mut db, "EMIT ship_order");
    fails(&mut db, "DROP EVENT ship_order", "not_found", "not declared");
}

#[test]
fn strict_events_catch_a_misspelled_name() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE EVENT ship_order");
    run(&mut db, "DEFINE EVENTS STRICT");
    drop(db);
    let mut db = open(&dir);
    run(&mut db, "EMIT ship_order");
    fails(
        &mut db,
        "EMIT ship_oder",
        "unknown_event",
        "did you mean \"ship_order\"",
    );
    fails(&mut db, "EMIT other", "unknown_event", "not declared");
    fails(
        &mut db,
        "DEFINE RULE r ON EVENT \"ship_oder\" DO CREATE a(1) END",
        "unknown_event",
        "did you mean",
    );
    let mut fork = db.fork().unwrap();
    fails(&mut fork, "EMIT ship_oder", "unknown_event", "");
    run(&mut db, "DEFINE EVENTS OPEN");
    run(&mut db, "EMIT ship_oder");
    drop(db);
    run(&mut open(&dir), "EMIT ship_oder");
}

#[test]
fn event_definitions_are_checked() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    for (text, code, hint) in [
        ("DEFINE EVENT a WITH id", "syntax_error", "type of `id`"),
        ("DEFINE EVENT a WITH id int", "syntax_error", "integer"),
        ("DEFINE EVENT a WITH id integer, id string", "duplicate_argument", "id"),
        ("DEFINE EVENT", "syntax_error", "event name"),
        ("DEFINE EVENTS CLOSED", "syntax_error", "OPEN"),
        ("DEFINE EVENT a DEFINE EVENT b", "syntax_error", "end of input"),
    ] {
        fails(&mut db, text, code, hint);
    }
}

#[test]
fn execute_runs_an_action_inside_a_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "ATOMIC CREATE order(1) WITH n = 1 CREATE order(2) WITH n = 2 JOIN order(1) TO group g(1) JOIN order(2) TO group g(1) END");
    define(&mut db, "add", "ATOMIC INCREASE $order.n BY $by RETURN $order.n END");
    define(
        &mut db,
        "twice",
        "ATOMIC EXECUTE add WITH order = $order, by = 1 EXECUTE add WITH order = $order, by = 1 END",
    );
    define(&mut db, "loop", "EXECUTE loop");
    define(&mut db, "guard", "REQUIRE order(1).n > 100");

    assert_eq!(
        value(&run(&mut db, "EXECUTE add WITH order = order(1), by = 2 + 2")),
        Value::Int(5)
    );
    assert_eq!(
        value(&run(&mut db, "ATOMIC EXECUTE twice WITH order = order(2) END")),
        Value::Int(4)
    );
    // L'ultimo risultato è quello del blocco.
    assert_eq!(
        value(&run(
            &mut db,
            "ATOMIC EXECUTE add WITH order = order(1), by = 1 RETURN 0 END"
        )),
        Value::Int(0)
    );
    run(
        &mut db,
        "FOR EACH order $o IN group g(1) DO EXECUTE add WITH order = $o, by = $o.n END",
    );
    assert_eq!(value(&run(&mut db, "RETURN order(1).n")), Value::Int(12));
    assert_eq!(value(&run(&mut db, "RETURN order(2).n")), Value::Int(8));

    for (text, code, hint) in [
        ("EXECUTE add WITH order = order(1)", "missing_param", "needs `by`"),
        (
            "EXECUTE add WITH order = order(1), by = 1, x = 2",
            "unknown_param",
            "no parameter `x`",
        ),
        ("EXECUTE add WITH order = 1, by = 1", "invalid_param", "object"),
        (
            "EXECUTE add WITH order = order(1), by = order(2)",
            "invalid_param",
            "ordinary value",
        ),
        ("EXECUTE add WITH order = order(9), by = 1", "not_found", "action `add`"),
        ("EXECUTE nothing", "not_found", "unknown action `nothing`"),
        ("EXECUTE loop", "limit_exceeded", "nested"),
        (
            "ATOMIC CREATE order(3) EXECUTE guard END",
            "requirement_failed",
            "action `guard`",
        ),
        ("EXECUTE add WITH by = 1, by = 2", "duplicate_argument", "by"),
    ] {
        fails(&mut db, text, code, hint);
    }
    // Un parametro passa così com'è, valore od oggetto.
    let id = Param::Object(Identity::new("order", Key::Int(1)));
    let out = db
        .execute_text(
            "EXECUTE add WITH order = $o, by = $n",
            params(vec![("o", id), ("n", int(1))]),
        )
        .unwrap();
    assert_eq!(value(&out), Value::Int(13));
    // Una regola può chiamare un'azione senza cambiare il risultato altrui.
    run(
        &mut db,
        "DEFINE RULE bump ON EVENT \"bump\" DO EXECUTE add WITH order = order($event.id), by = 1 END",
    );
    assert_eq!(run(&mut db, "EMIT bump WITH id = 1").output, Output::None);
    assert_eq!(value(&run(&mut db, "RETURN order(1).n")), Value::Int(14));
}

/// Un'azione ridefinita fra la proposta e il commit si riesegue con quella nuova.
#[test]
fn a_redefined_action_is_not_stale() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    define(&mut db, "make", "CREATE a(1) WITH v = 1");
    let plan = db.prepare_text("EXECUTE make").unwrap();
    let db::Proposal::Commit(pending) = db.propose(&plan, Params::new(), &Grants::default()).unwrap() else {
        panic!("expected a commit")
    };
    define(&mut db, "make", "CREATE a(1) WITH v = 2");
    db.finish(&plan, pending, &Grants::default()).unwrap();
    assert_eq!(value(&run(&mut db, "RETURN a(1).v")), Value::Int(2));
}

#[test]
fn show_describes_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE order(1) WITH n = 1, note = null");
    run(&mut db, "CREATE order(2) WITH n = 2, note = \"x\"");
    run(&mut db, "DEFINE EVENT ship WITH id integer, note string OPTIONAL");
    run(
        &mut db,
        "DEFINE RULE go ON EVENT \"ship\" DO SET order($event.id).n TO 0 END",
    );
    run(
        &mut db,
        "DEFINE RULE old ON EVENT \"legacy\" AFTER COMMIT DO CREATE log($event.id) END",
    );
    run(&mut db, "DEFINE GROUP shop BY shop FOR order");
    run(&mut db, "DEFINE ACTOR clerk STATE desk END");
    define(&mut db, "add", "INCREASE $order.n BY $by");
    define(&mut db, "read", "GET order SCAN");

    let types = show(&db, "TYPES");
    assert_eq!(types.len(), 1);
    assert_eq!(get(&types[0], "objects"), &Info::Number(2));
    assert_eq!(get(&types[0], "fields"), &map(&[("n", "integer"), ("note", "string")]));
    let events = show(&db, "events;");
    assert_eq!(get(&events[0], "name"), &Info::Text("legacy".into()));
    assert_eq!(get(&events[0], "declared"), &Info::Bool(false));
    assert_eq!(
        get(&events[1], "fields"),
        &map(&[("id", "integer"), ("note", "string optional")])
    );
    assert_eq!(get(&events[1], "rules"), &list(&["go"]));
    let actions = show(&db, "ACTIONS");
    assert_eq!(
        get(&actions[0], "params"),
        &map(&[("by", "value"), ("order", "object")])
    );
    assert_eq!(get(&actions[0], "read_only"), &Info::Bool(false));
    assert_eq!(get(&actions[1], "read_only"), &Info::Bool(true));
    let rules = show(&db, "RULES");
    assert_eq!(get(&rules[0], "on"), &Info::Text("EVENT \"ship\"".into()));
    assert_eq!(get(&rules[1], "after_commit"), &Info::Bool(true));
    assert_eq!(get(&show(&db, "ACTORS")[0], "state"), &list(&["desk"]));
    assert_eq!(get(&show(&db, "GROUPS")[0], "types"), &list(&["order"]));
    for text in ["SHOW", "SHOW TABLES", "SHOW TYPES x"] {
        assert_eq!(
            db.execute_text(text, Params::new()).unwrap_err().code,
            "syntax_error",
            "{text}"
        );
    }
}
