//! `DEFINE EVENT`, `SHOW` ed `EXECUTE … WITH`.

mod common;
use common::*;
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

fn show(db: &Database, what: &str) -> String {
    match db.show(what, Params::new()).unwrap_or_else(|e| panic!("{what}: {e}")) {
        Output::Value(Value::Str(text)) => text.to_string(),
        other => panic!("expected text, got {other:?}"),
    }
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

    assert_eq!(
        show(&db, "SHOW TYPES"),
        "GET order LIMIT 10  -- 2 objects: n integer, note string"
    );
    assert_eq!(
        show(&db, "show events;"),
        format!(
            "{:55}  -- answered by old; fields not declared\n{}  -- answered by go",
            "EMIT legacy", "DEFINE EVENT ship WITH id integer, note string OPTIONAL"
        )
    );
    assert_eq!(
        show(&db, "SHOW ACTIONS"),
        "EXECUTE add WITH by = $by, order = $order  -- by: value, order: object\n\
         EXECUTE read                               -- only reads"
    );
    assert!(show(&db, "SHOW RULES").starts_with("DEFINE RULE go ON EVENT \"ship\" DO SET"));
    assert_eq!(show(&db, "SHOW GROUPS"), "DEFINE GROUP shop BY shop FOR order");
    assert_eq!(show(&db, "SHOW ACTORS"), "SHOW ACTOR clerk  -- not described");
    for text in [
        "SHOW",
        "SHOW TABLES",
        "SHOW TYPES x",
        "SHOW ACTOR",
        "TRACE",
        "TRACE a b",
        "SHOW ACTOR a(",
    ] {
        assert_eq!(
            db.execute_text(text, Params::new()).unwrap_err().code,
            "syntax_error",
            "{text}"
        );
    }
}

/// Azienda, magazziniere e task: relazioni ed effetti, senza il come.
const COMPANY: &str = r#"DESCRIBE ACTOR azienda "Riceve ordini e organizza il lavoro"
  RELATION impiega MANY magazziniere BY azienda_id
  ON ordine_ricevuto EFFECT "crea un task e lo assegna" THEN task_assegnato TO magazziniere
  ON task_completato EFFECT "chiude l'ordine"
END"#;
const WORKER: &str = r#"DESCRIBE ACTOR magazziniere "Prepara gli ordini"
  RELATION lavora_per ONE azienda BY azienda_id
  RELATION esegue MANY task BY magazziniere_id
  RELATION usa ONE carrello
  ON task_assegnato EFFECT "prepara la merce" THEN task_completato TO azienda, merce_pronta
END"#;

fn warehouse(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    run(&mut db, COMPANY);
    run(&mut db, WORKER);
    db
}

#[test]
fn actors_are_described_in_eal() {
    let dir = tempfile::tempdir().unwrap();
    drop(warehouse(&dir));
    let mut db = open(&dir);
    assert_eq!(
        show(&db, "SHOW ACTORS"),
        "SHOW ACTOR azienda       -- Riceve ordini e organizza il lavoro\n\
         SHOW ACTOR magazziniere  -- Prepara gli ordini"
    );
    let card = show(&db, "SHOW ACTOR magazziniere");
    assert_eq!(
        card,
        r#"DESCRIBE ACTOR magazziniere "Prepara gli ordini"
  RELATION lavora_per ONE azienda BY azienda_id
  RELATION esegue MANY task BY magazziniere_id
  RELATION usa ONE carrello
  -- azienda impiega MANY magazziniere
  ON task_assegnato EFFECT "prepara la merce" THEN task_completato TO azienda, merce_pronta  -- from azienda
  -- nobody answers merce_pronta
END"#
    );
    // Ciò che si legge si può rimandare indietro.
    run(&mut db, &card);
    assert_eq!(show(&db, "SHOW ACTOR magazziniere"), card);
    assert_eq!(
        show(&db, "TRACE ordine_ricevuto"),
        r#"ACTOR azienda ON ordine_ricevuto EFFECT "crea un task e lo assegna" THEN task_assegnato TO magazziniere
ACTOR magazziniere ON task_assegnato EFFECT "prepara la merce" THEN task_completato TO azienda, merce_pronta
ACTOR azienda ON task_completato EFFECT "chiude l'ordine"
-- nobody answers merce_pronta"#
    );
    assert_eq!(
        show(&db, "TRACE EVENT \"mai visto\""),
        "-- nobody answers \"mai visto\""
    );
    assert!(show(&db, "SHOW EVENTS").contains("answered by magazziniere"));

    run(&mut db, "DROP DESCRIPTION azienda");
    assert!(show(&db, "SHOW ACTOR magazziniere").contains("-- azienda does not answer task_completato"));
    fails(&mut db, "SHOW ACTOR azienda", "not_found", "SHOW ACTORS");
    fails(&mut db, "DROP DESCRIPTION azienda", "not_found", "not described");
    drop(db);
    assert!(!show(&open(&dir), "SHOW ACTORS").contains("azienda "));
}

/// Un ciclo di eventi si mostra una volta sola.
#[test]
fn a_trace_ends_on_a_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "DESCRIBE ACTOR a \"A\" ON ping EFFECT \"x\" THEN pong TO b END",
    );
    run(
        &mut db,
        "DESCRIBE ACTOR b \"B\" ON pong EFFECT \"y\" THEN ping TO a, ping END",
    );
    assert_eq!(show(&db, "TRACE ping").lines().count(), 2);
}

#[test]
fn an_agent_walks_from_actor_to_actor() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = warehouse(&dir);
    run(
        &mut db,
        "ATOMIC
            CREATE azienda(3) WITH nome = \"Rossi\"
            CREATE magazziniere(7) WITH azienda_id = 3
            CREATE magazziniere(\"m\u{e8} \\\"x\\\"\") WITH azienda_id = 3
            CREATE task(12) WITH magazziniere_id = 7
            CREATE task(15) WITH magazziniere_id = 7
            CREATE carrello(1)
            LINK magazziniere(7) TO carrello(1) AS usa
        END",
    );
    let before = show(&db, "SHOW ACTOR magazziniere(7)");
    assert!(
        before.contains("GET task SCAN WHERE magazziniere_id = 7  -- magazziniere(7) esegue task"),
        "{before}"
    );
    for (ty, field) in [("task", "magazziniere_id"), ("magazziniere", "azienda_id")] {
        db.command(&Term::tuple(vec![
            Term::atom("index"),
            Term::str(ty),
            Term::str(field),
            Term::Bool(false),
        ]))
        .unwrap();
    }
    let one = show(&db, "SHOW ACTOR magazziniere(7)");
    assert_eq!(
        one,
        r#"SHOW ACTOR magazziniere(7)

-- related
SHOW ACTOR azienda(3)  -- impiega magazziniere(7)
GET carrello(1)  -- magazziniere(7) usa carrello
GET task(12)  -- magazziniere(7) esegue task
GET task(15)  -- magazziniere(7) esegue task

-- what can happen
ACTOR azienda ON ordine_ricevuto EFFECT "crea un task e lo assegna" THEN task_assegnato TO magazziniere
ACTOR azienda ON task_completato EFFECT "chiude l'ordine"
ACTOR magazziniere ON task_assegnato EFFECT "prepara la merce" THEN task_completato TO azienda, merce_pronta"#
    );
    assert_eq!(show(&db, "SHOW magazziniere(7)"), one);
    // Ogni riga è un comando valido.
    for from in [
        "SHOW ACTOR magazziniere(7)",
        "SHOW ACTOR azienda(3)",
        "SHOW task LIMIT 9",
        "SHOW ACTORS",
        "SHOW TYPES",
    ] {
        for line in show(&db, from)
            .lines()
            .filter(|l| l.starts_with("SHOW") || l.starts_with("GET"))
        {
            db.execute_text(line, Params::new())
                .unwrap_or_else(|e| panic!("{line}: {e}"));
        }
    }
    let many: String = (100..160)
        .map(|i| format!("CREATE task({i}) WITH magazziniere_id = 7 "))
        .collect();
    run(&mut db, &format!("ATOMIC {many} END"));
    let card = show(&db, "SHOW ACTOR magazziniere(7)");
    let line = "GET task WHERE magazziniere_id = 7  -- magazziniere(7) esegue 62 task";
    assert!(card.contains(line), "{card}");
    fails(&mut db, "SHOW ACTOR magazziniere(99)", "not_found", "no such");
}

#[test]
fn wrong_descriptions_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    for (text, code, hint) in [
        ("DESCRIBE ACTOR a END", "syntax_error", "double quotes"),
        ("DESCRIBE ACTOR a \"\" END", "syntax_error", "what the actor does"),
        ("DESCRIBE ACTOR a \"x\"", "syntax_error", "`END`"),
        ("DESCRIBE a \"x\" END", "syntax_error", "ACTOR"),
        (
            "DESCRIBE ACTOR a \"x\" RELATION b c END",
            "syntax_error",
            "`ONE` or `MANY`",
        ),
        ("DESCRIBE ACTOR a \"x\" ON e THEN f END", "syntax_error", "EFFECT"),
        ("DESCRIBE ACTOR a \"x\" ON e EFFECT f END", "syntax_error", "the effect"),
        (
            "DESCRIBE ACTOR a \"x\" ON e EFFECT \"y\" ON e EFFECT \"z\" END",
            "duplicate_argument",
            "ON e",
        ),
        (
            "DESCRIBE ACTOR a \"x\" RELATION r ONE b RELATION r MANY b END",
            "duplicate_argument",
            "r b",
        ),
        ("DESCRIBE ACTOR a \"x\" END GET a(1)", "syntax_error", "end of input"),
    ] {
        fails(&mut db, text, code, hint);
    }
    // Virgolette, accenti e ritorni a capo restano gli stessi.
    let text =
        "DESCRIBE ACTOR a \"dice \\\"s\u{ec}\\\" \\\\ e\\nva\"\n  ON \"due parole\" EFFECT \"\u{1F69A} parte\"\nEND";
    run(&mut db, text);
    assert_eq!(show(&db, "SHOW ACTOR a"), text.to_string());
}

/// `SHOW` accetta le clausole di `GET` e raggruppa ciò che trova.
#[test]
fn a_search_is_explained() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = warehouse(&dir);
    let tasks: String = (1..=30)
        .map(|i| {
            let late = if i % 10 == 0 { "ritardo" } else { "ok" };
            format!(
                "CREATE task({i}) WITH magazziniere_id = {}, stato = \"{late}\" ",
                7 + i % 20 / 10
            )
        })
        .collect();
    run(
        &mut db,
        &format!("ATOMIC {tasks} CREATE task(99) WITH stato = \"solo\" END"),
    );
    assert_eq!(
        show(&db, "SHOW task SCAN WHERE stato = \"ritardo\""),
        r#"-- 3 task found
GET task(10)
GET task(20)
GET task(30)

-- related
SHOW ACTOR magazziniere(7)  -- esegue task(20)
SHOW ACTOR magazziniere(8)  -- esegue task(10), task(30)

-- what can happen
ACTOR magazziniere ON task_assegnato EFFECT "prepara la merce" THEN task_completato TO azienda, merce_pronta"#
    );
    let all = show(&db, "SHOW task LIMIT 30");
    assert!(all.starts_with("-- 30 task found\n"), "{all}");
    assert!(all.contains("19 in all") && all.contains("11 in all"), "{all}");
    assert_eq!(all.lines().filter(|l| l.starts_with("GET task(")).count(), 20);
    // A pagine: la risposta finisce con il comando della successiva.
    let mut command = "SHOW task PAGE 25;".to_string();
    let mut seen = 0;
    loop {
        let text = show(&db, &command);
        seen += text.lines().filter(|l| l.starts_with("GET task(")).count();
        match text.split_once("-- next page\n") {
            Some((_, next)) => command = next.to_string(),
            None => break,
        }
        assert!(command.starts_with("SHOW task PAGE 25 AFTER \""), "{command}");
    }
    assert_eq!(seen, 31);
    // Con parametri, e gli stessi errori di GET.
    let text = "SHOW task SCAN WHERE stato = $s";
    let param = |s: &str| params(vec![("s", Param::Value(Value::str(s)))]);
    let out = db.execute_text(text, param("ritardo")).unwrap();
    assert!(matches!(out.output, Output::Value(Value::Str(t)) if t.starts_with("-- 3 task found")));
    let out = db.execute_text(text, param("mai")).unwrap();
    assert_eq!(out.output, Output::Value(Value::str("-- no task found")));
    fails(&mut db, "SHOW task WHERE stato = \"x\"", "index_required", "SCAN");
    fails(
        &mut db,
        "SHOW task WEHRE stato = 1",
        "syntax_error",
        "did you mean `WHERE`",
    );
    fails(&mut db, "SHOW task", "syntax_error", "type WHERE");
    let e = db.execute_text("SHOW ACTORS", param("x")).unwrap_err();
    assert_eq!(e.code, "invalid_param");
    // Un tipo di cui nessuno parla, e uno che si chiama come un elenco.
    run(&mut db, "CREATE rules(1) WITH n = 1");
    assert!(show(&db, "SHOW rules(1)").contains("-- no actor describes a relation with rules"));
    assert!(show(&db, "SHOW rules WHERE id = 1").starts_with("-- 1 rules found"));
}
