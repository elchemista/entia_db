//! `SIMULATE` e `SIMULATE DO`: stesso esito dell'esecuzione vera, nessuna
//! traccia nel database.

mod common;
use common::*;
use entia_db_core::db::PlannedSchedule;
use entia_db_core::*;
use std::collections::BTreeMap;

type State = BTreeMap<Identity, Option<Record>>;

/// Un database che usa tutto ciò che un'azione può innescare.
fn shop(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    for text in [
        "DEFINE TYPE note PERSIST MEMORY",
        "DEFINE TYPE item PERSIST BUFFERED 50 MS",
        "DEFINE GROUP store BY store FOR item, bill",
        "DEFINE ACTOR clerk STATE desk END",
        "DEFINE ACTOR promo STATE offer EPHEMERAL UNTIL EVENT \"sold_out\" BY sku END",
        "DEFINE RULE reserve ON bill CREATE DO
            REQUIRE item($self.sku).stock >= $self.n
            DECREASE item($self.sku).stock BY $self.n
            SEND \"pick\" TO ACTOR clerk($self.store) WITH sku = $self.sku
        END",
        "DEFINE RULE empty ON item WHEN $self.stock <= 0 DO EMIT \"sold_out\" WITH sku = $self.id END",
        "DEFINE RULE leave ON item ENTER group store(9) DO SET $self.moved TO true END",
        "DEFINE RULE audit ON EVENT \"sold_out\" AFTER COMMIT DO
            CREATE audit($event.sku) WITH kind = \"sold_out\"
            EMIT \"audited\" WITH sku = $event.sku
        END",
        "DEFINE RULE audited ON EVENT \"audited\" AFTER COMMIT DO SET audit($event.sku).seen TO true END",
        "DEFINE RULE broken ON EVENT \"fail_later\" AFTER COMMIT DO DELETE item(404) END",
        "ATOMIC
            CREATE item(1) WITH stock = 5, store = 1
            CREATE item(2) WITH stock = 9, store = 1
            CREATE offer(1) WITH text = \"-20%\"
            CREATE desk(1)
            CREATE note(1) WITH text = \"a\"
        END",
    ] {
        run(&mut db, text);
    }
    define(
        &mut db,
        "restock",
        "ATOMIC INCREASE $item.stock BY $n RETURN $item.stock END",
    );
    define(&mut db, "clear", "SET $self.moved TO false");
    db
}

fn define(db: &mut Database, name: &str, source: &str) {
    db.command(&Term::tuple(vec![
        Term::atom("define"),
        Term::str(name),
        Term::str(source),
    ]))
    .unwrap();
}

fn ids(db: &Database) -> Vec<Identity> {
    let Output::Catalog(types) = db.show("SHOW TYPES").unwrap() else {
        panic!("expected a catalog")
    };
    let mut out = Vec::new();
    for row in types {
        let db::Info::Text(ty) = &row[0].1 else {
            panic!("no name")
        };
        for i in 0..60 {
            let id = Identity::new(ty.as_str(), Key::Int(i));
            if db.object(&id).is_some() {
                out.push(id);
            }
        }
    }
    out
}

fn state(db: &Database) -> State {
    ids(db)
        .into_iter()
        .map(|id| (id.clone(), db.object(&id).cloned()))
        .collect()
}

/// Campi e gruppi, senza la versione che dipende dal momento del commit.
fn content(state: &State) -> BTreeMap<String, String> {
    state
        .iter()
        .filter_map(|(id, r)| {
            let r = r.as_ref()?;
            Some((id.to_string(), format!("{:?} {:?}", r.fields, r.groups)))
        })
        .collect()
}

fn apply(state: &mut State, changes: &[Change]) {
    for ch in changes {
        state.insert(ch.identity.clone(), ch.after.clone());
    }
}

/// Esegue le regole `AFTER COMMIT` accodate, come il worker di Elixir.
fn drain(db: &mut Database) {
    for _ in 0..20 {
        db.command(&Term::tuple(vec![Term::atom("after_commit")])).unwrap();
    }
}

fn steps(out: Outcome) -> (Vec<db::Step>, Vec<Change>) {
    match out.output {
        Output::Steps { steps, changes } => (steps, changes),
        other => panic!("expected steps, got {other:?}"),
    }
}

const ACTIONS: &[&str] = &[
    "CREATE bill(1) WITH sku = 1, n = 2, store = 1",
    "CREATE bill(2) WITH sku = 1, n = 5, store = 1",
    "UPDATE item SCAN WHERE stock > 3 SET stock = stock - 1, store = 9",
    "ATOMIC UPSERT item(3) WITH stock = 1, store = 1 DELETE item(2) GET item SCAN END",
    "EMIT \"sold_out\" WITH sku = 1",
    "EXECUTE restock WITH item = item(1), n = 4",
    "DELETE note SCAN",
    "SEND \"hello\" TO ACTOR clerk(1) WITH n = 1 AFTER 5 SECONDS",
    "SCHEDULE ACTION clear FOR item(1) AFTER 5 SECONDS KEY \"k\"",
    "ATOMIC LINK item(1) TO item(2) AS near JOIN item(1) TO group shelf(4) END",
    "FOR EACH item $i IN group store(1) DO INCREASE $i.stock BY 10 END",
    "RETURN COUNT item SCAN",
];

/// Ogni azione da sola: risultato, modifiche, eventi e messaggi previsti
/// coincidono con quelli veri.
#[test]
fn one_action_matches_its_execution() {
    let dir = tempfile::tempdir().unwrap();
    let db = shop(&dir);
    for text in ACTIONS {
        let mut real = db.fork().unwrap();
        let before = state(&real);
        let metrics = real.diagnostics();
        let Output::Simulation {
            result,
            changes,
            mail,
            schedules,
            events,
            ..
        } = run(&mut real, &format!("SIMULATE {text}")).output
        else {
            panic!("expected a simulation")
        };
        assert_eq!(state(&real), before, "{text}");
        assert_eq!(real.diagnostics(), metrics, "{text}");
        let mut expected = before;
        apply(&mut expected, &changes);
        let queued = |db: &Database| {
            db.diagnostics()
                .iter()
                .find(|(k, _)| *k == "queued_messages")
                .unwrap()
                .1
        };
        let messages = queued(&real);
        let out = run(&mut real, text);
        assert_eq!(content(&state(&real)), content(&expected), "{text}");
        assert_eq!(queued(&real) - messages, mail.len() as u64, "{text}");
        assert_eq!(real.schedules().len(), schedules.len(), "{text}");
        assert!(events.is_empty() || out.committed, "{text}");
        if !matches!(out.output, Output::None) {
            assert_eq!(out.output, *result, "{text}");
        }
    }
}

/// Gli stessi passi in `SIMULATE DO` danno lo stato di un'esecuzione in fila,
/// comprese le regole dopo il commit. Il database resta com'era.
#[test]
fn a_sequence_matches_its_execution() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = shop(&dir);
    let orders: [&[usize]; 6] = [
        &[0, 1, 11],
        &[2, 5, 4, 10, 3],
        &[5, 5, 1, 8, 6, 3],
        &[4, 0, 9, 7],
        &[3, 2, 2, 2, 11],
        &[10, 9, 6, 7, 8, 5, 4, 3],
    ];
    for order in orders {
        let texts: Vec<&str> = order.iter().map(|i| ACTIONS[*i]).collect();
        let mut real = db.fork().unwrap();
        let mut results = Vec::new();
        let mut failure = None;
        for text in &texts {
            match real.execute_text(text, Params::new()) {
                Ok(out) => results.push(out.output),
                Err(e) => {
                    failure = Some(e.code);
                    break;
                }
            }
            drain(&mut real);
        }
        let before = state(&db);
        let (metrics, revision) = (db.diagnostics(), db.revision());
        let script = format!("SIMULATE DO\n{}\nEND", texts.join("\n"));
        let out = db.execute_text(&script, Params::new());
        assert_eq!(state(&db), before, "{script}");
        assert_eq!(db.revision(), revision, "{script}");
        let same: Vec<_> = db
            .diagnostics()
            .into_iter()
            .zip(metrics)
            .filter(|(a, b)| a != b)
            .collect();
        assert!(same.is_empty(), "{script}: {same:?}");
        let out = match (out, failure) {
            (Err(e), Some(code)) => {
                assert_eq!(e.code, code, "{script}");
                assert!(e.message.starts_with(&format!("step {}", results.len() + 1)), "{e}");
                continue;
            }
            (Ok(out), None) => out,
            (out, failure) => panic!("{script}: {out:?} but {failure:?}"),
        };
        let (steps, changes) = steps(out);
        assert_eq!(
            steps.iter().map(|s| s.result.clone()).collect::<Vec<_>>(),
            results,
            "{script}"
        );
        let mut by_step = before.clone();
        steps.iter().for_each(|s| apply(&mut by_step, &s.changes));
        let mut at_once = before;
        apply(&mut at_once, &changes);
        assert_eq!(content(&by_step), content(&state(&real)), "{script}");
        assert_eq!(content(&at_once), content(&state(&real)), "{script}");
    }
}

#[test]
fn a_step_reports_everything_it_causes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = shop(&dir);
    let (steps, changes) = steps(run(
        &mut db,
        "SIMULATE DO
            CREATE bill(1) WITH sku = 1, n = 5, store = 1;
            GET item(1);
            EMIT \"fail_later\";
            SCHEDULE ACTION clear FOR item(1) AFTER 5 SECONDS;
            CANCEL SCHEDULE \"none\"
            DELETE bill(1)
        END",
    ));
    let names = |list: &[subscription::Event]| list.iter().map(|e| e.name.clone()).collect::<Vec<_>>();
    assert_eq!(names(&steps[0].events), ["sold_out", "audited"]);
    let fired: Vec<&str> = steps[0].fired.iter().map(|f| f.rule.as_str()).collect();
    assert_eq!(fired, ["reserve", "empty", "audit"]);
    assert_eq!(steps[0].mail.len(), 1);
    let touched: Vec<String> = steps[0].changes.iter().map(|c| c.identity.to_string()).collect();
    assert_eq!(touched, ["audit(1)", "bill(1)", "item(1)", "offer(1)"]);
    assert!(matches!(&steps[1].result, Output::Map(m) if m.iter().any(|(k, v)| k == "stock" && *v == Value::Int(0))));
    assert_eq!(steps[2].failed.len(), 1);
    assert_eq!(steps[2].failed[0].0, "broken");
    assert!(matches!(
        &steps[3].schedules[..],
        [PlannedSchedule::Set { after_ms: 5000, .. }]
    ));
    assert_eq!(steps[4].schedules, [PlannedSchedule::Cancel("none".into())]);
    // Creata e poi cancellata: non è una differenza finale.
    assert!(!changes.iter().any(|c| c.identity.ty == "bill"));
}

/// Dopo una simulazione, anche fallita, il database lavora come prima e il
/// file non contiene nulla di simulato.
#[test]
fn nothing_survives_a_simulation() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = shop(&dir);
    run(&mut db, "SET item(2).stock TO 8");
    for (text, code) in [
        (
            "SIMULATE DO DELETE item SCAN DELETE note SCAN CREATE ghost(1) END",
            None,
        ),
        (
            "SIMULATE DO CREATE ghost(1) REQUIRE 1 = 2 END",
            Some("requirement_failed"),
        ),
        (
            "SIMULATE DO CREATE ghost(1) CREATE ghost(1) END",
            Some("already_exists"),
        ),
    ] {
        assert_eq!(
            db.execute_text(text, Params::new()).err().map(|e| e.code),
            code,
            "{text}"
        );
    }
    run(&mut db, "CREATE bill(1) WITH sku = 2, n = 1, store = 1");
    drain(&mut db);
    let expected: Vec<_> = content(&state(&db))
        .into_iter()
        .filter(|(k, _)| !k.starts_with("note"))
        .collect();
    db.flush().unwrap();
    drop(db);
    let db = open(&dir);
    assert_eq!(content(&state(&db)).into_iter().collect::<Vec<_>>(), expected);
}

#[test]
fn parameters_and_syntax() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = shop(&dir);
    let script = "simulate do EXECUTE restock WITH item = $i, n = $n; REQUIRE $n > 1 GET item(1) end";
    let item = Param::Object(Identity::new("item", Key::Int(1)));
    let (steps, _) = steps(
        db.execute_text(script, params(vec![("i", item.clone()), ("n", int(2))]))
            .unwrap(),
    );
    assert_eq!(steps[0].result, Output::Value(Value::Int(7)));
    let e = db
        .execute_text(script, params(vec![("i", item.clone()), ("n", int(2)), ("x", int(1))]))
        .unwrap_err();
    assert_eq!(e.code, "unknown_param");
    let e = db.execute_text(script, params(vec![("i", item)])).unwrap_err();
    assert_eq!(e.code, "missing_param");
    for (text, hint) in [
        ("SIMULATE DO END", "at least one step"),
        ("SIMULATE DO GET item(1)", "expected `END`"),
        ("SIMULATE DO SIMULATE GET item(1) END", "already simulated"),
        ("SIMULATE DO DEFINE TYPE a PERSIST DURABLE END", "DB.fork"),
        ("SIMULATE DO GET item(1) END GET item(1)", "expected end of input"),
        ("VALIDATE DO GET item(1) END", "cannot be prepared"),
    ] {
        let e = db.execute_text(text, Params::new()).unwrap_err();
        assert!(e.message.contains(hint), "{text}: {e}");
    }
    assert!(db.prepare_text("SIMULATE DO GET item(1) END").is_err());
    let many = format!("SIMULATE DO {} END", "GET item(1) ".repeat(65));
    assert_eq!(
        db.execute_text(&many, Params::new()).unwrap_err().code,
        "limit_exceeded"
    );
}

/// Una lease protegge anche la simulazione, come l'azione vera.
#[test]
fn a_simulation_respects_leases() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = shop(&dir);
    let id = Identity::new("item", Key::Int(1));
    db.command(&Term::tuple(vec![
        Term::atom("claim"),
        Term::tuple(vec![Term::atom("object"), Term::str("item"), Term::Int(1)]),
        Term::Int(30_000),
        Term::Nil,
    ]))
    .unwrap();
    let e = db
        .execute_text("SIMULATE DO SET item(1).stock TO 1 END", Params::new())
        .unwrap_err();
    assert_eq!(e.code, "lease_busy");
    assert!(db.object(&id).is_some());
}
