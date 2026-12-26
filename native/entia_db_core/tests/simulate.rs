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
    let Output::Value(Value::Str(types)) = db.show("SHOW TYPES", Params::new()).unwrap() else {
        panic!("expected text")
    };
    let mut out = Vec::new();
    for line in types.lines() {
        let ty = line.split(' ').nth(1).unwrap();
        for i in 0..60 {
            let id = Identity::new(ty, Key::Int(i));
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
    parts(out.output)
}

fn parts(output: Output) -> (Vec<db::Step>, Vec<Change>) {
    match output {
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
    // "audit" mette in coda "audited", che completa lo stesso passo.
    assert_eq!(fired, ["reserve", "empty", "audit", "audited"]);
    assert!(steps[0].changes.iter().any(|change| change.identity.ty == "audit"
        && change.after.as_ref().and_then(|row| row.fields.get("seen")) == Some(&Value::Bool(true))));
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
        ("SIMULATE DO SIMULATE GET item(1) END", "without `SIMULATE`"),
        ("SIMULATE DO DEFINE TYPE a PERSIST DURABLE END", "IN FORK"),
        ("SIMULATE DO GET item(1) END GET item(1)", "expected end of input"),
        ("VALIDATE DO GET item(1) END", "cannot be prepared"),
        ("SIMULATE DO FORK a END", "only actions"),
    ] {
        let e = db.execute_text(text, Params::new()).unwrap_err();
        assert!(e.message.contains(hint), "{text}: {e}");
    }
    assert!(db.prepare_text("SIMULATE DO GET item(1) END").is_err());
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

/// Un fork con nome vede sempre lo stato di quando è nato, più le proprie
/// modifiche: gruppi a chiave, relazioni, chiavi univoche e regole comprese.
#[test]
fn a_named_fork_is_isolated_from_later_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = shop(&dir);
    db.command(&Term::tuple(vec![
        Term::atom("index"),
        Term::str("item"),
        Term::str("code"),
        Term::Bool(true),
    ]))
    .unwrap();
    run(
        &mut db,
        "ATOMIC SET item(1).code TO \"A\" SET item(2).code TO \"B\" JOIN item(1) TO group shelf(1) END",
    );
    let mut trial = db.virtual_fork().unwrap();

    in_fork(&db, &mut trial, "SIMULATE DO SET item(1).stock TO 100 END");
    // Il database vero va avanti: sposta, cancella, riusa un codice univoco.
    for text in [
        "SET item(1).stock TO 0",
        "SET item(2).store TO 5",
        "SET item(2).code TO \"C\"",
        "CREATE item(7) WITH stock = 1, store = 1, code = \"B\"",
        "LEAVE item(1) FROM group shelf(1)",
        "DELETE note(1)",
        "UPDATE desk SCAN SET busy = true",
    ] {
        run(&mut db, text);
    }
    let (steps, changes) = parts(in_fork(
        &db,
        &mut trial,
        "SIMULATE DO
            GET item SCAN FIELDS stock, code
            RETURN COUNT item IN group store(1)
            RETURN COUNT item IN group shelf(1)
            GET note(1)
            RETURN COUNT desk SCAN WHERE busy
            GET item WHERE code = \"B\" FIELDS store
        END",
    ));
    let text = format!("{:?}", steps[0].result);
    assert!(text.contains("100") && !text.contains("Int(7)"), "{text}");
    assert_eq!(steps[1].result, Output::Value(Value::Int(2)));
    assert_eq!(steps[2].result, Output::Value(Value::Int(1)));
    assert!(matches!(steps[3].result, Output::Map(_)));
    assert_eq!(steps[4].result, Output::Value(Value::Int(0)));
    let text = format!("{:?}", steps[5].result);
    assert!(text.contains("Int(2)") && text.contains("Int(1)"), "{text}");
    // Solo le modifiche del fork, non quelle vere.
    assert_eq!(changes.len(), 1);
    // Nel fork "B" è ancora di item(2), "C" è libero.
    let e = try_in_fork(&db, &mut trial, "SIMULATE DO SET item(1).code TO \"B\" END").unwrap_err();
    assert_eq!(e.code, "unique_conflict");
    in_fork(&db, &mut trial, "SIMULATE DO SET item(1).code TO \"C\" END");

    assert_eq!(value(&run(&mut db, "RETURN item(1).stock")), Value::Int(0));
}

/// Un passo fallito non ha effetto, quelli prima restano nel fork.
#[test]
fn a_fork_keeps_the_steps_before_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let db = shop(&dir);
    let mut fork = db.virtual_fork().unwrap();
    let text = "SIMULATE DO CREATE x(1) ATOMIC CREATE x(2) REQUIRE x(1).n = 1 END END";
    let e = try_in_fork(&db, &mut fork, text).unwrap_err();
    assert!(e.message.starts_with("step 2"), "{e}");
    let (steps, _) = parts(in_fork(&db, &mut fork, "SIMULATE DO RETURN COUNT x SCAN END"));
    assert_eq!(steps[0].result, Output::Value(Value::Int(1)));
}

#[test]
fn fork_commands() {
    use ast::ForkStmt::*;
    let parse = |text: &str| parser::parse_fork(text);
    let create = |persist| Create {
        name: "a".into(),
        persist,
    };
    assert_eq!(parse("FORK a").unwrap(), create(false));
    assert_eq!(parse("fork a memory;").unwrap(), create(false));
    assert_eq!(parse("FORK a PERSIST").unwrap(), create(true));
    assert_eq!(parse("DROP FORK a").unwrap(), Drop("a".into()));
    assert_eq!(parse("SHOW FORKS").unwrap(), List);
    assert_eq!(
        parse("-- è\nIN FORK a SET x(1).s TO \"è\"").unwrap(),
        Run("a".into(), "SET x(1).s TO \"è\"".into())
    );
    assert_eq!(
        parse("IN FORK a DO SET x(1).s TO \"è\"; ATOMIC DELETE x(1) END GET y(1) END").unwrap(),
        Steps(
            "a".into(),
            vec![
                "SET x(1).s TO \"è\"".into(),
                "ATOMIC DELETE x(1) END".into(),
                "GET y(1)".into()
            ]
        )
    );
    for text in [
        "FORK",
        "FORK a b",
        "IN FORK a",
        "IN FORK a DO END",
        "IN FORK a DO DEFINE TYPE x PERSIST MEMORY END",
        "DROP FORK",
        "SHOW FORKS x",
    ] {
        assert!(parser::is_fork(text) && parse(text).is_err(), "{text}");
    }
    for text in ["SHOW TYPES", "GET fork(1)", "DROP RULE fork", "CREATE fork(1)"] {
        assert!(!parser::is_fork(text), "{text}");
    }
}

/// Una scansione lunga si interrompe, lascia passare commit che cambiano
/// proprio ciò che sta leggendo, e dà il risultato di una copia ferma.
#[test]
fn a_long_scan_yields_and_stays_consistent() {
    const ROWS: i64 = 12_000;
    let dir = tempfile::tempdir().unwrap();
    let mut source = open(&dir);
    let ops: Vec<_> = (0..ROWS)
        .map(|i| {
            let fields = [("a", Value::Int(i % 5)), ("b", Value::Int((i * 7919) % 10_007))];
            db::WriteOp::Put(Identity::new("t", Key::Int(i)), fields.into_iter().collect())
        })
        .collect();
    source.write(&ops).unwrap();
    for field in ["a", "b"] {
        source
            .command(&Term::tuple(vec![
                Term::atom("index"),
                Term::str("t"),
                Term::str(field),
                Term::Bool(false),
            ]))
            .unwrap();
    }
    run(
        &mut source,
        "DEFINE RULE sum ON EVENT \"sum\" AFTER COMMIT DO UPSERT total(1) WITH n = SUM t.b SCAN WHERE a != 3 END",
    );
    for text in [
        "RETURN SUM t.b SCAN WHERE a = 1 OR b > 5000",
        "RETURN COUNT t WHERE a = 2",
        "RETURN SUM t.b WHERE b >= 100 AND a != 4",
        "GET t SCAN WHERE a != 0 ORDER BY b DESC LIMIT 50",
        "GET t WHERE a = 3 ORDER BY id DESC LIMIT 2000",
        "GET t SCAN ORDER BY id DESC LIMIT 3000 WHERE b < 9000",
        "ATOMIC SET t(5).a TO 1 RETURN (COUNT t WHERE a = 1) * 100000 + SUM t.b SCAN WHERE a > 1 END",
        "ATOMIC UPDATE t WHERE a = 1 SET a = 9 GET t WHERE a = 9 LIMIT 20 END",
        "EMIT \"sum\"",
    ] {
        let script = format!("SIMULATE DO {text} RETURN COUNT t SCAN END");
        let mut still = source.fork().unwrap();
        let expected = steps(run(&mut still, &script));
        let mut db = source.fork().unwrap();
        let mut fork = db.virtual_fork().unwrap();
        let mut slices = 0;
        let script = parser::parse_simulation(&script).unwrap();
        let out = db::run_steps(&mut fork, script, &Params::new(), &Grants::default(), &mut |work| {
            work(&db);
            slices += 1;
            // Il database vero cambia, cancella e crea fra una fetta e l'altra.
            let (i, j) = ((slices * 997) % ROWS, (slices * 4001 + 1) % ROWS);
            for text in [
                format!("UPSERT t({i}) WITH a = 1, b = {slices}"),
                format!("DELETE t SCAN WHERE id = {j}"),
                format!("CREATE t({}) WITH a = 2, b = 9999", ROWS + slices),
            ] {
                db.execute_text(&text, Params::new())?;
            }
            Ok(())
        })
        .unwrap();
        let Output::Steps { steps: found, changes } = out else {
            panic!("expected steps")
        };
        assert!(slices > 4, "{text}: only {slices} slices");
        for (a, b) in found.iter().zip(&expected.0) {
            assert_eq!(a.result, b.result, "{text}");
            assert_eq!(a.failed, b.failed, "{text}");
        }
        let brief = |list: &[Change]| {
            list.iter()
                .map(|c| (c.identity.clone(), c.after.as_ref().map(|r| r.fields.clone())))
                .collect::<Vec<_>>()
        };
        assert_eq!(brief(&changes), brief(&expected.1), "{text}");
    }
}
