//! Query di EAL: `GET tipo WHERE …`, aggregati filtrati, `UPSERT`,
//! `UPDATE` e `DELETE` su più oggetti.

mod common;
use common::*;
use entia_db_core::db::Proposal;
use entia_db_core::*;

fn rows(db: &mut Database, text: &str) -> Vec<(Key, Vec<(String, Value)>)> {
    match run(db, text).output {
        Output::Rows(rows) => rows
            .into_iter()
            .map(|(key, f)| (key, f.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()))
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn ids(db: &mut Database, text: &str) -> Vec<i64> {
    rows(db, text)
        .into_iter()
        .map(|(key, _)| match key {
            Key::Int(i) => i,
            other => panic!("expected an integer key, got {other}"),
        })
        .collect()
}

fn error(db: &mut Database, text: &str) -> &'static str {
    db.execute_text(text, Params::new()).expect_err(text).code
}

fn index(db: &mut Database, ty: &str, fields: &[&str]) {
    let fields = fields.iter().map(|f| Term::str(f)).collect();
    db.command(&Term::tuple(vec![
        Term::atom("index"),
        Term::str(ty),
        Term::List(fields),
        Term::Bool(false),
    ]))
    .expect("index");
}

fn players(db: &mut Database) {
    for (id, guild, gold) in [(1, 1, 50), (2, 1, 300), (3, 2, 200), (4, 1, 100), (5, 2, 300)] {
        run(
            db,
            &format!("CREATE player({id}) WITH guild = {guild}, gold = {gold}, name = \"p{id}\""),
        );
    }
    run(db, "CREATE player(6) WITH guild = 1");
}

#[test]
fn filter_order_limit_and_projection() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["guild"]);
    index(&mut db, "player", &["gold"]);
    index(&mut db, "player", &["guild", "gold"]);

    assert_eq!(ids(&mut db, "GET player WHERE guild = 1"), [1, 2, 4, 6]);
    assert_eq!(
        ids(
            &mut db,
            "GET player WHERE guild = 1 AND gold >= 100 ORDER BY gold DESC LIMIT 10"
        ),
        [2, 4]
    );
    assert_eq!(ids(&mut db, "GET player WHERE 100 < gold"), [2, 3, 5]);
    assert_eq!(
        ids(&mut db, "GET player ORDER BY gold DESC LIMIT 3 WHERE gold < 300"),
        [3, 4, 1]
    );
    // A parità di valore l'ordine segue la chiave, nello stesso verso.
    assert_eq!(ids(&mut db, "GET player ORDER BY gold DESC LIMIT 2"), [5, 2]);
    assert_eq!(ids(&mut db, "GET player LIMIT 2"), [1, 2]);
    assert_eq!(ids(&mut db, "GET player WHERE id > 2 LIMIT 2"), [3, 4]);
    assert_eq!(
        ids(&mut db, "GET player WHERE id <= 5 ORDER BY id DESC LIMIT 2"),
        [5, 4]
    );
    assert_eq!(ids(&mut db, "GET player LIMIT 0"), Vec::<i64>::new());
    assert_eq!(
        rows(&mut db, "GET player WHERE id = 3 FIELDS name, gold"),
        [(
            Key::Int(3),
            vec![("gold".into(), Value::Int(200)), ("name".into(), Value::str("p3"))]
        )]
    );
    assert_eq!(ids(&mut db, "GET ghost LIMIT 5"), Vec::<i64>::new());
}

#[test]
fn a_query_without_an_index_needs_scan() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["guild", "gold"]);

    for text in [
        "GET player",
        "GET player WHERE name = \"p1\"",
        "GET player ORDER BY gold LIMIT 1",
        "GET player WHERE guild = 1 OR gold = 3",
        "GET player WHERE gold = null",
        // player(6) non ha `gold` e manca dall'indice composto.
        "GET player WHERE guild = 1",
        "DELETE player",
        "UPDATE player SET gold = 0",
        "RETURN COUNT player WHERE name = \"p1\"",
    ] {
        assert_eq!(error(&mut db, text), "index_required", "{text}");
    }
    assert_eq!(ids(&mut db, "GET player SCAN WHERE guild = 1"), [1, 2, 4, 6]);
    assert_eq!(ids(&mut db, "GET player SCAN WHERE gold = null"), [6]);
    assert_eq!(ids(&mut db, "GET player SCAN WHERE NOT gold > 100"), [1, 4]);
    assert_eq!(
        ids(&mut db, "GET player SCAN WHERE gold * 2 > 500 OR guild = 9"),
        [2, 5]
    );
    // Chi non ha il campo dell'ordine non compare, con o senza indice.
    assert_eq!(ids(&mut db, "GET player SCAN ORDER BY gold"), [1, 4, 3, 2, 5]);
    assert_eq!(value(&run(&mut db, "RETURN COUNT player SCAN")), Value::Int(6));
}

#[test]
fn groups_and_aggregates() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["guild"]);
    for id in [1, 2, 3] {
        run(&mut db, &format!("JOIN player({id}) TO group sector(7)"));
    }
    assert_eq!(
        ids(&mut db, "GET player IN group sector(7) WHERE gold >= 200 ORDER BY gold"),
        [3, 2]
    );
    for (text, expected) in [
        ("RETURN COUNT player WHERE guild = 1", Value::Int(4)),
        ("RETURN SUM player.gold WHERE guild = 1", Value::Int(450)),
        ("RETURN MAX player.gold WHERE guild = 2", Value::Int(300)),
        ("RETURN MIN player.gold WHERE guild = 9", Value::Null),
        ("RETURN COUNT player IN group sector(7) WHERE guild = 1", Value::Int(2)),
        ("RETURN COUNT player IN group sector(7)", Value::Int(3)),
    ] {
        assert_eq!(value(&run(&mut db, text)), expected, "{text}");
    }
}

#[test]
fn a_query_sees_the_writes_of_its_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["gold"]);
    assert_eq!(
        ids(
            &mut db,
            "ATOMIC
                SET player(2).gold TO 1
                DELETE player(5)
                CREATE player(9) WITH gold = 250
                GET player ORDER BY gold DESC LIMIT 2
            END"
        ),
        [9, 3]
    );
    assert_eq!(ids(&mut db, "GET player WHERE gold = 1"), [2]);
}

#[test]
fn upsert_update_and_delete() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["guild"]);

    run(&mut db, "UPSERT player(1) WITH gold = 51");
    run(&mut db, "UPSERT player(7) WITH gold = 70, guild = 3");
    assert_eq!(
        rows(&mut db, "GET player WHERE id = 1 FIELDS gold, name")[0].1,
        [("gold".into(), Value::Int(51)), ("name".into(), Value::str("p1"))]
    );
    assert_eq!(ids(&mut db, "GET player WHERE guild = 3"), [7]);

    // Le due posizioni di WHERE; il secondo SET è un'altra istruzione.
    run(
        &mut db,
        "ATOMIC
            UPDATE player WHERE guild = 2 SET gold = gold + 1, guild = 4
            SET player(1).name TO \"first\"
            UPDATE player SET bonus = id * 10 WHERE guild = 4
        END",
    );
    assert_eq!(
        value(&run(&mut db, "RETURN SUM player.gold WHERE guild = 4")),
        Value::Int(502)
    );
    assert_eq!(
        value(&run(&mut db, "RETURN SUM player.bonus WHERE guild = 4")),
        Value::Int(80)
    );
    // In SET un campo assente è un errore e annulla tutto.
    assert_eq!(
        error(&mut db, "UPDATE player WHERE guild = 1 SET gold = gold + 1"),
        "missing_field"
    );
    assert_eq!(value(&run(&mut db, "RETURN player(1).gold")), Value::Int(51));

    run(&mut db, "DELETE player WHERE guild = 1 AND gold < 200");
    assert_eq!(ids(&mut db, "GET player SCAN"), [2, 3, 5, 6, 7]);
}

#[test]
fn text_and_ast_agree() {
    let atom = |s: &str| Term::Atom(s.into());
    let tuple = Term::Tuple;
    let name = |s: &str| Term::Str(s.into());
    let ast = tuple(vec![
        atom("eal"),
        Term::Int(1),
        tuple(vec![
            atom("get"),
            tuple(vec![
                atom("query"),
                name("player"),
                Term::List(vec![
                    tuple(vec![
                        atom("where"),
                        tuple(vec![
                            atom(">="),
                            tuple(vec![atom("field"), name("gold")]),
                            tuple(vec![atom("param"), name("min")]),
                        ]),
                    ]),
                    tuple(vec![atom("order"), tuple(vec![name("gold"), atom("desc")])]),
                    tuple(vec![atom("limit"), Term::Int(5)]),
                ]),
            ]),
            Term::List(vec![tuple(vec![atom("fields"), Term::List(vec![name("name")])])]),
        ]),
    ]);
    assert_eq!(
        decode::action(&ast).unwrap(),
        parser::parse_action("GET player WHERE gold >= $min ORDER BY gold DESC LIMIT 5 FIELDS name").unwrap()
    );
}

#[test]
fn invalid_queries_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    for (text, code) in [
        ("GET player LIMIT 1 LIMIT 2", "duplicate_argument"),
        ("GET player LIMIT -1", "type_error"),
        ("RETURN gold", "syntax_error"),
        ("UPDATE player WHERE id = 1", "syntax_error"),
        ("RETURN SUM gold WHERE guild = 1", "syntax_error"),
        ("GET player WHERE gold > COUNT player WHERE id = 1", "invalid_ast"),
    ] {
        assert_eq!(error(&mut db, text), code, "{text}");
    }
    // Un campo può chiamarsi come una parola chiave o una riduzione.
    run(&mut db, "CREATE item(1) WITH count = 3, group = \"a\"");
    assert_eq!(ids(&mut db, "GET item SCAN WHERE count = 3 AND group = \"a\""), [1]);
}

#[test]
fn a_large_result_needs_a_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let ops: Vec<_> = (0..5000)
        .map(|i| {
            let fields = [("n", Value::Int(i))].into_iter().collect();
            db::WriteOp::Put(Identity::new("row", Key::Int(i)), fields)
        })
        .collect();
    db.write(&ops).unwrap();
    assert_eq!(error(&mut db, "GET row SCAN"), "limit_exceeded");
    assert_eq!(error(&mut db, "DELETE row SCAN"), "limit_exceeded");
    assert_eq!(ids(&mut db, "GET row LIMIT 4096").len(), 4096);
    assert_eq!(value(&run(&mut db, "RETURN COUNT row SCAN")), Value::Int(5000));
}

/// Una proposta basata su una query vale solo se il risultato è lo stesso.
#[test]
fn a_concurrent_change_reruns_the_action() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["guild"]);
    index(&mut db, "player", &["gold"]);
    let grants = Grants::default();
    for (n, (action, other, expected)) in [
        // Un ingresso (fantasma), un'uscita e un nuovo primo classificato.
        ("COUNT player WHERE guild = 2", "SET player(1).guild TO 2", 3),
        ("COUNT player WHERE guild = 2", "DELETE player(3)", 2),
        ("COUNT player WHERE guild = 7", "CREATE player(8) WITH guild = 7", 1),
    ]
    .into_iter()
    .enumerate()
    {
        let plan = db
            .prepare_text(&format!("UPSERT stats({n}) WITH n = {action}"))
            .unwrap();
        let Proposal::Commit(pending) = db.propose(&plan, Params::new(), &grants).unwrap() else {
            panic!("expected a commit")
        };
        run(&mut db, other);
        db.finish(&plan, pending, &grants).unwrap();
        assert_eq!(
            value(&run(&mut db, &format!("RETURN stats({n}).n"))),
            Value::Int(expected),
            "{other}"
        );
    }

    let plan = db
        .prepare_text("UPDATE player ORDER BY gold DESC LIMIT 1 SET top = true")
        .unwrap();
    let Proposal::Commit(pending) = db.propose(&plan, Params::new(), &grants).unwrap() else {
        panic!("expected a commit")
    };
    run(&mut db, "CREATE player(20) WITH gold = 9999");
    db.finish(&plan, pending, &grants).unwrap();
    assert_eq!(ids(&mut db, "GET player SCAN WHERE top"), [20]);
}

#[test]
fn a_simulation_basis_covers_its_queries() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["guild"]);
    let Output::Simulation { basis, .. } = run(&mut db, "SIMULATE UPDATE player WHERE guild = 2 SET gold = 0").output
    else {
        panic!("expected a simulation")
    };
    let basis = db::Basis::from_bytes(&basis.to_bytes()).unwrap();
    run(&mut db, "SET player(1).gold TO 3");
    db.check_basis(&basis).unwrap();
    run(&mut db, "SET player(1).guild TO 2");
    assert_eq!(db.check_basis(&basis).unwrap_err().code, "stale_simulation");
}

/// Nel group commit una query rieseguita vede le revisioni già preparate.
#[test]
fn staged_revisions_are_visible_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["gold"]);
    let grants = Grants::default();
    let texts = [
        "CREATE player(10) WITH gold = 1000",
        "DELETE player ORDER BY gold DESC LIMIT 1",
        "DELETE player ORDER BY gold DESC LIMIT 1",
        "UPDATE player ORDER BY gold LIMIT 1 SET gold = 5000",
        "DELETE player ORDER BY gold DESC LIMIT 1",
    ];
    let requests: Vec<_> = texts
        .iter()
        .map(|text| {
            let plan = std::sync::Arc::new(db.prepare_text(text).unwrap());
            let Proposal::Commit(pending) = db.propose(&plan, Params::new(), &grants).unwrap() else {
                panic!("expected a commit")
            };
            Request::Action {
                plan,
                pending: Box::new(pending),
                grants: grants.clone(),
                expected: None,
            }
        })
        .collect();
    db.begin_group();
    for request in requests {
        assert!(matches!(db.stage_request(request), Staging::Staged(_)));
    }
    db.take_group().unwrap().unwrap().write().unwrap();
    assert_eq!(db.end_group(true).len(), texts.len());
    // Fuori 10, poi 5, poi 1 portato in cima.
    assert_eq!(ids(&mut db, "GET player SCAN"), [2, 3, 4, 6]);
}

fn page(db: &mut Database, text: &str) -> (Vec<i64>, Option<String>) {
    match run(db, text).output {
        Output::Page { rows, next } => {
            let ids = rows
                .iter()
                .map(|(key, _)| match key {
                    Key::Int(i) => *i,
                    other => panic!("expected an integer key, got {other}"),
                })
                .collect();
            (ids, next)
        }
        other => panic!("expected a page, got {other:?}"),
    }
}

#[test]
fn a_page_asks_for_the_index_it_needs() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["guild"]);
    let text = "GET player WHERE guild = 1 ORDER BY gold DESC PAGE 2";
    let e = db.execute_text(text, Params::new()).unwrap_err();
    assert_eq!(e.code, "index_required");
    assert!(e.message.contains("(guild, gold)"), "{e}");
    assert_eq!(page(&mut db, &format!("{text} SCAN")).0, [2, 4]);
    index(&mut db, "player", &["guild", "gold"]);
    let (first, next) = page(&mut db, text);
    assert_eq!(first, [2, 4]);
    let next = next.unwrap();
    assert_eq!(page(&mut db, &format!("{text} AFTER \"{next}\"")), (vec![1], None));
    // La dimensione può cambiare, il resto no.
    assert_eq!(
        page(
            &mut db,
            &format!("GET player PAGE 9 AFTER \"{next}\" ORDER BY gold DESC WHERE guild = 1")
        )
        .0,
        [1]
    );
    for other in [
        "GET player WHERE guild = 2 ORDER BY gold DESC PAGE 2",
        "GET player WHERE guild = 1 PAGE 2",
        "GET player PAGE 2",
        "GET ghost PAGE 2",
    ] {
        let e = db
            .execute_text(&format!("{other} AFTER \"{next}\""), Params::new())
            .unwrap_err();
        assert!(
            e.code == "invalid_param" && e.message.contains("different query"),
            "{other}: {e}"
        );
    }
    // Anche il valore di un parametro fa parte della query.
    let text = "GET player WHERE guild = $g ORDER BY gold PAGE 1 AFTER $after";
    let ask = |db: &mut Database, g: i64, after: Value| {
        let given = common::params(vec![("g", int(g)), ("after", Param::Value(after))]);
        db.execute_text(text, given)
    };
    let Output::Page { next: Some(next), .. } = ask(&mut db, 1, Value::Null).unwrap().output else {
        panic!("expected another page")
    };
    let next = Value::Str(next.into());
    assert!(ask(&mut db, 1, next.clone()).is_ok());
    assert_eq!(ask(&mut db, 2, next).unwrap_err().code, "invalid_param");
}

#[test]
fn wrong_pages_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    for (text, code) in [
        ("GET player PAGE 0", "type_error"),
        ("GET player PAGE -1", "type_error"),
        ("GET player PAGE 1.5", "type_error"),
        ("GET player PAGE 5000", "type_error"),
        ("GET player PAGE 1 LIMIT 1", "invalid_ast"),
        ("GET player LIMIT 1 AFTER \"x\"", "invalid_ast"),
        ("GET player PAGE 1 PAGE 2", "duplicate_argument"),
        ("GET player PAGE 1 AFTER \"\"", "invalid_param"),
        ("GET player PAGE 1 AFTER \"x\"", "invalid_param"),
        ("GET player PAGE 1 AFTER \"non \u{e8} valido!\"", "invalid_param"),
        ("GET player PAGE 1 AFTER 7", "invalid_param"),
        ("DELETE player PAGE 1", "syntax_error"),
        ("UPDATE player PAGE 1 SET a = 1", "syntax_error"),
        ("GET player(1) PAGE 1", "syntax_error"),
        ("GET player LIMIT 1 OFFSET 2", "syntax_error"),
    ] {
        assert_eq!(error(&mut db, text), code, "{text}");
    }
    // Un parametro NULL nel filtro: pagina vuota, non un errore.
    let given = params(vec![("g", Param::Value(Value::Null))]);
    let out = db.execute_text("GET player WHERE guild = $g PAGE 5", given).unwrap();
    assert_eq!(
        out.output,
        Output::Page {
            rows: vec![],
            next: None
        }
    );
}

/// Un gruppo più grande del limite di visita si sfoglia comunque.
#[test]
fn a_large_group_is_paged() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE GROUP team BY team FOR a, row, z");
    let ops: Vec<_> = (0..6000)
        .flat_map(|i| {
            ["a", "row", "z"].map(|ty| {
                let fields = [("team", Value::Int(i % 2))].into_iter().collect();
                db::WriteOp::Put(Identity::new(ty, Key::Int(i - 50)), fields)
            })
        })
        .collect();
    db.write(&ops).unwrap();
    for (order, start, step) in [("", -50, 2), (" ORDER BY id DESC", 5948, -2)] {
        let mut after = String::new();
        let mut expected = start;
        let mut pages = 0;
        loop {
            let (ids, next) = page(&mut db, &format!("GET row IN group team(0){order} PAGE 1000{after}"));
            for id in ids {
                assert_eq!(id, expected);
                expected += step;
            }
            pages += 1;
            match next {
                Some(next) => after = format!(" AFTER \"{next}\""),
                None => break,
            }
        }
        assert_eq!((pages, (expected - start) / step), (3, 3000));
    }
}

/// Righe nuove o cancellate fra due pagine non ne fanno ripetere altre.
#[test]
fn pages_do_not_repeat_when_rows_come_and_go() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["gold"]);
    let text = "GET player ORDER BY gold PAGE 2";
    let (first, next) = page(&mut db, text);
    assert_eq!(first, [1, 4]);
    run(
        &mut db,
        "ATOMIC CREATE player(10) WITH gold = 1 CREATE player(11) WITH gold = 250 DELETE player(4) END",
    );
    let (second, next) = page(&mut db, &format!("{text} AFTER \"{}\"", next.unwrap()));
    assert_eq!(second, [3, 11]);
    assert_eq!(
        page(&mut db, &format!("{text} AFTER \"{}\"", next.unwrap())),
        (vec![2, 5], None)
    );
}

/// Una pagina letta in un'azione che scrive entra nei suoi controlli.
#[test]
fn a_page_is_validated_at_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    players(&mut db);
    index(&mut db, "player", &["gold"]);
    let (_, next) = page(&mut db, "GET player ORDER BY gold PAGE 2");
    let text = format!(
        "ATOMIC UPSERT seen(1) WITH n = 1 GET player ORDER BY gold PAGE 2 AFTER \"{}\" END",
        next.unwrap()
    );
    let Output::Simulation { basis, .. } = run(&mut db, &format!("SIMULATE {text}")).output else {
        panic!("expected a simulation")
    };
    run(&mut db, "SET player(1).gold TO 40");
    db.check_basis(&basis).unwrap();
    run(&mut db, "CREATE player(12) WITH gold = 210");
    assert_eq!(db.check_basis(&basis).unwrap_err().code, "stale_simulation");
}

#[test]
fn filtered_pages_yield_and_reductions_preserve_key_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    for suffix in ["PAGE 1", "LIMIT 1"] {
        let text = format!("GET item WHERE n = 1 AND id + 0 = 0 {suffix}");
        assert!(db::is_long_read(&db.prepare_text(&text).unwrap()));
    }
    // Per chiave si perde l'unità nella somma. In ordine di n il risultato sarebbe 1.
    for (i, n, amount) in [(1, 1, 1.0e20), (2, 3, 1.0), (3, 2, -1.0e20)] {
        let fields = [("n", Value::Int(n)), ("amount", Value::Float(amount))]
            .into_iter()
            .collect();
        db.write(&[db::WriteOp::Put(Identity::new("item", Key::Int(i)), fields)])
            .unwrap();
    }
    let text = "RETURN SUM item.amount SCAN WHERE n > 0";
    assert_eq!(value(&run(&mut db, text)), Value::Float(0.0));
    index(&mut db, "item", &["n"]);
    assert_eq!(value(&run(&mut db, text)), Value::Float(0.0));
    assert_eq!(
        value(&run(
            &mut db,
            "ATOMIC DELETE item(2) CREATE item(4) WITH n = 4 RETURN COUNT item WHERE n > 0 END"
        )),
        Value::Int(3)
    );
    run(
        &mut db,
        "ATOMIC CREATE big(1) WITH n = 9223372036854775807 CREATE big(2) WITH n = 1 END",
    );
    assert_eq!(error(&mut db, "RETURN SUM big.n SCAN"), "overflow");
}

#[test]
fn arithmetic_validation_visits_long_chains_without_rechecking_each_subtree() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let text = format!("GET t SCAN WHERE n{} = 5", " + 1".repeat(80));
    db.prepare_text(&text).unwrap();
}
