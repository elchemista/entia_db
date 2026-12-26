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
