//! Frasi sbagliate: devono dare un errore chiaro oppure non scegliere nulla.
//! Mai modificare più oggetti di quelli che l'autore intendeva.

mod common;
use common::*;
use entia_db_core::*;

fn jobs(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    for id in 1..=4 {
        run(
            &mut db,
            &format!("CREATE job({id}) WITH status = \"open\", n = {id}, ready = true"),
        );
    }
    db
}

fn fails(db: &mut Database, text: &str, code: &str, hint: &str) {
    let before = db.revision();
    let e = match db.execute_text(text, Params::new()) {
        Err(e) => e,
        Ok(out) => panic!("{text}: accepted, {:?}", out.output),
    };
    assert_eq!(e.code, code, "{text}: {e}");
    assert!(e.message.contains(hint), "{text}: `{}` lacks `{hint}`", e.message);
    assert!(
        e.position.is_some() || e.phase == Phase::Execute,
        "{text}: no position in {e}"
    );
    assert_eq!(db.revision(), before, "{text} wrote something");
}

fn count(db: &mut Database, filter: &str, params: Vec<(&str, Param)>) -> Value {
    let text = format!("RETURN COUNT job SCAN WHERE {filter}");
    let out = db
        .execute_text(&text, common::params(params))
        .unwrap_or_else(|e| panic!("{text}: {e}"));
    value(&out)
}

/// Un nome scritto male, un valore senza virgolette, un parametro NULL o di un
/// altro tipo non scelgono alcun oggetto, neppure in forma negata.
#[test]
fn unknown_never_selects() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = jobs(&dir);
    for filter in [
        "staus != \"open\"",
        "NOT staus = \"open\"",
        "NOT (staus = \"open\" AND n > 0)",
        "owner = bob",
        "owner != bob",
        "status = open",
        "status != open",
        "NOT n > \"a\"",
        "n != \"1\"",
        "NOT n = \"1\"",
        "missing",
        "NOT missing",
        "missing + 1 > 0",
        "-missing < 0",
        "NOT missing * 2 = 4",
    ] {
        assert_eq!(count(&mut db, filter, vec![]), Value::Int(0), "{filter}");
        let revision = db.revision();
        run(&mut db, &format!("DELETE job SCAN WHERE {filter}"));
        run(&mut db, &format!("UPDATE job SCAN WHERE {filter} SET hit = true"));
        assert_eq!(db.revision(), revision, "{filter}");
    }
    let null = || Param::Value(Value::Null);
    for filter in [
        "n = $x",
        "n != $x",
        "NOT n = $x",
        "n > $x",
        "missing = $x",
        "n = 1 AND status = $x",
    ] {
        assert_eq!(count(&mut db, filter, vec![("x", null())]), Value::Int(0), "{filter}");
    }
    // Un parametro NULL non chiede un indice: la risposta è già nota.
    let out = db
        .execute_text("GET job WHERE n = $x", params(vec![("x", null())]))
        .unwrap();
    assert_eq!(out.output, Output::Rows(vec![]));
}

/// La logica a tre valori non nasconde i termini noti.
#[test]
fn known_terms_still_decide() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = jobs(&dir);
    run(&mut db, "SET job(1).note TO null");
    run(&mut db, "SET job(2).note TO \"x\"");
    for (filter, expected) in [
        ("missing = 1 OR n = 2", 1),
        ("n = 2 OR missing = 1", 1),
        ("NOT (missing = 1 AND n = 2)", 3),
        ("missing = null", 4),
        ("missing != null", 0),
        ("note = null", 3),
        ("null = note", 3),
        ("note != null", 1),
        ("NOT note = null", 1),
        ("note = null AND n > 2", 2),
        ("ready", 4),
        ("NOT ready", 0),
        ("ready = true", 4),
        ("ready != false", 4),
        ("n = 1.0", 1),
        ("id = n", 4),
        ("id + 1 = n + 1", 4),
        ("status + \"!\" = \"open!\"", 4),
        ("EXISTS job(n + 1)", 3),
        ("job(1).n = n", 1),
    ] {
        assert_eq!(count(&mut db, filter, vec![]), Value::Int(expected), "{filter}");
    }
    // Il filtro facoltativo costruito con un parametro.
    let optional = "$n = null OR n = $n";
    let null = Param::Value(Value::Null);
    assert_eq!(count(&mut db, optional, vec![("n", null)]), Value::Int(4));
    assert_eq!(count(&mut db, optional, vec![("n", int(2))]), Value::Int(1));
}

#[test]
fn static_checks() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = jobs(&dir);
    for (text, hint) in [
        ("DELETE job SCAN WHERE 1 = 1", "two constants"),
        ("DELETE job SCAN WHERE true", "constant"),
        ("DELETE job SCAN WHERE null", "needs a condition"),
        ("DELETE job SCAN WHERE n = 1 OR true", "constant"),
        ("DELETE job SCAN WHERE n = 1 OR 1 = 1", "two constants"),
        ("DELETE job SCAN WHERE n = 1 OR 2", "needs a condition"),
        ("DELETE job SCAN WHERE n = n", "itself"),
        ("DELETE job SCAN WHERE n + 1 = n + 1", "itself"),
        ("DELETE job SCAN WHERE NOT n + 1", "NOT needs a condition"),
        ("DELETE job SCAN WHERE n + 1", "needs a condition"),
        ("DELETE job SCAN WHERE \"n\" = 1", "check the quotes"),
        ("DELETE job SCAN WHERE \"n\" = \"1\"", "two constants"),
        ("DELETE job SCAN WHERE n > null", "= null"),
        ("DELETE job SCAN WHERE n > true", "no order"),
        ("DELETE job SCAN WHERE (n > 1) = 5", "boolean"),
        ("DELETE job SCAN WHERE n * \"2\" = 4", "needs numbers"),
        ("DELETE job SCAN WHERE -ready = true AND -true = 1", "number"),
        ("DELETE job SCAN WHERE EXISTS job(1)", "does not read any field"),
        ("DELETE job SCAN WHERE job(1).n = 1", "does not read any field"),
        ("UPDATE job SCAN SET ready = true AND n = 5", "commas"),
        ("UPDATE job SCAN SET n = 5 AND ready = true", "needs a condition"),
        ("UPDATE job SCAN SET n = n + \"1\" * 2", "needs numbers"),
        ("GET job LIMIT 1.5", "LIMIT"),
        ("GET job LIMIT -1", "LIMIT"),
        ("GET job LIMIT \"5\"", "LIMIT"),
        ("GET job LIMIT null", "LIMIT"),
        ("GET job LIMIT 1 = 1", "two constants"),
        ("RETURN COUNT job SCAN WHERE n = n", "itself"),
    ] {
        fails(&mut db, text, "type_error", hint);
    }
    // Anche dentro un blocco, che si annulla intero.
    fails(
        &mut db,
        "ATOMIC CREATE job(9) DELETE job SCAN WHERE n = n END",
        "type_error",
        "itself",
    );
    // Un parametro si conosce solo all'esecuzione.
    for bad in [int(-1), Param::Value(Value::str("5")), Param::Value(Value::Null)] {
        let e = db
            .execute_text("GET job LIMIT $n", params(vec![("n", bad)]))
            .unwrap_err();
        assert_eq!(e.code, "type_error");
    }
}

#[test]
fn syntax_errors_explain_the_fix() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = jobs(&dir);
    for (text, hint) in [
        ("SELECT * FROM job", "GET type WHERE"),
        ("INSERT INTO job VALUES (1)", "CREATE type(id)"),
        ("GET * FROM job", "every field"),
        ("GET n FROM job", "GET type FIELDS n"),
        ("GET job WHERE n IS NULL", "= null"),
        ("GET job WHERE n IN (1, 2)", "a list is not supported"),
        ("GET job WHERE n BETWEEN 1 AND 2", "a >= low"),
        ("GET job WHERE status LIKE \"o\"", "patterns"),
        ("GET job WHERE n NOT IN (1)", "before the whole"),
        ("GET job SCAN GROUP BY n", "DEFINE AGGREGATE"),
        ("GET job LIMIT 1 OFFSET 2", "PAGE n AFTER $next"),
        ("GET job WHERE job.n = 1", "without its type"),
        ("GET job WHERE n = 1, ready = true", "AND"),
        ("GET job SCAN ORDER BY n, ready", "one field"),
        ("GET job SCAN ORDER n", "`BY`"),
        ("GET job WHERE ORDER BY n", "expected an expression"),
        ("GET job WHERE n = LIMIT 5", "expected an expression"),
        ("GET job WHERE", "expected an expression"),
        ("GET job WHERE n =", "expected an expression"),
        ("GET job WHERE n = 'a'", "double quotes"),
        ("GET job WHERE n = 1 && ready", "`AND`"),
        ("GET job WHERE n = 1 || ready", "`OR`"),
        ("GET job WHERE 1 < n < 3", "chained"),
        ("GET job WHERE (n = 1", "expected"),
        ("GET job WHERE n 1", "expected end of input"),
        ("GET job SCAN FIELDS n, SCAN", "last `,`"),
        ("GET job SCAN FIELDS", "field name"),
        ("GET job(1) WHERE n = 1", "names one object"),
        ("UPDATE job(1) SET n = 2 WHERE n = 1", "names one object"),
        ("DELETE job(1) WHERE n = 1", "names one object"),
        ("UPSERT job(1) WITH n = 1 WHERE n = 1", "names one object"),
        ("UPSERT job WITH n = 1", "expected an object"),
        ("UPSERT job(1) SET n = 1", "`WITH`"),
        ("CREATE job WHERE n = 1", "expected an object"),
        ("UPDATE job WHERE n = 1", "`SET`"),
        ("UPDATE job SCAN SET n TO 5", "expected"),
        ("GET job WEHRE n = 1", "did you mean `WHERE`"),
        ("GET job WHER n = 1", "did you mean `WHERE`"),
        ("GET job WHERE n = 1 LIMTI 5", "did you mean `LIMIT`"),
        ("GET job WHERE n = 1 ODER BY n", "did you mean `ORDER`"),
        ("GET job SCAN FEILDS n", "did you mean `FIELDS`"),
        ("ATOMIC DELETE job LIMIT 1 WHEER n = 2 END", "did you mean `WHERE`"),
        ("RETURN n", "expected"),
        ("RETURN SUM n WHERE n > 1", "needs an object type"),
        ("RETURN SUM job WHERE n > 1", "SUM type.field"),
    ] {
        fails(&mut db, text, "syntax_error", hint);
    }
    for (text, code) in [
        ("GET job WHERE n = 1 WHERE n = 2", "duplicate_argument"),
        ("GET job SCAN SCAN", "duplicate_argument"),
        ("GET job SCAN ORDER BY n ORDER BY n", "duplicate_argument"),
        ("GET job SCAN FIELDS n FIELDS n", "duplicate_argument"),
        ("GET job SCAN FIELDS n, n", "duplicate_argument"),
        ("UPDATE job SCAN SET n = 1, n = 2", "duplicate_argument"),
        ("UPDATE job SCAN SET id = 1", "invalid_ast"),
        ("ATOMIC GET job LIMIT 1 GET job LIMIT 1 END", "duplicate_argument"),
        ("GET job WHERE n > COUNT job SCAN WHERE n = 1", "invalid_ast"),
        ("UPDATE job SCAN SET n = COUNT job SCAN WHERE n = 1", "invalid_ast"),
    ] {
        fails(&mut db, text, code, "");
    }
}

/// Le frasi vicine a quelle vietate restano valide.
#[test]
fn valid_neighbours_are_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = jobs(&dir);
    for text in [
        "get job scan where n = 1 order by n desc limit 1 fields n",
        "GET job WHERE id = 1;",
        "GET job -- un commento\n WHERE id = 1",
        "GET job SCAN WHERE limit = 3 OR order = 1 OR set = 2 OR where = 1",
        "GET job SCAN WHERE ((n = 1) AND ((ready)))",
        "GET job SCAN WHERE n == 1 AND n <> 2",
        "GET job SCAN FIELDS id",
        "GET REF job(1)",
        "GET ACTOR job(1)",
        "RETURN (COUNT job SCAN WHERE n = 1) + 1 AS a, (COUNT job SCAN) AS b",
        "ATOMIC UPDATE job WHERE id = 1 SET n = 1 SET job(1).n TO 1 DELETE job WHERE id = 99 END",
        "ATOMIC REQUIRE (COUNT job SCAN WHERE n = 1) = 1 GET job LIMIT 1 END",
    ] {
        let result = db.execute_text(text, Params::new());
        if text.contains("ACTOR") {
            assert_ne!(result.unwrap_err().code, "syntax_error");
        } else {
            result.unwrap_or_else(|e| panic!("{text}: {e}"));
        }
    }
}

#[test]
fn a_declared_type_rejects_other_values() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = jobs(&dir);
    db.command(&Term::tuple(vec![
        Term::atom("schema"),
        Term::str("job"),
        Term::Map(vec![
            (Term::str("n"), Term::str("integer")),
            (Term::str("status"), Term::str("string")),
        ]),
    ]))
    .unwrap();
    for filter in [
        "n = \"1\"",
        "\"1\" != n",
        "ready AND (n = 2 OR NOT n = \"2\")",
        "status > 3",
        "n = true",
    ] {
        let text = format!("DELETE job SCAN WHERE {filter}");
        fails(&mut db, &text, "type_error", "is declared");
    }
    let e = db
        .execute_text(
            "GET job SCAN WHERE n = $n",
            params(vec![("n", Param::Value(Value::str("1")))]),
        )
        .unwrap_err();
    assert!(e.message.contains("job.n is declared integer"), "{e}");
    for filter in ["n = 1.0", "n = null", "ready = true", "extra = \"x\""] {
        count(&mut db, filter, vec![]);
    }
}

/// Le regole usano le stesse query e gli stessi controlli, anche riaperte.
#[test]
fn rules_and_stored_actions() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = jobs(&dir);
    fails(
        &mut db,
        "DEFINE RULE bad ON job DELETE DO DELETE note SCAN WHERE n = n END",
        "type_error",
        "itself",
    );
    run(
        &mut db,
        "DEFINE RULE tidy ON job DELETE DO
            DELETE note SCAN WHERE job = $self.id
            UPSERT stats(1) WITH open = COUNT job SCAN WHERE status = \"open\"
        END",
    );
    run(
        &mut db,
        "ATOMIC CREATE note(1) WITH job = 2 CREATE note(2) WITH job = 3 END",
    );
    drop(db);
    let mut db = open(&dir);
    run(&mut db, "DELETE job(2)");
    assert_eq!(value(&run(&mut db, "RETURN COUNT note SCAN")), Value::Int(1));
    assert_eq!(value(&run(&mut db, "RETURN stats(1).open")), Value::Int(3));
}

#[test]
fn a_malformed_ast_is_rejected() {
    let a = Term::atom;
    let t = Term::tuple;
    let field = || t(vec![a("field"), Term::str("n")]);
    let cond = || t(vec![a("=="), field(), Term::Int(1)]);
    let clause = |k: &str, v: Term| t(vec![a(k), v]);
    let query = |c: Vec<Term>| t(vec![a("query"), Term::str("job"), Term::List(c)]);
    let dir = tempfile::tempdir().unwrap();
    let db = jobs(&dir);
    let prepare = |stmt: Term| db.prepare_ast(&t(vec![a("eal"), Term::Int(1), stmt]));

    prepare(t(vec![a("delete"), query(vec![clause("where", cond())])])).unwrap();
    for (stmt, code) in [
        (
            t(vec![
                a("delete"),
                query(vec![clause("where", cond()), clause("where", cond())]),
            ]),
            "duplicate_argument",
        ),
        (t(vec![a("delete"), query(vec![clause("wher", cond())])]), "invalid_ast"),
        (
            t(vec![a("delete"), query(vec![clause("where", Term::Nil)])]),
            "type_error",
        ),
        (
            t(vec![a("delete"), query(vec![clause("scan", Term::Int(1))])]),
            "invalid_ast",
        ),
        (
            t(vec![a("get"), query(vec![clause("limit", Term::Int(-1))])]),
            "type_error",
        ),
        (
            t(vec![
                a("get"),
                query(vec![clause("order", t(vec![Term::str("n"), a("up")]))]),
            ]),
            "invalid_ast",
        ),
        (t(vec![a("get"), t(vec![a("query"), Term::str("job")])]), "invalid_ast"),
        // Un campo senza oggetto vale solo dentro una query.
        (t(vec![a("return"), Term::List(vec![field()])]), "invalid_ast"),
        (t(vec![a("require"), cond()]), "invalid_ast"),
        (t(vec![a("get"), query(vec![clause("limit", field())])]), "invalid_ast"),
        (t(vec![a("set"), field(), Term::Int(1)]), "invalid_ast"),
    ] {
        assert_eq!(
            prepare(stmt.clone()).expect_err(&format!("{stmt:?}")).code,
            code,
            "{stmt:?}"
        );
    }
}
