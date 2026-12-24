mod common;

use common::*;
use entia_db_core::{db::Reply, *};

fn plan() -> Term {
    let mana = Term::str("mana");
    let field = Term::tuple(vec![mana.clone(), Term::str("integer")]);
    let op = Term::tuple(vec![
        Term::atom("add_fields"),
        Term::str("player"),
        Term::List(vec![field]),
        Term::Map(vec![(mana, Term::Int(0))]),
    ]);
    let file = Term::tuple(vec![
        Term::Int(20261224090000),
        Term::str("magic"),
        Term::str(&"a".repeat(64)),
        Term::List(vec![op]),
    ]);
    Term::tuple(vec![Term::atom("catalog_migrate"), Term::List(vec![file])])
}

#[test]
fn only_the_catalog_changes_until_the_first_real_write() {
    let dir = tempfile::tempdir().unwrap();
    let id = Identity::new("player", Key::Int(1));
    let untouched = Identity::new("player", Key::Int(2));
    let mut db = open(&dir);
    run(
        &mut db,
        "ATOMIC CREATE player(1) WITH hp = 5 CREATE player(2) WITH hp = 4 END",
    );
    let prior = db.object(&id).unwrap().clone();
    assert!(matches!(db.command(&plan()), Ok((Reply::Number(1), _))));
    assert_eq!(db.object(&id), Some(&prior));
    assert_eq!(db.row(&id).unwrap().fields.get("mana"), Some(&Value::Int(0)));
    assert_eq!(value(&run(&mut db, "RETURN player(1).mana")), Value::Int(0));
    drop(db);

    let mut db = open(&dir);
    assert_eq!(db.object(&id), Some(&prior));
    run(&mut db, "INCREASE player(1).mana BY 10");
    drop(db);

    let db = open(&dir);
    assert_eq!(db.object(&id).unwrap().fields.get("mana"), Some(&Value::Int(10)));
    assert!(!db.object(&untouched).unwrap().fields.contains_key("mana"));
    assert_eq!(db.row(&untouched).unwrap().fields.get("mana"), Some(&Value::Int(0)));
}

#[test]
fn checks_the_logical_width_before_committing_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let id = Identity::new("player", Key::Int(1));
    let fields = (0..value::limits::MAX_FIELDS_PER_OBJECT)
        .map(|i| (format!("field_{i}"), Value::Int(0)))
        .collect();
    db.write(&[db::WriteOp::Put(id, fields)]).unwrap();
    let before = db.revision();
    assert!(matches!(
        db.command(&plan()),
        Err(Error {
            code: "limit_exceeded",
            ..
        })
    ));
    assert_eq!(db.revision(), before);
    run(&mut db, "REMOVE player(1).field_0");
    assert!(matches!(db.command(&plan()), Ok((Reply::Number(1), _))));
}
