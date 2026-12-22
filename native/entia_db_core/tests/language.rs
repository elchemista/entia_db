mod common;

use common::*;
use entia_db_core::ast::*;
use entia_db_core::parser::{parse_action, parse_watch};
use entia_db_core::{decode, Delivery, Selector, Term, Value};

fn a(name: &str) -> Term {
    Term::atom(name)
}
fn s(text: &str) -> Term {
    Term::str(text)
}
fn t(items: Vec<Term>) -> Term {
    Term::Tuple(items)
}
fn param(name: &str) -> Term {
    t(vec![a("param"), s(name)])
}
fn field(target: Term, name: &str) -> Term {
    t(vec![a("field"), target, s(name)])
}
fn group(name: &str, key: Term) -> Term {
    t(vec![a("group"), s(name), key])
}

fn travel_ast() -> Term {
    let ship = || param("ship");
    t(vec![
        a("eal"),
        Term::Int(1),
        t(vec![
            a("atomic"),
            Term::List(vec![
                t(vec![a("require"), t(vec![a("is"), ship(), s("fleet")])]),
                t(vec![a("require"), t(vec![a(">"), param("cost"), Term::Int(0)])]),
                t(vec![
                    a("require"),
                    t(vec![a(">="), field(ship(), "fuel"), param("cost")]),
                ]),
                t(vec![a("decrease"), field(ship(), "fuel"), param("cost")]),
                t(vec![a("set"), field(ship(), "status"), s("moving")]),
                t(vec![
                    a("move"),
                    ship(),
                    group("sector", param("from")),
                    group("sector", param("to")),
                ]),
                t(vec![
                    a("emit"),
                    s("fleet_departed"),
                    Term::List(vec![
                        t(vec![s("fleet"), t(vec![a("id"), ship()])]),
                        t(vec![s("destination"), param("to")]),
                    ]),
                ]),
                t(vec![a("return"), Term::List(vec![field(ship(), "fuel")])]),
            ]),
        ]),
    ])
}

#[test]
fn text_and_ast_produce_the_same_action() {
    let from_text = parse_action(TRAVEL).unwrap();
    let from_ast = decode::action(&travel_ast()).unwrap();
    assert_eq!(from_text, from_ast);
    assert!(from_text.atomic);
    assert_eq!(from_text.stmts.len(), 8);
}

#[test]
fn keywords_ignore_case_and_names_keep_it() {
    let lower = parse_action(r#"atomic set $Ship.Fuel to 1 end"#).unwrap();
    let upper = parse_action(r#"ATOMIC SET $Ship.Fuel TO 1 END"#).unwrap();
    assert_eq!(lower, upper);
    match &lower.stmts[0].kind {
        StmtKind::Set { field, .. } => {
            assert_eq!(field.field, "Fuel");
            assert_eq!(field.target, Target::Param("Ship".into()));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn strings_preserve_spaces_and_escapes() {
    let action = parse_action(r#"SET $s.name TO "  ciao, \"mondo\"!\n""#).unwrap();
    match &action.stmts[0].kind {
        StmtKind::Set {
            value: Expr::Lit(Value::Str(v)),
            ..
        } => assert_eq!(&**v, "  ciao, \"mondo\"!\n"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn syntax_errors_carry_position() {
    let err = parse_action("ATOMIC\n  SET $s.fuel 10\nEND").unwrap_err();
    assert_eq!(err.code, "syntax_error");
    let pos = err.position.unwrap();
    assert_eq!((pos.line, pos.column), (2, 15));

    let err = parse_action("ATOMIC SET $s.fuel TO 1").unwrap_err();
    assert_eq!(err.code, "syntax_error", "missing END");

    let err = parse_action("SET $s.fuel TO 1 garbage").unwrap_err();
    assert_eq!(err.code, "syntax_error", "input must be fully consumed");

    let err = parse_action("FROBNICATE $s").unwrap_err();
    assert_eq!(err.code, "syntax_error");
}

#[test]
fn out_of_range_and_duplicates_are_rejected() {
    assert_eq!(
        parse_action("SET $s.x TO 9223372036854775808").unwrap_err().code,
        "out_of_range"
    );
    let min = parse_action("SET $s.x TO -9223372036854775808").unwrap();
    match &min.stmts[0].kind {
        StmtKind::Set {
            value: Expr::Lit(Value::Int(i)),
            ..
        } => assert_eq!(*i, i64::MIN),
        other => panic!("{other:?}"),
    }
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let err = db
        .prepare_text(r#"CREATE fleet("F1") WITH fuel = 1, fuel = 2"#)
        .unwrap_err();
    assert_eq!(err.code, "duplicate_argument");
    let err = db.prepare_text("ATOMIC RETURN $a RETURN $b END").unwrap_err();
    assert_eq!(err.code, "duplicate_argument");
    let err = db.prepare_text("RETURN $s.fuel, $t.fuel").unwrap_err();
    assert_eq!(err.code, "duplicate_argument");
    let err = db.prepare_text("RETURN 1 + 2, $x").unwrap_err();
    assert_eq!(err.code, "syntax_error", "computed values need AS");
}

#[test]
fn ast_errors_carry_a_path() {
    let bad = t(vec![
        a("eal"),
        Term::Int(1),
        t(vec![a("atomic"), Term::List(vec![t(vec![a("frob")])])]),
    ]);
    let err = decode::action(&bad).unwrap_err();
    assert_eq!(err.code, "invalid_ast");
    assert_eq!(err.path.as_deref(), Some("$[2][1][0]"));

    let wrong_version = t(vec![a("eal"), Term::Int(2), t(vec![a("delete"), param("x")])]);
    assert_eq!(decode::action(&wrong_version).unwrap_err().code, "unsupported_version");
}

#[test]
fn deep_nesting_is_limited() {
    let text = format!("REQUIRE {}true{}", "(".repeat(100), ")".repeat(100));
    assert_eq!(parse_action(&text).unwrap_err().code, "limit_exceeded");
}

#[test]
fn parses_watch() {
    let spec = parse_watch(
        r#"WATCH fleet IN group sector(13) WHERE status = "moving" RETURN id, health ON ENTER, CHANGE, EXIT"#,
    )
    .unwrap();
    match &spec.selector {
        Selector::Group { ty, group } => {
            assert_eq!(ty.as_deref(), Some("fleet"));
            assert_eq!(group.name, "sector");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(spec.filter, Some(("status".into(), Value::Str("moving".into()))));
    assert_eq!(
        spec.fields.as_ref().unwrap(),
        &vec!["id".to_string(), "health".to_string()]
    );
    let obj = parse_watch(r#"WATCH fleet("F6") RETURN health ON CHANGE"#).unwrap();
    assert!(matches!(obj.selector, Selector::Object(_)));
    assert!(!obj.on.enter && obj.on.change && !obj.on.exit);
    assert_eq!(
        parse_watch(r#"WATCH fleet("F6") ON CHANGE, CHANGE"#).unwrap_err().code,
        "duplicate_argument"
    );
    let _ = Delivery::Delta;
}

#[test]
fn long_chains_and_nested_loops_are_limited_before_recursion() {
    let chain = |op: &str, n: usize| format!("RETURN {}1", format!("1 {op} ").repeat(n));
    for op in ["+", "*"] {
        assert!(parse_action(&chain(op, 256)).is_ok());
        assert_eq!(parse_action(&chain(op, 257)).unwrap_err().code, "limit_exceeded");
        assert_eq!(parse_action(&chain(op, 9000)).unwrap_err().code, "limit_exceeded");
    }
    // AND e OR lunghi si bilanciano: conta solo la profondità degli operandi.
    for op in ["AND", "OR"] {
        assert!(parse_action(&chain(op, 9000)).is_ok());
        let deep = format!("RETURN TRUE {op} 1 = {}", &chain("+", 256)[7..]);
        assert_eq!(parse_action(&deep).unwrap_err().code, "limit_exceeded");
    }
    // Gli annidamenti si sommano anche attraverso parentesi e chiavi.
    let half = &chain("+", 150)[7..];
    for src in [
        format!("RETURN ({half}) + {half}"),
        format!("RETURN t({half}).n + {half}"),
    ] {
        assert_eq!(parse_action(&src).unwrap_err().code, "limit_exceeded");
    }
    // Il limite vale per espressione, non per azione.
    let one = chain("+", 200);
    let two = format!("RETURN {} AS a, {} AS b", &one[7..], &one[7..]);
    assert!(parse_action(&two).is_ok());
    let nested = |n: usize| {
        let open: String = (0..n).map(|i| format!("FOR EACH $v{i} IN GROUP g(1) DO ")).collect();
        format!("{open} DELETE t(1) {}", "END ".repeat(n))
    };
    assert!(parse_action(&nested(31)).is_ok());
    assert_eq!(parse_action(&nested(1500)).unwrap_err().code, "limit_exceeded");
}

#[test]
fn errors_at_the_end_of_input_name_the_end() {
    for src in ["EMIT", "SEND", "CREATE t(1) WITH a =", "FOR EACH"] {
        let e = parse_action(src).unwrap_err();
        assert!(e.message.contains("found end of input"), "{src}: {}", e.message);
    }
    assert!(parse_action("SCHEDULE ACTION a FOR t(1) AFTER 1 SECONDS WITH a = 1 WITH PRIORITY 3").is_err());
}

#[test]
fn stored_sources_keep_the_nesting_they_were_accepted_with() {
    use entia_db_core::parser::{parse_catalog, parse_stored_action, parse_stored_catalog};
    let sum = |n: usize| format!("1{}", " + 1".repeat(n));
    let action = format!("RETURN {}", sum(400));
    assert_eq!(parse_action(&action).unwrap_err().code, "limit_exceeded");
    assert!(parse_stored_action(&action).is_ok());
    let rule = format!("DEFINE RULE r ON t CREATE DO SET $self.n TO {} END", sum(400));
    assert_eq!(parse_catalog(&rule).unwrap_err().code, "limit_exceeded");
    assert!(parse_stored_catalog(&rule).is_ok());
    assert!(parse_stored_action(&format!("RETURN {}", sum(5000))).is_err());
}
