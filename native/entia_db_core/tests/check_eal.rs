//! Controlli offline sul testo EAL, con la stessa grammatica dell'esecuzione.

mod common;
use common::*;
use entia_db_core::{parser, Phase, Pos};

#[test]
fn action_definitions_are_parsed_and_installed_by_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let source = "-- action\n define ACTION x AS SET $s.a TO 1";
    assert!(parser::is_catalog(source));
    parser::validate(source).unwrap();
    assert!(db.registered("x").is_err());
    run(&mut db, source);
    let saved = db.registered("x").unwrap();
    assert_eq!(saved.action, parser::parse_action("SET $s.a TO 1").unwrap());

    let invalid = "DEFINE ACTION x AS GET task PAGE 0";
    let err = parser::validate(invalid).unwrap_err();
    assert_eq!(db.catalog_text(invalid).unwrap_err(), err);
    assert_eq!(db.registered("x").unwrap(), saved);
}

#[test]
fn syntax_is_independent_of_the_plan() {
    for source in [
        "GET task PAGE 0",
        "GET task LIMIT 2 PAGE 1",
        "SHOW task AFTER \"bogus\"",
        "DEFINE ACTION a AS SET $x.n TO $x",
        "DEFINE RULE added ON task CREATE DO SET $unbound.seen TO true END",
        "IN FORK a DO RETURN 1; GET task SCAN WHERE true END",
        "SIMULATE DO RETURN 1; GET task PAGE 1 AFTER 3 END",
    ] {
        parser::check_syntax(source).unwrap();
        let err = parser::validate(source).unwrap_err();
        assert_eq!(err.phase, Phase::Validate, "{source}");
        assert!(err.position.is_some(), "{source}");
    }
}

#[test]
fn bad_input_keeps_the_original_position_in_nested_commands() {
    let source = "-- è\nIN FORK a IN FORK b DEFINE ACTION x AS\n  GET task WEHRE n = 1";
    let err = parser::check_syntax(source).unwrap_err();
    assert_eq!(err.position, Some(Pos { line: 3, column: 12 }));
    assert!(err.message.contains("did you mean `WHERE`"));
    assert_eq!(parser::validate(source), Err(err));

    let source = format!("{}GET task WHERE", "IN FORK a ".repeat(4000));
    let err = parser::check_syntax(&source).unwrap_err();
    assert_eq!(err.position.unwrap().column as usize, source.len() + 1);
}

#[test]
fn a_cursor_survives_changes_to_source_positions() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "ATOMIC CREATE task(1) CREATE task(2) END");
    let entia_db_core::Output::Page { next: Some(next), .. } = run(&mut db, "GET task WHERE id > 0 PAGE 1").output
    else {
        panic!("missing next page")
    };
    let source = format!("-- è\nGET task\n WHERE id > 0\n PAGE 1 AFTER \"{next}\"");
    parser::validate(&source).unwrap();
    assert!(matches!(
        run(&mut db, &source).output,
        entia_db_core::Output::Page { next: None, .. }
    ));
}
