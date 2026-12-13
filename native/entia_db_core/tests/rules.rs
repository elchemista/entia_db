mod common;

use common::*;
use entia_db_core::*;

const CONSUME: &str = r#"
DEFINE RULE consume_on_arrival
  ON fleet MOVE FROM group sector(*) TO group sector(*) AS $jump
  DO
    DECREASE $self.fuel BY $self.burn
    REQUIRE $self.fuel >= 0
    SET $self.status TO "idle"
    EMIT "fleet_arrived" WITH fleet = $self.id, sector = $jump.to
END
"#;

const REFUEL: &str = r#"
DEFINE RULE refuel_at_depot
  ON EVENT "fleet_arrived" AS $e
  WHERE EXISTS depot($e.sector) AND depot($e.sector).fuel >= 50
  DO
    DECREASE depot($e.sector).fuel BY 50
    INCREASE fleet($e.fleet).fuel BY 50
END
"#;

const TRAVEL: &str = r#"MOVE fleet("F6") FROM group sector(12) TO group sector(13)"#;

fn atlas(db: &mut Database, depot_fuel: i64, burn: i64) {
    run(
        db,
        &format!(
            r#"ATOMIC
                CREATE fleet("F6") WITH fuel = 100, burn = {burn}, status = "moving"
                JOIN fleet("F6") TO group sector(12)
                CREATE depot(13) WITH fuel = {depot_fuel}
            END"#
        ),
    );
    db.catalog_text(CONSUME).unwrap();
    db.catalog_text(REFUEL).unwrap();
}

fn field(db: &Database, ty: &str, id: Key, name: &str) -> Option<Value> {
    db.object(&Identity::new(ty, id))?.fields.get(name).cloned()
}

fn f6() -> Key {
    Key::Str("F6".into())
}

#[test]
fn arrival_consumes_fuel_and_refuels_in_one_revision() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    atlas(&mut db, 200, 30);
    let (sector, _) = db
        .subscribe(
            Database::parse_watch("WATCH fleet IN group sector(13)").unwrap(),
            Delivery::Delta,
            None,
        )
        .unwrap();
    let (events, _) = db
        .subscribe(
            Database::parse_watch(r#"WATCH EVENTS "fleet_arrived""#).unwrap(),
            Delivery::Delta,
            None,
        )
        .unwrap();
    let before = db.revision();

    let out = run(&mut db, TRAVEL);
    assert_eq!(out.revision, before + 1, "action and rules share one revision");
    assert_eq!(field(&db, "fleet", f6(), "fuel"), Some(Value::Int(120)));
    assert_eq!(field(&db, "fleet", f6(), "status"), Some(Value::str("idle")));
    assert_eq!(field(&db, "depot", Key::Int(13), "fuel"), Some(Value::Int(150)));

    let mut seen_enter = false;
    let mut seen_event = false;
    for n in &out.notifications {
        let Message::Delta { revision, changes } = &n.message else {
            panic!()
        };
        assert_eq!(*revision, out.revision);
        if n.subscription == sector {
            seen_enter = matches!(&changes[..], [RowChange::Enter { payload: Payload::Fields(f), .. }]
                if f.get("fuel") == Some(&Value::Int(120)));
        }
        if n.subscription == events {
            seen_event = matches!(&changes[..], [RowChange::Event(e)] if e.name == "fleet_arrived");
        }
    }
    assert!(seen_enter && seen_event);
}

#[test]
fn simulate_lists_the_rules_that_would_fire() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    atlas(&mut db, 200, 30);
    let rev = db.revision();
    let out = run(&mut db, &format!("SIMULATE {TRAVEL}"));
    let Output::Simulation { fired, changes, .. } = out.output else {
        panic!()
    };
    let summary: Vec<(&str, usize)> = fired.iter().map(|f| (f.rule.as_str(), f.depth)).collect();
    assert_eq!(summary, [("consume_on_arrival", 1), ("refuel_at_depot", 2)]);
    assert_eq!(fired[1].event.as_deref(), Some("fleet_arrived"));
    assert_eq!(changes.len(), 2, "fleet and depot");
    assert_eq!(db.revision(), rev);
    assert_eq!(field(&db, "fleet", f6(), "fuel"), Some(Value::Int(100)));
}

#[test]
fn require_in_a_rule_vetoes_the_whole_action() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    atlas(&mut db, 200, 1000);
    let rev = db.revision();
    let err = db.execute_text(TRAVEL, Params::new()).unwrap_err();
    assert_eq!(err.code, "requirement_failed");
    assert!(
        err.message.contains("rule `consume_on_arrival` on fleet(\"F6\")"),
        "{}",
        err.message
    );
    assert_eq!(db.revision(), rev);
    assert_eq!(field(&db, "fleet", f6(), "fuel"), Some(Value::Int(100)));
    assert_eq!(
        db.members(&Group::new("sector", Key::Int(12))),
        vec![Identity::new("fleet", f6())],
        "the MOVE is rolled back too"
    );
}

#[test]
fn where_false_skips_the_rule_without_failing() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    atlas(&mut db, 10, 30);
    run(&mut db, TRAVEL);
    assert_eq!(field(&db, "fleet", f6(), "fuel"), Some(Value::Int(70)));
    assert_eq!(field(&db, "depot", Key::Int(13), "fuel"), Some(Value::Int(10)));
}

#[test]
fn cascades_stop_at_the_depth_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.catalog_text(r#"DEFINE RULE echo ON EVENT "tick" DO EMIT "tick" END"#)
        .unwrap();
    let rev = db.revision();
    let err = db.execute_text(r#"EMIT "tick""#, Params::new()).unwrap_err();
    assert_eq!(err.code, "limit_exceeded");
    assert!(err.message.contains("echo"), "{}", err.message);
    assert_eq!(db.revision(), rev);

    // Una catena finita entro il limite viene eseguita.
    db.catalog_text("DROP RULE echo").unwrap();
    db.catalog_text(r#"DEFINE RULE a ON EVENT "one" DO EMIT "two" END"#)
        .unwrap();
    db.catalog_text(r#"DEFINE RULE b ON EVENT "two" DO CREATE marker(1) END"#)
        .unwrap();
    run(&mut db, r#"EMIT "one""#);
    assert!(db.object(&Identity::new("marker", Key::Int(1))).is_some());
}

#[test]
fn lifecycle_change_and_edge_triggers() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    for rule in [
        "DEFINE RULE born ON item CREATE DO SET $self.created TO true END",
        "DEFINE RULE track ON item CHANGE level DO SET $self.previous TO $old.level END",
        "DEFINE RULE alarm ON item WHEN $self.level > 10 DO INCREASE $self.alarms BY 1 END",
        r#"DEFINE RULE gone ON item DELETE DO EMIT "gone" WITH level = $old.level, item = $self.id END"#,
    ] {
        db.catalog_text(rule).unwrap();
    }
    let (sub, _) = db
        .subscribe(
            Database::parse_watch(r#"WATCH EVENTS "gone""#).unwrap(),
            Delivery::Delta,
            None,
        )
        .unwrap();
    let item = || Key::Int(1);
    run(&mut db, "CREATE item(1) WITH level = 1, alarms = 0");
    assert_eq!(field(&db, "item", item(), "created"), Some(Value::Bool(true)));
    run(&mut db, "SET item(1).level TO 5");
    assert_eq!(field(&db, "item", item(), "previous"), Some(Value::Int(1)));
    run(&mut db, "SET item(1).level TO 20");
    assert_eq!(field(&db, "item", item(), "alarms"), Some(Value::Int(1)));
    run(&mut db, "SET item(1).level TO 30");
    assert_eq!(
        field(&db, "item", item(), "alarms"),
        Some(Value::Int(1)),
        "WHEN fires on the edge only"
    );
    run(&mut db, "SET item(1).level TO 2");
    run(&mut db, "SET item(1).level TO 15");
    assert_eq!(field(&db, "item", item(), "alarms"), Some(Value::Int(2)));
    assert_eq!(field(&db, "item", item(), "previous"), Some(Value::Int(2)));

    let out = run(&mut db, "DELETE item(1)");
    let n = out.notifications.iter().find(|n| n.subscription == sub).unwrap();
    let Message::Delta { changes, .. } = &n.message else {
        panic!()
    };
    assert!(matches!(&changes[..], [RowChange::Event(e)]
        if e.fields == vec![("level".to_string(), Value::Int(15)), ("item".to_string(), Value::Int(1))]));
}

#[test]
fn dynamic_groups_and_links_trigger_rules() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "ATOMIC CREATE fleet(1) WITH hp = 90 CREATE fleet(2) WITH hp = 90 END",
    );
    let dynamic = Term::Tuple(vec![
        Term::atom("dynamic"),
        Term::str("damaged"),
        Term::str("fleet"),
        Term::atom("lt"),
        Term::str("hp"),
        Term::Int(30),
    ]);
    db.command(&dynamic).unwrap();
    db.catalog_text(r#"DEFINE RULE repair ON fleet ENTER damaged DO SET $self.status TO "repair" END"#)
        .unwrap();
    db.catalog_text("DEFINE RULE tow ON fleet LINK tows AS $t DO SET $t.towed_by TO $self.id END")
        .unwrap();
    db.catalog_text(r#"DEFINE RULE released ON fleet UNLINK tows DO SET $other.towed_by TO null END"#)
        .unwrap();

    run(&mut db, "SET fleet(1).hp TO 20");
    assert_eq!(field(&db, "fleet", Key::Int(1), "status"), Some(Value::str("repair")));
    run(&mut db, "SET fleet(1).hp TO 10");
    run(&mut db, "LINK fleet(2) TO fleet(1) AS tows");
    assert_eq!(field(&db, "fleet", Key::Int(1), "towed_by"), Some(Value::Int(2)));
    run(&mut db, "UNLINK fleet(2) FROM fleet(1) AS tows");
    assert_eq!(field(&db, "fleet", Key::Int(1), "towed_by"), Some(Value::Null));
}

#[test]
fn rules_survive_reopen_and_drop_is_persistent() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = open(&dir);
        atlas(&mut db, 200, 30);
        db.catalog_text("DEFINE RULE born ON depot CREATE DO SET $self.new TO true END")
            .unwrap();
        db.catalog_text("DROP RULE born").unwrap();
    }
    let mut db = open(&dir);
    assert_eq!(db.rules(), ["consume_on_arrival", "refuel_at_depot"]);
    run(&mut db, TRAVEL);
    assert_eq!(field(&db, "fleet", f6(), "fuel"), Some(Value::Int(120)));
    run(&mut db, "CREATE depot(1)");
    assert_eq!(field(&db, "depot", Key::Int(1), "new"), None);
    assert_eq!(db.catalog_text("DROP RULE born").unwrap_err().code, "not_found");
}

#[test]
fn invalid_rules_are_rejected_before_installation() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let code = |db: &mut Database, text: &str| db.catalog_text(text).unwrap_err().code;
    assert_eq!(
        code(&mut db, "DEFINE RULE r ON fleet CREATE DO SET $x.a TO 1 END"),
        "unknown_param"
    );
    assert_eq!(
        code(&mut db, "DEFINE RULE r ON fleet CREATE DO RETURN $self.a END"),
        "invalid_param"
    );
    assert_eq!(
        code(&mut db, r#"DEFINE RULE r ON EVENT "e" DO SET $event.a TO 1 END"#),
        "invalid_param"
    );
    assert_eq!(
        code(
            &mut db,
            "DEFINE RULE r ON fleet WHEN depot(1).fuel > 1 DO SET $self.a TO 1 END"
        ),
        "invalid_param"
    );
    assert_eq!(
        code(&mut db, "DEFINE RULE r ON fleet CREATE AS $x DO SET $self.a TO 1 END"),
        "syntax_error"
    );
    assert_eq!(
        code(&mut db, r#"DEFINE RULE r ON EVENT "e" DO SET depot(1).a TO $event END"#),
        "invalid_param"
    );
    let err = db
        .catalog_text("DEFINE RULE r\nON fleet CREATE\nSET $self.a TO 1 END")
        .unwrap_err();
    assert_eq!(err.code, "syntax_error");
    assert_eq!(err.position.unwrap().line, 3);
    assert!(db.rules().is_empty());

    assert!(parser::is_catalog("  define rule x ON EVENT \"e\" DO EMIT \"f\" END"));
    assert!(parser::is_catalog("DROP RULE x"));
    assert!(!parser::is_catalog("DEFINE ACTION x AS SET $s.a TO 1"));
}
