//! Gruppi spaziali, fork, spiegazione con base e budget delle azioni.
mod common;
use common::*;
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

fn cell(name: &str, key: &str) -> Group {
    Group::new(name, Key::Str(key.into()))
}

#[test]
fn a_spatial_group_follows_the_coordinates() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = open(&dir);
        run(&mut db, "CREATE ship(1) WITH x = 120, y = -30");
        run(&mut db, "DEFINE SPATIAL GROUP nearby FOR ship USING x, y CELL 100");
        assert_eq!(db.members(&cell("nearby", "1:-1")), vec![id("ship", 1)]);
        run(&mut db, "UPDATE ship(1) SET x = 250, y = 10");
        assert!(db.members(&cell("nearby", "1:-1")).is_empty());
        assert_eq!(db.members(&cell("nearby", "2:0")), vec![id("ship", 1)]);
        run(&mut db, "REMOVE ship(1).x");
        assert!(db.object(&id("ship", 1)).unwrap().groups.is_empty());
        run(&mut db, "SET ship(1).x TO 5.5");
        let err = db
            .execute_text("JOIN ship(1) TO group nearby(\"9:9\")", Params::new())
            .unwrap_err();
        assert_eq!(err.code, "keyed_group");
        db.flush().unwrap();
    }
    let db = open(&dir);
    assert_eq!(db.members(&cell("nearby", "0:0")), vec![id("ship", 1)]);
}

#[test]
fn a_fork_runs_actions_without_touching_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE GROUP fleet BY fleet_id FOR ship");
    run(&mut db, "CREATE ship(1) WITH fleet_id = 7, hp = 10");
    let mut fork = db.fork().unwrap();
    assert_eq!(fork.revision(), db.revision());
    run(&mut fork, "UPDATE ship(1) SET hp = 0, fleet_id = 8");
    run(&mut fork, "CREATE ship(2) WITH fleet_id = 8");
    // Il fork conosce i gruppi a chiave del catalogo.
    assert_eq!(
        fork.members(&Group::new("fleet", Key::Int(8))),
        vec![id("ship", 1), id("ship", 2)]
    );
    assert_eq!(
        db.object(&id("ship", 1)).unwrap().fields.get("hp"),
        Some(&Value::Int(10))
    );
    assert!(db.object(&id("ship", 2)).is_none());
    drop(fork);
    drop(db);
    let db = open(&dir);
    assert!(db.object(&id("ship", 2)).is_none());
}

#[test]
fn an_explained_action_runs_only_if_what_it_read_is_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE ship(1) WITH fuel = 10");
    let action =
        "ATOMIC REQUIRE ship(1).fuel >= 5 DECREASE ship(1).fuel BY 5 SEND \"ping\" TO ship(1) AFTER 1 SECONDS END";
    let out = run(&mut db, &format!("SIMULATE {action}"));
    let Output::Simulation {
        basis, mail, changes, ..
    } = out.output
    else {
        panic!("expected a simulation")
    };
    assert_eq!(changes.len(), 1);
    assert_eq!(mail, vec![(id("ship", 1), "ping".to_string(), 1000)]);
    db.check_basis(&basis).unwrap();
    run(&mut db, "SET ship(1).fuel TO 7");
    assert_eq!(db.check_basis(&basis).unwrap_err().code, "stale_simulation");
}

#[test]
fn an_action_has_a_bounded_amount_of_temporary_data() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "DEFINE GROUP pile BY pile_id FOR blob");
    let big = "x".repeat(1 << 20);
    for n in 0..70 {
        let mut params = Params::new();
        params.insert("data".into(), Param::Value(Value::str(&big)));
        db.execute_text(&format!("CREATE blob({n}) WITH pile_id = 1, data = $data"), params)
            .unwrap();
    }
    let err = db
        .execute_text(
            "FOR EACH $b IN group pile(1) DO SET $b.copy TO $b.data END",
            Params::new(),
        )
        .unwrap_err();
    assert_eq!(err.code, "limit_exceeded");
}
