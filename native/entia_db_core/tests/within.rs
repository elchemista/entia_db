//! Oloni annidati: `DEFINE GROUP … WITHIN tipo`. Un membro eredita i gruppi
//! del suo contenitore e il motore lo sposta quando il contenitore cambia.
mod common;
use common::*;
use entia_db_core::db::{actor_identity, WriteOp};
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

fn empire(n: i64) -> Group {
    Group::new("empire", Key::Int(n))
}

fn owner(db: &Database, ty: &str, n: i64) -> Option<Identity> {
    db.owner_of(&id(ty, n)).unwrap()
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (*k, v.clone())).collect()
}

const PLAN: &str = "
    DEFINE GROUP empire BY player_id FOR fleet
    DEFINE GROUP fleet BY fleet_id FOR ship WITHIN fleet
    DEFINE GROUP crew BY ship_id FOR pilot WITHIN ship
    DEFINE ACTOR empire OWNS GROUP empire END
";

fn setup(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    run(&mut db, PLAN);
    run(
        &mut db,
        "ATOMIC
           CREATE fleet(1) WITH player_id = 7
           CREATE fleet(2) WITH player_id = 9
           CREATE ship(1) WITH fleet_id = 1
           CREATE ship(2) WITH fleet_id = 1
           CREATE pilot(1) WITH ship_id = 1
         END",
    );
    db
}

#[test]
fn a_ship_belongs_to_the_empire_of_its_fleet_without_copies() {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(&dir);
    assert_eq!(
        db.members(&empire(7)),
        vec![id("fleet", 1), id("pilot", 1), id("ship", 1), id("ship", 2)]
    );
    assert_eq!(owner(&db, "ship", 1), Some(actor_identity("empire", Key::Int(7))));
    assert_eq!(owner(&db, "pilot", 1), Some(actor_identity("empire", Key::Int(7))));
    assert!(db.object(&id("ship", 1)).unwrap().fields.get("player_id").is_none());
}

#[test]
fn a_captured_fleet_takes_its_ships_and_crews_in_the_same_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let out = run(&mut db, "SET fleet(1).player_id TO 8");
    assert!(db.members(&empire(7)).is_empty());
    assert_eq!(
        db.members(&empire(8)),
        vec![id("fleet", 1), id("pilot", 1), id("ship", 1), id("ship", 2)]
    );
    // Le navi non sono state scritte da nessuno: le ha spostate il motore.
    assert_eq!(db.object(&id("ship", 2)).unwrap().version, out.revision);
    assert_eq!(owner(&db, "pilot", 1), Some(actor_identity("empire", Key::Int(8))));
}

#[test]
fn moving_a_ship_to_another_fleet_moves_it_and_its_crew_to_that_empire() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    db.write(&[WriteOp::Patch(id("ship", 1), fields(&[("fleet_id", Value::Int(2))]))])
        .unwrap();
    assert_eq!(owner(&db, "ship", 1), Some(actor_identity("empire", Key::Int(9))));
    assert_eq!(owner(&db, "pilot", 1), Some(actor_identity("empire", Key::Int(9))));
    assert_eq!(owner(&db, "ship", 2), Some(actor_identity("empire", Key::Int(7))));
    // Un'appartenenza ereditata non si cambia a mano.
    let err = db
        .execute_text("JOIN ship(2) TO group empire(9)", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "keyed_group");
    // Senza contenitore non c'è proprietario.
    let err = db
        .execute_text("CREATE ship(5) WITH fleet_id = 99", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "owner_required");
}

#[test]
fn a_leased_empire_guards_ships_reached_through_their_fleet() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let seven = db.claim(actor_identity("empire", Key::Int(7)), 60_000, None).unwrap();
    let err = db.execute_text("SET pilot(1).rank TO 2", Params::new()).unwrap_err();
    assert_eq!(err.code, "lease_busy");
    // Una cattura verso un impero con lease richiede entrambi.
    let eight = db.claim(actor_identity("empire", Key::Int(8)), 60_000, None).unwrap();
    let capture = [WriteOp::Patch(id("fleet", 1), fields(&[("player_id", Value::Int(8))]))];
    let only = Grants::one(actor_identity("empire", Key::Int(7)), seven.clone());
    assert_eq!(db.write_with(&capture, false, &only).unwrap_err().code, "lease_busy");
    let both = Grants(vec![
        (actor_identity("empire", Key::Int(7)), seven),
        (actor_identity("empire", Key::Int(8)), eight),
    ]);
    db.write_with(&capture, false, &both).unwrap();
    assert_eq!(owner(&db, "ship", 2), Some(actor_identity("empire", Key::Int(8))));
}

#[test]
fn declaring_within_on_existing_data_and_reopening_keep_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = open(&dir);
        run(&mut db, "CREATE fleet(1) WITH player_id = 7");
        run(&mut db, "CREATE ship(1) WITH fleet_id = 1");
        run(&mut db, PLAN);
        assert_eq!(db.members(&empire(7)), vec![id("fleet", 1), id("ship", 1)]);
        run(&mut db, "SET fleet(1).player_id TO 8");
        db.flush().unwrap();
    }
    let mut db = open(&dir);
    assert_eq!(db.members(&empire(8)), vec![id("fleet", 1), id("ship", 1)]);
    run(&mut db, "SET fleet(1).player_id TO 3");
    assert_eq!(db.members(&empire(3)), vec![id("fleet", 1), id("ship", 1)]);
}

#[test]
fn atomic_reads_see_the_whole_new_tree_before_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    run(
        &mut db,
        r#"ATOMIC
        SET fleet(1).player_id TO 8
        REQUIRE pilot(1) IN group empire(8)
        REQUIRE COUNT IN group empire(7) = 0
        REQUIRE COUNT IN group empire(8) = 4
        CREATE ship(3) WITH fleet_id = 1
        REQUIRE ship(3) IN group empire(8)
        SET ship(1).fleet_id TO 2
        REQUIRE COUNT IN group empire(8) = 3
        FOR EACH pilot $p IN group empire(9) DO SET $p.rank TO 5 END
    END"#,
    );
    assert_eq!(
        db.object(&id("pilot", 1)).unwrap().fields.get("rank"),
        Some(&Value::Int(5))
    );
}

#[test]
fn concurrent_child_writes_are_not_replaced_by_a_pending_transfer() {
    use entia_db_core::db::Proposal;
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let grants = Grants::default();
    let plan = db.prepare_text("SET fleet(1).player_id TO 8").unwrap();
    let Proposal::Commit(pending) = db.propose(&plan, Params::new(), &grants).unwrap() else {
        panic!()
    };
    run(&mut db, "ATOMIC SET ship(1).fuel TO 37 SET ship(2).fleet_id TO 2 END");
    db.finish(&plan, pending, &grants).unwrap();
    assert_eq!(
        db.object(&id("ship", 1)).unwrap().fields.get("fuel"),
        Some(&Value::Int(37))
    );
    assert_eq!(owner(&db, "ship", 2), Some(actor_identity("empire", Key::Int(9))));
    assert_eq!(owner(&db, "pilot", 1), Some(actor_identity("empire", Key::Int(8))));
}

#[test]
fn cyclic_or_ambiguous_ownership_and_orphaning_are_atomic_errors() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let rev = db.revision();
    for action in [
        "DEFINE GROUP loop BY id FOR fleet WITHIN pilot",
        "DEFINE ACTOR duplicate STATE pilot END",
        "DEFINE GROUP branch BY id FOR ship WITHIN fleet",
        "DEFINE GROUP fleet BY missing FOR ship WITHIN fleet",
        "DELETE fleet(1)",
    ] {
        assert!(db.execute_text(action, Params::new()).is_err(), "{action}");
        assert_eq!(db.revision(), rev);
    }
    run(
        &mut db,
        "ATOMIC DELETE fleet(1) SET ship(1).fleet_id TO 2 DELETE ship(2) END",
    );
    assert_eq!(owner(&db, "pilot", 1), Some(actor_identity("empire", Key::Int(9))));
}

#[test]
fn a_long_hierarchy_does_not_stop_after_eight_levels() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let mut groups = String::from("DEFINE GROUP empire BY player_id FOR part0\n");
    let mut action = String::from("ATOMIC CREATE part0(1) WITH player_id = 7\n");
    for i in 1..=12 {
        groups.push_str(&format!(
            "DEFINE GROUP g{i} BY parent FOR part{i} WITHIN part{}\n",
            i - 1
        ));
        action.push_str(&format!("CREATE part{i}(1) WITH parent = 1\n"));
    }
    run(&mut db, &format!("{groups}DEFINE ACTOR empire OWNS GROUP empire END"));
    run(&mut db, &format!("{action} END"));
    assert_eq!(db.members(&empire(7)).len(), 13);
    run(&mut db, "SET part0(1).player_id TO 5");
    assert_eq!(db.members(&empire(5)).len(), 13);
    drop(db);
    let mut db = open(&dir);
    run(&mut db, "SET part0(1).player_id TO 9");
    assert_eq!(db.members(&empire(9)).len(), 13);
}
