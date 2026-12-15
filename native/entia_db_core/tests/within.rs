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
