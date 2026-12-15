mod common;
use common::*;
use entia_db_core::db::catalog::Policy;
use entia_db_core::db::WriteOp;
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

fn empire(n: i64) -> Group {
    Group::new("empire", Key::Int(n))
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (*k, v.clone())).collect()
}

const EMPIRE: &str = "DEFINE GROUP empire BY player_id FOR fleet, colony";

#[test]
fn objects_follow_their_field_in_the_same_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, EMPIRE);
    run(
        &mut db,
        "ATOMIC CREATE fleet(1) WITH player_id = 7 CREATE colony(1) WITH player_id = 7 CREATE ship(1) WITH player_id = 7 END",
    );
    assert_eq!(db.members(&empire(7)), vec![id("colony", 1), id("fleet", 1)]);

    run(&mut db, "UPDATE fleet(1) SET player_id = 8");
    assert_eq!(db.members(&empire(7)), vec![id("colony", 1)]);
    assert_eq!(db.members(&empire(8)), vec![id("fleet", 1)]);

    // Senza campo, o con un valore che non è una chiave, nessun gruppo.
    run(&mut db, "REMOVE fleet(1).player_id");
    assert!(db.members(&empire(8)).is_empty());
    run(&mut db, "UPDATE fleet(1) SET player_id = 1.5");
    assert!(db.object(&id("fleet", 1)).unwrap().groups.is_empty());

    run(&mut db, "DELETE colony(1)");
    assert!(db.members(&empire(7)).is_empty());
}

#[test]
fn batch_writes_maintain_membership() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, EMPIRE);
    db.write(&[WriteOp::Put(id("fleet", 1), fields(&[("player_id", Value::str("a"))]))])
        .unwrap();
    let a = Group::new("empire", Key::Str("a".into()));
    assert_eq!(db.members(&a), vec![id("fleet", 1)]);
    db.write(&[WriteOp::Patch(
        id("fleet", 1),
        fields(&[("player_id", Value::str("b"))]),
    )])
    .unwrap();
    assert!(db.members(&a).is_empty());
    assert_eq!(
        db.members(&Group::new("empire", Key::Str("b".into()))),
        vec![id("fleet", 1)]
    );
}

#[test]
fn explicit_join_or_leave_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, EMPIRE);
    run(&mut db, "CREATE fleet(1) WITH player_id = 7");
    for text in [
        "JOIN fleet(1) TO group empire(9)",
        "LEAVE fleet(1) FROM group empire(7)",
        "MOVE fleet(1) FROM group empire(7) TO group empire(9)",
    ] {
        let err = db.execute_text(text, Params::new()).unwrap_err();
        assert_eq!(err.code, "keyed_group", "{text}");
    }
    // Gli altri tipi restano liberi di usare la stessa famiglia a mano.
    run(&mut db, "CREATE probe(1) WITH n = 1");
    run(&mut db, "JOIN probe(1) TO group empire(7)");
    assert_eq!(db.members(&empire(7)), vec![id("fleet", 1), id("probe", 1)]);
}

#[test]
fn defining_moves_existing_objects_and_redefining_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE fleet(1) WITH player_id = 3");
    run(&mut db, "CREATE fleet(2) WITH name = \"no owner\"");
    let before = db.revision();
    let out = run(&mut db, EMPIRE);
    assert!(out.committed);
    assert_eq!(out.revision, before + 1);
    assert_eq!(db.members(&empire(3)), vec![id("fleet", 1)]);
    assert_eq!(db.object(&id("fleet", 1)).unwrap().version, out.revision);

    let again = run(&mut db, EMPIRE);
    assert!(!again.committed);
}

#[test]
fn redefining_moves_members_to_the_new_field_and_types() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, EMPIRE);
    run(
        &mut db,
        "ATOMIC CREATE fleet(1) WITH player_id = 3, owner_id = 4 CREATE colony(1) WITH player_id = 3 END",
    );
    run(&mut db, "DEFINE GROUP empire BY owner_id FOR fleet, ship");
    assert_eq!(db.members(&empire(4)), vec![id("fleet", 1)]);
    assert!(db.members(&empire(3)).is_empty(), "colony is no longer keyed");
    run(&mut db, "CREATE ship(1) WITH owner_id = 4");
    assert_eq!(db.members(&empire(4)), vec![id("fleet", 1), id("ship", 1)]);
    // Il colony ora è libero: JOIN esplicito permesso.
    run(&mut db, "JOIN colony(1) TO group empire(9)");
    drop(db);
    let db = open(&dir);
    assert_eq!(db.members(&empire(4)), vec![id("fleet", 1), id("ship", 1)]);
    assert_eq!(db.members(&empire(9)), vec![id("colony", 1)]);
}

#[test]
fn membership_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = open(&dir);
        run(&mut db, EMPIRE);
        run(&mut db, "CREATE fleet(1) WITH player_id = 7");
        run(&mut db, "UPDATE fleet(1) SET player_id = 8");
        db.flush().unwrap();
    }
    let mut db = open(&dir);
    assert_eq!(db.members(&empire(8)), vec![id("fleet", 1)]);
    assert!(db.members(&empire(7)).is_empty());
    run(&mut db, "UPDATE fleet(1) SET player_id = 9");
    assert_eq!(db.members(&empire(9)), vec![id("fleet", 1)]);
}

#[test]
fn keyed_groups_carry_their_persistence_policy() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "DEFINE GROUP empire BY player_id FOR fleet PERSIST BUFFERED 60000 MS OVERRIDE
         DEFINE TYPE user PERSIST DURABLE",
    );
    run(&mut db, "CREATE fleet(1) WITH player_id = 7");
    run(&mut db, "CREATE fleet(2) WITH name = \"unowned\"");
    assert_eq!(db.object_policy(&id("fleet", 1)).unwrap(), Policy::Buffered(60000));
    assert_eq!(db.object_policy(&id("fleet", 2)).unwrap(), Policy::Durable);
}

#[test]
fn rules_react_to_entering_a_keyed_group() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, EMPIRE);
    db.catalog_text(r#"DEFINE RULE welcome ON fleet ENTER group empire(*) DO SET $self.welcomed TO true END"#)
        .unwrap();
    run(&mut db, "CREATE fleet(1) WITH player_id = 7");
    assert_eq!(
        db.object(&id("fleet", 1)).unwrap().fields.get("welcomed"),
        Some(&Value::Bool(true))
    );
}
