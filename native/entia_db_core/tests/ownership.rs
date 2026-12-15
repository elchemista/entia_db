//! Attori proprietari: `DEFINE ACTOR nome OWNS GROUP famiglia END`.
mod common;
use common::*;
use entia_db_core::db::{actor_identity, WriteOp};
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

fn owner(n: i64) -> Identity {
    actor_identity("account", Key::Int(n))
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (*k, v.clone())).collect()
}

const PLAN: &str = "
    DEFINE GROUP account BY owner_id FOR order, item
    DEFINE ACTOR account OWNS GROUP account END
";

fn setup(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    run(&mut db, PLAN);
    db
}

fn put(db: &mut Database, grants: &Grants, ty: &str, n: i64, owner_id: i64) -> Result<Outcome> {
    db.write_with(
        &[WriteOp::Put(id(ty, n), fields(&[("owner_id", Value::Int(owner_id))]))],
        false,
        grants,
    )
}

#[test]
fn an_actor_needs_a_keyed_group_and_every_owned_object_needs_an_owner() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let err = db
        .execute_text("DEFINE ACTOR account OWNS GROUP account END", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "invalid_param");

    run(&mut db, "CREATE order(1) WITH total = 3");
    let err = db.execute_text(PLAN, Params::new()).unwrap_err();
    assert_eq!(err.code, "owner_required", "existing order without owner_id");
    run(&mut db, "SET order(1).owner_id TO 7");
    run(&mut db, PLAN);
    assert!(!run(&mut db, PLAN).committed, "identical declaration is a no-op");

    let err = db
        .execute_text("CREATE order(2) WITH total = 1", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "owner_required");
    let err = db.execute_text("REMOVE order(1).owner_id", Params::new()).unwrap_err();
    assert_eq!(err.code, "owner_required");
    // Tipi non posseduti restano liberi.
    run(&mut db, "CREATE note(1) WITH text = \"free\"");
    assert_eq!(db.owner_of(&id("order", 1)).unwrap(), Some(owner(7)));
    assert_eq!(db.owner_of(&id("note", 1)).unwrap(), None);
}

#[test]
fn a_lease_on_an_actor_instance_guards_all_its_objects() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let none = Grants::default();
    put(&mut db, &none, "order", 1, 7).unwrap();
    put(&mut db, &none, "item", 1, 7).unwrap();
    put(&mut db, &none, "order", 2, 8).unwrap();

    let token = db.claim(owner(7), 60_000, None).unwrap();
    let grants = Grants::one(owner(7), token.clone());
    let touch = |ty: &str| vec![WriteOp::Patch(id(ty, 1), fields(&[("n", Value::Int(1))]))];
    for ty in ["order", "item"] {
        let err = db.write_with(&touch(ty), false, &none).unwrap_err();
        assert_eq!(err.code, "lease_busy", "{ty} belongs to the leased instance");
        db.write_with(&touch(ty), false, &grants).unwrap();
    }
    let err = db.execute_text("SET item(1).n TO 2", Params::new()).unwrap_err();
    assert_eq!(err.code, "lease_busy", "EAL writes too");
    // Gli altri proprietari non sono toccati.
    put(&mut db, &none, "order", 2, 8).unwrap();
    // Un token sbagliato o scaduto è rifiutato.
    let wrong = Grants::one(owner(7), "0000000000000001deadbeef");
    assert_eq!(
        db.write_with(&touch("order"), false, &wrong).unwrap_err().code,
        "lease_expired"
    );
}

#[test]
fn moving_an_object_between_owners_needs_both_leases() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    put(&mut db, &Grants::default(), "order", 1, 7).unwrap();
    let seven = db.claim(owner(7), 60_000, None).unwrap();
    let eight = db.claim(owner(8), 60_000, None).unwrap();

    let only_seven = Grants::one(owner(7), seven.clone());
    assert_eq!(put(&mut db, &only_seven, "order", 1, 8).unwrap_err().code, "lease_busy");
    let both = Grants(vec![(owner(7), seven), (owner(8), eight.clone())]);
    put(&mut db, &both, "order", 1, 8).unwrap();
    assert_eq!(db.owner_of(&id("order", 1)).unwrap(), Some(owner(8)));
    // Ora appartiene solo a 8.
    put(&mut db, &Grants::one(owner(8), eight), "order", 1, 8).unwrap();
}

#[test]
fn epochs_grow_across_renewals_releases_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let first;
    {
        let mut db = setup(&dir);
        let token = db.claim(owner(1), 60_000, None).unwrap();
        first = u64::from_str_radix(&token[..16], 16).unwrap();
        let renewed = db.claim(owner(1), 60_000, Some(&token)).unwrap();
        assert_eq!(renewed, token, "renewal keeps token and epoch");
        let other = db.claim(owner(2), 60_000, None).unwrap();
        assert!(u64::from_str_radix(&other[..16], 16).unwrap() > first);
        assert_eq!(db.claim(owner(1), 60_000, None).unwrap_err().code, "lease_busy");
        db.flush().unwrap();
    }
    let mut db = open(&dir);
    let token = db.claim(owner(1), 60_000, None).unwrap();
    let after = u64::from_str_radix(&token[..16], 16).unwrap();
    assert!(after > first + 1, "a reopened database never reuses an epoch");
    // Le lease precedenti non sopravvivono alla riapertura: nessuna è attiva.
    put(&mut db, &Grants::default(), "order", 2, 2).unwrap();
}

#[test]
fn an_expired_lease_no_longer_guards_or_authorizes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    put(&mut db, &Grants::default(), "order", 1, 7).unwrap();
    let token = db.claim(owner(7), 5, None).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    let stale = Grants::one(owner(7), token);
    assert_eq!(put(&mut db, &stale, "order", 1, 7).unwrap_err().code, "lease_expired");
    put(&mut db, &Grants::default(), "order", 1, 7).unwrap();
}

#[test]
fn claiming_an_undefined_actor_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let err = db
        .claim(actor_identity("nobody", Key::Int(1)), 1_000, None)
        .unwrap_err();
    assert_eq!(err.code, "not_found");
}
