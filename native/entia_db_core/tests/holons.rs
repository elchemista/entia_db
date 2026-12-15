//! Oloni: un gruppo è un attore con stato proprio e membri che restano
//! autonomi. Ogni flotta resta del proprio impero; l'unione possiede solo
//! il proprio stato e legge i membri.
mod common;
use common::*;
use entia_db_core::db::{actor_identity, WriteOp};
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (*k, v.clone())).collect()
}

const PLAN: &str = "
    DEFINE GROUP empire BY player_id FOR fleet
    DEFINE GROUP union BY union_id FOR fleet
    DEFINE ACTOR empire OWNS GROUP empire MAILBOX BUFFERED 50 MS END
    DEFINE ACTOR union STATE alliance MEMBERS GROUP union MAILBOX BUFFERED 50 MS END
";

/// Tre flotte di tre imperi nell'unione 77, con il danno inflitto.
fn setup(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    run(&mut db, PLAN);
    run(&mut db, "CREATE alliance(77) WITH goal = \"siege\"");
    for (n, damage, speed) in [(1, 60, 3), (2, 30, 5), (3, 10, 4)] {
        run(
            &mut db,
            &format!("CREATE fleet({n}) WITH player_id = {n}, union_id = 77, damage = {damage}, speed = {speed}"),
        );
    }
    db
}

#[test]
fn members_stay_with_their_empire_and_leave_on_their_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let union = actor_identity("union", Key::Int(77));
    assert_eq!(
        db.actor_members(&union).unwrap(),
        vec![id("fleet", 1), id("fleet", 2), id("fleet", 3)]
    );
    assert_eq!(
        db.owner_of(&id("fleet", 2)).unwrap(),
        Some(actor_identity("empire", Key::Int(2)))
    );
    assert_eq!(db.owner_of(&id("alliance", 77)).unwrap(), Some(union.clone()));

    // L'unione ha il lease del proprio stato; non serve per le flotte.
    let token = db.claim(union.clone(), 60_000, None).unwrap();
    let err = db
        .execute_text("SET alliance(77).goal TO \"retreat\"", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "lease_busy");
    let grants = Grants::one(union.clone(), token);
    db.write_with(
        &[WriteOp::Patch(
            id("alliance", 77),
            fields(&[("goal", Value::str("retreat"))]),
        )],
        false,
        &grants,
    )
    .unwrap();

    // La flotta 2 cambia rotta e lascia il gruppo con il lease del suo impero.
    let empire = actor_identity("empire", Key::Int(2));
    let token = db.claim(empire.clone(), 60_000, None).unwrap();
    db.write_with(
        &[WriteOp::Patch(id("fleet", 2), fields(&[("union_id", Value::Null)]))],
        false,
        &Grants::one(empire, token),
    )
    .unwrap();
    assert_eq!(db.actor_members(&union).unwrap(), vec![id("fleet", 1), id("fleet", 3)]);
}

#[test]
fn eal_reduces_over_the_members_of_a_group() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let out = run(
        &mut db,
        "RETURN SUM fleet.damage IN group union(77) AS damage,
                COUNT IN group union(77) AS members,
                MIN speed IN group union(77) AS speed,
                MAX damage IN group union(77) AS best,
                AVG damage IN group union(77) AS average,
                COUNT fleet IN group union(5) AS none",
    );
    let Output::Map(map) = &out.output else {
        panic!("{:?}", out.output)
    };
    let get = |k: &str| map.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()).unwrap();
    assert_eq!(get("damage"), Value::Int(100));
    assert_eq!(get("members"), Value::Int(3));
    assert_eq!(get("speed"), Value::Int(3), "the group moves at the slowest speed");
    assert_eq!(get("best"), Value::Int(60));
    assert_eq!(get("average"), Value::Float(100.0 / 3.0));
    assert_eq!(get("none"), Value::Int(0));
}

#[test]
fn for_each_visits_every_member_in_one_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    run(
        &mut db,
        "FOR EACH fleet $f IN group union(77) DO SET $f.status TO \"regrouped\" END",
    );
    for n in 1..=3 {
        assert_eq!(
            db.object(&id("fleet", n)).unwrap().fields.get("status"),
            Some(&Value::str("regrouped"))
        );
    }
    let err = db
        .execute_text("FOR EACH $f IN group union(77) DO RETURN $f.id END", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "invalid_ast");
}

#[test]
fn a_rule_shares_the_loot_by_damage_and_sends_it_to_each_empire() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    db.catalog_text(
        r#"DEFINE RULE share_loot ON EVENT "won" DO
             FOR EACH fleet $f IN group union($event.union) DO
               SEND "loot" TO ACTOR empire($f.player_id)
                 WITH amount = $event.loot * $f.damage / SUM fleet.damage IN group union($event.union)
             END
           END"#,
    )
    .unwrap();
    run(&mut db, r#"EMIT "won" WITH union = 77, loot = 1000"#);
    let queued = db
        .diagnostics()
        .into_iter()
        .find(|(k, _)| *k == "queued_messages")
        .unwrap()
        .1;
    assert_eq!(queued, 3, "one share per member empire");
}
