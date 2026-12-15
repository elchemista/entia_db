//! Coerenza delle letture di gruppo, visibilità delle proprie scritture e
//! unicità del proprietario.
mod common;
use common::*;
use entia_db_core::db::{Proposal, WriteOp};
use entia_db_core::*;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (*k, v.clone())).collect()
}

fn setup(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    run(&mut db, "DEFINE GROUP union BY union_id FOR fleet");
    run(&mut db, "CREATE tally(1) WITH n = 0");
    for n in 1..=3 {
        run(&mut db, &format!("CREATE fleet({n}) WITH union_id = 77"));
    }
    db
}

#[test]
fn a_member_joining_after_the_proposal_reruns_the_action() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let plan = db.prepare_text("SET tally(1).n TO COUNT IN group union(77)").unwrap();
    let Proposal::Commit(stale) = db.propose(&plan, Params::new(), &Grants::default()).unwrap() else {
        panic!("expected a commit");
    };
    // Un nuovo membro entra tra la proposta e il commit.
    db.write(&[WriteOp::Put(id("fleet", 4), fields(&[("union_id", Value::Int(77))]))])
        .unwrap();
    db.finish(&plan, stale, &Grants::default()).unwrap();
    assert_eq!(
        db.object(&id("tally", 1)).unwrap().fields.get("n"),
        Some(&Value::Int(4))
    );
}

#[test]
fn an_action_sees_its_own_keyed_memberships() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let out = run(
        &mut db,
        "ATOMIC
           CREATE fleet(9) WITH union_id = 77
           SET fleet(1).union_id TO 88
           RETURN COUNT IN group union(77) AS here,
                  fleet(9) IN group union(77) AS joined,
                  fleet(1) IN group union(88) AS moved
         END",
    );
    let Output::Map(map) = &out.output else {
        panic!("{:?}", out.output)
    };
    let get = |k: &str| map.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()).unwrap();
    assert_eq!(get("here"), Value::Int(3));
    assert_eq!(get("joined"), Value::Bool(true));
    assert_eq!(get("moved"), Value::Bool(true));
}

#[test]
fn a_type_has_a_single_write_owner() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "DEFINE GROUP empire BY player_id FOR fleet
         DEFINE GROUP union BY union_id FOR fleet
         DEFINE ACTOR empire OWNS GROUP empire END",
    );
    for text in [
        "DEFINE ACTOR union OWNS GROUP union END",
        "DEFINE ACTOR union STATE fleet END",
        "DEFINE ACTOR empire OWNS GROUP empire STATE fleet END",
    ] {
        let err = db.execute_text(text, Params::new()).unwrap_err();
        assert_eq!(err.code, "already_exists", "{text}");
    }
    // Un gruppo solo di lettura resta permesso.
    run(&mut db, "DEFINE ACTOR union MEMBERS GROUP union END");
    // Ridefinire un gruppo posseduto per includere il tipo di un altro.
    run(
        &mut db,
        "DEFINE GROUP region BY region_id FOR outpost
         DEFINE ACTOR region OWNS GROUP region END",
    );
    let err = db
        .execute_text("DEFINE GROUP region BY region_id FOR outpost, fleet", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "already_exists");
}
