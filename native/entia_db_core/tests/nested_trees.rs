//! Alberi di un solo tipo: `DEFINE GROUP orbit BY parent_id FOR body WITHIN body`.
//! Un corpo riceve dal contenitore le famiglie che non ha da sé.
mod common;
use common::*;
use entia_db_core::db::{actor_identity, WriteOp};
use entia_db_core::*;

fn body(n: i64) -> Identity {
    Identity::new("body", Key::Int(n))
}

fn system(n: i64) -> Group {
    Group::new("system", Key::Int(n))
}

fn fields(items: &[(&str, Value)]) -> Fields {
    items.iter().map(|(k, v)| (*k, v.clone())).collect()
}

const PLAN: &str = "
    DEFINE GROUP orbit BY parent_id FOR body WITHIN body
    DEFINE GROUP system BY system_id FOR body
    DEFINE ACTOR system OWNS GROUP system END
";

// Due stelle; un pianeta con una luna intorno alla prima.
fn setup(dir: &tempfile::TempDir) -> Database {
    let mut db = open(dir);
    run(&mut db, PLAN);
    run(
        &mut db,
        "ATOMIC
           CREATE body(1) WITH system_id = 1
           CREATE body(2) WITH system_id = 2
           CREATE body(3) WITH parent_id = 1
           CREATE body(4) WITH parent_id = 3
         END",
    );
    db
}

#[test]
fn every_body_belongs_to_the_system_of_its_root() {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(&dir);
    assert_eq!(db.members(&system(1)), vec![body(1), body(3), body(4)]);
    assert_eq!(db.members(&system(2)), vec![body(2)]);
    // Il legame diretto resta diretto: la luna è in orbita al pianeta, non alla stella.
    assert_eq!(db.members(&Group::new("orbit", Key::Int(1))), vec![body(3)]);
    assert_eq!(db.members(&Group::new("orbit", Key::Int(3))), vec![body(4)]);
    assert_eq!(
        db.owner_of(&body(4)).unwrap(),
        Some(actor_identity("system", Key::Int(1)))
    );
}

#[test]
fn reparenting_moves_the_whole_subtree_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let out = run(&mut db, "SET body(3).parent_id TO 2");
    assert_eq!(db.members(&system(1)), vec![body(1)]);
    assert_eq!(db.members(&system(2)), vec![body(2), body(3), body(4)]);
    // Nessuno ha scritto la luna: l'ha spostata il motore.
    assert_eq!(db.object(&body(4)).unwrap().version, out.revision);
}

#[test]
fn an_own_key_wins_over_the_container() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    db.write(&[WriteOp::Patch(body(3), fields(&[("system_id", Value::Int(3))]))])
        .unwrap();
    assert_eq!(db.members(&system(1)), vec![body(1)]);
    assert_eq!(db.members(&system(3)), vec![body(3), body(4)]);
    run(&mut db, "SET body(3).system_id TO NULL");
    assert_eq!(db.members(&system(1)), vec![body(1), body(3), body(4)]);
    assert!(db.members(&system(3)).is_empty());
}

#[test]
fn a_cycle_between_instances_is_an_atomic_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let rev = db.revision();
    for action in ["SET body(1).parent_id TO 4", "SET body(3).parent_id TO 3"] {
        let err = db.execute_text(action, Params::new()).unwrap_err();
        assert_eq!(err.code, "cyclic_containment", "{action}");
        assert_eq!(db.revision(), rev);
    }
    assert_eq!(db.members(&system(1)), vec![body(1), body(3), body(4)]);
}

#[test]
fn nesting_deeper_than_the_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, PLAN);
    run(&mut db, "CREATE body(0) WITH system_id = 0");
    for n in 1..=32 {
        run(&mut db, &format!("CREATE body({n}) WITH parent_id = {}", n - 1));
    }
    assert_eq!(db.members(&system(0)).len(), 33);
    let err = db
        .execute_text("CREATE body(33) WITH parent_id = 32", Params::new())
        .unwrap_err();
    assert_eq!(err.code, "limit_exceeded");
}

#[test]
fn declaring_the_tree_on_existing_data_and_reopening_keep_it() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = open(&dir);
        run(
            &mut db,
            "ATOMIC
               CREATE body(4) WITH parent_id = 3
               CREATE body(3) WITH parent_id = 1
               CREATE body(1) WITH system_id = 1
             END",
        );
        run(&mut db, PLAN);
        assert_eq!(db.members(&system(1)), vec![body(1), body(3), body(4)]);
        db.flush().unwrap();
    }
    let mut db = open(&dir);
    assert_eq!(db.members(&system(1)), vec![body(1), body(3), body(4)]);
    run(&mut db, "SET body(1).system_id TO 9");
    assert_eq!(db.members(&system(9)), vec![body(1), body(3), body(4)]);
}

#[test]
fn atomic_reads_follow_the_new_tree_before_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    run(
        &mut db,
        r#"ATOMIC
        CREATE body(5) WITH parent_id = 4
        REQUIRE body(5) IN group system(1)
        SET body(3).parent_id TO 2
        REQUIRE body(5) IN group system(2)
        REQUIRE COUNT IN group system(2) = 4
        REQUIRE COUNT IN group system(1) = 1
    END"#,
    );
    assert_eq!(db.members(&system(2)), vec![body(2), body(3), body(4), body(5)]);
}

#[test]
fn deleting_a_container_must_rehome_owned_children() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = setup(&dir);
    let rev = db.revision();
    // Senza contenitore la luna non avrebbe più un sistema che la possiede.
    let err = db.execute_text("DELETE body(3)", Params::new()).unwrap_err();
    assert_eq!(err.code, "owner_required");
    assert_eq!(db.revision(), rev);
    run(&mut db, "ATOMIC DELETE body(3) SET body(4).parent_id TO 2 END");
    assert_eq!(db.members(&system(1)), vec![body(1)]);
    assert_eq!(db.members(&system(2)), vec![body(2), body(4)]);
}
