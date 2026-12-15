//! Scrittura in blocco con controllo ottimistico delle versioni.

mod common;

use common::*;
use entia_db_core::db::WriteOp;
use entia_db_core::*;

fn id(n: i64) -> Identity {
    Identity::new("item", Key::Int(n))
}

fn fields(pairs: &[(&str, Value)]) -> Fields {
    pairs.iter().map(|(k, v)| (*k, v.clone())).collect()
}

#[test]
fn write_creates_patches_and_deletes_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let before = db.revision();
    let out = db
        .write(&[
            WriteOp::Expect(id(1), None),
            WriteOp::Put(id(1), fields(&[("n", Value::Int(1))])),
            WriteOp::Put(id(2), fields(&[("n", Value::Int(2))])),
        ])
        .unwrap();
    assert_eq!(out.revision, before + 1, "one commit for the whole batch");
    let version = db.object(&id(1)).unwrap().version;
    db.write(&[
        WriteOp::Expect(id(1), Some(version)),
        WriteOp::Patch(id(1), fields(&[("m", Value::Int(5))])),
        WriteOp::Delete(id(2)),
        WriteOp::Delete(id(3)),
    ])
    .unwrap();
    let record = db.object(&id(1)).unwrap();
    assert_eq!(record.fields.get("n"), Some(&Value::Int(1)));
    assert_eq!(record.fields.get("m"), Some(&Value::Int(5)));
    assert!(db.object(&id(2)).is_none());
}

#[test]
fn a_stale_expectation_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE item(1) WITH n = 1");
    let version = db.object(&id(1)).unwrap().version;
    run(&mut db, "SET item(1).n TO 2");
    let err = db
        .write(&[
            WriteOp::Put(id(9), fields(&[("n", Value::Int(9))])),
            WriteOp::Expect(id(1), Some(version)),
        ])
        .unwrap_err();
    assert_eq!(err.code, "revision_conflict");
    assert!(db.object(&id(9)).is_none(), "the batch is atomic");
    let err = db.write(&[WriteOp::Expect(id(1), None)]).unwrap_err();
    assert_eq!(
        err.code, "revision_conflict",
        "an existing object fails a must-not-exist check"
    );
}

#[test]
fn put_replaces_fields_but_keeps_memberships() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "ATOMIC CREATE item(1) WITH n = 1, old = true JOIN item(1) TO group hub(1) END",
    );
    db.write(&[WriteOp::Put(id(1), fields(&[("n", Value::Int(2))]))])
        .unwrap();
    let record = db.object(&id(1)).unwrap();
    assert_eq!(record.fields.get("old"), None);
    assert_eq!(record.groups.len(), 1);
}

#[test]
fn rules_react_to_batch_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(&mut db, "CREATE total(1) WITH n = 0");
    db.catalog_text("DEFINE RULE count ON item CREATE DO INCREASE total(1).n BY 1 END")
        .unwrap();
    db.write(&[WriteOp::Put(id(1), fields(&[])), WriteOp::Put(id(2), fields(&[]))])
        .unwrap();
    let total = db.object(&Identity::new("total", Key::Int(1))).unwrap();
    assert_eq!(total.fields.get("n"), Some(&Value::Int(2)));
}

#[test]
fn large_explicit_batch_is_atomic_even_when_last_operation_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    let mut batch: Vec<_> = (1..=5000).map(|n| WriteOp::Put(id(n), fields(&[]))).collect();
    let before = db.revision();
    batch.push(WriteOp::Patch(id(5001), fields(&[])));
    assert_eq!(db.write(&batch).unwrap_err().code, "not_found");
    assert_eq!(db.revision(), before);
    batch.pop();
    assert_eq!(db.write(&batch).unwrap().revision, before + 1);
}
