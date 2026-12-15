//! Flush delle scritture buffered fuori dal lock del motore, commit durevoli
//! che portano con sé il buffer in un solo fsync e riserva delle revisioni.
mod common;
use common::*;
use entia_db_core::db::catalog::Edits;
use entia_db_core::store::{Loaded, RedbStorage, Storage};
use entia_db_core::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn id(ty: &str, n: i64) -> Identity {
    Identity::new(ty, Key::Int(n))
}

const PLAN: &str = "
    DEFINE TYPE fleet PERSIST BUFFERED 1 MS
    DEFINE TYPE presence PERSIST MEMORY
";

/// Conta le transazioni scritte su disco, anche dal flush in background;
/// può far fallire le scritture separate (`detach`).
#[derive(Clone)]
struct Counted {
    disk: Arc<std::sync::Mutex<RedbStorage>>,
    writes: Arc<AtomicUsize>,
    fail_detached: bool,
    detached: bool,
}

impl Counted {
    fn open(dir: &tempfile::TempDir, fail_detached: bool) -> Self {
        Counted {
            disk: Arc::new(std::sync::Mutex::new(
                RedbStorage::open(dir.path().join("db.redb")).unwrap(),
            )),
            writes: Arc::new(AtomicUsize::new(0)),
            fail_detached,
            detached: false,
        }
    }
}

impl Storage for Counted {
    fn load(&mut self) -> Result<Loaded> {
        self.disk.lock().unwrap().load()
    }
    fn commit(&mut self, rev: u64, changes: &[Change]) -> Result<()> {
        self.commit_all(rev, changes, &Edits::new())
    }
    fn commit_all(&mut self, rev: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.disk.lock().unwrap().commit_all(rev, changes, edits)
    }
    fn commit_reserved(&mut self, rev: u64, reserved: u64, changes: &[Change], edits: &Edits) -> Result<()> {
        if self.detached && self.fail_detached {
            return Err(Error::storage("injected flush failure"));
        }
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.disk.lock().unwrap().commit_reserved(rev, reserved, changes, edits)
    }
    fn detach(&self) -> Option<Box<dyn Storage>> {
        Some(Box::new(Counted {
            detached: true,
            ..self.clone()
        }))
    }
}

fn database(storage: &Counted) -> Database {
    let mut db = Database::with_storage(Box::new(storage.clone()), Options::default()).unwrap();
    run(&mut db, PLAN);
    db
}

fn due_flush(db: &mut Database) -> PendingFlush {
    std::thread::sleep(Duration::from_millis(5));
    db.take_flush().unwrap().expect("a due flush")
}

#[test]
fn a_background_flush_lets_buffered_commits_run_and_orders_durable_ones_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Counted::open(&dir, false);
    let mut db = database(&storage);
    run(&mut db, "CREATE fleet(1) WITH n = 1");
    let flush = due_flush(&mut db);

    // Il flush è in volo: un commit buffered non tocca il disco e non attende.
    let before = storage.writes.load(Ordering::SeqCst);
    run(&mut db, "CREATE fleet(2) WITH n = 2");
    assert_eq!(storage.writes.load(Ordering::SeqCst), before);

    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        flush.write()
    });
    // Durevole: attende il flush, poi salva anche fleet(2) nella stessa transazione.
    run(&mut db, "CREATE account(1) WITH n = 3");
    writer.join().unwrap().unwrap();
    drop(db); // arresto senza flush finale
    drop(storage);

    let db = open(&dir);
    for object in [id("fleet", 1), id("fleet", 2), id("account", 1)] {
        assert!(db.object(&object).is_some(), "{object} lost");
    }
}

#[test]
fn a_failed_background_flush_puts_its_writes_back_in_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Counted::open(&dir, true);
    let mut db = database(&storage);
    run(&mut db, "CREATE fleet(1) WITH n = 1");
    let flush = due_flush(&mut db);
    run(&mut db, "UPDATE fleet(1) SET n = 2");
    assert!(flush.write().is_err());
    // Il valore più recente vince su quello del flush fallito.
    db.flush().unwrap();
    drop(db);
    drop(storage);
    let db = open(&dir);
    let row = db.object(&id("fleet", 1)).expect("fleet(1) lost after a failed flush");
    assert_eq!(row.fields.get("n"), Some(&Value::Int(2)));
}

#[test]
fn a_durable_commit_carries_pending_buffered_writes_in_one_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Counted::open(&dir, false);
    let mut db = database(&storage);
    run(&mut db, "CREATE fleet(1) WITH n = 1");
    let before = storage.writes.load(Ordering::SeqCst);
    run(&mut db, "CREATE account(1) WITH n = 1");
    assert_eq!(storage.writes.load(Ordering::SeqCst), before + 1, "one fsync");
    drop(db);
    drop(storage);
    let db = open(&dir);
    assert!(db.object(&id("fleet", 1)).is_some());
}

#[test]
fn after_a_background_flush_buffered_commits_never_touch_the_disk() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Counted::open(&dir, false);
    let mut db = database(&storage);
    run(&mut db, "CREATE fleet(1) WITH n = 0");
    due_flush(&mut db).write().unwrap();
    let before = storage.writes.load(Ordering::SeqCst);
    for n in 1..=200 {
        run(&mut db, &format!("UPDATE fleet(1) SET n = {n}"));
    }
    assert_eq!(storage.writes.load(Ordering::SeqCst), before);
    let rev = db.revision();
    drop(db);
    drop(storage);
    // Una revisione pubblicata e persa non si riusa dopo l'arresto.
    assert!(open(&dir).revision() > rev);
}

#[test]
fn memory_rows_never_reach_the_disk_even_in_a_durable_commit() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Counted::open(&dir, false);
    let mut db = database(&storage);
    run(
        &mut db,
        "ATOMIC CREATE account(1) WITH n = 1 CREATE presence(1) WITH online = true END",
    );
    db.flush().unwrap();
    drop(db);
    drop(storage);
    let db = open(&dir);
    assert!(db.object(&id("account", 1)).is_some());
    assert!(db.object(&id("presence", 1)).is_none());
}
