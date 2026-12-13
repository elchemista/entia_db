//! Regressione della memoria residente. Binario di test separato: il
//! contatore globale non vede le allocazioni degli altri test.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use entia_db_core::{Database, Options, Param, Params, Value};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE.fetch_add(new_size, Ordering::Relaxed);
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

#[test]
fn resident_memory_stays_compact() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.redb");
    let objects = 10_000;
    {
        let mut db = Database::open(&path, Options::default()).unwrap();
        for start in (0..objects).step_by(80) {
            let mut batch = String::from("ATOMIC\n");
            for i in start..(start + 80).min(objects) {
                batch.push_str(&format!(
                    "CREATE fleet({i}) WITH fuel = {i}, health = 100, status = \"idle\", owner = \"empire\", speed = 1.5\n\
                     JOIN fleet({i}) TO group sector({}) JOIN fleet({i}) TO group empire(\"A\")\n",
                    i % 64
                ));
            }
            batch.push_str("END");
            db.execute_text(&batch, Params::new()).unwrap();
        }
    }
    let before = LIVE.load(Ordering::Relaxed);
    let mut db = Database::open(&path, Options::default()).unwrap();
    let per_object = (LIVE.load(Ordering::Relaxed) - before) / objects;
    // Prima dei tipi compatti: circa 1.730 byte per oggetto.
    assert!(per_object < 900, "{per_object} bytes per object");

    let body: Params = [("body".to_string(), Param::Value(Value::str(&"x".repeat(64 * 1024))))].into();
    db.execute_text("CREATE doc(1) WITH body = $body, counter = 0", body)
        .unwrap();
    let before = LIVE.load(Ordering::Relaxed);
    for _ in 0..256 {
        db.execute_text("INCREASE doc(1).counter BY 1", Params::new()).unwrap();
    }
    let history = LIVE.load(Ordering::Relaxed) - before;
    // Lo storico condivide il testo: prima ogni voce copiava i 64 KB (16 MiB).
    assert!(history < 1024 * 1024, "{history} bytes for 256 history entries");
}
