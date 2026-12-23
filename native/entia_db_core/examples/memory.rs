//! Misura la memoria viva del core con un allocatore che conta i byte.
//!
//!     cargo run --release -p entia_db_core --example memory
//!
//!     cargo run --release -p entia_db_core --example memory -- copia.redb
//!
//! Con il percorso di un database (una copia: aprirlo lo può compattare) ne
//! misura il contenuto per tipo. Senza, due scenari: molti oggetti piccoli con gruppi, e un oggetto con un campo
//! grande aggiornato finché lo storico in RAM è pieno.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use entia_db_core::{Database, Options, Params};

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

fn live() -> usize {
    LIVE.load(Ordering::Relaxed)
}

fn mib(bytes: usize) -> String {
    format!("{:.2} MiB", bytes as f64 / (1024.0 * 1024.0))
}

/// Memoria di un database esistente, dal tipo più pesante.
fn inspect(path: &str) {
    let before = live();
    let started = std::time::Instant::now();
    let db = Database::open(std::path::Path::new(path), Options::default()).unwrap();
    println!("{} vivi, aperto in {:?}", mib(live() - before), started.elapsed());
    let mut types: Vec<_> = db.memory().into_iter().collect();
    types.sort_by_key(|(_, m)| std::cmp::Reverse(m.fields + m.memberships));
    for (ty, m) in types.iter().take(16) {
        let (fields, memberships) = (mib(m.fields as usize), mib(m.memberships as usize));
        println!(
            "{ty:32} {:8} oggetti  campi {fields:>12}  appartenenze {memberships:>12}",
            m.objects
        );
    }
}

fn main() {
    if let Some(path) = std::env::args().nth(1).filter(|a| a.parse::<usize>().is_err()) {
        return inspect(&path);
    }
    let objects: usize = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(100_000);
    let dir = std::env::temp_dir().join(format!("entia_memory_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("memory.redb");

    {
        let mut db = Database::open(&path, Options::default()).unwrap();
        let mut batch = String::from("ATOMIC\n");
        for i in 0..objects {
            batch.push_str(&format!(
                "CREATE fleet({i}) WITH fuel = {i}, health = 100, status = \"idle\", owner = \"empire\", speed = 1.5\n\
                 JOIN fleet({i}) TO group sector({}) JOIN fleet({i}) TO group empire(\"A\")\n",
                i % 64
            ));
            // 3 istruzioni per oggetto: restare sotto i 256 per azione.
            if (i + 1) % 80 == 0 || i + 1 == objects {
                batch.push_str("END");
                db.execute_text(&batch, Params::new()).unwrap();
                batch = String::from("ATOMIC\n");
            }
        }
    }

    let before_open = live();
    let mut db = Database::open(&path, Options::default()).unwrap();
    let loaded = live() - before_open;
    println!(
        "{objects} oggetti caricati dal disco: {} ({} B/oggetto)",
        mib(loaded),
        loaded / objects
    );

    let body: Params = [(
        "body".to_string(),
        entia_db_core::Param::Value(entia_db_core::Value::Str("x".repeat(64 * 1024).into())),
    )]
    .into_iter()
    .collect();
    db.execute_text("CREATE doc(1) WITH body = $body, counter = 0", body)
        .unwrap();
    let before = live();
    for _ in 0..256 {
        db.execute_text("INCREASE doc(1).counter BY 1", Params::new()).unwrap();
    }
    println!(
        "256 aggiornamenti di un contatore accanto a un campo da 64 KB (storico pieno): {}",
        mib(live() - before)
    );
    println!("totale vivo: {}", mib(live()));
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
}
