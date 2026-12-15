mod common;
use common::*;
use entia_db_core::*;

#[test]
fn cache_cursor_bounds_work_and_uses_live_rows_without_extending_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    for id in 1..=4 {
        run(&mut db, &format!("CREATE fleet({id}) WITH sector = {id}, hp = 5"));
    }
    let spec = WatchSpec {
        selector: Selector::Type("fleet".into()),
        related: Vec::new(),
        fields: Some(vec!["hp".into()]),
        filter: None,
        on: EventMask::ALL,
    };
    let (id, mut cursor) = db.subscribe_cache(spec).unwrap();
    assert!(db.cache_page(&mut cursor, 0).is_err());
    let first = db.cache_page(&mut cursor, 2).unwrap();
    assert_eq!(first.rows.len(), 2);
    assert_eq!(first.rows[1].0.id, Key::Int(2));
    assert!(!first.done);
    let out = run(
        &mut db,
        "ATOMIC DELETE fleet(2) SET fleet(3).hp TO 10 CREATE fleet(5) WITH hp = 8 END",
    );
    assert_eq!(out.notifications.len(), 1);
    assert_eq!(out.notifications[0].subscription, id);
    let page = db.cache_page(&mut cursor, 2).unwrap();
    assert_eq!(page.revision, out.revision);
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.rows[0].0.id, Key::Int(3));
    assert_eq!(page.rows[0].1.get("hp"), Some(&Value::Int(10)));
    assert!(page.rows[0].1.get("sector").is_none());
    assert!(page.done);
    db.unsubscribe(id);
    assert!(db.cache_page(&mut cursor, 1).is_err());
}
