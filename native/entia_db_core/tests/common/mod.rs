#![allow(dead_code)]

use entia_db_core::*;

pub fn open(dir: &tempfile::TempDir) -> Database {
    Database::open(dir.path().join("db.redb"), Options::default()).expect("open")
}

pub fn params(items: Vec<(&str, Param)>) -> Params {
    items.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

pub fn int(i: i64) -> Param {
    Param::Value(Value::Int(i))
}

pub fn obj(ty: &str, id: &str) -> Param {
    Param::Object(fleet_id(ty, id))
}

pub fn fleet_id(ty: &str, id: &str) -> Identity {
    Identity::new(ty, Key::Str(id.into()))
}

pub fn run(db: &mut Database, text: &str) -> Outcome {
    db.execute_text(text, Params::new())
        .unwrap_or_else(|e| panic!("{text}: {e}"))
}

/// Esegue `SIMULATE DO … END` su un fork virtuale che resta aperto.
pub fn in_fork(db: &Database, fork: &mut db::Fork, text: &str) -> Output {
    try_in_fork(db, fork, text).unwrap_or_else(|e| panic!("{text}: {e}"))
}

pub fn try_in_fork(db: &Database, fork: &mut db::Fork, text: &str) -> Result<Output> {
    let steps = parser::parse_simulation(text)?;
    db::run_steps(fork, steps, &Params::new(), &Grants::default(), &mut |work| {
        work(db);
        Ok(())
    })
}

pub fn value(out: &Outcome) -> Value {
    match &out.output {
        Output::Value(v) => v.clone(),
        other => panic!("expected a value, got {other:?}"),
    }
}

pub const TRAVEL: &str = r#"
ATOMIC
    REQUIRE $ship IS fleet
    REQUIRE $cost > 0
    REQUIRE $ship.fuel >= $cost
    DECREASE $ship.fuel BY $cost
    SET $ship.status TO "moving"
    MOVE $ship FROM group sector($from) TO group sector($to)
    EMIT "fleet_departed" WITH fleet = $ship.id, destination = $to
    RETURN $ship.fuel
END
"#;

/// F6 nel settore 12, nell'impero A e nella missione 5, con 500 di carburante.
pub fn seed_atlas(db: &mut Database) {
    run(
        db,
        r#"ATOMIC
            CREATE fleet("F6") WITH fuel = 500, health = 100, status = "idle"
            JOIN fleet("F6") TO group sector(12)
            JOIN fleet("F6") TO group empire("A")
            JOIN fleet("F6") TO group mission(5)
        END"#,
    );
}
