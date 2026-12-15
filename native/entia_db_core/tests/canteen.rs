//! Tessere della mensa. Importi in centesimi e chiusure di cassa riproducibili.

mod common;

use common::*;
use entia_db_core::db::Proposal;
use entia_db_core::*;

const TRANSFER: &str = r#"
    ATOMIC
        REQUIRE $amount > 0 AND $src != $dst
        DECREASE wallet($src).cents BY $amount
        REQUIRE wallet($src).cents >= 0
        INCREASE wallet($dst).cents BY $amount
        EMIT "receipt" WITH number = $number, amount = $amount
        RETURN wallet($src).cents
    END
"#;

fn balances(db: &Database) -> [i64; 4] {
    std::array::from_fn(|i| {
        let wallet = db.object(&Identity::new("wallet", Key::Int(i as i64))).unwrap();
        let Some(Value::Int(cents)) = wallet.fields.get("cents") else {
            panic!("saldo assente o non intero sulla tessera {i}")
        };
        *cents
    })
}

#[test]
fn monthly_statement_matches_the_register_after_every_attempt_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(
        dir.path().join("db.redb"),
        Options {
            persistent_history: Some(true),
            log_retention: 128,
            ..Options::default()
        },
    )
    .unwrap();
    // 0 = cassa, 1 e 2 = clienti, 3 = fondo buoni pasto.
    run(
        &mut db,
        "ATOMIC
            CREATE wallet(0) WITH cents = 0
            CREATE wallet(1) WITH cents = 1200
            CREATE wallet(2) WITH cents = 2500
            CREATE wallet(3) WITH cents = 25000
        END",
    );
    let start = db.revision();
    let mut expected = [0, 1200, 2500, 25000];
    let mut receipts = Vec::new();
    let mut number = 0;
    for week in 0..4 {
        let plan = db.prepare_text(TRANSFER).unwrap();
        for day in 0..5 {
            let operations = [
                (3, 1, 550), // accredito buono
                (3, 2, 550),
                (1, 0, 650 + day * 25), // pranzo
                (2, 0, 750),
                (0, 2, 50),  // rimborso
                (2, 0, 200), // extra, se il saldo basta
            ];
            for (src, dst, amount) in operations {
                number += 1;
                let args = params(vec![
                    ("src", int(src as i64)),
                    ("dst", int(dst as i64)),
                    ("amount", int(amount)),
                    ("number", int(number)),
                ]);
                let result = db.execute(&plan, args);
                if expected[src] < amount {
                    assert_eq!(result.unwrap_err().code, "requirement_failed");
                } else {
                    expected[src] -= amount;
                    expected[dst] += amount;
                    assert_eq!(value(&result.unwrap()), Value::Int(expected[src]));
                    receipts.push((number, amount));
                }
                assert_eq!(db.revision(), start + receipts.len() as u64);
                assert_eq!(balances(&db), expected, "operazione {number}");
            }
        }
        drop(db);
        db = open(&dir);
        assert_eq!(balances(&db), expected, "chiusura settimana {}", week + 1);
    }

    assert!(
        receipts.len() < number as usize,
        "il mese deve includere addebiti respinti"
    );
    let watch = Database::parse_watch(r#"WATCH EVENTS "receipt""#).unwrap();
    let (_, replay) = db.subscribe(watch, Delivery::Delta, Some(start)).unwrap();
    assert_eq!(replay.len(), receipts.len());
    for (i, (message, (number, amount))) in replay.iter().zip(receipts).enumerate() {
        let Message::Delta { revision, changes } = &message.message else {
            panic!("attesa una ricevuta, ricevuto {message:?}")
        };
        assert_eq!(*revision, start + i as u64 + 1);
        assert_eq!(
            changes,
            &[RowChange::Event(Event {
                name: "receipt".into(),
                fields: vec![
                    ("number".into(), Value::Int(number)),
                    ("amount".into(), Value::Int(amount))
                ],
            })]
        );
    }
}

#[test]
fn suspending_a_card_between_authorization_and_commit_voids_the_purchase() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    run(
        &mut db,
        "ATOMIC CREATE card(1) WITH active = true CREATE wallet(1) WITH cents = 900 END",
    );
    db.catalog_text(
        "DEFINE RULE authorize ON purchase CREATE DO
            REQUIRE card($self.card).active
            DECREASE wallet($self.card).cents BY $self.price
        END",
    )
    .unwrap();
    let plan = db
        .prepare_text("CREATE purchase(81) WITH card = 1, price = 650")
        .unwrap();
    let Proposal::Commit(pending) = db.propose(&plan, Params::new(), &Grants::default()).unwrap() else {
        panic!("attesa proposta di acquisto")
    };

    // Il blocco modifica solo un oggetto letto dalla regola, non il saldo.
    let suspended = run(&mut db, "SET card(1).active TO false").revision;
    assert_eq!(
        db.finish(&plan, pending, &Grants::default()).unwrap_err().code,
        "requirement_failed"
    );
    assert_eq!(db.revision(), suspended);
    assert!(db.object(&Identity::new("purchase", Key::Int(81))).is_none());
    assert_eq!(value(&run(&mut db, "RETURN wallet(1).cents")), Value::Int(900));

    run(&mut db, "SET card(1).active TO true");
    db.execute(&plan, Params::new()).unwrap();
    assert_eq!(value(&run(&mut db, "RETURN wallet(1).cents")), Value::Int(250));
}
