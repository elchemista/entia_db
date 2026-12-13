//! I tipi compatti devono comportarsi come le collezioni standard che
//! sostituiscono e produrre gli stessi byte su disco.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use entia_db_core::compact::{share, Name, SHARED_TEXT_MAX};
use entia_db_core::{Fields, Group, Key, Record, Value};

fn lcg(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    *seed >> 33
}

#[test]
fn fields_behave_like_a_btreemap() {
    let mut seed = 7;
    let mut fields = Fields::new();
    let mut model: BTreeMap<String, Value> = BTreeMap::new();
    for _ in 0..2_000 {
        let key = format!("f{}", lcg(&mut seed) % 40);
        match lcg(&mut seed) % 3 {
            0 | 1 => {
                let v = Value::Int(lcg(&mut seed) as i64);
                assert_eq!(fields.insert(key.as_str(), v.clone()), model.insert(key, v));
            }
            _ => assert_eq!(fields.remove(&key), model.remove(&key)),
        }
        assert_eq!(fields.len(), model.len());
        let ours: Vec<(String, Value)> = fields.iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
        let theirs: Vec<(String, Value)> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert_eq!(ours, theirs, "same content in the same order");
    }
    for k in 0..40 {
        let key = format!("f{k}");
        assert_eq!(fields.get(&key), model.get(&key));
        assert_eq!(fields.contains_key(&key), model.contains_key(&key));
    }
}

#[test]
fn fields_and_groups_serialize_like_the_standard_collections() {
    let fields: Fields = [("b", Value::Int(2)), ("a", Value::str("x")), ("c", Value::Null)].into();
    let model: BTreeMap<&str, Value> = [("b", Value::Int(2)), ("a", Value::str("x")), ("c", Value::Null)].into();
    assert_eq!(
        postcard::to_stdvec(&fields).unwrap(),
        postcard::to_stdvec(&model).unwrap()
    );

    let groups: entia_db_core::compact::Groups = [
        Group::new("sector", Key::Int(2)),
        Group::new("empire", Key::Str("A".into())),
        Group::new("sector", Key::Int(2)),
    ]
    .into();
    let model: BTreeSet<Group> = [
        Group::new("sector", Key::Int(2)),
        Group::new("empire", Key::Str("A".into())),
    ]
    .into();
    assert_eq!(groups.len(), 2, "duplicates removed");
    assert_eq!(
        postcard::to_stdvec(&groups).unwrap(),
        postcard::to_stdvec(&model).unwrap()
    );

    let record = Record {
        fields: Arc::new(fields),
        groups,
        version: 9,
    };
    let bytes = postcard::to_stdvec(&record).unwrap();
    let back: Record = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(back, record);
}

#[test]
fn deserialized_names_and_short_texts_are_shared() {
    let record = Record {
        fields: Arc::new([("status", Value::str("idle")), ("note", Value::str(&"n".repeat(100)))].into()),
        groups: [Group::new("empire", Key::Str("A".into()))].into(),
        version: 1,
    };
    let bytes = postcard::to_stdvec(&record).unwrap();
    let a: Record = postcard::from_bytes(&bytes).unwrap();
    let b: Record = postcard::from_bytes(&bytes).unwrap();
    let key_a = a.fields.keys().next().unwrap();
    let key_b = b.fields.keys().next().unwrap();
    assert!(std::ptr::eq(key_a.as_str(), key_b.as_str()), "field names are interned");
    let (Some(Value::Str(sa)), Some(Value::Str(sb))) = (a.fields.get("status"), b.fields.get("status")) else {
        panic!()
    };
    assert!(Arc::ptr_eq(sa, sb), "short values are shared");
    let (Some(Value::Str(la)), Some(Value::Str(lb))) = (a.fields.get("note"), b.fields.get("note")) else {
        panic!()
    };
    assert!(!Arc::ptr_eq(la, lb), "long values are not interned");
    let ga = a.groups.iter().next().unwrap();
    let gb = b.groups.iter().next().unwrap();
    let (Key::Str(ka), Key::Str(kb)) = (&ga.key, &gb.key) else {
        panic!()
    };
    assert!(Arc::ptr_eq(ka, kb), "short group keys are shared");
}

#[test]
fn the_interner_releases_unused_names() {
    let long = "z".repeat(SHARED_TEXT_MAX + 1);
    assert_eq!(share(&long).len(), SHARED_TEXT_MAX + 1);
    // Molti nomi temporanei: la tabella non deve trattenerli tutti.
    for i in 0..50_000 {
        drop(Name::intern(&format!("temporary_name_{i}")));
    }
    let kept = Name::intern("kept_name");
    for i in 0..50_000 {
        drop(Name::intern(&format!("other_name_{i}")));
    }
    assert!(
        Name::interned() < 20_000,
        "unused names are purged, got {}",
        Name::interned()
    );
    assert_eq!(Name::intern("kept_name").as_str(), kept.as_str());
    assert!(std::ptr::eq(Name::intern("kept_name").as_str(), kept.as_str()));
}

#[test]
fn compressed_etf_inflates_to_the_plain_term() {
    let fields: Fields = [("body", Value::str(&"flotta ".repeat(500))), ("n", Value::Int(1))].into();
    let packed = entia_db_core::binary::encode(&fields, None);
    assert_eq!(&packed[..2], &[131, 80]);
    let size = u32::from_be_bytes(packed[2..6].try_into().unwrap()) as usize;
    let inflated = miniz_oxide::inflate::decompress_to_vec_zlib(&packed[6..]).unwrap();
    assert_eq!(inflated.len(), size);
    assert_eq!(inflated[0], 116, "a map term follows");
    assert!(packed.len() < size / 10);

    let small: Fields = [("n", Value::Int(1))].into();
    assert_eq!(&entia_db_core::binary::encode(&small, None)[..2], &[131, 116]);
}
