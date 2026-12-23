//! Rappresentazioni compatte per i dati residenti in memoria.
//!
//! Equivalente Rust di `:compressed` per ETS: invece di comprimere i byte,
//! si condividono e si compattano le strutture.
//!
//! * [`Name`] è un nome internato (tipo, campo, gruppo). Ogni nome distinto
//!   esiste una sola volta nel processo, qualunque sia il numero di oggetti.
//! * [`Fields`] e [`Groups`] sono vettori ordinati con capacità esatta, al
//!   posto di `BTreeMap` e `BTreeSet`, che allocano nodi da 11 elementi anche
//!   per due o tre voci.
//!
//! La serializzazione resta quella di mappa e sequenza: il formato su disco
//! non cambia.

use std::borrow::Borrow;
use std::collections::{BTreeSet, HashSet};
use std::fmt;
use std::ops::{Bound, Deref};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::value::{Group, Identity, Key, Value};

// ---- Name -----------------------------------------------------------------

/// Nome internato. Clonarlo incrementa solo un contatore.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Name(Arc<str>);

const MIN_PURGE: usize = 4096;
static PURGE_AT: AtomicUsize = AtomicUsize::new(MIN_PURGE);

fn interner() -> &'static Mutex<HashSet<Arc<str>>> {
    static TABLE: OnceLock<Mutex<HashSet<Arc<str>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashSet::new()))
}

impl Name {
    /// Una chiave di ricerca temporanea non richiede accesso all'interner.
    pub(crate) fn temporary(s: &str) -> Name {
        Name(Arc::from(s))
    }

    /// Restituisce l'istanza condivisa del nome, creandola se serve.
    ///
    /// Quando la tabella raddoppia rispetto all'ultima pulizia, rimuove i nomi
    /// che nessuno usa più: nomi forniti dagli utenti non la fanno crescere
    /// senza limite.
    pub fn intern(s: &str) -> Name {
        let mut table = interner().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = table.get(s) {
            return Name(Arc::clone(existing));
        }
        if table.len() >= PURGE_AT.load(Ordering::Relaxed) {
            table.retain(|name| Arc::strong_count(name) > 1);
            PURGE_AT.store((table.len() * 2).max(MIN_PURGE), Ordering::Relaxed);
        }
        let name: Arc<str> = Arc::from(s);
        table.insert(Arc::clone(&name));
        Name(name)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Numero di nomi distinti attualmente internati.
    pub fn interned() -> usize {
        interner().lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

impl Deref for Name {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for Name {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for Name {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, f)
    }
}

impl From<&str> for Name {
    fn from(s: &str) -> Name {
        Name::intern(s)
    }
}

impl From<String> for Name {
    fn from(s: String) -> Name {
        Name::intern(&s)
    }
}

impl From<&String> for Name {
    fn from(s: &String) -> Name {
        Name::intern(s)
    }
}

impl From<&Name> for Name {
    fn from(s: &Name) -> Name {
        s.clone()
    }
}

impl From<Name> for String {
    fn from(n: Name) -> String {
        n.0.to_string()
    }
}

impl PartialEq<str> for Name {
    fn eq(&self, other: &str) -> bool {
        &*self.0 == other
    }
}

impl PartialEq<&str> for Name {
    fn eq(&self, other: &&str) -> bool {
        &*self.0 == *other
    }
}

impl PartialEq<String> for Name {
    fn eq(&self, other: &String) -> bool {
        &*self.0 == other.as_str()
    }
}

impl PartialEq<Name> for String {
    fn eq(&self, other: &Name) -> bool {
        self.as_str() == &*other.0
    }
}

impl PartialEq<Name> for str {
    fn eq(&self, other: &Name) -> bool {
        self == &*other.0
    }
}

impl PartialEq<Name> for &str {
    fn eq(&self, other: &Name) -> bool {
        *self == &*other.0
    }
}

impl Serialize for Name {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Name {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Name, D::Error> {
        struct NameVisitor;
        impl Visitor<'_> for NameVisitor {
            type Value = Name;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a name")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Name, E> {
                Ok(Name::intern(v))
            }
        }
        deserializer.deserialize_str(NameVisitor)
    }
}

// ---- Testo condiviso ------------------------------------------------------

/// Lunghezza massima delle stringhe condivise attraverso l'interner.
pub const SHARED_TEXT_MAX: usize = 40;

/// Testo di un valore o di una chiave di gruppo. Le stringhe brevi, tipiche di
/// stati e categorie (`"idle"`, `"A"`), sono condivise fra tutti gli oggetti;
/// quelle lunghe vengono allocate una volta e poi condivise solo per copia.
pub fn share(s: &str) -> Arc<str> {
    if s.len() <= SHARED_TEXT_MAX {
        Name::intern(s).0
    } else {
        Arc::from(s)
    }
}

struct TextVisitor;

impl Visitor<'_> for TextVisitor {
    type Value = Arc<str>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a string")
    }
    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Arc<str>, E> {
        Ok(share(v))
    }
}

/// Deserializza un testo condividendo le stringhe brevi.
pub(crate) fn de_text<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Arc<str>, D::Error> {
    deserializer.deserialize_str(TextVisitor)
}

/// Deserializza la chiave di un gruppo condividendo le stringhe brevi: la
/// stessa chiave compare nelle appartenenze di molti oggetti.
pub(crate) fn de_group_key<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Key, D::Error> {
    Ok(match Key::deserialize(deserializer)? {
        Key::Str(s) if s.len() <= SHARED_TEXT_MAX => Key::Str(share(&s)),
        other => other,
    })
}

// ---- Fields ---------------------------------------------------------------

/// Campi di un oggetto: vettore ordinato per nome, con capacità esatta.
#[derive(Clone, Default, PartialEq)]
pub struct Fields(Vec<(Name, Value)>);

pub type FieldsIter<'a> =
    std::iter::Map<std::slice::Iter<'a, (Name, Value)>, fn(&'a (Name, Value)) -> (&'a Name, &'a Value)>;

fn pair_ref(pair: &(Name, Value)) -> (&Name, &Value) {
    (&pair.0, &pair.1)
}

impl Fields {
    pub fn new() -> Fields {
        Fields(Vec::new())
    }

    fn position(&self, key: &str) -> Result<usize, usize> {
        self.0.binary_search_by(|(k, _)| k.as_str().cmp(key))
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        self.position(key).ok().map(|i| &self.0[i].1)
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
        self.position(key).ok().map(|i| &mut self.0[i].1)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.position(key).is_ok()
    }

    /// Inserisce o sostituisce un campo. La crescita è esatta: un oggetto non
    /// trattiene capacità inutilizzata.
    pub fn insert(&mut self, key: impl Into<Name>, value: Value) -> Option<Value> {
        let key = key.into();
        match self.position(&key) {
            Ok(i) => Some(std::mem::replace(&mut self.0[i].1, value)),
            Err(i) => {
                self.0.reserve_exact(1);
                self.0.insert(i, (key, value));
                None
            }
        }
    }

    pub fn remove(&mut self, key: &str) -> Option<Value> {
        let i = self.position(key).ok()?;
        let (_, value) = self.0.remove(i);
        self.0.shrink_to_fit();
        Some(value)
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Name, &mut Value) -> bool) {
        self.0.retain_mut(|(k, v)| keep(k, v));
        self.0.shrink_to_fit();
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> FieldsIter<'_> {
        self.0.iter().map(pair_ref as fn(&(Name, Value)) -> (&Name, &Value))
    }

    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &Name> + ExactSizeIterator + Clone {
        self.0.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl DoubleEndedIterator<Item = &Value> + ExactSizeIterator + Clone {
        self.0.iter().map(|(_, v)| v)
    }

    /// Byte occupati dalla struttura, esclusi i nomi condivisi e il testo
    /// delle stringhe.
    pub fn heap_size(&self) -> usize {
        self.0.capacity() * std::mem::size_of::<(Name, Value)>()
    }
}

impl fmt::Debug for Fields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K: Into<Name>> Extend<(K, Value)> for Fields {
    fn extend<I: IntoIterator<Item = (K, Value)>>(&mut self, iter: I) {
        for (k, v) in iter {
            self.insert(k, v);
        }
    }
}

impl<K: Into<Name>> FromIterator<(K, Value)> for Fields {
    fn from_iter<I: IntoIterator<Item = (K, Value)>>(iter: I) -> Fields {
        let mut pairs: Vec<(Name, Value)> = iter.into_iter().map(|(k, v)| (k.into(), v)).collect();
        // Come per una mappa, l'ultimo valore di una chiave ripetuta vince.
        pairs.reverse();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        pairs.dedup_by(|a, b| a.0 == b.0);
        pairs.shrink_to_fit();
        Fields(pairs)
    }
}

impl<K: Into<Name>, const N: usize> From<[(K, Value); N]> for Fields {
    fn from(items: [(K, Value); N]) -> Fields {
        items.into_iter().collect()
    }
}

impl IntoIterator for Fields {
    type Item = (Name, Value);
    type IntoIter = std::vec::IntoIter<(Name, Value)>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Fields {
    type Item = (&'a Name, &'a Value);
    type IntoIter = FieldsIter<'a>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl Serialize for Fields {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (k, v) in &self.0 {
            map.serialize_entry(k, v)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Fields, D::Error> {
        struct FieldsVisitor;
        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = Fields;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of fields")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Fields, A::Error> {
                let mut pairs = Vec::with_capacity(access.size_hint().unwrap_or(0).min(1024));
                while let Some(entry) = access.next_entry::<Name, Value>()? {
                    pairs.push(entry);
                }
                Ok(pairs.into_iter().collect())
            }
        }
        deserializer.deserialize_map(FieldsVisitor)
    }
}

// ---- Groups ---------------------------------------------------------------

/// Appartenenze di un oggetto: vettore ordinato senza duplicati.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct Groups(Vec<Group>);

impl Groups {
    pub fn new() -> Groups {
        Groups(Vec::new())
    }

    pub fn contains(&self, group: &Group) -> bool {
        self.0.binary_search(group).is_ok()
    }

    /// Restituisce `true` se il gruppo non era presente.
    pub fn insert(&mut self, group: Group) -> bool {
        match self.0.binary_search(&group) {
            Ok(_) => false,
            Err(i) => {
                self.0.reserve_exact(1);
                self.0.insert(i, group);
                true
            }
        }
    }

    /// Restituisce `true` se il gruppo era presente.
    pub fn remove(&mut self, group: &Group) -> bool {
        match self.0.binary_search(group) {
            Ok(i) => {
                self.0.remove(i);
                self.0.shrink_to_fit();
                true
            }
            Err(_) => false,
        }
    }

    pub fn retain(&mut self, keep: impl FnMut(&Group) -> bool) {
        self.0.retain(keep);
        self.0.shrink_to_fit();
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, Group> {
        self.0.iter()
    }
}

impl fmt::Debug for Groups {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.iter()).finish()
    }
}

impl FromIterator<Group> for Groups {
    fn from_iter<I: IntoIterator<Item = Group>>(iter: I) -> Groups {
        let mut groups: Vec<Group> = iter.into_iter().collect();
        groups.sort();
        groups.dedup();
        groups.shrink_to_fit();
        Groups(groups)
    }
}

impl<const N: usize> From<[Group; N]> for Groups {
    fn from(items: [Group; N]) -> Groups {
        items.into_iter().collect()
    }
}

impl Extend<Group> for Groups {
    fn extend<I: IntoIterator<Item = Group>>(&mut self, iter: I) {
        for g in iter {
            self.insert(g);
        }
    }
}

impl IntoIterator for Groups {
    type Item = Group;
    type IntoIter = std::vec::IntoIter<Group>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Groups {
    type Item = &'a Group;
    type IntoIter = std::slice::Iter<'a, Group>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl Serialize for Groups {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for g in &self.0 {
            seq.serialize_element(g)?;
        }
        seq.end()
    }
}

impl<'de> Deserialize<'de> for Groups {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Groups, D::Error> {
        struct GroupsVisitor;
        impl<'de> Visitor<'de> for GroupsVisitor {
            type Value = Groups;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a set of groups")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<Groups, A::Error> {
                let mut groups = Vec::with_capacity(access.size_hint().unwrap_or(0).min(1024));
                while let Some(g) = access.next_element::<Group>()? {
                    groups.push(g);
                }
                Ok(groups.into_iter().collect())
            }
        }
        deserializer.deserialize_seq(GroupsVisitor)
    }
}

// ---- Members --------------------------------------------------------------

/// Oltre questa soglia spostare gli elementi di un vettore costa più che
/// cercarli in un albero.
const FEW: usize = 64;

/// Membri di un gruppo o di una chiave di indice, in ordine e senza duplicati.
///
/// Quasi tutti gli insiemi hanno pochi elementi, spesso uno solo: un nodo di
/// `BTreeSet` ne riserverebbe comunque undici. Fino a [`FEW`] elementi si usa
/// un vettore con capacità esatta, poi un albero.
#[derive(Clone)]
pub enum Members {
    Few(Vec<Identity>),
    Many(BTreeSet<Identity>),
}

impl Default for Members {
    fn default() -> Members {
        Members::Few(Vec::new())
    }
}

impl Members {
    pub fn insert(&mut self, id: Identity) -> bool {
        match self {
            Members::Many(set) => set.insert(id),
            Members::Few(ids) => {
                let Err(at) = ids.binary_search(&id) else {
                    return false;
                };
                if ids.len() < FEW {
                    ids.reserve_exact(1);
                    ids.insert(at, id);
                } else {
                    let mut set: BTreeSet<Identity> = std::mem::take(ids).into_iter().collect();
                    set.insert(id);
                    *self = Members::Many(set);
                }
                true
            }
        }
    }

    pub fn remove(&mut self, id: &Identity) -> bool {
        match self {
            Members::Few(ids) => match ids.binary_search(id) {
                Ok(at) => {
                    ids.remove(at);
                    ids.shrink_to_fit();
                    true
                }
                Err(_) => false,
            },
            Members::Many(set) => {
                let found = set.remove(id);
                // Metà soglia: chi oscilla intorno al limite non cambia forma ogni volta.
                if set.len() < FEW / 2 {
                    let mut ids: Vec<Identity> = std::mem::take(set).into_iter().collect();
                    ids.shrink_to_fit();
                    *self = Members::Few(ids);
                }
                found
            }
        }
    }

    pub fn contains(&self, id: &Identity) -> bool {
        match self {
            Members::Few(ids) => ids.binary_search(id).is_ok(),
            Members::Many(set) => set.contains(id),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Members::Few(ids) => ids.len(),
            Members::Many(set) => set.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn first(&self) -> Option<&Identity> {
        self.iter().next()
    }

    pub fn last(&self) -> Option<&Identity> {
        self.iter().next_back()
    }

    /// Membri nell'intervallo, in ordine. Un intervallo invertito è vuoto.
    pub fn range(&self, from: Bound<&Identity>, to: Bound<&Identity>) -> MembersIter<'_> {
        match self {
            Members::Few(ids) => {
                let below = |bound: Bound<&Identity>, open: usize, last: bool| match bound {
                    Bound::Unbounded => open,
                    Bound::Included(at) => ids.partition_point(|id| if last { id <= at } else { id < at }),
                    Bound::Excluded(at) => ids.partition_point(|id| if last { id < at } else { id <= at }),
                };
                let (start, end) = (below(from, 0, false), below(to, ids.len(), true));
                MembersIter::Few(ids[start.min(end)..end].iter())
            }
            Members::Many(set) => match (from, to) {
                (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) if a >= b => {
                    let both = matches!((from, to), (Bound::Included(_), Bound::Included(_)));
                    MembersIter::Few(
                        if a == b && both {
                            set.get(a).map_or(&[][..], std::slice::from_ref)
                        } else {
                            &[]
                        }
                        .iter(),
                    )
                }
                _ => MembersIter::Range(set.range::<Identity, _>((from, to))),
            },
        }
    }

    pub fn iter(&self) -> MembersIter<'_> {
        match self {
            Members::Few(ids) => MembersIter::Few(ids.iter()),
            Members::Many(set) => MembersIter::Many(set.iter()),
        }
    }
}

#[derive(Clone)]
pub enum MembersIter<'a> {
    Few(std::slice::Iter<'a, Identity>),
    Many(std::collections::btree_set::Iter<'a, Identity>),
    Range(std::collections::btree_set::Range<'a, Identity>),
}

impl<'a> Iterator for MembersIter<'a> {
    type Item = &'a Identity;
    fn next(&mut self) -> Option<&'a Identity> {
        match self {
            MembersIter::Few(ids) => ids.next(),
            MembersIter::Many(ids) => ids.next(),
            MembersIter::Range(ids) => ids.next(),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            MembersIter::Few(ids) => ids.size_hint(),
            MembersIter::Many(ids) => ids.size_hint(),
            MembersIter::Range(ids) => ids.size_hint(),
        }
    }
}

impl DoubleEndedIterator for MembersIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            MembersIter::Few(ids) => ids.next_back(),
            MembersIter::Many(ids) => ids.next_back(),
            MembersIter::Range(ids) => ids.next_back(),
        }
    }
}

impl<'a> IntoIterator for &'a Members {
    type Item = &'a Identity;
    type IntoIter = MembersIter<'a>;
    fn into_iter(self) -> MembersIter<'a> {
        self.iter()
    }
}

impl fmt::Debug for Members {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}
