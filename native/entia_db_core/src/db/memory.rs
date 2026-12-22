//! Stima della memoria residente per tipo di oggetto.
//!
//! Somma le dimensioni delle strutture senza interrogare l'allocatore: serve a
//! capire dove finisce la RAM, non a farne il conto esatto. Un testo condiviso
//! conta una volta sola, per il tipo che lo incontra per primo.
use super::*;
use crate::compact::Name;
use crate::value::Key;
use std::collections::HashSet;
use std::mem::size_of;

#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct TypeMemory {
    pub objects: u64,
    /// Chiavi, campi e valori.
    pub fields: u64,
    /// Gruppi, indici ed elenchi per tipo in cui compaiono gli oggetti.
    pub memberships: u64,
}

/// Intestazione e arrotondamento medi di un blocco allocato.
pub(super) const BLOCK: usize = 16;
/// Elementi in un nodo pieno di un albero della libreria standard.
const NODE: usize = 11;

#[derive(Default)]
struct Seen(HashSet<usize>);

impl Seen {
    fn text(&mut self, s: &Arc<str>) -> usize {
        // Arc<str> tiene due contatori davanti al testo.
        if self.0.insert(Arc::as_ptr(s) as *const u8 as usize) {
            BLOCK + 16 + s.len()
        } else {
            0
        }
    }

    fn key(&mut self, key: &Key) -> usize {
        match key {
            Key::Int(_) => 0,
            Key::Str(s) => self.text(s),
        }
    }

    fn members(&mut self, members: &Members) -> usize {
        let keys: usize = members.iter().map(|id| self.key(&id.id)).sum();
        keys + match members {
            Members::Few(ids) => BLOCK + ids.capacity() * size_of::<Identity>(),
            Members::Many(ids) => tree(ids.len(), size_of::<Identity>()),
        }
    }

    fn value(&mut self, value: &Value) -> usize {
        match value {
            Value::Str(s) => self.text(s),
            Value::Bytes(b) => BLOCK + 32 + b.len(),
            _ => 0,
        }
    }
}

/// Byte di un insieme ordinato: un nodo riserva sempre posto per undici elementi.
pub(super) fn tree(len: usize, item: usize) -> usize {
    let leaves = if len <= NODE {
        len.min(1)
    } else {
        len.div_ceil(NODE * 3 / 4)
    };
    leaves * (NODE * item + 16 + BLOCK) + leaves / NODE * (NODE * item + 16 + 12 * 8 + BLOCK)
}

impl Database {
    /// Stima per tipo, in ordine alfabetico.
    pub fn memory(&self) -> BTreeMap<String, TypeMemory> {
        let mut seen = Seen::default();
        let mut types: BTreeMap<String, TypeMemory> = BTreeMap::new();
        for (id, record) in &self.objects {
            let slot = size_of::<Identity>() + size_of::<Record>();
            // Una tabella hash resta piena in media per due terzi.
            let mut bytes = slot * 3 / 2 + seen.key(&id.id) + BLOCK + 16;
            for (_, value) in record.fields.iter() {
                bytes += size_of::<(Name, Value)>() + seen.value(value);
            }
            let mut groups = 0;
            for group in record.groups.iter() {
                groups += size_of::<Group>() + seen.key(&group.key);
            }
            let entry = types.entry(id.ty.to_string()).or_default();
            entry.objects += 1;
            entry.fields += bytes as u64;
            entry.memberships += groups as u64;
        }
        for (group, members) in &self.groups {
            let slot = (size_of::<Group>() + size_of::<Members>()) * 3 / 2;
            let bytes = slot + seen.key(&group.key) + seen.members(members);
            Self::charge(&mut types, members, bytes);
        }
        for members in self.views.types.values() {
            let bytes = seen.members(members);
            Self::charge(&mut types, members, bytes);
        }
        for (ty, bytes) in self.views.index_memory(|members| seen.members(members)) {
            types.entry(ty).or_default().memberships += bytes as u64;
        }
        types
    }

    fn charge(types: &mut BTreeMap<String, TypeMemory>, members: &Members, bytes: usize) {
        // Un gruppo misto pesa sul tipo del primo membro: basta per orientarsi.
        if let Some(id) = members.first() {
            types.entry(id.ty.to_string()).or_default().memberships += bytes as u64;
        }
    }
}
