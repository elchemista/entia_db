//! Tipi di dato del motore: valori scalari, chiavi, identità, gruppi e record.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use crate::error::{Error, Phase};

/// Valore scalare di un campo. Un campo assente è distinto da `Null`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    /// Stringa condivisa: copiare un record o una voce dello storico non
    /// duplica il testo.
    Str(#[serde(deserialize_with = "crate::compact::de_text")] Arc<str>),
    /// Aggiunto in coda per conservare i discriminanti postcard esistenti.
    Bytes(crate::Bytes),
}

impl Value {
    /// Costruisce un valore stringa, condividendo le stringhe brevi.
    pub fn str(s: &str) -> Value {
        Value::Str(crate::compact::share(s))
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Int(_) => "integer",
            Value::Float(_) => "float",
            Value::Str(_) => "string",
            Value::Bytes(_) => "bytes",
        }
    }

    /// Uguaglianza del linguaggio: interi e float si confrontano per valore numerico.
    pub fn lang_eq(&self, other: &Value) -> bool {
        match (self, other) {
            (Value::Int(a), Value::Float(b)) | (Value::Float(b), Value::Int(a)) => {
                cmp_int_float(*a, *b) == Some(Ordering::Equal)
            }
            _ => self == other,
        }
    }

    /// Ordinamento del linguaggio: definito solo fra numeri e fra stringhe.
    pub fn lang_cmp(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
            (Value::Int(a), Value::Float(b)) => cmp_int_float(*a, *b),
            (Value::Float(a), Value::Int(b)) => cmp_int_float(*b, *a).map(Ordering::reverse),
            (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
            (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

/// Confronta esattamente un intero a 64 bit con un float.
///
/// `i as f64` arrotonda oltre 2^53, quindi 2^53 + 1 risulterebbe uguale a
/// 2^53.0. Qui si confronta l'intero con la parte intera del float, esatta
/// nell'intervallo di `i64`, e poi si considera la parte frazionaria.
pub fn cmp_int_float(i: i64, f: f64) -> Option<Ordering> {
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;
    if f.is_nan() {
        return None;
    }
    if f >= TWO_63 {
        return Some(Ordering::Less);
    }
    if f < -TWO_63 {
        return Some(Ordering::Greater);
    }
    let whole = f.trunc();
    match i.cmp(&(whole as i64)) {
        Ordering::Equal if f > whole => Some(Ordering::Less),
        Ordering::Equal if f < whole => Some(Ordering::Greater),
        other => Some(other),
    }
}

/// Uguaglianza strutturale, usata per rilevare le modifiche effettive.
impl PartialEq for Value {
    fn eq(&self, other: &Value) -> bool {
        match (self, other) {
            (Value::Null, Value::Null) => true,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::Int(a), Value::Int(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
            (Value::Str(a), Value::Str(b)) => a == b,
            (Value::Bytes(a), Value::Bytes(b)) => a == b,
            _ => false,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => write!(f, "null"),
            Value::Bool(b) => write!(f, "{b}"),
            Value::Int(i) => write!(f, "{i}"),
            Value::Float(x) => write!(f, "{x}"),
            Value::Str(s) => write!(f, "{s:?}"),
            Value::Bytes(b) => write!(f, "{b:?}"),
        }
    }
}

/// Chiave di un oggetto o di un gruppo: intero o stringa.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Key {
    Int(i64),
    Str(Arc<str>),
}

impl Key {
    pub fn from_value(value: &Value) -> Result<Key, Error> {
        match value {
            Value::Int(i) => Ok(Key::Int(*i)),
            Value::Str(s) => {
                check_name_len(s, "key")?;
                Ok(Key::Str(s.clone()))
            }
            other => Err(Error::new(
                "type_error",
                Phase::Execute,
                format!("a key must be an integer or a string, got {}", other.type_name()),
            )),
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            Key::Int(i) => Value::Int(*i),
            Key::Str(s) => Value::Str(s.clone()),
        }
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Key::Int(i) => write!(f, "{i}"),
            Key::Str(s) => write!(f, "{s:?}"),
        }
    }
}

/// Identità stabile: tipo e ID. Due tipi possono usare lo stesso ID.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Identity {
    pub ty: Name,
    pub id: Key,
}

impl Identity {
    pub fn new(ty: impl Into<Name>, id: Key) -> Self {
        Identity { ty: ty.into(), id }
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.ty, self.id)
    }
}

/// Gruppo identificato da nome e chiave, per esempio `sector(12)`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Group {
    pub name: Name,
    #[serde(deserialize_with = "crate::compact::de_group_key")]
    pub key: Key,
}

impl Group {
    pub fn new(name: impl Into<Name>, key: Key) -> Self {
        Group { name: name.into(), key }
    }
}

impl fmt::Display for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "group {}({})", self.name, self.key)
    }
}

pub use crate::compact::{Fields, Groups, Members, Name};

/// Stato di un oggetto con le sue appartenenze e la versione.
///
/// La versione è la revisione dell'ultimo commit che ha modificato campi o
/// appartenenze. Poiché le revisioni crescono sempre, cancellare e ricreare lo
/// stesso ID produce una versione nuova.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub fields: Arc<Fields>,
    pub groups: Groups,
    pub version: u64,
}

impl Record {
    /// Vista logica. Una lettura non modifica né la riga né la sua versione.
    pub(crate) fn with_defaults<'a>(&'a self, defaults: Option<&Fields>) -> std::borrow::Cow<'a, Self> {
        let mut row = std::borrow::Cow::Borrowed(self);
        if let Some(fields) = defaults {
            for (name, value) in fields {
                if !row.fields.contains_key(name) {
                    Arc::make_mut(&mut row.to_mut().fields).insert(name, value.clone());
                }
            }
        }
        row
    }

    pub fn same_content(&self, other: &Record) -> bool {
        self.groups == other.groups && (Arc::ptr_eq(&self.fields, &other.fields) || self.fields == other.fields)
    }
}

/// Limiti di dimensione per nomi e valori.
pub mod limits {
    pub const MAX_NAME_BYTES: usize = 255;
    pub const MAX_STRING_BYTES: usize = 1 << 20;
    pub const MAX_BYTES: usize = 1 << 20;
    /// Valore di ordinamento, chiave e intestazione, in base64.
    pub const MAX_CURSOR_BYTES: usize = (MAX_STRING_BYTES + MAX_NAME_BYTES + 64).div_ceil(3) * 4;
    pub const MAX_TEXT_BYTES: usize = 64 * 1024;
    pub const MAX_STATEMENTS: usize = 256;
    pub const MAX_DEPTH: usize = 32;
    /// Operatori binari annidati in un'espressione. `a + b + c` annida a
    /// sinistra: senza limite la ricorsione esaurisce lo stack della VM.
    pub const MAX_OPERATORS: usize = 256;
    pub const MAX_FIELDS_PER_OBJECT: usize = 1024;
    pub const MAX_EVENTS: usize = 256;
    pub const MAX_TOUCHED_OBJECTS: usize = 4096;
    /// Oggetti restituiti o modificati da una sola query.
    pub const MAX_QUERY_ROWS: usize = 4096;
    /// Explicit bulk writes may import a large, interdependent object graph atomically.
    pub const MAX_BATCH_OBJECTS: usize = 262_144;
    /// Lavoro di un'azione, regole comprese: un'unità per istruzione
    /// eseguita, per espressione valutata e per membro visitato.
    pub const MAX_ACTION_WORK: usize = 1_000_000;
    /// Byte di stringhe e binari prodotti dalle espressioni di un'azione.
    pub const MAX_ACTION_BYTES: usize = 64 << 20;
}

pub fn check_name_len(name: &str, what: &str) -> Result<(), Error> {
    if name.contains('\0') {
        return Err(Error::new("invalid_name", Phase::Validate, "names cannot contain NUL"));
    }
    if name.is_empty() || name.len() > limits::MAX_NAME_BYTES {
        return Err(Error::new(
            "limit_exceeded",
            Phase::Validate,
            format!("{what} must be between 1 and {} bytes", limits::MAX_NAME_BYTES),
        ));
    }
    Ok(())
}

pub fn check_value(value: &Value) -> Result<(), Error> {
    match value {
        Value::Str(s) if s.len() > limits::MAX_STRING_BYTES => Err(Error::new(
            "limit_exceeded",
            Phase::Validate,
            format!("string values are limited to {} bytes", limits::MAX_STRING_BYTES),
        )),
        Value::Bytes(b) if b.len() > limits::MAX_BYTES => Err(Error::new(
            "limit_exceeded",
            Phase::Validate,
            format!("byte values are limited to {} bytes", limits::MAX_BYTES),
        )),
        Value::Float(x) if !x.is_finite() => Err(Error::new(
            "type_error",
            Phase::Validate,
            "floats must be finite".to_string(),
        )),
        _ => Ok(()),
    }
}
