//! Definizioni persistenti e lavoro in attesa. Ogni chiave rappresenta solo
//! lo stato corrente e viene aggiornata nella transazione degli oggetti.
use crate::{Fields, Group, Identity, Value};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Slot {
    Index(String, String),
    Dynamic(String),
    Aggregate(String),
    Message(Identity, u64),
    Temporal(Identity, String),
    Expires(Identity),
    Policy(String),
    Action(String),
    Handler(String, String),
    Reaction(String, String),
    Schema(String),
    // Aggiunto in coda: l'indice delle varianti fa parte del formato su disco.
    Rule(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Definition {
    Index {
        unique: bool,
    },
    Dynamic {
        ty: String,
        op: String,
        field: String,
        value: Value,
    },
    Aggregate {
        group: Group,
        op: String,
        field: Option<String>,
        by: Option<String>,
    },
    Message {
        name: String,
        payload: Fields,
        due: i64,
        every: Option<i64>,
    },
    Temporal(Clock),
    Expires(i64),
    Policy(Policy),
    Action(String),
    Reaction {
        field: String,
        op: String,
        rhs: Value,
        src: String,
    },
    Schema(std::collections::BTreeMap<String, String>),
    /// Sorgente EAL di `DEFINE RULE`, ricompilata all'apertura.
    Rule(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Clock {
    pub start: i64,
    pub step: i64,
    pub initial: Value,
    pub rate: Value,
    pub min: Option<Value>,
    pub max: Option<Value>,
}

pub type Edits = std::collections::BTreeMap<Slot, Option<Definition>>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Policy {
    Durable,
    Memory,
    Buffered(u64),
}
