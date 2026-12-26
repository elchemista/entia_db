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
    HistoryMode,
    History(u64),
    ViewSince(Group),
    SchemaVersion(String),
    Composite(String, Vec<String>),
    Service(String),
    Job(u64, u32),
    GroupPolicy(String),
    /// Gruppo a chiave: `DEFINE GROUP nome BY campo FOR tipi`.
    Keyed(String),
    /// `DEFINE ACTOR nome [OWNS GROUP famiglia] [MAILBOX policy] END`.
    Actor(String),
    /// Limite delle epoche dei lease già riservate: crescono tra le riaperture.
    LeaseEpoch,
    /// `DEFINE GROUP nome BY … WITHIN tipo`: il tipo che contiene il gruppo.
    Within(String),
    /// `DEFINE SPATIAL GROUP nome …`.
    Spatial(String),
    /// `SCHEDULE ACTION … KEY "chiave"`.
    Scheduled(String),
    World(String),
    LazyFields(String, u64),
    Migration(u64),
    /// `DEFINE EVENT nome WITH campo tipo`.
    Event(String),
    /// `DEFINE EVENTS STRICT`: si emettono solo eventi dichiarati.
    StrictEvents,
    /// `DESCRIBE ACTOR nome`.
    Described(String),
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
    HistoryMode,
    History(Box<crate::subscription::LogEntry>),
    Version(u64),
    Service(u64, String),
    Job(Box<Job>),
    GroupPolicy(Policy, GroupMode),
    /// Appartenenza mantenuta dal motore: `nome(valore di field)` per i tipi.
    Keyed {
        field: String,
        types: Vec<String>,
    },
    /// `family`: il gruppo a chiave posseduto; `mailbox`: la policy dei
    /// messaggi per le istanze `{:actor, nome, chiave}`.
    /// Un aggregato per ogni gruppo `family(chiave)`: `OVER GROUP family(*)`.
    FamilyAggregate {
        family: String,
        op: String,
        field: Option<String>,
        by: Option<String>,
    },
    Actor {
        family: Option<String>,
        state: Vec<String>,
        members: Option<String>,
        mailbox: Policy,
    },
    /// Il tipo che contiene un gruppo a chiave (`WITHIN`).
    Within(String),
    /// Gruppo spaziale: celle di lato `cell` sulle coordinate `x`, `y`.
    Spatial {
        types: Vec<String>,
        x: String,
        y: String,
        cell: f64,
    },
    Scheduled(Box<Scheduled>),
    World(crate::ast::WorldDecl),
    // Le varianti nuove restano in coda per conservare i discriminanti su disco.
    Ephemeral {
        state: String,
        members: Option<String>,
        lifetime_ms: i64,
    },
    FieldExpiry(i64),
    EventActor {
        state: String,
        members: Option<String>,
        event: String,
        by: String,
    },
    UntilEvent(EventKey),
    WorldPolicy(crate::ast::WorldDecl, Policy),
    InheritActor {
        family: Option<String>,
        state: Vec<String>,
        members: Option<String>,
        lifetime: Option<crate::ast::Lifetime>,
    },
    LazyFields(Fields),
    Migration {
        name: String,
        checksum: String,
    },
    Event(super::EventFields),
    StrictEvents,
    Described(crate::ast::ActorDoc),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EventKey {
    pub event: String,
    pub by: String,
    pub key: crate::Key,
}

/// Azione registrata da eseguire a una scadenza, nel motore, con `$self`
/// uguale a `target`. La stessa chiave sostituisce la pianificazione.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Scheduled {
    pub action: String,
    pub target: Identity,
    pub params: crate::Params,
    pub due: i64,
    /// Oltre questo istante non si esegue più.
    pub expires: Option<i64>,
    /// A parità di scadenza, prima la priorità più alta.
    pub priority: i64,
    /// Condizione EAL controllata nella stessa transazione: se è falsa la
    /// pianificazione si scarta senza effetti.
    pub require: Option<String>,
    pub attempts: u32,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub source: String,
    pub name: String,
    pub bindings: crate::Params,
    pub origin: u64,
    pub depth: usize,
    pub budget: usize,
    pub attempts: u32,
    pub due: i64,
    pub error: Option<String>,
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

impl Policy {
    pub fn strongest(self, other: Self) -> Self {
        match (self, other) {
            (Self::Durable, _) | (_, Self::Durable) => Self::Durable,
            (Self::Buffered(a), Self::Buffered(b)) => Self::Buffered(a.min(b)),
            (Self::Memory, p) | (p, Self::Memory) => p,
        }
    }

    pub(crate) fn valid(self) -> bool {
        !matches!(self, Self::Buffered(ms) if ms == 0 || ms > u32::MAX as u64)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum GroupMode {
    AtLeast,
    Override,
}

impl Definition {
    pub(crate) fn validate_slot(&self, slot: &Slot) -> crate::Result<()> {
        if matches!(
            (slot, self),
            (Slot::Index(..) | Slot::Composite(..), Self::Index { .. })
                | (Slot::Dynamic(_), Self::Dynamic { .. })
                | (
                    Slot::Aggregate(_),
                    Self::Aggregate { .. } | Self::FamilyAggregate { .. }
                )
                | (Slot::Message(..), Self::Message { .. })
                | (Slot::Temporal(..), Self::Temporal(_) | Self::FieldExpiry(_))
                | (Slot::Expires(_), Self::Expires(_))
                | (Slot::Temporal(..) | Slot::Expires(_), Self::UntilEvent(_))
                | (Slot::Policy(_), Self::Policy(_))
                | (Slot::GroupPolicy(_), Self::GroupPolicy(..))
                | (Slot::Action(_) | Slot::Handler(..), Self::Action(_))
                | (Slot::Reaction(..), Self::Reaction { .. })
                | (Slot::Schema(_), Self::Schema(_))
                | (Slot::LazyFields(..), Self::LazyFields(_))
                | (Slot::Migration(_), Self::Migration { .. })
                | (Slot::Rule(_), Self::Rule(_))
                | (Slot::Event(_), Self::Event(_))
                | (Slot::StrictEvents, Self::StrictEvents)
                | (Slot::Described(_), Self::Described(_))
                | (Slot::HistoryMode, Self::HistoryMode)
                | (Slot::History(_), Self::History(_))
                | (Slot::ViewSince(_) | Slot::SchemaVersion(_), Self::Version(_))
                | (Slot::Service(_), Self::Service(..))
                | (Slot::Job(..), Self::Job(_))
                | (Slot::Keyed(_), Self::Keyed { .. })
                | (
                    Slot::Actor(_),
                    Self::Actor { .. } | Self::InheritActor { .. } | Self::Ephemeral { .. } | Self::EventActor { .. }
                )
                | (Slot::LeaseEpoch, Self::Version(_))
                | (Slot::Within(_), Self::Within(_))
                | (Slot::Spatial(_), Self::Spatial { .. })
                | (Slot::Scheduled(_), Self::Scheduled(_))
                | (Slot::World(_), Self::World(_) | Self::WorldPolicy(..))
        ) && !matches!(self, Self::Temporal(clock) if clock.step<=0)
            && !matches!(self, Self::Policy(p) | Self::GroupPolicy(p, _) | Self::Actor { mailbox: p, .. } if !p.valid())
            && !matches!((slot, self), (Slot::World(name), Self::World(world) | Self::WorldPolicy(world,_)) if *name != world.name || world.validate().is_err())
            && !matches!(self, Self::WorldPolicy(_, p) if !p.valid() || *p == Policy::Memory)
            && !matches!(self, Self::InheritActor {state, family, lifetime: Some(l), ..}
            if family.is_some() || state.len()!=1 || state[0].is_empty() || match l {
                crate::ast::Lifetime::After(ms) => *ms <= 0,
                crate::ast::Lifetime::Until {event,by} => event.is_empty() || by.is_empty(),
            })
            && !matches!(self, Self::EventActor { state, event, by, .. } if state.is_empty() || event.is_empty() || by.is_empty())
            && !matches!(self, Self::UntilEvent(k) if k.event.is_empty() || k.by.is_empty())
            && !matches!(self, Self::Ephemeral { lifetime_ms, state, .. } if *lifetime_ms <= 0 || state.is_empty())
            && !matches!(self, Self::Spatial { cell, .. } if !(cell.is_finite() && *cell > 0.0))
        {
            Ok(())
        } else {
            Err(crate::Error::storage("invalid catalog definition"))
        }
    }
}
