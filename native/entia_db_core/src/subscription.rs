//! Selettori, proiezioni e calcolo delle differenze visibili.

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::snapshot::{project, ObjectSnapshot};
use crate::value::{Fields, Group, Identity, Record, Value};

#[derive(Debug, Clone, PartialEq)]
pub enum Selector {
    /// `{:object, tipo, id}` o `WATCH fleet("F6")`.
    Object(Identity),
    /// `{:group, nome, chiave}` o `WATCH fleet IN group sector(13)`.
    Group {
        ty: Option<String>,
        group: Group,
    },
    Intersection(Vec<Group>),
    Where {
        source: Box<Selector>,
        field: String,
        op: String,
        value: Value,
    },
    Type(String),
    Region {
        ty: String,
        x: f64,
        y: f64,
        radius: f64,
        x_field: String,
        y_field: String,
    },
    /// Eventi espliciti `EMIT`, filtrati per nome se indicato.
    Events(Option<String>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventMask {
    pub enter: bool,
    pub change: bool,
    pub exit: bool,
}

impl EventMask {
    pub const ALL: EventMask = EventMask {
        enter: true,
        change: true,
        exit: true,
    };
    pub const NONE: EventMask = EventMask {
        enter: false,
        change: false,
        exit: false,
    };
}

#[derive(Debug, Clone, PartialEq)]
pub struct WatchSpec {
    pub selector: Selector,
    /// Filtro di uguaglianza su un campo.
    pub filter: Option<(String, Value)>,
    /// Campi da consegnare; `None` per tutti. `id` è sempre implicito.
    pub fields: Option<Vec<String>>,
    pub on: EventMask,
}

impl Selector {
    pub fn base(&self) -> &Selector {
        match self {
            Selector::Where { source, .. } => source.base(),
            s => s,
        }
    }
}

impl WatchSpec {
    pub(crate) fn predicate(&mut self, op: &str, field: String, value: Value) -> crate::error::Result<()> {
        if op == "eq" {
            self.filter = Some((field, value));
            return Ok(());
        }
        if !matches!(op, "ne" | "lt" | "le" | "gt" | "ge") || matches!(self.selector, Selector::Events(_)) {
            return Err(crate::error::Error::new(
                "invalid_selector",
                crate::error::Phase::Subscribe,
                "invalid predicate",
            ));
        }
        crate::value::check_value(&value)?;
        self.selector = Selector::Where {
            source: Box::new(self.selector.clone()),
            field,
            op: op.into(),
            value,
        };
        Ok(())
    }

    /// Rifiuta le opzioni che il selettore non sa applicare.
    pub fn validate(&self) -> crate::error::Result<()> {
        if matches!(self.selector.base(),Selector::Intersection(groups) if groups.is_empty()) {
            return Err(crate::error::Error::new(
                "invalid_selector",
                crate::error::Phase::Subscribe,
                "empty intersection",
            ));
        }
        if let Selector::Events(_) = self.selector {
            let unsupported = [
                (self.filter.is_some(), "WHERE"),
                (self.fields.is_some(), "RETURN or fields"),
                (self.on != EventMask::ALL, "ON"),
            ];
            if let Some((_, clause)) = unsupported.iter().find(|(set, _)| *set) {
                return Err(crate::error::Error::new(
                    "invalid_selector",
                    crate::error::Phase::Subscribe,
                    format!("event subscriptions do not support {clause}"),
                ));
            }
        }
        Ok(())
    }

    /// Elimina la pseudo-colonna `id` e i duplicati dalla proiezione.
    pub fn normalize(&mut self) {
        if let Some(fields) = &mut self.fields {
            let mut seen = BTreeSet::new();
            fields.retain(|f| f != "id" && seen.insert(f.clone()));
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// Campi richiesti all'ingresso, soli valori cambiati e campi rimossi dopo.
    Delta,
    /// `ObjectRef` immutabile alla revisione dell'evento.
    Reference,
    /// Mappa completa dei campi richiesti a ogni modifica.
    Materialized,
    Binary,
}

/// Evento esplicito prodotto da `EMIT`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Event {
    pub name: String,
    pub fields: Vec<(String, Value)>,
}

/// Stato prima e dopo un commit per un oggetto modificato.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Change {
    pub identity: Identity,
    pub before: Option<Record>,
    pub after: Option<Record>,
}

/// Una posizione nell'anello in memoria corrisponde a un commit.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LogEntry {
    pub revision: u64,
    pub changes: Vec<Change>,
    pub events: Vec<Event>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Payload {
    Fields(Fields),
    Binary(Arc<Vec<u8>>),
    Ref(Arc<ObjectSnapshot>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum RowChange {
    Enter {
        identity: Identity,
        payload: Payload,
    },
    Change {
        identity: Identity,
        payload: Payload,
        removed: Vec<String>,
    },
    Exit {
        identity: Identity,
    },
    Event(Event),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    Snapshot {
        revision: u64,
        rows: Vec<(Identity, Payload)>,
    },
    Delta {
        revision: u64,
        changes: Vec<RowChange>,
    },
    ResyncRequired,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Notification {
    pub subscription: u64,
    pub message: Message,
}

#[derive(Debug, Clone)]
pub struct Subscription {
    pub id: u64,
    pub spec: WatchSpec,
    pub delivery: Delivery,
    /// Chiave di condivisione: sottoscrizioni con la stessa specifica e la
    /// stessa modalità ricevono delta identici, calcolati una sola volta.
    pub(crate) share_key: String,
}

impl Subscription {
    pub fn new(id: u64, spec: WatchSpec, delivery: Delivery) -> Subscription {
        let share_key = format!("{delivery:?}|{spec:?}");
        Subscription {
            id,
            spec,
            delivery,
            share_key,
        }
    }

    /// L'oggetto fa parte della vista?
    pub fn visible(&self, identity: &Identity, record: &Record) -> bool {
        if let Selector::Where { field, op, value, .. } = &self.spec.selector {
            if !record
                .fields
                .get(field)
                .is_some_and(|v| crate::db::views::matches(v, op, value))
            {
                return false;
            }
        }
        let selected = match self.spec.selector.base() {
            Selector::Object(i) => i == identity,
            Selector::Group { ty, group } => {
                record.groups.contains(group) && ty.as_ref().is_none_or(|t| *t == identity.ty)
            }
            Selector::Intersection(groups) => groups.iter().all(|g| record.groups.contains(g)),
            Selector::Type(ty) => &identity.ty == ty,
            Selector::Region {
                ty,
                x,
                y,
                radius,
                x_field,
                y_field,
            } => {
                let coord = |f: &str| record.fields.get(f).and_then(crate::db::views::number);
                &identity.ty == ty
                    && coord(x_field)
                        .zip(coord(y_field))
                        .is_some_and(|(a, b)| (a - x).hypot(b - y) <= *radius)
            }
            Selector::Where { .. } | Selector::Events(_) => false,
        };
        selected
            && match &self.spec.filter {
                None => true,
                Some((field, value)) => record.fields.get(field).is_some_and(|v| v.lang_eq(value)),
            }
    }

    fn projection(&self) -> Option<&[String]> {
        self.spec.fields.as_deref()
    }

    pub fn payload(&self, instance: u64, revision: u64, identity: &Identity, record: &Record) -> Payload {
        match self.delivery {
            Delivery::Delta | Delivery::Materialized => Payload::Fields(project(&record.fields, self.projection())),
            Delivery::Binary => Payload::Binary(Arc::new(crate::binary::encode(&record.fields, self.projection()))),
            Delivery::Reference => Payload::Ref(Arc::new(ObjectSnapshot::new(
                instance,
                identity.clone(),
                revision,
                record,
                self.projection(),
            ))),
        }
    }

    /// Differenze visibili da questa sottoscrizione in un commit.
    pub fn changes_for(&self, instance: u64, entry: &LogEntry) -> Vec<RowChange> {
        if let Selector::Events(name) = &self.spec.selector {
            return entry
                .events
                .iter()
                .filter(|e| name.as_ref().is_none_or(|n| *n == e.name))
                .cloned()
                .map(RowChange::Event)
                .collect();
        }
        let mut out = Vec::new();
        for ch in &entry.changes {
            let before = ch.before.as_ref().filter(|r| self.visible(&ch.identity, r));
            let after = ch.after.as_ref().filter(|r| self.visible(&ch.identity, r));
            match (before, after) {
                (None, Some(a)) if self.spec.on.enter => out.push(RowChange::Enter {
                    identity: ch.identity.clone(),
                    payload: self.payload(instance, entry.revision, &ch.identity, a),
                }),
                (Some(_), None) if self.spec.on.exit => out.push(RowChange::Exit {
                    identity: ch.identity.clone(),
                }),
                (Some(b), Some(a)) if self.spec.on.change => {
                    let pb = project(&b.fields, self.projection());
                    let pa = project(&a.fields, self.projection());
                    if pb == pa {
                        continue;
                    }
                    let removed: Vec<String> = pb
                        .keys()
                        .filter(|k| !pa.contains_key(k))
                        .map(|k| k.to_string())
                        .collect();
                    let payload = match self.delivery {
                        Delivery::Delta => {
                            Payload::Fields(pa.into_iter().filter(|(k, v)| pb.get(k) != Some(v)).collect())
                        }
                        _ => self.payload(instance, entry.revision, &ch.identity, a),
                    };
                    out.push(RowChange::Change {
                        identity: ch.identity.clone(),
                        payload,
                        removed,
                    });
                }
                _ => {}
            }
        }
        out
    }

    /// Gruppi e oggetti che indicizzano questa sottoscrizione.
    pub fn index_key(&self) -> IndexKey {
        match self.spec.selector.base() {
            Selector::Object(i) => IndexKey::Object(i.clone()),
            Selector::Group { group, .. } => IndexKey::Group(group.clone()),
            Selector::Type(ty) | Selector::Region { ty, .. } => IndexKey::Type(ty.clone()),
            Selector::Intersection(groups) => IndexKey::Group(groups[0].clone()),
            Selector::Where { .. } | Selector::Events(_) => IndexKey::Events,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexKey {
    Object(Identity),
    Group(Group),
    Type(String),
    Events,
}
