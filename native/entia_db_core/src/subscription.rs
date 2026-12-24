//! Selettori, proiezioni e calcolo delle differenze visibili.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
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

/// Relazione da seguire in una vista: le righe ricevono i campi `fields`
/// dell'oggetto collegato come `alias.campo`, e cambiano quando cambia lui.
#[derive(Debug, Clone, PartialEq)]
pub struct Related {
    pub alias: String,
    pub kind: String,
    /// `true`: la riga ha fatto `LINK riga TO altro AS kind`.
    pub outgoing: bool,
    pub fields: Vec<String>,
}

impl Related {
    /// Stessa scelta per la proiezione e per l'indice, anche quando
    /// diversi archi dello stesso tipo partono dalla stessa riga.
    pub(crate) fn peer(&self, row: &Record) -> Option<Identity> {
        let dir = if self.outgoing { "\0in\0" } else { "\0out\0" };
        row.groups.iter().find_map(|g| {
            let ty = g.name.strip_prefix(dir)?.strip_prefix(&self.kind)?.strip_prefix('\0')?;
            Some(Identity::new(ty, g.key.clone()))
        })
    }

    /// Prefisso dei gruppi di arco che dall'oggetto collegato tornano alle righe.
    fn backward(&self) -> String {
        format!("\0{}\0{}\0", if self.outgoing { "out" } else { "in" }, self.kind)
    }
}

/// Lettura dello stato: oggetti per identità.
pub type Lookup<'a> = &'a (dyn Fn(&Identity) -> Option<Cow<'a, Record>> + Sync);

#[derive(Debug, Clone, PartialEq)]
pub struct WatchSpec {
    pub selector: Selector,
    /// Relazioni seguite: campi degli oggetti collegati nelle righe.
    pub related: Vec<Related>,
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
    /// Un filtro su un alias viene valutato dopo aver seguito gli archi.
    /// Anche una riga oggi esclusa può entrare se cambia il peer.
    pub(crate) fn related_field(&self, name: &str) -> bool {
        self.related.iter().any(|rel| {
            name.strip_prefix(&rel.alias)
                .and_then(|tail| tail.strip_prefix('.'))
                .is_some_and(|field| rel.fields.iter().any(|f| f == field))
        })
    }

    pub(crate) fn local_filter(&self) -> Option<&(String, Value)> {
        self.filter.as_ref().filter(|(field, _)| !self.related_field(field))
    }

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

/// Campi immutabili della revisione. La prima consegna li proietta e li
/// comprime fuori dal lock. Le altre corsie condividono lo stesso ETF.
#[derive(Debug)]
pub struct BinaryProjection {
    fields: Arc<Fields>,
    projection: Option<Vec<String>>,
    encoded: std::sync::OnceLock<Arc<Vec<u8>>>,
}

impl BinaryProjection {
    pub fn bytes(&self) -> &Arc<Vec<u8>> {
        self.encoded
            .get_or_init(|| Arc::new(crate::binary::encode(&self.fields, self.projection.as_deref())))
    }
}

impl std::ops::Deref for BinaryProjection {
    type Target = Vec<u8>;
    fn deref(&self) -> &Self::Target {
        self.bytes()
    }
}
impl PartialEq for BinaryProjection {
    fn eq(&self, other: &Self) -> bool {
        self.bytes() == other.bytes()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Payload {
    Fields(Fields),
    Binary(Arc<BinaryProjection>),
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

pub(crate) fn value_bytes(v: &Value) -> u64 {
    match v {
        Value::Str(s) => 16 + s.len() as u64,
        Value::Bytes(b) => 16 + b.len() as u64,
        _ => 16,
    }
}

pub(crate) fn fields_bytes(fields: &Fields) -> u64 {
    fields.iter().map(|(k, v)| 8 + k.len() as u64 + value_bytes(v)).sum()
}

fn payload_bytes(p: &Payload) -> u64 {
    match p {
        Payload::Fields(f) => fields_bytes(f),
        // Il budget copre i dati trattenuti dalla coda prima della compressione.
        Payload::Binary(b) => 64 + fields_bytes(&b.fields),
        Payload::Ref(r) => 64 + fields_bytes(r.fields()),
    }
}

impl Message {
    /// Stima dei byte del messaggio codificato, per la finestra in byte
    /// delle sottoscrizioni e la metrica delle code di consegna.
    pub fn approx_bytes(&self) -> u64 {
        const ROW: u64 = 48;
        let row = |id: &Identity| {
            ROW + id.ty.len() as u64
                + match &id.id {
                    crate::Key::Int(_) => 8,
                    crate::Key::Str(s) => s.len() as u64,
                }
        };
        match self {
            Message::Snapshot { rows, .. } => 32 + rows.iter().map(|(id, p)| row(id) + payload_bytes(p)).sum::<u64>(),
            Message::Delta { changes, .. } => {
                32 + changes
                    .iter()
                    .map(|c| match c {
                        RowChange::Enter { identity, payload } => row(identity) + payload_bytes(payload),
                        RowChange::Change {
                            identity,
                            payload,
                            removed,
                        } => {
                            row(identity)
                                + payload_bytes(payload)
                                + removed.iter().map(|r| 8 + r.len() as u64).sum::<u64>()
                        }
                        RowChange::Exit { identity } => row(identity),
                        RowChange::Event(e) => {
                            ROW + e.name.len() as u64
                                + e.fields
                                    .iter()
                                    .map(|(k, v)| k.len() as u64 + value_bytes(v))
                                    .sum::<u64>()
                        }
                    })
                    .sum::<u64>()
            }
            Message::ResyncRequired => 16,
        }
    }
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
    pub(crate) share_key: Arc<str>,
}

impl Subscription {
    pub fn new(id: u64, spec: WatchSpec, delivery: Delivery) -> Subscription {
        let share_key = format!("{delivery:?}|{spec:?}");
        Subscription {
            id,
            spec,
            delivery,
            share_key: share_key.into(),
        }
    }

    /// L'oggetto fa parte della vista?
    pub fn visible(&self, identity: &Identity, record: &Record) -> bool {
        self.matches(identity, record, true)
    }

    /// Solo condizioni decidibili sulla riga, prima di leggere le relazioni.
    pub(crate) fn matches_source(&self, identity: &Identity, record: &Record) -> bool {
        self.matches(identity, record, false)
    }

    fn matches(&self, identity: &Identity, record: &Record, augmented: bool) -> bool {
        if let Selector::Where { field, op, value, .. } = &self.spec.selector {
            if (augmented || !self.spec.related_field(field))
                && !record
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
                let deferred = !augmented && (self.spec.related_field(x_field) || self.spec.related_field(y_field));
                &identity.ty == ty
                    && (deferred
                        || coord(x_field)
                            .zip(coord(y_field))
                            .is_some_and(|(a, b)| (a - x).hypot(b - y) <= *radius))
            }
            Selector::Where { .. } | Selector::Events(_) => false,
        };
        let filter = if augmented {
            self.spec.filter.as_ref()
        } else {
            self.spec.local_filter()
        };
        selected && filter.is_none_or(|(field, value)| record.fields.get(field).is_some_and(|v| v.lang_eq(value)))
    }

    fn projection(&self) -> Option<&[String]> {
        self.spec.fields.as_deref()
    }

    pub fn payload(&self, instance: u64, revision: u64, identity: &Identity, record: &Record) -> Payload {
        match self.delivery {
            Delivery::Delta | Delivery::Materialized => Payload::Fields(project(&record.fields, self.projection())),
            Delivery::Binary => Payload::Binary(Arc::new(BinaryProjection {
                fields: Arc::clone(&record.fields),
                projection: self.spec.fields.clone(),
                encoded: std::sync::OnceLock::new(),
            })),
            Delivery::Reference => Payload::Ref(Arc::new(ObjectSnapshot::new(
                instance,
                identity.clone(),
                revision,
                record,
                self.projection(),
            ))),
        }
    }

    /// Il record con i campi degli oggetti collegati (`alias.campo`).
    pub fn augment<'r>(
        &self,
        record: Cow<'r, Record>,
        lookup: &dyn Fn(&Identity) -> Option<Cow<'r, Record>>,
    ) -> Cow<'r, Record> {
        if self.spec.related.is_empty() {
            return record;
        }
        let mut fields = (*record.fields).clone();
        for rel in &self.spec.related {
            let peer = rel.peer(&record).as_ref().and_then(lookup);
            for f in &rel.fields {
                let v = peer
                    .as_deref()
                    .and_then(|p| p.fields.get(f))
                    .cloned()
                    .unwrap_or(Value::Null);
                fields.insert(format!("{}.{f}", rel.alias), v);
            }
        }
        Cow::Owned(Record {
            fields: Arc::new(fields),
            groups: record.groups.clone(),
            version: record.version,
        })
    }

    /// Differenze visibili da questa sottoscrizione in un commit. `now` legge
    /// lo stato dopo il commit, per i campi degli oggetti collegati.
    pub fn changes_for<'a>(&self, instance: u64, entry: &'a LogEntry, now: Lookup<'a>) -> Vec<RowChange> {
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
        if self.spec.related.is_empty() {
            for ch in &entry.changes {
                self.diff(
                    instance,
                    entry.revision,
                    &ch.identity,
                    ch.before.as_ref(),
                    ch.after.as_ref(),
                    &mut out,
                );
            }
            return out;
        }
        // Con relazioni: anche le righe collegate a un oggetto cambiato.
        let changed: HashMap<&Identity, &Change> = entry.changes.iter().map(|c| (&c.identity, c)).collect();
        let mut rows: BTreeSet<Identity> = changed.keys().map(|id| (*id).clone()).collect();
        for ch in &entry.changes {
            for rel in &self.spec.related {
                let prefix = rel.backward();
                for r in ch.before.iter().chain(ch.after.iter()) {
                    for g in &r.groups {
                        if let Some(ty) = g.name.strip_prefix(prefix.as_str()) {
                            rows.insert(Identity::new(ty, g.key.clone()));
                        }
                    }
                }
            }
        }
        self.related_changes(instance, entry.revision, &rows, &changed, now)
    }

    /// Per il replay si ricostruiscono le righe dagli archi storici.
    /// Per i commit live le fornisce direttamente l'indice inverso.
    pub(crate) fn related_changes<'a>(
        &self,
        instance: u64,
        revision: u64,
        rows: &BTreeSet<Identity>,
        changed: &HashMap<&Identity, &'a Change>,
        now: Lookup<'a>,
    ) -> Vec<RowChange> {
        let before = |id: &Identity| match changed.get(id) {
            Some(c) => c.before.as_ref().map(Cow::Borrowed),
            None => now(id),
        };
        let after = |id: &Identity| match changed.get(id) {
            Some(c) => c.after.as_ref().map(Cow::Borrowed),
            None => now(id),
        };
        let mut out = Vec::new();
        for id in rows {
            let b = before(id).map(|r| self.augment(r, &before));
            let a = after(id).map(|r| self.augment(r, &after));
            self.diff(instance, revision, id, b.as_deref(), a.as_deref(), &mut out);
        }
        out
    }

    fn diff(
        &self,
        instance: u64,
        revision: u64,
        identity: &Identity,
        before: Option<&Record>,
        after: Option<&Record>,
        out: &mut Vec<RowChange>,
    ) {
        let before = before.filter(|r| self.visible(identity, r));
        let after = after.filter(|r| self.visible(identity, r));
        match (before, after) {
            (None, Some(a)) if self.spec.on.enter => out.push(RowChange::Enter {
                identity: identity.clone(),
                payload: self.payload(instance, revision, identity, a),
            }),
            (Some(_), None) if self.spec.on.exit => out.push(RowChange::Exit {
                identity: identity.clone(),
            }),
            (Some(b), Some(a)) if self.spec.on.change => {
                let pb = project(&b.fields, self.projection());
                let pa = project(&a.fields, self.projection());
                if pb == pa {
                    return;
                }
                let removed: Vec<String> = pb
                    .keys()
                    .filter(|k| !pa.contains_key(k))
                    .map(|k| k.to_string())
                    .collect();
                let payload = match self.delivery {
                    Delivery::Delta => Payload::Fields(pa.into_iter().filter(|(k, v)| pb.get(k) != Some(v)).collect()),
                    _ => self.payload(instance, revision, identity, a),
                };
                out.push(RowChange::Change {
                    identity: identity.clone(),
                    payload,
                    removed,
                });
            }
            _ => {}
        }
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
