//! Esecutore delle azioni su una vista transazionale.
//!
//! Le istruzioni vedono le scritture precedenti del blocco. Le modifiche
//! restano nella transazione fino al commit: un errore le scarta tutte.

mod query;
pub use query::Cursor;
pub(crate) use query::{page_size, read_cursor, Scans};

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::ast::*;
use crate::db::members::{MemberCheck, Query};
use crate::error::{Error, Phase, Result};
use crate::plan::ParamUse;
use crate::snapshot::{project, ObjectSnapshot};
use crate::subscription::Event;
use crate::value::{check_value, limits, Fields, Group, Identity, Key, Members, Record, Value};

/// Parametro legato a un'esecuzione.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Param {
    Value(Value),
    Object(Identity),
    /// Record in sola lettura legato da una regola: `$event`, `$old`, `$new`,
    /// `$group`, `$jump`. Si leggono i campi con `$nome.campo`.
    Record(Arc<Fields>),
    // Le risorse BEAM non sono binding persistibili. La variante esclusa
    // resta per ultima per mantenere contigui gli indici postcard.
    #[serde(skip)]
    Ref(Arc<ObjectSnapshot>),
}

/// Regola eseguita in una transazione, riportata da `SIMULATE`.
#[derive(Debug, Clone, PartialEq)]
pub struct Fired {
    pub rule: String,
    /// Oggetto che ha attivato la regola, assente per gli eventi.
    pub subject: Option<Identity>,
    /// Nome dell'evento che ha attivato la regola.
    pub event: Option<String>,
    /// 1 per le regole attivate dall'azione, 2 per quelle attivate da una
    /// regola, e così via.
    pub depth: usize,
}

/// Stato con un solo oggetto, usato per valutare `WHEN` sullo stato precedente.
pub(crate) struct OneObject<'r> {
    pub identity: &'r Identity,
    pub record: &'r Record,
}

impl ReadState for OneObject<'_> {
    fn object(&self, identity: &Identity) -> Option<&Record> {
        (identity == self.identity).then_some(self.record)
    }
}

pub type Params = BTreeMap<String, Param>;

pub type Entries<'a> = Box<dyn Iterator<Item = (Cow<'a, [crate::db::views::Scalar]>, &'a Identity, &'a Record)> + 'a>;

/// Stato confermato visibile all'esecutore.
pub trait ReadState {
    fn object(&self, identity: &Identity) -> Option<&Record>;
    fn defaults(&self, _ty: &str) -> Option<&Fields> {
        None
    }
    /// Membri confermati di un gruppo, per `FOR EACH` e le riduzioni.
    fn members(&self, _group: &Group) -> Vec<Identity> {
        Vec::new()
    }
    /// Ricalcola i gruppi a chiave e dinamici di un record scritto dalla
    /// transazione, come farà il commit.
    fn regroup(&self, _id: &Identity, _record: &mut Record) {}
    /// Azione registrata, per `EXECUTE`.
    fn action(&self, _name: &str) -> Option<&Arc<crate::plan::Plan>> {
        None
    }
    fn check_event(&self, _event: &Event) -> Result<()> {
        Ok(())
    }
    /// Campi dichiarati del tipo, con il tipo di valore.
    fn schema(&self, _ty: &str) -> Option<&BTreeMap<String, String>> {
        None
    }
    /// Campi degli indici del tipo.
    fn indexes(&self, _ty: &str) -> Vec<&[String]> {
        Vec::new()
    }
    /// Oggetti confermati trovati da una lettura, nel suo ordine, dopo `cursor`.
    fn entries<'q>(&'q self, _ty: &'q str, _query: &'q Query, _cursor: Option<&'q Cursor>) -> Result<Entries<'q>> {
        Ok(Box::new(std::iter::empty()))
    }
    /// Revisione dello stato confermato.
    fn revision(&self) -> u64 {
        0
    }
    fn parent(&self, _ty: &str, _family: &str) -> Option<(&str, &str)> {
        None
    }
    fn child_groups(&self, _ty: &str) -> &[String] {
        &[]
    }
    /// Annidamento sullo stesso tipo: il campo del contenitore e quello della
    /// chiave propria, per una famiglia che l'oggetto può ricevere da lui.
    fn nested(&self, _ty: &str, _family: &str) -> Option<(&str, Option<&str>)> {
        None
    }
}

impl ReadState for HashMap<Identity, Record> {
    fn object(&self, identity: &Identity) -> Option<&Record> {
        self.get(identity)
    }
}

/// Stato confermato con l'indice dei gruppi.
pub struct Committed<'a> {
    pub objects: &'a HashMap<Identity, Record>,
    pub(crate) defaults: &'a HashMap<String, Fields>,
    pub(crate) schemas: &'a HashMap<String, BTreeMap<String, String>>,
    pub(crate) events: &'a BTreeMap<String, crate::db::EventFields>,
    pub(crate) strict_events: bool,
    pub(crate) actions: &'a BTreeMap<String, Arc<crate::plan::Plan>>,
    pub(crate) overlay: Option<&'a crate::db::overlay::BatchOverlay>,
    pub groups: &'a HashMap<Group, Members>,
    pub(crate) views: &'a crate::db::views::Views,
    pub(crate) revision: u64,
}

impl ReadState for Committed<'_> {
    fn defaults(&self, ty: &str) -> Option<&Fields> {
        self.defaults.get(ty)
    }

    fn object(&self, identity: &Identity) -> Option<&Record> {
        match self.overlay.and_then(|o| o.objects.get(identity)) {
            Some(row) => row.as_ref(),
            None => self.objects.get(identity),
        }
    }

    fn members(&self, group: &Group) -> Vec<Identity> {
        if let Some(delta) = self.overlay.and_then(|o| o.groups.get(group)) {
            // Fusione ordinata: materializza solo il risultato della query.
            let base = self.groups.get(group);
            let mut ids = Vec::with_capacity(base.map_or(0, Members::len) + delta.len());
            let mut edits = delta.iter().peekable();
            for id in base.into_iter().flatten() {
                while edits.peek().is_some_and(|(key, _)| *key <= id) {
                    let (key, add) = edits.next().unwrap();
                    if *add {
                        ids.push(key.clone());
                    }
                }
                if !delta.contains_key(id) {
                    ids.push(id.clone());
                }
            }
            ids.extend(edits.filter(|(_, add)| **add).map(|(key, _)| key.clone()));
            return ids;
        }
        self.groups
            .get(group)
            .map(|m| m.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn action(&self, name: &str) -> Option<&Arc<crate::plan::Plan>> {
        self.actions.get(name)
    }

    fn check_event(&self, event: &Event) -> Result<()> {
        let fields = event.fields.iter().map(|(k, v)| (k.as_str(), v));
        crate::db::describe::check_event(self.events, self.strict_events, &event.name, fields)
    }

    fn schema(&self, ty: &str) -> Option<&BTreeMap<String, String>> {
        self.schemas.get(ty)
    }

    fn indexes(&self, ty: &str) -> Vec<&[String]> {
        self.views.indexes(ty)
    }

    fn entries<'q>(&'q self, ty: &'q str, query: &'q Query, cursor: Option<&'q Cursor>) -> Result<Entries<'q>> {
        self.matching(ty, query, cursor)
    }

    fn revision(&self) -> u64 {
        self.revision
    }

    fn regroup(&self, id: &Identity, record: &mut Record) {
        self.views.classify(id, self.object(id), record);
    }
    fn parent(&self, ty: &str, family: &str) -> Option<(&str, &str)> {
        self.views.parent(ty, family)
    }
    fn child_groups(&self, ty: &str) -> &[String] {
        self.views.child_groups(ty)
    }
    fn nested(&self, ty: &str, family: &str) -> Option<(&str, Option<&str>)> {
        self.views.nested(ty, family)
    }
}

/// Risultato richiesto, risolto dopo il commit.
#[derive(Debug, Clone, PartialEq)]
pub enum PendingOutput {
    None,
    Value(Value),
    Map(Vec<(String, Value)>),
    Rows(Vec<(Key, Arc<Fields>)>),
    Page {
        rows: Vec<(Key, Arc<Fields>)>,
        next: Option<String>,
    },
    Ref {
        identity: Identity,
        fields: Option<Vec<String>>,
    },
}

/// `SCHEDULE` e `CANCEL SCHEDULE` nell'ordine dell'azione: su una stessa
/// chiave vale l'ultima istruzione.
#[derive(Debug, Clone)]
pub(crate) enum Planned {
    Set(Box<crate::ast::ScheduleDecl>, Params),
    Cancel(String),
}

pub struct Tx<'a, S: ReadState> {
    base: &'a S,
    params: &'a Params,
    receiver: Option<Param>,
    /// Durante una regola sostituisce i parametri dell'azione.
    bindings: Option<Params>,
    /// Oggetti letti dallo stato confermato, con la versione vista (`None`
    /// se assenti). Il commit ottimistico li confronta con lo stato corrente.
    reads: RefCell<BTreeMap<Identity, Option<u64>>>,
    /// Membri confermati dei gruppi visitati, validati come le letture.
    group_reads: RefCell<BTreeMap<Group, Vec<Identity>>>,
    /// Query eseguite, validate come i gruppi visitati.
    queries: RefCell<Vec<MemberCheck>>,
    /// Query già eseguite dall'azione e, su un fork, le loro letture.
    selects: std::cell::Cell<usize>,
    pub(crate) scans: Option<&'a RefCell<Scans>>,
    /// Oggetto esaminato da una query e regole di confronto del suo filtro.
    row: RefCell<Option<Arc<query::Row>>>,
    lenient: std::cell::Cell<bool>,
    /// Membri visitati da `FOR EACH` e riduzioni in tutta l'azione.
    visits: std::cell::Cell<usize>,
    /// `EXECUTE` annidati in corso.
    calls: usize,
    /// Budget dell'azione: lavoro svolto e byte prodotti dalle espressioni.
    work: std::cell::Cell<usize>,
    bytes: std::cell::Cell<usize>,
    pub fired: Vec<Fired>,
    pub(crate) jobs: Vec<crate::db::catalog::Job>,
    pub writes: BTreeMap<Identity, Option<Record>>,
    touch_budget: usize,
    /// Identità cancellate nella transazione. Se l'oggetto viene ricreato,
    /// il commit lo tratta come nuovo anche quando i dati coincidono.
    pub deleted: BTreeSet<Identity>,
    pub events: Vec<Event>,
    pub mail: Vec<(Identity, String, Fields, i64)>,
    /// Pianificazioni e annullamenti, nel catalogo con il commit.
    pub(crate) planned: Vec<Planned>,
    pub output: PendingOutput,
}

fn exec_err(code: &'static str, msg: impl Into<String>) -> Error {
    Error::new(code, Phase::Execute, msg)
}

impl<'a, S: ReadState> Tx<'a, S> {
    pub fn new(base: &'a S, params: &'a Params) -> Self {
        Tx {
            base,
            params,
            receiver: None,
            bindings: None,
            reads: RefCell::new(BTreeMap::new()),
            group_reads: RefCell::new(BTreeMap::new()),
            queries: RefCell::new(Vec::new()),
            selects: std::cell::Cell::new(0),
            scans: None,
            row: RefCell::new(None),
            lenient: std::cell::Cell::new(false),
            visits: std::cell::Cell::new(0),
            calls: 0,
            work: std::cell::Cell::new(0),
            bytes: std::cell::Cell::new(0),
            fired: Vec::new(),
            jobs: Vec::new(),
            writes: BTreeMap::new(),
            touch_budget: limits::MAX_TOUCHED_OBJECTS,
            deleted: BTreeSet::new(),
            events: Vec::new(),
            mail: Vec::new(),
            planned: Vec::new(),
            output: PendingOutput::None,
        }
    }

    /// Membri del gruppo visti dalla transazione: quelli confermati più le
    /// sue scritture, con i gruppi a chiave e dinamici già ricalcolati. I
    /// membri confermati restano nell'insieme di lettura della proposta.
    fn members(&self, group: &Group, ty: Option<&str>) -> Result<Vec<Identity>> {
        let mut ids: BTreeSet<Identity> = self.committed_members(group).into_iter().collect();
        // Un contenitore scritto può muovere anche figli non scritti.
        let mut pending: Vec<_> = self.writes.keys().cloned().collect();
        let mut seen = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            for name in self.base.child_groups(id.ty.as_str()) {
                let children = Group::new(name.as_str(), id.id.clone());
                pending.extend(self.committed_members(&children));
            }
            if self.in_group(&id, group) {
                ids.insert(id);
            } else {
                ids.remove(&id);
            }
        }
        if let Some(ty) = ty {
            ids.retain(|id| id.ty == ty);
        }
        self.visit(ids.len())?;
        self.charge(ids.len())?;
        Ok(ids.into_iter().collect())
    }

    fn visit(&self, n: usize) -> Result<()> {
        let visits = self.visits.get().saturating_add(n);
        if visits > limits::MAX_TOUCHED_OBJECTS {
            return Err(exec_err(
                "limit_exceeded",
                "too many group members visited in one action",
            ));
        }
        self.visits.set(visits);
        Ok(())
    }

    pub(crate) fn run_for(&mut self, id: Identity, action: &Action) -> Result<()> {
        self.receiver = Some(Param::Object(id));
        let result = self.run(action);
        self.receiver = None;
        result
    }

    /// Esegue il corpo di una regola con i soli binding del trigger.
    pub(crate) fn run_bound(&mut self, bindings: Params, action: &Action) -> Result<()> {
        let previous = self.bindings.replace(bindings);
        let result = self.run(action);
        self.bindings = previous;
        result
    }

    /// Valuta un'espressione con i soli binding del trigger.
    pub(crate) fn eval_bound(&mut self, bindings: Params, expr: &Expr) -> Result<Value> {
        let previous = self.bindings.replace(bindings);
        let result = self.eval(expr);
        self.bindings = previous;
        result
    }

    /// Stato corrente di un oggetto nella transazione.
    pub fn current(&self, identity: &Identity) -> Option<Cow<'_, Record>> {
        self.read(identity)
            .map(|row| row.with_defaults(self.base.defaults(&identity.ty)))
    }

    pub fn run(&mut self, action: &Action) -> Result<()> {
        for stmt in &action.stmts {
            self.stmt(&stmt.kind).map_err(|e| stmt.loc.attach(e))?;
        }
        Ok(())
    }

    fn read(&self, identity: &Identity) -> Option<&Record> {
        match self.writes.get(identity) {
            Some(slot) => slot.as_ref(),
            None => {
                let record = self.base.object(identity);
                let mut reads = self.reads.borrow_mut();
                if !reads.contains_key(identity) {
                    reads.insert(identity.clone(), record.map(|r| r.version));
                }
                record
            }
        }
    }

    /// Insieme di lettura della transazione, per la validazione ottimistica.
    pub fn take_reads(&mut self) -> Vec<(Identity, Option<u64>)> {
        std::mem::take(self.reads.get_mut()).into_iter().collect()
    }

    /// Gruppi visitati con i membri confermati visti.
    pub fn take_group_reads(&mut self) -> Vec<(Group, Vec<Identity>)> {
        std::mem::take(self.group_reads.get_mut()).into_iter().collect()
    }

    pub(crate) fn take_queries(&mut self) -> Vec<MemberCheck> {
        std::mem::take(self.queries.get_mut())
    }

    fn committed_members(&self, group: &Group) -> Vec<Identity> {
        self.group_reads
            .borrow_mut()
            .entry(group.clone())
            .or_insert_with(|| self.base.members(group))
            .clone()
    }

    /// Segue le chiavi nella vista transazionale. Anche le letture degli
    /// antenati entrano nel controllo di versione della proposta.
    fn in_group(&self, id: &Identity, group: &Group) -> bool {
        let mut current = id.clone();
        // Senza chiave propria la famiglia viene dal contenitore dello stesso
        // tipo: si risale invece di fidarsi dei gruppi già salvati, che un
        // cambio di contenitore in questa azione può aver superato.
        for _ in 0..=32 {
            let nested = self.base.nested(current.ty.as_str(), group.name.as_str());
            let key = |field: &str| {
                self.read(&current)
                    .and_then(|r| r.fields.get(field))
                    .and_then(|v| Key::from_value(v).ok())
            };
            let inherits = match nested {
                Some((_, Some(own))) => key(own).is_none(),
                Some((_, None)) => !self.in_own_group(&current, group),
                None => false,
            };
            if !inherits {
                return self.in_own_group(&current, group);
            }
            let Some(parent) = nested.and_then(|(field, _)| key(field)) else {
                return false;
            };
            let parent = Identity::new(current.ty.as_str(), parent);
            if parent == current {
                return false;
            }
            current = parent;
        }
        false
    }

    fn in_own_group(&self, id: &Identity, group: &Group) -> bool {
        let mut current = id.clone();
        while let Some((field, parent)) = self.base.parent(current.ty.as_str(), group.name.as_str()) {
            let Some(key) = self
                .read(&current)
                .and_then(|r| r.fields.get(field))
                .and_then(|v| Key::from_value(v).ok())
            else {
                return false;
            };
            current = Identity::new(parent, key);
        }
        match self.writes.get(&current) {
            Some(Some(r)) => {
                let mut r = r.clone();
                self.base.regroup(&current, &mut r);
                r.groups.contains(group)
            }
            Some(None) => false,
            None => self.read(&current).is_some_and(|r| r.groups.contains(group)),
        }
    }

    fn read_existing(&self, identity: &Identity) -> Result<Cow<'_, Record>> {
        self.current(identity)
            .ok_or_else(|| exec_err("not_found", format!("object {identity} does not exist")))
    }

    /// Allow one atomic native batch while keeping EAL actions and rule cascades bounded.
    pub(crate) fn apply_batch(&mut self, ops: &[crate::db::WriteOp], revision: u64) -> Result<()> {
        use crate::db::WriteOp;
        let mut appended = BTreeSet::new();
        for op in ops {
            match op {
                WriteOp::Expect(..) => self.apply(op, revision)?,
                WriteOp::Append(ty, _) => {
                    let id = Self::append_id(ty, revision)?;
                    if self.read(&id).is_some() || !appended.insert(id) {
                        return Err(exec_err("revision_conflict", "append key already exists"));
                    }
                }
                _ => {}
            }
        }
        self.touch_budget = limits::MAX_BATCH_OBJECTS;
        for op in ops.iter().filter(|op| !matches!(op, WriteOp::Expect(..))) {
            if matches!(op, WriteOp::Put(id,_)|WriteOp::Patch(id,_)|WriteOp::Revise(id,..)|WriteOp::Delete(id) if appended.contains(id))
            {
                return Err(exec_err(
                    "invalid_param",
                    "append key cannot be modified in the same commit",
                ));
            }
            self.apply(op, revision)?;
        }
        self.touch_budget = self.writes.len() + limits::MAX_TOUCHED_OBJECTS;
        Ok(())
    }

    fn touch_limit(&self, identity: &Identity) -> Result<()> {
        if !self.writes.contains_key(identity) && self.writes.len() >= self.touch_budget {
            return Err(exec_err("limit_exceeded", "too many objects modified in one action"));
        }
        Ok(())
    }

    fn event_limit(&self) -> Result<()> {
        if self.events.len() >= limits::MAX_EVENTS {
            return Err(exec_err("limit_exceeded", "too many events"));
        }
        Ok(())
    }

    fn write(&mut self, identity: &Identity) -> Result<&mut Record> {
        let current = self.read_existing(identity)?.into_owned();
        self.touch_limit(identity)?;
        let slot = self.writes.entry(identity.clone()).or_insert(None);
        if slot.is_none() {
            *slot = Some(current);
        }
        Ok(slot.as_mut().expect("record present"))
    }

    /// Cancella un oggetto esistente e le relazioni inverse che lo nominano.
    fn delete_object(&mut self, identity: Identity) -> Result<()> {
        let reverse: Vec<_> = self
            .read_existing(&identity)?
            .groups
            .iter()
            .filter_map(|g| crate::relation::reverse(g, &identity))
            .collect();
        for (other, group) in reverse {
            if other != identity {
                self.write(&other)?.groups.remove(&group);
            }
        }
        self.touch_limit(&identity)?;
        self.mail.retain(|(id, ..)| id != &identity);
        self.deleted.insert(identity.clone());
        self.writes.insert(identity, None);
        Ok(())
    }

    /// Una scadenza causata da un evento è una normale scrittura della
    /// transazione. Ripetere l'evento su un bersaglio assente non ha effetti.
    pub(crate) fn expire(&mut self, id: &Identity, field: Option<&str>) -> Result<bool> {
        self.charge(1)?;
        let Some(row) = self.read(id) else { return Ok(false) };
        if let Some(field) = field {
            if !row.fields.contains_key(field) {
                return Ok(false);
            }
            Arc::make_mut(&mut self.write(id)?.fields).remove(field);
        } else {
            self.delete_object(id.clone())?;
        }
        Ok(true)
    }

    fn put(&mut self, identity: &Identity, mut fields: Fields) -> Result<()> {
        let prior = self.read(identity);
        // Un writer precedente alla migrazione ignora i campi aggiunti.
        // Mantieni solo quelli lazy, non i normali campi omessi da PUT.
        if let Some(defaults) = self.base.defaults(&identity.ty) {
            for (name, default) in defaults {
                if !fields.contains_key(name) {
                    let value = prior.and_then(|r| r.fields.get(name)).unwrap_or(default);
                    fields.insert(name, value.clone());
                }
            }
        }
        check_field_count(&fields)?;
        let record = Record {
            fields: Arc::new(fields),
            groups: prior.map(|r| r.groups.clone()).unwrap_or_default(),
            version: prior.map_or(0, |r| r.version),
        };
        self.touch_limit(identity)?;
        self.writes.insert(identity.clone(), Some(record));
        Ok(())
    }

    fn append_id(ty: &str, revision: u64) -> Result<Identity> {
        let seq = i64::try_from(revision)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| exec_err("overflow", "sequence exhausted"))?;
        Ok(Identity::new(ty, Key::Int(seq)))
    }

    fn apply(&mut self, op: &crate::db::WriteOp, revision: u64) -> Result<()> {
        use crate::db::WriteOp;
        match op {
            WriteOp::Expect(identity, version) => {
                let seen = self.read(identity).map(|r| r.version);
                if seen != *version {
                    return Err(exec_err(
                        "revision_conflict",
                        format!("object {identity} changed after it was read"),
                    ));
                }
                Ok(())
            }
            WriteOp::Append(ty, fields) => self.put(&Self::append_id(ty, revision)?, fields.clone()),
            WriteOp::Put(identity, fields) => self.put(identity, fields.clone()),
            WriteOp::Patch(identity, fields) => {
                let record = self.write(identity)?;
                let map = Arc::make_mut(&mut record.fields);
                for (name, value) in fields.iter() {
                    map.insert(name.clone(), value.clone());
                }
                check_field_count(map)
            }
            WriteOp::Revise(identity, fields, removed) => {
                let map = Arc::make_mut(&mut self.write(identity)?.fields);
                for name in removed {
                    map.remove(name);
                }
                for (name, value) in fields.iter() {
                    map.insert(name.clone(), value.clone());
                }
                check_field_count(map)
            }
            WriteOp::Delete(identity) => match self.read(identity) {
                Some(_) => self.delete_object(identity.clone()),
                None => Ok(()),
            },
            WriteOp::Emit(name, payload) => {
                self.event_limit()?;
                check_field_count(payload)?;
                self.emit(Event {
                    name: name.clone(),
                    fields: payload
                        .iter()
                        .map(|(field, value)| (field.to_string(), value.clone()))
                        .collect(),
                })
            }
            WriteOp::Send(identity, name, payload, delay) => {
                // Gli attori non sono oggetti: il database ne verifica la dichiarazione.
                if !identity.ty.as_str().starts_with(crate::db::ACTOR) {
                    self.read_existing(identity)?;
                }
                if *delay < 0 {
                    return Err(exec_err("invalid_param", "negative delay"));
                }
                check_field_count(payload)?;
                self.mail
                    .push((identity.clone(), name.clone(), payload.clone(), *delay));
                Ok(())
            }
            // Conferme e pianificazioni diventano modifiche del catalogo, le
            // letture si controllano prima (Database::prepare_write).
            WriteOp::Ack(..) | WriteOp::Schedule(..) | WriteOp::CancelSchedule(_) | WriteOp::Members(_) => Ok(()),
        }
    }

    /// Addebita lavoro all'azione: oltre il budget, `limit_exceeded`.
    fn charge(&self, units: usize) -> Result<()> {
        let work = self.work.get().saturating_add(units);
        if work > limits::MAX_ACTION_WORK {
            return Err(exec_err("limit_exceeded", "the action exceeded its work budget"));
        }
        self.work.set(work);
        Ok(())
    }

    fn charge_bytes(&self, v: &Value) -> Result<()> {
        let n = match v {
            Value::Str(s) => s.len(),
            Value::Bytes(b) => b.len(),
            _ => return Ok(()),
        };
        self.charge_size(n)
    }

    fn charge_size(&self, n: usize) -> Result<()> {
        let bytes = self.bytes.get().saturating_add(n);
        if bytes > limits::MAX_ACTION_BYTES {
            return Err(exec_err(
                "limit_exceeded",
                "the action produced too much temporary data",
            ));
        }
        self.bytes.set(bytes);
        Ok(())
    }

    fn emit(&mut self, event: Event) -> Result<()> {
        self.base.check_event(&event)?;
        self.events.push(event);
        Ok(())
    }

    /// Esegue un'azione registrata con i soli parametri indicati. Il suo
    /// risultato diventa quello del blocco, se nessun altro lo segue.
    fn call(&mut self, name: &str, args: &[(String, Arg)]) -> Result<()> {
        const MAX_CALLS: usize = 8;
        let base = self.base;
        let plan = base
            .action(name)
            .ok_or_else(|| exec_err("not_found", format!("unknown action `{name}`")))?;
        if self.calls == MAX_CALLS {
            return Err(exec_err(
                "limit_exceeded",
                format!("EXECUTE is nested more than {MAX_CALLS} levels deep"),
            ));
        }
        let mut params = Params::new();
        for (param, arg) in args {
            let Some(usage) = plan.params.get(param) else {
                let known: Vec<String> = plan.params.keys().map(|p| format!("`{p}`")).collect();
                return Err(exec_err(
                    "unknown_param",
                    format!(
                        "action `{name}` has no parameter `{param}` (expected: {})",
                        known.join(", ")
                    ),
                ));
            };
            let value = match arg {
                Arg::Value(e) => Param::Value(self.eval(e)?),
                Arg::Object(t) => Param::Object(self.target(t)?),
                Arg::Param(p) => self.param(p)?.clone(),
            };
            let valid = match usage {
                ParamUse::Any => true,
                ParamUse::Value => matches!(value, Param::Value(_)),
                ParamUse::Object => !matches!(value, Param::Value(_)),
            };
            if !valid {
                return Err(exec_err(
                    "invalid_param",
                    format!(
                        "action `{name}` needs an {} for `{param}`",
                        match usage {
                            ParamUse::Object => "object such as `type(id)`",
                            _ => "ordinary value",
                        }
                    ),
                ));
            }
            params.insert(param.clone(), value);
        }
        if let Some(missing) = plan.params.keys().find(|p| !params.contains_key(*p)) {
            return Err(exec_err(
                "missing_param",
                format!("action `{name}` needs `{missing}`: use `EXECUTE {name} WITH {missing} = …`"),
            ));
        }
        self.calls += 1;
        let out = self.run_bound(params, &plan.action).map_err(|e| Error {
            message: format!("action `{name}`: {}", e.message),
            // La posizione si riferisce al sorgente dell'azione chiamata.
            position: None,
            ..e
        });
        self.calls -= 1;
        out
    }

    fn values(&self, fields: &Assigns) -> Result<Vec<(String, Value)>> {
        fields.iter().map(|(n, e)| Ok((n.clone(), self.eval(e)?))).collect()
    }

    fn assign(&mut self, identity: &Identity, values: Vec<(String, Value)>) -> Result<()> {
        let map = Arc::make_mut(&mut self.write(identity)?.fields);
        for (name, value) in values {
            map.insert(name, value);
        }
        check_field_count(map)
    }

    fn stmt(&mut self, kind: &StmtKind) -> Result<()> {
        self.charge(1)?;
        match kind {
            StmtKind::Require(e) => match self.eval(e)? {
                Value::Bool(true) => Ok(()),
                Value::Bool(false) => Err(exec_err("requirement_failed", "REQUIRE condition is false")),
                other => Err(exec_err(
                    "type_error",
                    format!("REQUIRE expects a boolean, got {}", other.type_name()),
                )),
            },
            StmtKind::Create { target, fields } => {
                let identity = self.target(target)?;
                if self.read(&identity).is_some() {
                    return Err(exec_err("already_exists", format!("object {identity} already exists")));
                }
                let mut map = Fields::new();
                for (name, e) in fields {
                    map.insert(name.clone(), self.eval(e)?);
                }
                self.put(&identity, map)
            }
            StmtKind::Get { target, fields, as_ref } => {
                let identity = self.target(target)?;
                let record = self.read_existing(&identity)?;
                self.output = if *as_ref {
                    PendingOutput::Ref {
                        identity,
                        fields: fields.clone(),
                    }
                } else {
                    PendingOutput::Map(
                        project(&record.fields, fields.as_deref())
                            .into_iter()
                            .map(|(k, v)| (k.to_string(), v))
                            .collect(),
                    )
                };
                Ok(())
            }
            StmtKind::Update { target, fields } => {
                let identity = self.target(target)?;
                let values = self.values(fields)?;
                self.assign(&identity, values)
            }
            StmtKind::Upsert { target, fields } => {
                let identity = self.target(target)?;
                let values = self.values(fields)?;
                if self.read(&identity).is_some() {
                    self.assign(&identity, values)
                } else {
                    self.put(&identity, values.into_iter().collect())
                }
            }
            StmtKind::Find { select, fields } => {
                let (rows, next) = match &select.page {
                    Some(size) => {
                        let (rows, next) = self.page(select, size)?;
                        (Arc::new(rows), Some(next))
                    }
                    None => (self.select(select, limits::MAX_QUERY_ROWS)?, None),
                };
                let rows = rows
                    .iter()
                    .map(|row| {
                        let fields = match fields {
                            None => Arc::clone(&row.fields),
                            names => Arc::new(project(&row.fields, names.as_deref())),
                        };
                        (row.id.id.clone(), fields)
                    })
                    .collect();
                self.output = match next {
                    Some(next) => PendingOutput::Page { rows, next },
                    None => PendingOutput::Rows(rows),
                };
                Ok(())
            }
            StmtKind::UpdateAll { select, fields } => {
                // Tutti i valori si calcolano prima di scrivere: il risultato
                // non dipende dall'ordine degli oggetti.
                let rows = self.select(select, limits::MAX_QUERY_ROWS)?;
                let updates = rows
                    .iter()
                    .map(|row| {
                        let id = row.id.clone();
                        Ok((id, self.with_row(Some(Arc::clone(row)), false, |tx| tx.values(fields))?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                updates
                    .into_iter()
                    .try_for_each(|(id, values)| self.assign(&id, values))
            }
            StmtKind::DeleteAll(select) => {
                let rows = self.select(select, limits::MAX_QUERY_ROWS)?;
                rows.iter().try_for_each(|row| self.delete_object(row.id.clone()))
            }
            StmtKind::Delete(target) => {
                let identity = self.target(target)?;
                self.delete_object(identity)
            }
            StmtKind::Set { field, value } => {
                let identity = self.target(&field.target)?;
                let value = self.eval(value)?;
                let record = self.write(&identity)?;
                let map = Arc::make_mut(&mut record.fields);
                map.insert(field.field.clone(), value);
                check_field_count(map)
            }
            StmtKind::Remove(field) => {
                let identity = self.target(&field.target)?;
                let record = self.write(&identity)?;
                if record.fields.contains_key(&field.field) {
                    Arc::make_mut(&mut record.fields).remove(&field.field);
                }
                Ok(())
            }
            StmtKind::Increase { field, by } | StmtKind::Decrease { field, by } => {
                let increase = matches!(kind, StmtKind::Increase { .. });
                let identity = self.target(&field.target)?;
                let by = self.eval(by)?;
                let current = self
                    .read_existing(&identity)?
                    .fields
                    .get(&field.field)
                    .cloned()
                    .ok_or_else(|| {
                        exec_err(
                            "missing_field",
                            format!("field `{}` of {identity} is missing", field.field),
                        )
                    })?;
                let op = if increase { BinOp::Add } else { BinOp::Sub };
                if !matches!(current, Value::Int(_) | Value::Float(_)) || !matches!(by, Value::Int(_) | Value::Float(_))
                {
                    return Err(exec_err(
                        "type_error",
                        format!(
                            "INCREASE/DECREASE need numbers, got {} and {}",
                            current.type_name(),
                            by.type_name()
                        ),
                    ));
                }
                let next = arith(op, &current, &by)?;
                let record = self.write(&identity)?;
                Arc::make_mut(&mut record.fields).insert(field.field.clone(), next);
                Ok(())
            }
            StmtKind::Link {
                source,
                kind,
                target,
                remove,
            } => {
                let source = self.target(source)?;
                let target = self.target(target)?;
                let incoming = crate::relation::edge(&target, kind, true);
                let outgoing = crate::relation::edge(&source, kind, false);
                if *remove {
                    self.write(&source)?.groups.remove(&incoming);
                    self.write(&target)?.groups.remove(&outgoing);
                } else {
                    self.write(&source)?.groups.insert(incoming);
                    self.write(&target)?.groups.insert(outgoing);
                }
                Ok(())
            }
            StmtKind::Join { target, group } => {
                let identity = self.target(target)?;
                let group = self.group(group)?;
                if !self.read_existing(&identity)?.groups.contains(&group) {
                    self.write(&identity)?.groups.insert(group);
                }
                Ok(())
            }
            StmtKind::Leave { target, group } => {
                let identity = self.target(target)?;
                let group = self.group(group)?;
                if self.read_existing(&identity)?.groups.contains(&group) {
                    self.write(&identity)?.groups.remove(&group);
                }
                Ok(())
            }
            StmtKind::Move { target, from, to } => {
                let identity = self.target(target)?;
                let from = self.group(from)?;
                let to = self.group(to)?;
                if from == to {
                    return Err(exec_err(
                        "same_group",
                        format!("MOVE source and destination are both {from}"),
                    ));
                }
                if !self.read_existing(&identity)?.groups.contains(&from) {
                    return Err(exec_err("not_member", format!("{identity} is not a member of {from}")));
                }
                let record = self.write(&identity)?;
                record.groups.remove(&from);
                record.groups.insert(to);
                Ok(())
            }
            StmtKind::Send {
                target,
                name,
                fields,
                delay_ms,
            } => {
                let id = self.target(target)?;
                // Un attore non è un oggetto: il database ne verifica la dichiarazione.
                if !id.ty.as_str().starts_with(crate::db::ACTOR) {
                    self.read_existing(&id)?;
                }
                let payload = fields
                    .iter()
                    .map(|(k, e)| Ok((k.clone(), self.eval(e)?)))
                    .collect::<Result<Fields>>()?;
                self.mail.push((id, name.clone(), payload, *delay_ms));
                Ok(())
            }
            StmtKind::Schedule(sch) => {
                let target = self.target(&sch.target)?;
                let ms = |tx: &Self, (e, unit): &(Expr, i64)| -> Result<i64> {
                    match tx.eval(e)? {
                        Value::Int(n) if n >= 0 => n
                            .checked_mul(*unit)
                            .ok_or_else(|| exec_err("overflow", "schedule delay overflow")),
                        Value::Float(x) if x >= 0.0 && x.is_finite() => Ok((x * *unit as f64) as i64),
                        other => Err(exec_err(
                            "type_error",
                            format!(
                                "a schedule delay must be a non-negative number, got {}",
                                other.type_name()
                            ),
                        )),
                    }
                };
                let after_ms = ms(self, &sch.delay)?;
                let expires_ms = sch.expires.as_ref().map(|d| ms(self, d)).transpose()?;
                let key = match &sch.key {
                    None => None,
                    Some(e) => match self.eval(e)? {
                        Value::Str(k) => Some(k.to_string()),
                        Value::Int(n) => Some(n.to_string()),
                        other => {
                            return Err(exec_err(
                                "type_error",
                                format!("a schedule key must be a string, got {}", other.type_name()),
                            ))
                        }
                    },
                };
                let priority = match &sch.priority {
                    None => 0,
                    Some(e) => match self.eval(e)? {
                        Value::Int(n) => n,
                        other => {
                            return Err(exec_err(
                                "type_error",
                                format!("a schedule priority must be an integer, got {}", other.type_name()),
                            ))
                        }
                    },
                };
                let mut params = Params::new();
                for (name, e) in &sch.params {
                    params.insert(name.clone(), Param::Value(self.eval(e)?));
                }
                self.planned.push(Planned::Set(
                    Box::new(crate::ast::ScheduleDecl {
                        action: sch.action.clone(),
                        target,
                        key,
                        after_ms,
                        expires_ms,
                        priority,
                        require: sch.require.clone(),
                    }),
                    params,
                ));
                Ok(())
            }
            StmtKind::Execute { action, args } => self.call(action, args),
            StmtKind::CancelSchedule(key) => {
                let key = match self.eval(key)? {
                    Value::Str(k) => k.to_string(),
                    Value::Int(n) => n.to_string(),
                    other => {
                        return Err(exec_err(
                            "type_error",
                            format!("a schedule key must be a string, got {}", other.type_name()),
                        ))
                    }
                };
                self.planned.push(Planned::Cancel(key));
                Ok(())
            }
            StmtKind::ForEach { ty, var, group, body } => {
                let group = self.group(group)?;
                let previous = self.bindings.clone();
                let mut scope = match &self.bindings {
                    Some(b) => b.clone(),
                    None => {
                        let mut p = self.params.clone();
                        if let Some(receiver) = &self.receiver {
                            p.entry("self".into()).or_insert_with(|| receiver.clone());
                        }
                        p
                    }
                };
                let mut result = Ok(());
                for id in self.members(&group, ty.as_deref())? {
                    scope.insert(var.clone(), Param::Object(id));
                    self.bindings = Some(scope.clone());
                    result = body
                        .iter()
                        .try_for_each(|stmt| self.stmt(&stmt.kind).map_err(|e| stmt.loc.attach(e)));
                    if result.is_err() {
                        break;
                    }
                }
                self.bindings = previous;
                result
            }
            StmtKind::Emit { name, fields } => {
                self.event_limit()?;
                let fields = fields
                    .iter()
                    .map(|(n, e)| Ok((n.clone(), self.eval(e)?)))
                    .collect::<Result<Vec<_>>>()?;
                self.emit(Event {
                    name: name.clone(),
                    fields,
                })
            }
            StmtKind::Return(items) => {
                self.output = if items.len() == 1 && items[0].name.is_none() {
                    PendingOutput::Value(self.eval(&items[0].expr)?)
                } else {
                    PendingOutput::Map(
                        items
                            .iter()
                            .map(|i| Ok((i.name.clone().expect("named by validation"), self.eval(&i.expr)?)))
                            .collect::<Result<_>>()?,
                    )
                };
                Ok(())
            }
            StmtKind::ReturnRef { target, fields } => {
                let identity = self.target(target)?;
                self.read_existing(&identity)?;
                self.output = PendingOutput::Ref {
                    identity,
                    fields: fields.clone(),
                };
                Ok(())
            }
        }
    }

    fn param(&self, name: &str) -> Result<&Param> {
        if let Some(bindings) = &self.bindings {
            return bindings
                .get(name)
                .ok_or_else(|| exec_err("missing_param", format!("`${name}` is not bound by this rule")));
        }
        if name == "self" {
            if let Some(receiver) = &self.receiver {
                return Ok(receiver);
            }
        }
        self.params
            .get(name)
            .ok_or_else(|| exec_err("missing_param", format!("parameter `${name}` is missing")))
    }

    /// Campi di un record legato da una regola, se il bersaglio è uno di essi.
    fn record(&self, target: &Target) -> Result<Option<Arc<Fields>>> {
        match target {
            Target::Param(name) => match self.param(name)? {
                Param::Record(fields) => Ok(Some(Arc::clone(fields))),
                _ => Ok(None),
            },
            Target::Literal { .. } | Target::Row => Ok(None),
        }
    }

    fn target(&self, target: &Target) -> Result<Identity> {
        match target {
            Target::Param(name) => match self.param(name)? {
                Param::Object(identity) => Ok(identity.clone()),
                Param::Ref(snapshot) => Ok(snapshot.identity.clone()),
                Param::Value(_) => Err(exec_err(
                    "invalid_param",
                    format!("parameter `${name}` must be an object"),
                )),
                Param::Record(_) => Err(exec_err(
                    "invalid_param",
                    format!("`${name}` is a read-only record: read its fields with `${name}.field`"),
                )),
            },
            Target::Row => Ok(self.row()?.id.clone()),
            Target::Literal { ty, id } => {
                let key = Key::from_value(&self.eval(id)?)?;
                Ok(Identity::new(ty.clone(), key))
            }
        }
    }

    fn group(&self, group: &GroupRef) -> Result<Group> {
        Ok(Group::new(
            group.name.clone(),
            Key::from_value(&self.eval(&group.key)?)?,
        ))
    }

    pub fn eval(&self, e: &Expr) -> Result<Value> {
        self.charge(1)?;
        let v =
            match e {
                Expr::Lit(v) => v.clone(),
                Expr::Param(name) => match self.param(name)? {
                    Param::Value(v) => v.clone(),
                    _ => {
                        return Err(exec_err(
                            "invalid_param",
                            format!("parameter `${name}` must be a value"),
                        ))
                    }
                },
                Expr::Field(f) if f.target == Target::Row => match self.row()?.fields.get(&f.field) {
                    Some(v) => v.clone(),
                    None if self.lenient.get() => Value::Null,
                    None => {
                        return Err(exec_err("missing_field", format!("field `{}` is missing", f.field)));
                    }
                },
                Expr::Field(f) => {
                    if let Some(fields) = self.record(&f.target)? {
                        return fields
                            .get(&f.field)
                            .cloned()
                            .ok_or_else(|| exec_err("missing_field", format!("field `{}` is missing", f.field)));
                    }
                    let identity = self.target(&f.target)?;
                    let record = self.read_existing(&identity)?;
                    record.fields.get(&f.field).cloned().ok_or_else(|| {
                        exec_err("missing_field", format!("field `{}` of {identity} is missing", f.field))
                    })?
                }
                Expr::Id(t) => match self.record(t)? {
                    Some(fields) => fields
                        .get("id")
                        .cloned()
                        .ok_or_else(|| exec_err("missing_field", "field `id` is missing"))?,
                    None => self.target(t)?.id.to_value(),
                },
                Expr::Not(a) => match self.eval(a)? {
                    Value::Bool(b) => Value::Bool(!b),
                    Value::Null if self.lenient.get() => Value::Null,
                    other => {
                        return Err(exec_err(
                            "type_error",
                            format!("NOT expects a boolean, got {}", other.type_name()),
                        ))
                    }
                },
                Expr::Neg(a) => self.arith(BinOp::Sub, &Value::Int(0), &self.eval(a)?)?,
                Expr::Bin(op @ (BinOp::And | BinOp::Or), a, b) if self.lenient.get() => self.logic(*op, a, b)?,
                Expr::Bin(op @ (BinOp::And | BinOp::Or), a, b) => {
                    let left = self.boolean(a)?;
                    match (op, left) {
                        (BinOp::And, false) => Value::Bool(false),
                        (BinOp::Or, true) => Value::Bool(true),
                        _ => Value::Bool(self.boolean(b)?),
                    }
                }
                Expr::Bin(op @ (BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge), a, b)
                    if self.lenient.get() =>
                {
                    let (x, y) = (self.eval(a)?, self.eval(b)?);
                    self.known(*op, (a, &x), (b, &y)).map_or(Value::Null, Value::Bool)
                }
                Expr::Bin(op, a, b) => {
                    let (a, b) = (self.eval(a)?, self.eval(b)?);
                    match op {
                        BinOp::Eq => Value::Bool(a.lang_eq(&b)),
                        BinOp::Ne => Value::Bool(!a.lang_eq(&b)),
                        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                            let ord = a.lang_cmp(&b).ok_or_else(|| {
                                exec_err(
                                    "type_error",
                                    format!("cannot compare {} with {}", a.type_name(), b.type_name()),
                                )
                            })?;
                            Value::Bool(match op {
                                BinOp::Lt => ord.is_lt(),
                                BinOp::Le => ord.is_le(),
                                BinOp::Gt => ord.is_gt(),
                                _ => ord.is_ge(),
                            })
                        }
                        _ => self.arith(*op, &a, &b)?,
                    }
                }
                Expr::Is(t, ty) => {
                    let identity = self.target(t)?;
                    Value::Bool(identity.ty == *ty && self.read(&identity).is_some())
                }
                Expr::Exists(t) => Value::Bool(self.read(&self.target(t)?).is_some()),
                Expr::InGroup(t, g) => {
                    let identity = self.target(t)?;
                    let group = self.group(g)?;
                    Value::Bool(self.in_group(&identity, &group))
                }
                Expr::Reduce { op, ty, field, group } => self.reduce(op, ty.as_deref(), field.as_deref(), group)?,
                Expr::Aggregate { op, field, select } => self.aggregate(select, op, field.as_deref())?,
            };
        check_value(&v).map_err(|e| e.with_phase(Phase::Execute))?;
        self.charge_bytes(&v)?;
        Ok(v)
    }

    /// `COUNT` conta i membri (con un campo, quelli che lo hanno); `SUM` e
    /// `AVG` usano i valori numerici; `MIN` e `MAX` i valori confrontabili.
    /// Un insieme vuoto dà 0 per `COUNT` e `SUM`, NULL per gli altri.
    fn reduce(&self, op: &str, ty: Option<&str>, field: Option<&str>, group: &GroupRef) -> Result<Value> {
        let group = self.group(group)?;
        let mut fold = Fold::default();
        for id in self.members(&group, ty)? {
            if let Some(record) = self.current(&id) {
                fold.add(op, field, &id, &record.fields)?;
            }
        }
        fold.finish(op)
    }

    /// In un filtro un operando assente rende assente il risultato.
    fn arith(&self, op: BinOp, a: &Value, b: &Value) -> Result<Value> {
        if self.lenient.get() && (*a == Value::Null || *b == Value::Null) {
            return Ok(Value::Null);
        }
        arith(op, a, b)
    }

    fn boolean(&self, e: &Expr) -> Result<bool> {
        match self.eval(e)? {
            Value::Bool(b) => Ok(b),
            Value::Null if self.lenient.get() => Ok(false),
            other => Err(exec_err(
                "type_error",
                format!("expected a boolean, got {}", other.type_name()),
            )),
        }
    }
}

/// Riduzione incrementale. Una lettura interrotta conserva solo il totale
/// (o il valore migliore) e il numero di contributi.
#[derive(Clone, Debug, Default)]
struct Fold {
    value: Option<Value>,
    count: i64,
}

impl Fold {
    fn add(&mut self, op: &str, field: Option<&str>, id: &Identity, fields: &Fields) -> Result<()> {
        let v = match field {
            None => Value::Int(1),
            Some("id") => id.id.to_value(),
            Some(name) => match fields.get(name) {
                Some(v) => v.clone(),
                None => return Ok(()),
            },
        };
        match op {
            "count" => self.count += 1,
            "sum" | "avg" if matches!(v, Value::Int(_) | Value::Float(_)) => {
                let total = self.value.as_ref().unwrap_or(&Value::Int(0));
                self.value = Some(arith(BinOp::Add, total, &v)?);
                self.count += 1;
            }
            "min" | "max" if v.lang_cmp(&v).is_some() => {
                if self.value.as_ref().is_none_or(|best| {
                    v.lang_cmp(best)
                        .is_some_and(|o| if op == "min" { o.is_lt() } else { o.is_gt() })
                }) {
                    self.value = Some(v);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn finish(self, op: &str) -> Result<Value> {
        Ok(match op {
            "count" => Value::Int(self.count),
            "sum" => self.value.unwrap_or(Value::Int(0)),
            "avg" => self
                .value
                .map_or(Value::Null, |v| Value::Float(as_f64(&v) / self.count as f64)),
            "min" | "max" => self.value.unwrap_or(Value::Null),
            _ => return Err(exec_err("invalid_ast", format!("unknown reduction `{op}`"))),
        })
    }
}

fn check_field_count(map: &Fields) -> Result<()> {
    if map.len() > limits::MAX_FIELDS_PER_OBJECT {
        return Err(exec_err("limit_exceeded", "too many fields in one object"));
    }
    Ok(())
}

fn arith(op: BinOp, a: &Value, b: &Value) -> Result<Value> {
    let overflow = || exec_err("overflow", format!("integer overflow in `{}`", op.symbol()));
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => Ok(Value::Int(match op {
            BinOp::Add => x.checked_add(*y).ok_or_else(overflow)?,
            BinOp::Sub => x.checked_sub(*y).ok_or_else(overflow)?,
            BinOp::Mul => x.checked_mul(*y).ok_or_else(overflow)?,
            BinOp::Div => {
                if *y == 0 {
                    return Err(exec_err("division_by_zero", "division by zero"));
                }
                x.checked_div(*y).ok_or_else(overflow)?
            }
            _ => unreachable!("not an arithmetic operator"),
        })),
        (Value::Int(_) | Value::Float(_), Value::Int(_) | Value::Float(_)) => {
            let x = as_f64(a);
            let y = as_f64(b);
            let r = match op {
                BinOp::Add => x + y,
                BinOp::Sub => x - y,
                BinOp::Mul => x * y,
                BinOp::Div => {
                    if y == 0.0 {
                        return Err(exec_err("division_by_zero", "division by zero"));
                    }
                    x / y
                }
                _ => unreachable!("not an arithmetic operator"),
            };
            if !r.is_finite() {
                return Err(exec_err("overflow", format!("float overflow in `{}`", op.symbol())));
            }
            Ok(Value::Float(r))
        }
        (Value::Str(x), Value::Str(y)) if op == BinOp::Add => Ok(Value::Str(format!("{x}{y}").into())),
        _ => Err(exec_err(
            "type_error",
            format!(
                "cannot apply `{}` to {} and {}",
                op.symbol(),
                a.type_name(),
                b.type_name()
            ),
        )),
    }
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Int(i) => *i as f64,
        Value::Float(x) => *x,
        _ => 0.0,
    }
}
