//! Esecutore delle azioni su una vista transazionale.
//!
//! Le istruzioni vedono le scritture precedenti del blocco. Le modifiche
//! restano nella transazione fino al commit: un errore le scarta tutte.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::ast::*;
use crate::error::{Error, Phase, Result};
use crate::snapshot::{project, ObjectSnapshot};
use crate::subscription::Event;
use crate::value::{check_value, limits, Fields, Group, Identity, Key, Record, Value};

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

/// Stato confermato visibile all'esecutore.
pub trait ReadState {
    fn object(&self, identity: &Identity) -> Option<&Record>;
}

impl ReadState for HashMap<Identity, Record> {
    fn object(&self, identity: &Identity) -> Option<&Record> {
        self.get(identity)
    }
}

/// Risultato richiesto, risolto dopo il commit.
#[derive(Debug, Clone, PartialEq)]
pub enum PendingOutput {
    None,
    Value(Value),
    Map(Vec<(String, Value)>),
    Ref {
        identity: Identity,
        fields: Option<Vec<String>>,
    },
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
    pub fired: Vec<Fired>,
    pub(crate) jobs: Vec<crate::db::catalog::Job>,
    pub writes: BTreeMap<Identity, Option<Record>>,
    touch_budget: usize,
    /// Identità cancellate nella transazione. Se l'oggetto viene ricreato,
    /// il commit lo tratta come nuovo anche quando i dati coincidono.
    pub deleted: BTreeSet<Identity>,
    pub events: Vec<Event>,
    pub mail: Vec<(Identity, String, Fields, i64)>,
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
            fired: Vec::new(),
            jobs: Vec::new(),
            writes: BTreeMap::new(),
            touch_budget: limits::MAX_TOUCHED_OBJECTS,
            deleted: BTreeSet::new(),
            events: Vec::new(),
            mail: Vec::new(),
            output: PendingOutput::None,
        }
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
    pub fn current(&self, identity: &Identity) -> Option<&Record> {
        self.read(identity)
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

    fn read_existing(&self, identity: &Identity) -> Result<&Record> {
        self.read(identity)
            .ok_or_else(|| exec_err("not_found", format!("object {identity} does not exist")))
    }

    /// Allow one atomic native batch while keeping EAL actions and rule cascades bounded.
    pub(crate) fn apply_batch(&mut self, ops: &[crate::db::WriteOp]) -> Result<()> {
        use crate::db::WriteOp;
        for op in ops.iter().filter(|op| matches!(op, WriteOp::Expect(..))) {
            self.apply(op)?;
        }
        self.touch_budget = limits::MAX_BATCH_OBJECTS;
        for op in ops.iter().filter(|op| !matches!(op, WriteOp::Expect(..))) {
            self.apply(op)?;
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

    fn write(&mut self, identity: &Identity) -> Result<&mut Record> {
        let current = self.read_existing(identity)?.clone();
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

    /// Applica un'operazione di una scrittura in blocco ([`crate::db::WriteOp`]).
    pub(crate) fn apply(&mut self, op: &crate::db::WriteOp) -> Result<()> {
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
            WriteOp::Put(identity, fields) => {
                check_field_count(fields)?;
                match self.read(identity) {
                    Some(_) => {
                        let record = self.write(identity)?;
                        record.fields = Arc::new(fields.clone());
                    }
                    None => {
                        self.touch_limit(identity)?;
                        let record = Record {
                            fields: Arc::new(fields.clone()),
                            groups: Default::default(),
                            version: 0,
                        };
                        self.writes.insert(identity.clone(), Some(record));
                    }
                }
                Ok(())
            }
            WriteOp::Patch(identity, fields) => {
                let record = self.write(identity)?;
                let map = Arc::make_mut(&mut record.fields);
                for (name, value) in fields.iter() {
                    map.insert(name.clone(), value.clone());
                }
                check_field_count(map)
            }
            WriteOp::Delete(identity) => match self.read(identity) {
                Some(_) => self.delete_object(identity.clone()),
                None => Ok(()),
            },
        }
    }

    fn stmt(&mut self, kind: &StmtKind) -> Result<()> {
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
                self.touch_limit(&identity)?;
                let record = Record {
                    fields: Arc::new(map),
                    groups: Default::default(),
                    version: 0,
                };
                self.writes.insert(identity, Some(record));
                Ok(())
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
                let values = fields
                    .iter()
                    .map(|(n, e)| Ok((n.clone(), self.eval(e)?)))
                    .collect::<Result<Vec<_>>>()?;
                let record = self.write(&identity)?;
                let map = Arc::make_mut(&mut record.fields);
                for (n, v) in values {
                    map.insert(n, v);
                }
                check_field_count(map)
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
                self.read_existing(&id)?;
                let payload = fields
                    .iter()
                    .map(|(k, e)| Ok((k.clone(), self.eval(e)?)))
                    .collect::<Result<Fields>>()?;
                self.mail.push((id, name.clone(), payload, *delay_ms));
                Ok(())
            }
            StmtKind::Emit { name, fields } => {
                let fields = fields
                    .iter()
                    .map(|(n, e)| Ok((n.clone(), self.eval(e)?)))
                    .collect::<Result<Vec<_>>>()?;
                self.events.push(Event {
                    name: name.clone(),
                    fields,
                });
                Ok(())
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
            Target::Literal { .. } => Ok(None),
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
                    other => {
                        return Err(exec_err(
                            "type_error",
                            format!("NOT expects a boolean, got {}", other.type_name()),
                        ))
                    }
                },
                Expr::Neg(a) => arith(BinOp::Sub, &Value::Int(0), &self.eval(a)?)?,
                Expr::Bin(op @ (BinOp::And | BinOp::Or), a, b) => {
                    let left = self.boolean(a)?;
                    match (op, left) {
                        (BinOp::And, false) => Value::Bool(false),
                        (BinOp::Or, true) => Value::Bool(true),
                        _ => Value::Bool(self.boolean(b)?),
                    }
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
                        _ => arith(*op, &a, &b)?,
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
                    Value::Bool(self.read(&identity).is_some_and(|r| r.groups.contains(&group)))
                }
            };
        check_value(&v).map_err(|e| e.with_phase(Phase::Execute))?;
        Ok(v)
    }

    fn boolean(&self, e: &Expr) -> Result<bool> {
        match self.eval(e)? {
            Value::Bool(b) => Ok(b),
            other => Err(exec_err(
                "type_error",
                format!("expected a boolean, got {}", other.type_name()),
            )),
        }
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
