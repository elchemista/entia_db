//! Regole sincrone limitate e gestori dei messaggi. Non eseguono I/O
//! esterno e condividono la stessa vista transazionale delle azioni EAL.
use super::*;
use crate::{
    ast::{Expr, Loc, Stmt, StmtKind, Target},
    value::limits,
    Fields,
};

pub(super) struct Reaction {
    field: String,
    op: String,
    rhs: Value,
    plan: Plan,
}

#[derive(Default)]
pub(super) struct Behavior {
    pub handlers: BTreeMap<(String, String), Arc<Plan>>,
    pub reactions: BTreeMap<String, BTreeMap<String, Reaction>>,
    pub shapes: HashMap<crate::compact::Name, lazy::Shape>,
    pub defaults: HashMap<String, Fields>,
    pub introduced: HashMap<String, BTreeMap<String, u64>>,
    pub schemas: HashMap<String, BTreeMap<String, String>>,
    pub rules: BTreeMap<String, Arc<super::rules::CompiledRule>>,
    pub events: BTreeMap<String, EventFields>,
    pub strict_events: bool,
    pub described: BTreeMap<String, crate::ast::ActorDoc>,
}

pub(super) enum Program {
    Action(String, Arc<Plan>),
    Handler(String, String, Arc<Plan>),
    Rule(String, String, Reaction),
}

impl Database {
    fn executable(&self, action: Action) -> Result<Plan> {
        let plan = self.prepare(action)?;
        if plan.action.mode != Mode::Execute {
            return Err(fail("invalid_param", "expected an executable action"));
        }
        Ok(plan)
    }

    /// Un solo percorso per DEFINE ACTION e il comando strutturato.
    pub(super) fn define_action(&mut self, name: String, source: String, action: Action) -> Result<Outcome> {
        let plan = self.executable(action)?;
        let edits = Edits::from([(Slot::Action(name.clone()), Some(Definition::Action(source)))]);
        let out = self.commit_assigned(Vec::new(), Vec::new(), edits, Output::None, CommitKind::Strongest)?;
        self.actions.insert(name, Arc::new(plan));
        Ok(out)
    }

    /// `parse` distingue un sorgente nuovo da uno già salvato nel catalogo.
    pub(super) fn compile_program(
        &self,
        slot: &Slot,
        def: &Definition,
        parse: fn(&str) -> Result<Action>,
    ) -> Result<Program> {
        let src = match def {
            Definition::Action(src) | Definition::Reaction { src, .. } => src,
            _ => return Err(fail("storage_error", "expected action source")),
        };
        let plan = self.executable(parse(src)?)?;
        if let Slot::Action(name) = slot {
            return Ok(Program::Action(name.clone(), Arc::new(plan)));
        }
        for (name, kind) in &plan.params {
            if *kind != ParamUse::Any && (name == "self") != (*kind == ParamUse::Object) {
                return Err(fail("invalid_param", "$self is the only object parameter of a handler"));
            }
        }
        match (slot, def) {
            (Slot::Handler(ty, name), _) => Ok(Program::Handler(ty.clone(), name.clone(), Arc::new(plan))),
            (Slot::Reaction(ty, name), Definition::Reaction { field, op, rhs, .. }) => {
                if plan.params.keys().any(|k| k != "self") || plan.action.stmts.iter().any(|s| s.kind.produces_result())
                {
                    return Err(fail(
                        "invalid_param",
                        "a reaction takes only $self and has no return value",
                    ));
                }
                Ok(Program::Rule(
                    ty.clone(),
                    name.clone(),
                    Reaction {
                        field: field.clone(),
                        op: op.clone(),
                        rhs: rhs.clone(),
                        plan,
                    },
                ))
            }
            _ => Err(fail("storage_error", "invalid program definition")),
        }
    }

    pub(super) fn install_program(&mut self, program: Program) {
        match program {
            Program::Action(name, plan) => {
                self.actions.insert(name, plan);
            }
            Program::Handler(ty, name, plan) => {
                self.behavior.handlers.insert((ty, name), plan);
            }
            Program::Rule(ty, name, rule) => {
                self.behavior.reactions.entry(ty).or_default().insert(name, rule);
            }
        }
    }

    pub(super) fn handle_mail(
        &mut self,
        id: Identity,
        token: &str,
        n: u64,
        update: Option<Fields>,
        repeat: bool,
    ) -> Result<Outcome> {
        self.actors.authorize(&id, token)?;
        let key = self.actors.leases[&id]
            .inflight
            .filter(|(_, seq)| *seq == n)
            .ok_or_else(|| fail("not_ready", "message not assigned to this lease"))?;
        let Some(Definition::Message {
            name, payload, every, ..
        }) = self.actors.queues.get(&id).and_then(|q| q.get(&key))
        else {
            return Err(fail("not_found", "unknown message"));
        };
        let mut params = Params::new();
        let plan = if let Some(values) = update {
            let stmts = if values.is_empty() {
                Vec::new()
            } else {
                vec![Stmt {
                    loc: Loc::None,
                    kind: StmtKind::Update {
                        target: Target::Param("self".into()),
                        fields: values.into_iter().map(|(k, v)| (k.to_string(), Expr::Lit(v))).collect(),
                    },
                }]
            };
            Arc::new(self.prepare(Action {
                mode: Mode::Execute,
                atomic: true,
                relaxed: false,
                stmts,
            })?)
        } else {
            let plan = self
                .behavior
                .handlers
                .get(&(id.ty.to_string(), name.clone()))
                .ok_or_else(|| fail("not_found", "no handler for this message"))?
                .clone();
            for (name, value) in payload {
                if name != "self" && plan.params.contains_key(name.as_str()) {
                    params.insert(name.to_string(), Param::Value(value.clone()));
                }
            }
            plan
        };
        if plan.params.contains_key("self") {
            params.insert("self".into(), Param::Object(self.state_target(id.clone())?));
        }
        if ownership::actor_name(&id).is_some() && plan.params.contains_key("actor_key") {
            params.insert("actor_key".into(), Param::Value(id.id.to_value()));
        }
        let mut edits = Edits::new();
        edits.insert(Slot::Message(id.clone(), n), None);
        if let Some(ms) = every.filter(|_| repeat) {
            let due = actors::now()
                .checked_add(ms)
                .ok_or_else(|| fail("overflow", "repeat delay"))?;
            let next = self
                .actors
                .sequence
                .max(self.revision)
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "message sequence"))?;
            edits.insert(
                Slot::Message(id.clone(), next),
                Some(Definition::Message {
                    name: name.clone(),
                    payload: payload.clone(),
                    due,
                    every: Some(ms),
                }),
            );
        }
        self.run_with(&plan, params, &Grants::one(id, token), edits)
    }
}

impl Behavior {
    pub fn check(&self, changes: &[Change]) -> Result<()> {
        for ch in changes {
            if let (Some(schema), Some(after)) = (self.schemas.get(ch.identity.ty.as_str()), &ch.after) {
                check_schema(schema, after, self.defaults.get(ch.identity.ty.as_str()))?;
            }
        }
        Ok(())
    }
}

pub(super) fn check_schema(schema: &BTreeMap<String, String>, row: &Record, defaults: Option<&Fields>) -> Result<()> {
    for (field, ty) in schema {
        let v = row
            .fields
            .get(field)
            .ok_or_else(|| fail("missing_field", format!("required field {field}")))?;
        let nullable = defaults.and_then(|m| m.get(field)) == Some(&Value::Null);
        if !(matches_type(v, ty) || nullable && *v == Value::Null) {
            return Err(fail("type_error", format!("{field} must be {ty}")));
        }
    }
    Ok(())
}

pub(super) fn matches_type(v: &Value, ty: &str) -> bool {
    v.type_name() == ty || (ty == "number" && views::number(v).is_some())
}

impl<'a> View<'a> {
    /// Reazioni registrate da Elixir e regole EAL, alternate fino a quando
    /// nessuna delle due scatta più.
    pub(super) fn react(&self, tx: &mut Tx<'_, crate::exec::Committed<'_>>) -> Result<()> {
        let mut legacy = (BTreeSet::new(), limits::MAX_STATEMENTS);
        let mut run = super::rules::RuleRun::default();
        let mut consumed = 0;
        // Le regole non cambiano il risultato dell'azione, neppure quando
        // eseguono un'azione registrata che ne produce uno.
        let output = std::mem::replace(&mut tx.output, PendingOutput::None);
        loop {
            let reacted = self.react_legacy(tx, &mut legacy)?;
            let ruled = self.fire_rules(tx, &mut run)?;
            let expired = consumed < tx.events.len() && self.expire_events(tx, consumed)?;
            consumed = tx.events.len();
            if !reacted && !ruled && !expired {
                tx.output = output;
                return Ok(());
            }
        }
    }

    /// Le regole possono produrre altri eventi. Consuma solo il nuovo
    /// gruppo e lascia alle regole successive le cancellazioni risultanti.
    fn expire_events(&self, tx: &mut Tx<'_, crate::exec::Committed<'_>>, start: usize) -> Result<bool> {
        let mut changed = false;
        for i in start..tx.events.len() {
            let families = self.actors.event_families.get(&tx.events[i].name);
            if families.is_none() && self.actors.event_targets.is_empty() {
                continue;
            }
            for j in 0..tx.events[i].fields.len() {
                let (by, value) = &tx.events[i].fields[j];
                let Ok(key) = crate::Key::from_value(value) else {
                    continue;
                };
                let by = by.clone();
                if let Some(families) = families {
                    for (field, ty) in families {
                        if *field == by {
                            changed |= tx.expire(&Identity::new(ty.as_str(), key.clone()), None)?;
                        }
                    }
                }
                if self.actors.event_targets.is_empty() {
                    continue;
                }
                let selector = catalog::EventKey {
                    event: tx.events[i].name.clone(),
                    by,
                    key,
                };
                let Some(targets) = self.actors.event_targets.get(&selector) else {
                    continue;
                };
                for slot in targets {
                    // Una revisione precedente nel lotto ha già sostituito o ritirato la scadenza.
                    if self.overlay.is_some_and(|o| o.catalog.contains_key(slot)) {
                        continue;
                    }
                    match slot {
                        Slot::Expires(id) if !tx.deleted.contains(id) => {
                            changed |= tx.expire(id, None)?;
                        }
                        Slot::Temporal(id, field) if !tx.deleted.contains(id) => {
                            // Una scrittura esplicita sul campo sostituisce la scadenza.
                            if self.working_row(id).as_deref().and_then(|r| r.fields.get(field))
                                == tx.current(id).as_deref().and_then(|r| r.fields.get(field))
                            {
                                changed |= tx.expire(id, Some(field))?;
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        Ok(changed)
    }

    fn react_legacy<'r>(
        &'r self,
        tx: &mut Tx<'_, crate::exec::Committed<'_>>,
        (fired, budget): &mut (BTreeSet<(Identity, &'r String)>, usize),
    ) -> Result<bool> {
        if self.behavior.reactions.is_empty() {
            return Ok(false);
        }
        // Un'attivazione al massimo per regola e identità. Il limite totale
        // vale anche per catene che generano altri oggetti.
        let mut any = false;
        loop {
            let mut next = None;
            'search: for (id, after) in &tx.writes {
                let Some(rules) = self.behavior.reactions.get(id.ty.as_str()) else {
                    continue;
                };
                let Some(r) = after else { continue };
                for (name, rule) in rules {
                    let Some(v) = r.fields.get(&rule.field) else { continue };
                    if !tx.deleted.contains(id)
                        && self.working_row(id).as_deref().and_then(|b| b.fields.get(&rule.field)) == Some(v)
                    {
                        continue;
                    }
                    if views::matches(v, &rule.op, &rule.rhs) && fired.insert((id.clone(), name)) {
                        next = Some((id.clone(), rule));
                        break 'search;
                    }
                }
            }
            let Some((id, rule)) = next else { break };
            *budget = budget
                .checked_sub(rule.plan.action.stmts.len().max(1))
                .ok_or_else(|| fail("limit_exceeded", "reaction budget exhausted"))?;
            tx.run_for(id, &rule.plan.action)?;
            any = true;
            if tx.events.len() > limits::MAX_EVENTS || tx.mail.len() > limits::MAX_STATEMENTS {
                return Err(fail("limit_exceeded", "too many events or messages"));
            }
        }
        Ok(any)
    }
}
