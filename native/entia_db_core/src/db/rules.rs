//! Regole EAL: «quando succede X, esegui Y» nella stessa transazione.
//!
//! Dopo il corpo dell'azione il motore confronta lo stato della transazione
//! con quello visto al passaggio precedente, raccoglie i trigger in ordine
//! deterministico (identità, poi nome della regola; eventi in ordine di
//! emissione) ed esegue le regole. I loro effetti producono un nuovo delta,
//! fino al punto fisso. Ogni regola scatta al più una volta per istanza del
//! trigger; la profondità di cascata è limitata a [`MAX_CASCADE`].
//!
//! `WHERE` filtra: se è falsa la regola non scatta. Un errore nel corpo,
//! compreso un `REQUIRE` falso, annulla l'intera transazione.

use super::*;
use crate::ast::{CatalogStmt, Expr, GroupPattern, RuleDef, Stmt, StmtKind, Target, Trigger};
use crate::exec::{Fired, OneObject};
use crate::value::{Fields, Groups};

/// Profondità massima: regole attivate da regole attivate da regole…
pub const MAX_CASCADE: usize = 8;
/// Attivazioni massime per transazione.
pub const MAX_FIRINGS: usize = 1024;
/// Istruzioni di regola eseguibili per transazione.
pub const MAX_RULE_STATEMENTS: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Binding {
    Object,
    Record,
}

/// Regola verificata, pronta per l'esecuzione.
#[derive(Debug)]
pub(crate) struct CompiledRule {
    source: Option<String>,
    /// Definizione completa, per `SHOW RULES`.
    pub(super) text: String,
    pub name: String,
    pub trigger: Trigger,
    alias: Option<String>,
    filter: Option<Expr>,
    pub(super) body: Plan,
}

impl CompiledRule {
    /// Nome del binding principale del trigger, sostituibile con `AS $alias`.
    fn primary(&self) -> Option<&str> {
        let default = match &self.trigger {
            Trigger::Event(_) => "event",
            Trigger::Enter(..) | Trigger::Exit(..) => "group",
            Trigger::Move(..) => "jump",
            Trigger::Link(..) | Trigger::Unlink(..) => "other",
            _ => return None,
        };
        Some(self.alias.as_deref().unwrap_or(default))
    }
}

fn bindings_for(trigger: &Trigger, alias: Option<&str>) -> Result<BTreeMap<String, Binding>> {
    let mut b = BTreeMap::new();
    let primary = |default: &str| alias.unwrap_or(default).to_string();
    match trigger {
        Trigger::Event(_) => {
            b.insert(primary("event"), Binding::Record);
        }
        _ if alias.is_some()
            && matches!(
                trigger,
                Trigger::Create(_) | Trigger::Delete(_) | Trigger::Change(..) | Trigger::When(..)
            ) =>
        {
            return Err(fail(
                "syntax_error",
                "`AS` names the event, group, jump or linked object: this trigger has none",
            ));
        }
        Trigger::Create(_) | Trigger::When(..) => {
            b.insert("self".into(), Binding::Object);
        }
        Trigger::Delete(_) => {
            b.insert("self".into(), Binding::Object);
            b.insert("old".into(), Binding::Record);
        }
        Trigger::Change(..) => {
            b.insert("self".into(), Binding::Object);
            b.insert("old".into(), Binding::Record);
            b.insert("new".into(), Binding::Record);
        }
        Trigger::Enter(..) | Trigger::Exit(..) => {
            b.insert("self".into(), Binding::Object);
            b.insert(primary("group"), Binding::Record);
        }
        Trigger::Move(..) => {
            b.insert("self".into(), Binding::Object);
            b.insert(primary("jump"), Binding::Record);
        }
        Trigger::Link(..) | Trigger::Unlink(..) => {
            b.insert("self".into(), Binding::Object);
            b.insert(primary("other"), Binding::Object);
        }
    }
    if alias == Some("self") {
        return Err(fail("syntax_error", "`$self` cannot be used as an alias"));
    }
    Ok(b)
}

/// Bersaglio delle istruzioni che scrivono.
fn write_target(kind: &StmtKind) -> Vec<&Target> {
    match kind {
        StmtKind::Create { target, .. }
        | StmtKind::Update { target, .. }
        | StmtKind::Upsert { target, .. }
        | StmtKind::Delete(target)
        | StmtKind::Join { target, .. }
        | StmtKind::Leave { target, .. }
        | StmtKind::Move { target, .. }
        | StmtKind::Send { target, .. } => vec![target],
        StmtKind::Set { field, .. }
        | StmtKind::Remove(field)
        | StmtKind::Increase { field, .. }
        | StmtKind::Decrease { field, .. } => vec![&field.target],
        StmtKind::Link { source, target, .. } => vec![source, target],
        StmtKind::ForEach { body, .. } => body.iter().flat_map(|s| write_target(&s.kind)).collect(),
        _ => Vec::new(),
    }
}

/// `WHEN` si valuta anche sullo stato precedente dell'oggetto: può leggere
/// solo `$self` e letterali.
fn self_only(e: &Expr) -> bool {
    let target_ok = |t: &Target| matches!(t, Target::Param(p) if p == "self");
    match e {
        Expr::Lit(_) => true,
        Expr::Param(_) => false,
        Expr::Field(f) => target_ok(&f.target),
        Expr::Id(t) | Expr::Exists(t) | Expr::Is(t, _) => target_ok(t),
        Expr::InGroup(t, g) => target_ok(t) && self_only(&g.key),
        Expr::Not(a) | Expr::Neg(a) => self_only(a),
        Expr::Bin(_, a, b) => self_only(a) && self_only(b),
        Expr::Reduce { .. } | Expr::Aggregate { .. } => false,
    }
}

fn group_matches(pattern: &GroupPattern, group: &Group) -> bool {
    match pattern {
        GroupPattern::Group { name, key } => group.name == *name && key.as_ref().is_none_or(|k| *k == group.key),
        GroupPattern::Dynamic(name) => *group == views::named(views::DYNAMIC, name),
    }
}

fn group_record(pattern: &GroupPattern, group: &Group) -> Fields {
    match pattern {
        GroupPattern::Group { .. } => [("name", Value::str(&group.name)), ("key", group.key.to_value())].into(),
        GroupPattern::Dynamic(name) => [("name", Value::str(name)), ("key", Value::Null)].into(),
    }
}

/// Estremo di un arco creato dall'oggetto: l'appartenenza `\0in\0tipo\0…`
/// indica un arco uscente verso l'identità nella chiave.
fn outgoing_edge(group: &Group) -> Option<(&str, Identity)> {
    let rest = group.name.strip_prefix("\0in\0")?;
    let (kind, ty) = rest.split_once('\0')?;
    Some((kind, Identity::new(ty, group.key.clone())))
}

struct Firing {
    rule: Arc<CompiledRule>,
    key: (String, String),
    subject: Option<Identity>,
    event: Option<String>,
    bindings: Params,
}

/// Stato del motore lungo una transazione.
#[derive(Default)]
pub(super) struct RuleRun {
    seen: BTreeMap<Identity, Option<Record>>,
    events: usize,
    fired: BTreeSet<(String, String)>,
    depth: usize,
    firings: usize,
    statements: usize,
}

impl Database {
    /// I binding del trigger e il corpo sono verificabili anche senza catalogo.
    pub(crate) fn rule_plan(def: &RuleDef, instance: u64) -> Result<Plan> {
        let prepare = |action| plan::validate(action, instance);
        check_name_len(&def.name, "rule name")?;
        if let Some(ty) = def.trigger.subject_type() {
            check_name_len(ty, "type name")?;
        }
        let bindings = bindings_for(&def.trigger, def.alias.as_deref())?;
        if def.body.is_empty() {
            return Err(fail("syntax_error", "a rule needs at least one statement"));
        }
        if let Some(stmt) = def.body.iter().find(|s| s.kind.produces_result()) {
            return Err(stmt.loc.attach(fail(
                "invalid_param",
                "a rule has no result: GET and RETURN are not allowed",
            )));
        }
        for stmt in &def.body {
            for target in write_target(&stmt.kind) {
                if let Target::Param(p) = target {
                    if bindings.get(p) == Some(&Binding::Record) {
                        return Err(stmt.loc.attach(fail(
                            "invalid_param",
                            format!("`${p}` is a read-only record and cannot be modified"),
                        )));
                    }
                }
            }
        }
        if let Trigger::When(_, cond) = &def.trigger {
            if !self_only(cond) {
                return Err(fail(
                    "invalid_param",
                    "a WHEN condition can read only `$self` fields and literals",
                ));
            }
        }
        let body = prepare(Action {
            mode: Mode::Execute,
            atomic: true,
            relaxed: false,
            stmts: def.body.clone(),
        })?;
        let mut used: Vec<(String, ParamUse)> = body.params.iter().map(|(k, v)| (k.clone(), *v)).collect();
        if let Some(filter) = &def.filter {
            let check = prepare(Action {
                mode: Mode::Execute,
                atomic: true,
                relaxed: false,
                stmts: vec![Stmt {
                    kind: StmtKind::Require(filter.clone()),
                    loc: Default::default(),
                }],
            })?;
            used.extend(check.params.iter().map(|(k, v)| (k.clone(), *v)));
        }
        for (name, usage) in used {
            match (bindings.get(&name), usage) {
                (None, _) => {
                    let available: Vec<String> = bindings.keys().map(|k| format!("${k}")).collect();
                    return Err(fail(
                        "unknown_param",
                        format!(
                            "`${name}` is not bound by this trigger (available: {})",
                            available.join(", ")
                        ),
                    ));
                }
                (Some(_), ParamUse::Value) => {
                    return Err(fail(
                        "invalid_param",
                        format!("`${name}` is not a value: read a field with `${name}.field`"),
                    ));
                }
                (Some(_), ParamUse::Object | ParamUse::Any) => {}
            }
        }
        Ok(body)
    }

    pub(crate) fn compile_rule(&self, def: &RuleDef, source: &str) -> Result<CompiledRule> {
        let body = Self::rule_plan(def, self.instance)?;
        Ok(CompiledRule {
            source: def.after_commit.then(|| source.to_owned()),
            text: source.to_owned(),
            name: def.name.clone(),
            trigger: def.trigger.clone(),
            alias: def.alias.clone(),
            filter: def.filter.clone(),
            body,
        })
    }

    /// Esegue una dichiarazione di catalogo EAL.
    pub fn catalog_text(&mut self, text: &str) -> Result<Outcome> {
        match parser::parse_catalog(text)? {
            // Prima le policy, che possono fallire per FORCE o stato
            // persistente; gruppi a chiave e attori sono già validati.
            CatalogStmt::Declarations {
                groups,
                actors,
                aggregates,
                spatial,
                worlds,
                policies,
            } => {
                for grid in &spatial {
                    if worlds.iter().any(|w| w.name == grid.name) || self.views.worlds.contains(&grid.name) {
                        return Err(fail("already_exists", format!("`{}` is a world", grid.name)));
                    }
                }
                let keyed: BTreeSet<String> = groups.iter().map(|g| g.name.clone()).collect();
                let (mut changes, edits, tree) = self.stage_groups(groups, worlds, &actors)?;
                // Griglie e aggregati si confermano dopo: se fossero rifiutati
                // allora, i gruppi già applicati resterebbero e le loro
                // notifiche andrebbero perse.
                self.check_spatial(&spatial, &keyed)?;
                let mut totals = Edits::new();
                for decl in aggregates {
                    let (slot, def) = self.aggregate_definition(decl)?;
                    if totals.insert(slot, Some(def)).is_some() {
                        return Err(fail("duplicate_argument", "aggregate declared twice"));
                    }
                }
                let mut outcomes = Vec::new();
                if !policies.is_empty() {
                    outcomes.push(self.define_policies(policies)?);
                }
                if !edits.is_empty() {
                    let rev = self
                        .revision
                        .checked_add(1)
                        .ok_or_else(|| fail("overflow", "revision exhausted"))?;
                    for change in &mut changes {
                        if let Some(after) = &mut change.after {
                            after.version = rev;
                        }
                    }
                    outcomes.push(self.commit_assigned(
                        changes,
                        Vec::new(),
                        edits,
                        Output::None,
                        CommitKind::Strongest,
                    )?);
                    self.views.hierarchy = tree;
                }
                if !spatial.is_empty() {
                    outcomes.push(self.define_spatial(spatial)?);
                }
                if !totals.is_empty() {
                    outcomes.push(self.commit(Vec::new(), Vec::new(), totals, Output::None, CommitKind::Strongest)?);
                }
                let mut out = Outcome {
                    output: Output::None,
                    revision: self.revision,
                    committed: false,
                    notifications: Vec::new(),
                };
                for o in outcomes {
                    out.committed |= o.committed;
                    out.notifications.extend(o.notifications);
                }
                Ok(out)
            }
            CatalogStmt::DefineAction { name, source, action } => self.define_action(name, source, action),
            CatalogStmt::Event(stmt) => self.define_event(stmt),
            CatalogStmt::Describe(name, doc) => self.describe_actor(name, doc),
            CatalogStmt::DefineRule(def) => {
                self.check_rule_event(&def.trigger)?;
                let rule = Arc::new(self.compile_rule(&def, text)?);
                let mut edits = Edits::new();
                edits.insert(
                    Slot::Rule(def.name.clone()),
                    Some(Definition::Rule(text.trim().to_string())),
                );
                let outcome = self.commit(Vec::new(), Vec::new(), edits, Output::None, CommitKind::Strongest)?;
                self.behavior.rules.insert(def.name, rule);
                Ok(outcome)
            }
            CatalogStmt::DropRule(name) => {
                if !self.behavior.rules.contains_key(&name) {
                    return Err(fail("not_found", format!("rule `{name}` does not exist")));
                }
                let mut edits = Edits::new();
                edits.insert(Slot::Rule(name.clone()), None);
                let outcome = self.commit(Vec::new(), Vec::new(), edits, Output::None, CommitKind::Strongest)?;
                self.behavior.rules.remove(&name);
                Ok(outcome)
            }
        }
    }

    /// Nomi delle regole installate.
    pub fn rules(&self) -> Vec<String> {
        self.behavior.rules.keys().cloned().collect()
    }

    /// Ricompila una regola salvata nel catalogo, all'apertura.
    pub(super) fn load_rule(&mut self, src: &str) -> Result<()> {
        let CatalogStmt::DefineRule(def) = parser::parse_stored_catalog(src)? else {
            return Err(fail("storage_error", "invalid stored rule"));
        };
        let rule = self.compile_rule(&def, src)?;
        self.behavior.rules.insert(def.name, Arc::new(rule));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn push(
        &self,
        out: &mut Vec<Firing>,
        run: &RuleRun,
        rule: &Arc<CompiledRule>,
        instance: String,
        subject: Option<Identity>,
        event: Option<String>,
        bindings: Params,
    ) {
        let key = (rule.name.clone(), instance);
        if !run.fired.contains(&key) {
            out.push(Firing {
                rule: Arc::clone(rule),
                key,
                subject,
                event,
                bindings,
            });
        }
    }

    fn match_object(
        &self,
        id: &Identity,
        prev: Option<&Record>,
        cur: Option<&Record>,
        run: &RuleRun,
        out: &mut Vec<Firing>,
    ) -> Result<()> {
        let me = || {
            let mut b = Params::new();
            b.insert("self".into(), Param::Object(id.clone()));
            b
        };
        let fields = |r: &Record| Param::Record(Arc::clone(&r.fields));
        let empty = Groups::new();
        let before = prev.map_or(&empty, |r| &r.groups);
        let after = cur.map_or(&empty, |r| &r.groups);
        let entered: Vec<&Group> = after.iter().filter(|g| !before.contains(g)).collect();
        let exited: Vec<&Group> = before.iter().filter(|g| !after.contains(g)).collect();
        for rule in self.behavior.rules.values() {
            if rule.trigger.subject_type() != Some(id.ty.as_str()) {
                continue;
            }
            let base = format!("{id}");
            match (&rule.trigger, prev, cur) {
                (Trigger::Create(_), None, Some(_)) => {
                    self.push(out, run, rule, base, Some(id.clone()), None, me());
                }
                (Trigger::Delete(_), Some(old), None) => {
                    let mut b = me();
                    b.insert("old".into(), fields(old));
                    self.push(out, run, rule, base, Some(id.clone()), None, b);
                }
                (Trigger::Change(_, field), Some(old), Some(new)) if old.fields.get(field) != new.fields.get(field) => {
                    let mut b = me();
                    b.insert("old".into(), fields(old));
                    b.insert("new".into(), fields(new));
                    self.push(out, run, rule, base, Some(id.clone()), None, b);
                }
                (Trigger::When(_, cond), _, Some(new)) => {
                    let holds = |r: &Record| -> Result<bool> {
                        let state = OneObject {
                            identity: id,
                            record: r,
                        };
                        let params = Params::new();
                        let mut probe = Tx::new(&state, &params);
                        match probe.eval_bound(me(), cond) {
                            Ok(Value::Bool(b)) => Ok(b),
                            Ok(other) => Err(fail(
                                "type_error",
                                format!(
                                    "rule `{}`: WHEN expects a boolean, got {}",
                                    rule.name,
                                    other.type_name()
                                ),
                            )),
                            // Un campo non ancora presente rende la condizione falsa.
                            Err(e) if matches!(e.code, "missing_field" | "not_found") => Ok(false),
                            Err(e) => Err(e),
                        }
                    };
                    let was = match prev {
                        Some(old) => holds(old)?,
                        None => false,
                    };
                    if !was && holds(new)? {
                        self.push(out, run, rule, base, Some(id.clone()), None, me());
                    }
                }
                (Trigger::Enter(_, pattern), ..) | (Trigger::Exit(_, pattern), ..) => {
                    let list = if matches!(rule.trigger, Trigger::Enter(..)) {
                        &entered
                    } else {
                        &exited
                    };
                    for g in list.iter().filter(|g| group_matches(pattern, g)) {
                        let mut b = me();
                        b.insert(
                            rule.primary().unwrap_or("group").into(),
                            Param::Record(Arc::new(group_record(pattern, g))),
                        );
                        self.push(out, run, rule, format!("{base}|{g}"), Some(id.clone()), None, b);
                    }
                }
                (Trigger::Move(_, from, to), Some(_), Some(_)) => {
                    for g_from in exited.iter().filter(|g| group_matches(from, g)) {
                        for g_to in entered.iter().filter(|g| group_matches(to, g)) {
                            let mut b = me();
                            let jump: Fields = [("from", g_from.key.to_value()), ("to", g_to.key.to_value())].into();
                            b.insert(rule.primary().unwrap_or("jump").into(), Param::Record(Arc::new(jump)));
                            self.push(
                                out,
                                run,
                                rule,
                                format!("{base}|{g_from}|{g_to}"),
                                Some(id.clone()),
                                None,
                                b,
                            );
                        }
                    }
                }
                (Trigger::Link(_, kind), ..) | (Trigger::Unlink(_, kind), ..) => {
                    let list = if matches!(rule.trigger, Trigger::Link(..)) {
                        &entered
                    } else {
                        &exited
                    };
                    for (edge_kind, other) in list.iter().filter_map(|g: &&Group| outgoing_edge(g)) {
                        if edge_kind != kind {
                            continue;
                        }
                        let mut b = me();
                        b.insert(rule.primary().unwrap_or("other").into(), Param::Object(other.clone()));
                        self.push(out, run, rule, format!("{base}|{other}"), Some(id.clone()), None, b);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl<'a> View<'a> {
    /// Esegue le regole fino al punto fisso. Restituisce `true` se almeno una
    /// regola è stata eseguita.
    pub(super) fn fire_rules(&self, tx: &mut Tx<'_, crate::exec::Committed<'_>>, run: &mut RuleRun) -> Result<bool> {
        if self.behavior.rules.is_empty() {
            return Ok(false);
        }
        let mut any = false;
        loop {
            let batch = self.collect(tx, run)?;
            if batch.is_empty() {
                return Ok(any);
            }
            if run.depth >= MAX_CASCADE {
                let names: BTreeSet<&str> = batch.iter().map(|f| f.rule.name.as_str()).collect();
                return Err(fail(
                    "limit_exceeded",
                    format!(
                        "rule cascade deeper than {MAX_CASCADE} levels (still firing: {})",
                        names.into_iter().collect::<Vec<_>>().join(", ")
                    ),
                ));
            }
            run.depth += 1;
            for firing in batch {
                if !run.fired.insert(firing.key.clone()) {
                    continue;
                }
                run.firings += 1;
                if run.firings > MAX_FIRINGS {
                    return Err(fail(
                        "limit_exceeded",
                        format!("more than {MAX_FIRINGS} rule activations"),
                    ));
                }
                let rule = Arc::clone(&firing.rule);
                let label = format!(
                    "rule `{}`{}",
                    rule.name,
                    firing
                        .subject
                        .as_ref()
                        .map(|s| format!(" on {s}"))
                        .or_else(|| firing.event.as_ref().map(|e| format!(" on event {e:?}")))
                        .unwrap_or_default()
                );
                let context = |e: Error| Error {
                    message: format!("{label}: {}", e.message),
                    ..e
                };
                if let Some(filter) = &rule.filter {
                    match tx.eval_bound(firing.bindings.clone(), filter).map_err(context)? {
                        Value::Bool(true) => {}
                        Value::Bool(false) => continue,
                        other => {
                            return Err(context(fail(
                                "type_error",
                                format!("WHERE expects a boolean, got {}", other.type_name()),
                            )))
                        }
                    }
                }
                run.statements += rule.body.action.stmts.len();
                if run.statements > MAX_RULE_STATEMENTS {
                    return Err(fail(
                        "limit_exceeded",
                        format!("more than {MAX_RULE_STATEMENTS} rule statements in one transaction"),
                    ));
                }
                tx.fired.push(Fired {
                    rule: rule.name.clone(),
                    subject: firing.subject.clone(),
                    event: firing.event.clone(),
                    depth: run.depth,
                });
                if let Some(source) = &rule.source {
                    let mut bindings = firing.bindings;
                    bindings.retain(|name, _| rule.body.params.contains_key(name));
                    tx.jobs.push(catalog::Job {
                        source: source.clone(),
                        name: rule.name.clone(),
                        bindings,
                        origin: 0,
                        depth: 1,
                        budget: 0,
                        attempts: 0,
                        due: 0,
                        error: None,
                    });
                    continue;
                }
                tx.run_bound(firing.bindings, &rule.body.action).map_err(context)?;
                any = true;
            }
        }
    }

    /// Trigger prodotti dall'ultimo passaggio.
    fn collect(&self, tx: &Tx<'_, crate::exec::Committed<'_>>, run: &mut RuleRun) -> Result<Vec<Firing>> {
        let mut out = Vec::new();
        let ids: Vec<Identity> = tx.writes.keys().cloned().collect();
        for id in ids {
            let prev = match run.seen.get(&id) {
                Some(p) => p.clone(),
                None => self.working_row(&id).map(|r| r.into_owned()),
            };
            // I gruppi dinamici si calcolano al commit: qui si anticipano per
            // poter reagire a `ENTER damaged`.
            let mut cur = tx.current(&id).map(|r| r.into_owned());
            if let Some(r) = cur.as_mut() {
                self.views.classify(&id, prev.as_ref(), r);
            }
            if prev != cur {
                self.match_object(&id, prev.as_ref(), cur.as_ref(), run, &mut out)?;
            }
            run.seen.insert(id, cur);
        }
        for (i, event) in tx.events.iter().enumerate().skip(run.events) {
            for rule in self.behavior.rules.values() {
                if matches!(&rule.trigger, Trigger::Event(name) if *name == event.name) {
                    let record: Fields = event.fields.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
                    let mut bindings = Params::new();
                    bindings.insert(
                        rule.primary().unwrap_or("event").to_string(),
                        Param::Record(Arc::new(record)),
                    );
                    self.push(
                        &mut out,
                        run,
                        rule,
                        format!("event#{i}"),
                        None,
                        Some(event.name.clone()),
                        bindings,
                    );
                }
            }
        }
        run.events = tx.events.len();
        Ok(out)
    }
}
