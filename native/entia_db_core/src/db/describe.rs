//! Eventi dichiarati e `SHOW`: ciò che un agente può scoprire e usare.
use super::*;
use crate::ast::{EventStmt, GroupPattern, Stmt, StmtKind, Trigger};

/// Campi di un evento: tipo del valore e se può mancare.
pub type EventFields = BTreeMap<String, (String, bool)>;

pub const FIELD_TYPES: &[&str] = &["integer", "float", "number", "string", "boolean", "bytes"];

/// Oggetti esaminati per dedurre i campi di un tipo senza schema.
const SAMPLE: usize = 100;

/// Valore di una riga di `SHOW`.
#[derive(Debug, Clone, PartialEq)]
pub enum Info {
    Text(String),
    Number(u64),
    Bool(bool),
    List(Vec<String>),
    Map(BTreeMap<String, String>),
}

type Row = Vec<(&'static str, Info)>;

/// L'evento rispetta la sua dichiarazione? Senza dichiarazione è ammesso, a
/// meno che il catalogo sia `STRICT`.
pub(crate) fn check_event<'a>(
    events: &BTreeMap<String, EventFields>,
    strict: bool,
    name: &str,
    fields: impl Iterator<Item = (&'a str, &'a Value)>,
) -> Result<()> {
    let Some(declared) = events.get(name) else {
        if !strict {
            return Ok(());
        }
        let hint = events
            .keys()
            .find(|known| parser::close(name, known))
            .map_or(String::new(), |known| format!(": did you mean \"{known}\"?"));
        return Err(fail("unknown_event", format!("event \"{name}\" is not declared{hint}")));
    };
    let mut missing: BTreeSet<&str> = declared
        .iter()
        .filter(|(_, (_, optional))| !optional)
        .map(|(field, _)| field.as_str())
        .collect();
    for (field, value) in fields {
        let Some((ty, optional)) = declared.get(field) else {
            let known: Vec<&str> = declared.keys().map(String::as_str).collect();
            return Err(fail(
                "unknown_param",
                format!(
                    "event \"{name}\" has no field `{field}` (declared: {})",
                    known.join(", ")
                ),
            ));
        };
        let valid = behavior::matches_type(value, ty)
            || (ty == "float" && matches!(value, Value::Int(_)))
            || (*optional && *value == Value::Null);
        if !valid {
            return Err(fail(
                "type_error",
                format!("event \"{name}\": `{field}` must be {ty}, got {}", value.type_name()),
            ));
        }
        missing.remove(field);
    }
    match missing.first() {
        Some(field) => Err(fail(
            "missing_field",
            format!("event \"{name}\" needs the field `{field}`"),
        )),
        None => Ok(()),
    }
}

fn describe_trigger(t: &Trigger) -> String {
    let pattern = |p: &GroupPattern| match p {
        GroupPattern::Dynamic(name) => name.clone(),
        GroupPattern::Group { name, key: None } => format!("group {name}(*)"),
        GroupPattern::Group { name, key: Some(key) } => format!("group {name}({key})"),
    };
    match t {
        Trigger::Event(name) => format!("EVENT \"{name}\""),
        Trigger::Create(ty) => format!("{ty} CREATE"),
        Trigger::Delete(ty) => format!("{ty} DELETE"),
        Trigger::Change(ty, field) => format!("{ty} CHANGE {field}"),
        Trigger::When(ty, _) => format!("{ty} WHEN"),
        Trigger::Enter(ty, p) => format!("{ty} ENTER {}", pattern(p)),
        Trigger::Exit(ty, p) => format!("{ty} EXIT {}", pattern(p)),
        Trigger::Move(ty, a, b) => format!("{ty} MOVE FROM {} TO {}", pattern(a), pattern(b)),
        Trigger::Link(ty, kind) => format!("{ty} LINK {kind}"),
        Trigger::Unlink(ty, kind) => format!("{ty} UNLINK {kind}"),
    }
}

impl Database {
    /// `SHOW TYPES | EVENTS | ACTIONS | RULES | ACTORS | GROUPS | FORKS`.
    pub fn show(&self, text: &str) -> Result<Output> {
        let rows = match parser::parse_show(text)? {
            "TYPES" => self.show_types(),
            "EVENTS" => self.show_events(),
            "ACTIONS" => self.show_actions(),
            "RULES" => self.show_rules(),
            "ACTORS" => self.show_actors(),
            "FORKS" => self.show_forks(),
            _ => self.show_groups(),
        };
        Ok(Output::Catalog(rows))
    }

    fn messages(&self, ty: &str) -> Info {
        Info::List(
            self.behavior
                .handlers
                .keys()
                .filter(|(owner, _)| owner == ty)
                .map(|(_, name)| name.clone())
                .collect(),
        )
    }

    fn show_types(&self) -> Vec<Row> {
        let mut names: BTreeSet<&str> = self
            .views
            .types
            .iter()
            .filter(|(_, ids)| !ids.is_empty())
            .map(|(ty, _)| ty.as_str())
            .collect();
        names.extend(self.behavior.schemas.keys().map(String::as_str));
        names
            .into_iter()
            .filter(|ty| !ty.starts_with('\0'))
            .map(|ty| {
                let ids = self.views.types.get(ty);
                let mut fields = BTreeMap::new();
                for id in ids.into_iter().flatten().take(SAMPLE) {
                    let Some(row) = self.row(id) else { continue };
                    for (name, value) in row.fields.iter() {
                        let seen = fields
                            .entry(name.to_string())
                            .or_insert_with(|| value.type_name().to_string());
                        if seen == "null" {
                            *seen = value.type_name().to_string();
                        }
                    }
                }
                fields.extend(self.behavior.schemas.get(ty).cloned().unwrap_or_default());
                let indexes = self.views.indexes(ty).iter().map(|f| f.join(", ")).collect();
                vec![
                    ("name", Info::Text(ty.to_string())),
                    ("objects", Info::Number(ids.map_or(0, |ids| ids.len() as u64))),
                    ("fields", Info::Map(fields)),
                    ("indexes", Info::List(indexes)),
                    ("messages", self.messages(ty)),
                ]
            })
            .collect()
    }

    fn show_events(&self) -> Vec<Row> {
        let mut handled: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for rule in self.behavior.rules.values() {
            if let Trigger::Event(name) = &rule.trigger {
                handled.entry(name).or_default().push(rule.name.clone());
            }
        }
        let names: BTreeSet<&str> = handled
            .keys()
            .copied()
            .chain(self.behavior.events.keys().map(String::as_str))
            .collect();
        names
            .into_iter()
            .map(|name| {
                let declared = self.behavior.events.get(name);
                let fields = declared
                    .into_iter()
                    .flatten()
                    .map(|(field, (ty, optional))| {
                        let ty = if *optional {
                            format!("{ty} optional")
                        } else {
                            ty.clone()
                        };
                        (field.clone(), ty)
                    })
                    .collect();
                vec![
                    ("name", Info::Text(name.to_string())),
                    ("declared", Info::Bool(declared.is_some())),
                    ("fields", Info::Map(fields)),
                    ("rules", Info::List(handled.get(name).cloned().unwrap_or_default())),
                ]
            })
            .collect()
    }

    fn show_actions(&self) -> Vec<Row> {
        self.actions
            .iter()
            .map(|(name, plan)| {
                let params = plan
                    .params
                    .iter()
                    .map(|(name, usage)| (name.clone(), usage.name().to_string()))
                    .collect();
                let reads = |s: &Stmt| s.kind.produces_result() || matches!(s.kind, StmtKind::Require(_));
                vec![
                    ("name", Info::Text(name.clone())),
                    ("params", Info::Map(params)),
                    ("read_only", Info::Bool(plan.action.stmts.iter().all(reads))),
                ]
            })
            .collect()
    }

    fn show_rules(&self) -> Vec<Row> {
        self.behavior
            .rules
            .values()
            .map(|rule| {
                vec![
                    ("name", Info::Text(rule.name.clone())),
                    ("on", Info::Text(describe_trigger(&rule.trigger))),
                    ("after_commit", Info::Bool(rule.after_commit())),
                ]
            })
            .collect()
    }

    fn show_actors(&self) -> Vec<Row> {
        self.views
            .actors
            .iter()
            .map(|(name, def)| {
                vec![
                    ("name", Info::Text(name.clone())),
                    ("state", Info::List(def.state.clone())),
                    ("messages", self.messages(&format!("{ACTOR}{name}"))),
                ]
            })
            .collect()
    }

    fn show_groups(&self) -> Vec<Row> {
        self.views
            .keyed
            .iter()
            .map(|(name, (field, types))| {
                vec![
                    ("name", Info::Text(name.clone())),
                    ("by", Info::Text(field.clone())),
                    ("types", Info::List(types.clone())),
                ]
            })
            .collect()
    }

    /// `DEFINE EVENT`, `DROP EVENT` e `DEFINE EVENTS STRICT | OPEN`.
    pub(super) fn define_event(&mut self, stmt: EventStmt) -> Result<Outcome> {
        let (slot, def) = match stmt {
            EventStmt::Define(name, fields) => (Slot::Event(name), Some(Definition::Event(fields))),
            EventStmt::Drop(name) => {
                if !self.behavior.events.contains_key(&name) {
                    return Err(fail("not_found", format!("event \"{name}\" is not declared")));
                }
                (Slot::Event(name), None)
            }
            EventStmt::Strict(strict) => (Slot::StrictEvents, strict.then_some(Definition::StrictEvents)),
        };
        let edits = Edits::from([(slot.clone(), def.clone())]);
        let outcome = self.commit(Vec::new(), Vec::new(), edits, Output::None, CommitKind::Strongest)?;
        if def.is_none() {
            match slot {
                Slot::Event(name) => {
                    self.behavior.events.remove(&name);
                }
                _ => self.behavior.strict_events = false,
            }
        }
        Ok(outcome)
    }

    /// In un catalogo `STRICT` una regola su un evento ignoto non scatterebbe mai.
    pub(super) fn check_rule_event(&self, trigger: &Trigger) -> Result<()> {
        match trigger {
            Trigger::Event(name) if !self.behavior.events.contains_key(name) => check_event(
                &self.behavior.events,
                self.behavior.strict_events,
                name,
                std::iter::empty(),
            ),
            _ => Ok(()),
        }
    }
}
