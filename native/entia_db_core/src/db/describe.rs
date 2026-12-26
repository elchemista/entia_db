//! Eventi dichiarati e `SHOW`: ciò che un agente può scoprire e usare.
use super::*;
use crate::ast::{ActorDoc, EventStmt, Reaction, Relation, Show, Stmt, StmtKind, Trigger};
use std::collections::VecDeque;

/// Campi di un evento: tipo del valore e se può mancare.
pub type EventFields = BTreeMap<String, (String, bool)>;

pub const FIELD_TYPES: &[&str] = &["integer", "float", "number", "string", "boolean", "bytes"];

/// Oggetti esaminati per dedurre i campi di un tipo senza schema.
const SAMPLE: usize = 100;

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

/// Testo EAL fra virgolette.
fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Nome di evento: senza virgolette quando la grammatica lo permette.
fn event_name(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        name.to_string()
    } else {
        quoted(name)
    }
}

fn key_text(key: &crate::Key) -> String {
    match key {
        crate::Key::Int(i) => i.to_string(),
        crate::Key::Str(s) => quoted(s),
    }
}

/// Un commento su una sola riga.
fn note(text: &str) -> String {
    format!("-- {}", text.replace(['\n', '\r'], " "))
}

/// Righe allineate, ognuna un comando EAL con il suo commento.
fn table(rows: Vec<(String, String)>, empty: &str) -> String {
    if rows.is_empty() {
        return note(empty);
    }
    let width = rows
        .iter()
        .map(|(command, _)| command.chars().count())
        .max()
        .unwrap_or(0);
    let lines: Vec<String> = rows
        .into_iter()
        .map(|(command, about)| {
            if about.is_empty() {
                command
            } else {
                format!("{command:width$}  {}", note(&about))
            }
        })
        .collect();
    lines.join("\n")
}

fn effect(reaction: &Reaction) -> String {
    let mut out = format!("ON {} EFFECT {}", event_name(&reaction.event), quoted(&reaction.effect));
    for (i, (event, to)) in reaction.then.iter().enumerate() {
        out += if i == 0 { " THEN " } else { ", " };
        out += &event_name(event);
        if let Some(to) = to {
            out += &format!(" TO {to}");
        }
    }
    out
}

fn relation(r: &Relation) -> String {
    let count = if r.many { "MANY" } else { "ONE" };
    let by = r.by.as_ref().map_or(String::new(), |field| format!(" BY {field}"));
    format!("RELATION {} {count} {}{by}", r.verb, r.to)
}

impl Database {
    /// `SHOW …` e `TRACE evento`. La risposta è sempre testo EAL.
    pub fn show(&self, text: &str) -> Result<Output> {
        let text = match parser::parse_show(text)? {
            Show::Types => self.show_types(),
            Show::Events => self.show_events(),
            Show::Actions => self.show_actions(),
            Show::Rules => self.show_rules(),
            Show::Groups => self.show_groups(),
            Show::Actors => self.show_actors(),
            Show::Actor(name) => self.show_actor(&name)?,
            Show::Instance(name, key) => self.show_instance(&name, key)?,
            Show::Trace(event) => self.trace(&event),
        };
        Ok(Output::Value(Value::Str(text.into())))
    }

    /// Come leggere ogni tipo, con i campi e gli indici.
    fn show_types(&self) -> String {
        let mut names: BTreeSet<&str> = self
            .views
            .types
            .iter()
            .filter(|(_, ids)| !ids.is_empty())
            .map(|(ty, _)| ty.as_str())
            .collect();
        names.extend(self.behavior.schemas.keys().map(String::as_str));
        let rows = names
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
                let fields: Vec<String> = fields.iter().map(|(name, ty)| format!("{name} {ty}")).collect();
                let mut about = format!("{} objects: {}", ids.map_or(0, Members::len), fields.join(", "));
                let indexes: Vec<String> = self.views.indexes(ty).iter().map(|f| f.join("+")).collect();
                if !indexes.is_empty() {
                    about += &format!("; indexes: {}", indexes.join(", "));
                }
                (format!("GET {ty} LIMIT 10"), about)
            })
            .collect();
        table(rows, "no objects yet")
    }

    fn show_events(&self) -> String {
        let mut handled: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for rule in self.behavior.rules.values() {
            if let Trigger::Event(name) = &rule.trigger {
                handled.entry(name).or_default().push(&rule.name);
            }
        }
        for (actor, doc) in &self.behavior.described {
            for reaction in &doc.reactions {
                handled.entry(&reaction.event).or_default().push(actor);
            }
        }
        let names: BTreeSet<&str> = handled
            .keys()
            .copied()
            .chain(self.behavior.events.keys().map(String::as_str))
            .collect();
        let mut rows: Vec<(String, String)> = names
            .into_iter()
            .map(|name| {
                let about = match handled.get(name) {
                    Some(by) => format!("answered by {}", by.join(", ")),
                    None => "nobody answers".to_string(),
                };
                let Some(fields) = self.behavior.events.get(name) else {
                    return (
                        format!("EMIT {}", event_name(name)),
                        format!("{about}; fields not declared"),
                    );
                };
                let fields: Vec<String> = fields
                    .iter()
                    .map(|(field, (ty, optional))| format!("{field} {ty}{}", if *optional { " OPTIONAL" } else { "" }))
                    .collect();
                let with = if fields.is_empty() { "" } else { " WITH " };
                (
                    format!("DEFINE EVENT {}{with}{}", event_name(name), fields.join(", ")),
                    about,
                )
            })
            .collect();
        if self.behavior.strict_events {
            rows.push((
                "DEFINE EVENTS STRICT".into(),
                "only declared events can be emitted".into(),
            ));
        }
        table(rows, "no events yet")
    }

    /// Come si chiama ogni azione registrata.
    fn show_actions(&self) -> String {
        let rows = self
            .actions
            .iter()
            .map(|(name, plan)| {
                let args: Vec<String> = plan.params.keys().map(|p| format!("{p} = ${p}")).collect();
                let with = if args.is_empty() { "" } else { " WITH " };
                let mut about: Vec<String> = plan
                    .params
                    .iter()
                    .map(|(p, usage)| format!("{p}: {}", usage.name()))
                    .collect();
                let reads = |s: &Stmt| s.kind.produces_result() || matches!(s.kind, StmtKind::Require(_));
                if plan.action.stmts.iter().all(reads) {
                    about.push("only reads".into());
                }
                (format!("EXECUTE {name}{with}{}", args.join(", ")), about.join(", "))
            })
            .collect();
        table(rows, "no registered actions")
    }

    fn show_rules(&self) -> String {
        let rules: Vec<&str> = self.behavior.rules.values().map(|rule| rule.text.trim()).collect();
        if rules.is_empty() {
            note("no rules")
        } else {
            rules.join("\n\n")
        }
    }

    fn show_groups(&self) -> String {
        let rows = self
            .views
            .keyed
            .iter()
            .map(|(name, (field, types))| {
                let within = self
                    .views
                    .within
                    .get(name)
                    .map_or(String::new(), |ty| format!(" WITHIN {ty}"));
                (
                    format!("DEFINE GROUP {name} BY {field} FOR {}{within}", types.join(", ")),
                    String::new(),
                )
            })
            .collect();
        table(rows, "no keyed groups")
    }

    /// Un comando per attore: eseguirlo apre la sua scheda.
    fn show_actors(&self) -> String {
        let names: BTreeSet<&String> = self.behavior.described.keys().chain(self.views.actors.keys()).collect();
        let rows = names
            .into_iter()
            .map(|name| {
                let about = self
                    .behavior
                    .described
                    .get(name)
                    .map_or("not described", |doc| doc.text.as_str());
                (format!("SHOW ACTOR {name}"), about.to_string())
            })
            .collect();
        table(rows, "no actors yet: use DESCRIBE ACTOR name \"what it does\" … END")
    }

    /// Chi risponde a un evento, fra i destinatari indicati.
    fn answering<'d>(&'d self, event: &str, to: Option<&str>) -> Vec<(&'d String, &'d Reaction)> {
        self.behavior
            .described
            .iter()
            .filter(|(name, _)| to.is_none_or(|to| to == *name))
            .flat_map(|(name, doc)| doc.reactions.iter().map(move |r| (name, r)))
            .filter(|(_, r)| r.event == event)
            .collect()
    }

    /// Chi provoca un evento verso l'attore.
    fn causing(&self, event: &str, actor: &str) -> BTreeSet<&str> {
        self.behavior
            .described
            .iter()
            .filter(|(_, doc)| {
                doc.reactions
                    .iter()
                    .flat_map(|r| &r.then)
                    .any(|(then, to)| then == event && to.as_ref().is_none_or(|to| to == actor))
            })
            .map(|(name, _)| name.as_str())
            .collect()
    }

    /// La scheda come `DESCRIBE ACTOR`, da rimandare così com'è. Ciò che si
    /// ricava dagli altri attori sta nei commenti.
    fn show_actor(&self, name: &str) -> Result<String> {
        let Some(doc) = self.behavior.described.get(name) else {
            let hint = if self.views.actors.contains_key(name) {
                format!("actor `{name}` is not described: use DESCRIBE ACTOR {name} \"what it does\" … END")
            } else {
                format!("actor `{name}` does not exist: SHOW ACTORS lists them")
            };
            return Err(fail("not_found", hint));
        };
        let mut lines = vec![format!("DESCRIBE ACTOR {name} {}", quoted(&doc.text))];
        for r in &doc.relations {
            lines.push(format!("  {}", relation(r)));
        }
        for (other, theirs) in self.behavior.described.iter().filter(|(other, _)| *other != name) {
            for r in theirs.relations.iter().filter(|r| r.to == name) {
                let count = if r.many { "MANY" } else { "ONE" };
                lines.push(format!("  {}", note(&format!("{other} {} {count} {name}", r.verb))));
            }
        }
        for r in &doc.reactions {
            let from: Vec<&str> = self.causing(&r.event, name).into_iter().collect();
            let from = if from.is_empty() {
                String::new()
            } else {
                format!("  {}", note(&format!("from {}", from.join(", "))))
            };
            lines.push(format!("  {}{from}", effect(r)));
            for (event, to) in &r.then {
                if self.answering(event, to.as_deref()).is_empty() {
                    let who = to.as_deref().unwrap_or("nobody");
                    let missing = if to.is_some() { "does not answer" } else { "answers" };
                    lines.push(format!("  {}", note(&format!("{who} {missing} {}", event_name(event)))));
                }
            }
        }
        lines.push("END".into());
        Ok(lines.join("\n"))
    }

    /// Le relazioni di un attore vero, seguite nei dati.
    fn show_instance(&self, name: &str, key: crate::Key) -> Result<String> {
        /// Oltre, si indica la query che li legge tutti.
        const LISTED: usize = 20;
        let doc = self
            .behavior
            .described
            .get(name)
            .ok_or_else(|| fail("not_found", format!("actor `{name}` is not described")))?;
        // Lo stato può stare in un tipo con un altro nome.
        let object = |actor: &str, key: crate::Key| {
            let state = self.views.actors.get(actor).and_then(|def| def.state.first());
            Identity::new(state.map_or(actor, String::as_str), key)
        };
        let me = object(name, key.clone());
        let row = self
            .row(&me)
            .ok_or_else(|| fail("not_found", format!("object {me} does not exist")))?;
        let literal = key_text(&key);
        let mut lines = vec![format!("SHOW ACTOR {name}({literal})  {}", note(&doc.text))];
        for r in &doc.relations {
            let there = object(&r.to, key.clone()).ty;
            let (found, all): (Vec<crate::Key>, String) = match &r.by {
                Some(field) if !r.many => {
                    let to = row.fields.get(field).and_then(|v| crate::Key::from_value(v).ok());
                    (to.into_iter().collect(), String::new())
                }
                Some(field) => {
                    let ids = self.views.index_set(there.as_str(), field, &key.to_value());
                    let Some(ids) = ids else {
                        lines.push(format!(
                            "GET {there} SCAN WHERE {field} = {}  {}",
                            key.to_value(),
                            note(&format!("{}: no index on {field}", r.verb))
                        ));
                        continue;
                    };
                    let all = format!("GET {there} WHERE {field} = {literal}");
                    (ids.into_iter().flatten().map(|id| id.id.clone()).collect(), all)
                }
                None => {
                    // `LINK me TO altro AS verbo`.
                    let found = row
                        .groups
                        .iter()
                        .filter_map(|g| crate::relation::reverse(g, &me).map(|(other, _)| (g, other)))
                        .filter(|(g, other)| other.ty == there && **g == crate::relation::edge(other, &r.verb, true))
                        .map(|(_, other)| other.id)
                        .collect();
                    (found, String::new())
                }
            };
            if found.is_empty() {
                lines.push(note(&format!("{} {}: none", r.verb, r.to)));
            }
            for id in found.iter().take(LISTED) {
                let id = key_text(id);
                // Un oggetto senza scheda si legge e basta.
                let open = if self.behavior.described.contains_key(&r.to) {
                    format!("SHOW ACTOR {}({id})", r.to)
                } else {
                    format!("GET {there}({id})")
                };
                lines.push(format!("{open}  {}", note(&r.verb)));
            }
            if found.len() > LISTED {
                let rest = note(&format!("{} {}: {} in all", r.verb, r.to, found.len()));
                lines.push(if all.is_empty() { rest } else { format!("{all}  {rest}") });
            }
        }
        Ok(lines.join("\n"))
    }

    /// Segue un evento da un attore all'altro. Ogni risposta compare una volta.
    fn trace(&self, event: &str) -> String {
        let mut queue = VecDeque::from([(event.to_string(), None::<String>)]);
        let mut seen: BTreeSet<(&str, &str)> = BTreeSet::new();
        let mut lines = Vec::new();
        while let Some((event, to)) = queue.pop_front() {
            let answers = self.answering(&event, to.as_deref());
            if answers.is_empty() {
                let who = to
                    .as_deref()
                    .map_or("nobody answers".into(), |to| format!("{to} does not answer"));
                let line = note(&format!("{who} {}", event_name(&event)));
                if !lines.contains(&line) {
                    lines.push(line);
                }
            }
            for (actor, reaction) in answers {
                if seen.insert((actor, &reaction.event)) {
                    lines.push(format!("ACTOR {actor} {}", effect(reaction)));
                    queue.extend(reaction.then.iter().cloned());
                }
            }
        }
        lines.join("\n")
    }

    /// `DESCRIBE ACTOR` e `DROP DESCRIPTION`.
    pub(super) fn describe_actor(&mut self, name: String, doc: Option<ActorDoc>) -> Result<Outcome> {
        if doc.is_none() && !self.behavior.described.contains_key(&name) {
            return Err(fail("not_found", format!("actor `{name}` is not described")));
        }
        let removed = doc.is_none();
        let edits = Edits::from([(Slot::Described(name.clone()), doc.map(Definition::Described))]);
        let outcome = self.commit(Vec::new(), Vec::new(), edits, Output::None, CommitKind::Strongest)?;
        if removed {
            self.behavior.described.remove(&name);
        }
        Ok(outcome)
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
