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

fn plain_name(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Nome di evento: senza virgolette quando la grammatica lo permette.
fn event_name(name: &str) -> String {
    if plain_name(name) {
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

/// Oggetti elencati per ogni parte di una spiegazione.
const LISTED: usize = 20;

/// Un modo in cui un oggetto è collegato a quelli trovati.
struct Link {
    verb: String,
    to: String,
    inverse: bool,
    label: String,
    found: Vec<crate::Key>,
}

impl Link {
    /// `esegue task(12), task(15)` oppure `magazziniere(7) lavora_per azienda`.
    fn sentence(&self) -> String {
        const NAMED: usize = 5;
        let mut found: Vec<String> = self
            .found
            .iter()
            .take(NAMED)
            .map(|key| format!("{}({})", self.label, key_text(key)))
            .collect();
        if self.found.len() > NAMED {
            found.push(format!("{} in all", self.found.len()));
        }
        let found = found.join(", ");
        if self.inverse {
            format!("{} {found}", self.verb)
        } else {
            format!("{found} {} {}", self.verb, self.to)
        }
    }
}

/// Una ricerca da spiegare: il piano si può eseguire a fette.
pub struct Search {
    pub plan: Plan,
    ty: String,
    /// Testo per la pagina dopo, assente per un oggetto solo.
    text: Option<String>,
}

#[derive(Default)]
struct Links {
    related: BTreeMap<(String, crate::Key), Vec<Link>>,
    /// Collegamenti già detti: due schede possono descrivere lo stesso campo.
    said: BTreeSet<(String, crate::Key, crate::Key, String)>,
    queries: Vec<String>,
    asked: BTreeSet<String>,
    actors: BTreeSet<String>,
}

impl Links {
    fn add(&mut self, name: &str, key: crate::Key, link: Link, field: Option<&String>) {
        let through = field
            .cloned()
            .unwrap_or_else(|| format!("\0{}\0{}", link.verb, link.inverse));
        if !self
            .said
            .insert((name.to_string(), key.clone(), link.found[0].clone(), through))
        {
            return;
        }
        let links = self.related.entry((name.to_string(), key)).or_default();
        match links
            .iter_mut()
            .find(|l| l.verb == link.verb && l.to == link.to && l.inverse == link.inverse && l.label == link.label)
        {
            Some(same) => same.found.extend(link.found),
            None => links.push(link),
        }
    }

    fn query(&mut self, command: String, about: &str) {
        if self.asked.insert(command.clone()) {
            self.queries.push(format!("{command}  {about}"));
        }
    }
}

impl Database {
    /// `SHOW …` e `TRACE evento`. La risposta è sempre testo EAL.
    pub fn show(&self, text: &str, params: Params) -> Result<Output> {
        let show = parser::parse_show(text)?;
        if !params.is_empty() && !matches!(show, Show::Object(_) | Show::Found(..)) {
            return Err(fail("invalid_param", "this SHOW takes no parameters"));
        }
        let text = match show {
            Show::Types => self.show_types(),
            Show::Events => self.show_events(),
            Show::Actions => self.show_actions(),
            Show::Rules => self.show_rules(),
            Show::Groups => self.show_groups(),
            Show::Actors => self.show_actors(),
            Show::Actor(name) => self.show_actor(&name)?,
            show @ (Show::Object(_) | Show::Found(..)) => {
                let search = self.search(show)?;
                let Proposal::Done(found) = self.propose(&search.plan, params, &Grants::default())? else {
                    return Err(fail("invalid_param", "expected a query"));
                };
                return self.explain(&search, found.output);
            }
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
                let name = if name.split('.').all(plain_name) {
                    name.clone()
                } else {
                    quoted(name)
                };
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

    /// Oggetto che rappresenta un attore: lo stato può avere un altro tipo.
    fn actor_type<'n>(&'n self, actor: &'n str) -> &'n str {
        let state = self.views.actors.get(actor).and_then(|def| def.state.first());
        state.map_or(actor, String::as_str)
    }

    /// Il comando che apre un oggetto collegato.
    fn open_command(&self, name: &str, key: &crate::Key) -> String {
        let id = key_text(key);
        if self.behavior.described.contains_key(name) {
            format!("SHOW ACTOR {name}({id})")
        } else {
            format!("GET {}({id})", self.actor_type(name))
        }
    }

    /// La ricerca di `SHOW tipo …`, se il testo ne contiene una.
    pub fn show_search(&self, text: &str) -> Result<Option<Search>> {
        match parser::parse_show(text)? {
            show @ (Show::Object(_) | Show::Found(..)) => self.search(show).map(Some),
            _ => Ok(None),
        }
    }

    fn search(&self, show: Show) -> Result<Search> {
        let (select, text) = match show {
            Show::Object(mut select) => {
                select.ty = self.actor_type(&select.ty).to_string();
                (select, None)
            }
            Show::Found(select, text) => (select, Some(text)),
            _ => return Err(fail("invalid_param", "expected a query")),
        };
        let ty = select.ty.clone();
        let plan = self.prepare(Action::search(select))?;
        Ok(Search { plan, ty, text })
    }

    /// Spiega gli oggetti trovati: a chi sono collegati, un livello soltanto,
    /// e a cosa rispondono gli attori coinvolti.
    pub fn explain(&self, search: &Search, found: Output) -> Result<Output> {
        let (rows, next, paged) = match found {
            Output::Rows(rows) => (rows, None, false),
            Output::Page { rows, next } => (rows, next, true),
            _ => return Err(fail("invalid_param", "expected a query")),
        };
        // La pagina la sceglie chi chiede: si mostra tutta.
        let listed = if paged { rows.len().max(LISTED) } else { LISTED };
        let found = rows
            .into_iter()
            .map(|(key, fields)| (Identity::new(search.ty.as_str(), key), fields))
            .collect();
        let mut text = self.explain_objects(&search.ty, found, search.text.is_none(), listed)?;
        if let (Some(next), Some(command)) = (next, &search.text) {
            let continuation = format!("{command} AFTER {}", quoted(&next));
            if continuation.len() > crate::value::limits::MAX_TEXT_BYTES {
                return Err(fail(
                    "limit_exceeded",
                    "the SHOW continuation is too long: use GET with AFTER $next",
                ));
            }
            text += &format!("\n\n{}\n{continuation}", note("next page"));
        }
        Ok(Output::Value(Value::Str(text.into())))
    }

    fn explain_objects(
        &self,
        ty: &str,
        found: Vec<(Identity, Arc<crate::value::Fields>)>,
        single: bool,
        listed: usize,
    ) -> Result<String> {
        // Un attore con lo stato in un altro tipo si cerca con quel tipo.
        let of_type = |name: &str| self.actor_type(name) == ty;
        if found.is_empty() {
            if single {
                return Err(fail("not_found", format!("no such {ty}")));
            }
            return Ok(note(&format!("no {ty} found")));
        }
        let mut lines = Vec::new();
        if !single {
            lines.push(note(&format!("{} {ty} found", found.len())));
        }
        let names: Vec<&String> = self.behavior.described.keys().filter(|name| of_type(name)).collect();
        let label = names.first().map_or(ty, |name| name.as_str());
        for (id, _) in found.iter().take(listed) {
            lines.push(self.open_command(label, &id.id));
        }

        let mut links = Links::default();
        for (actor, doc) in &self.behavior.described {
            for r in &doc.relations {
                if of_type(actor) {
                    self.follow(&found, actor, r, false, listed, &mut links);
                }
                if of_type(&r.to) {
                    self.follow(&found, actor, r, true, listed, &mut links);
                }
            }
        }
        if !links.related.is_empty() || !links.queries.is_empty() {
            lines.push(String::new());
            lines.push(note("related"));
        }
        for ((name, key), about) in links.related.iter().take(listed) {
            let about: Vec<String> = about.iter().map(Link::sentence).collect();
            let command = self.open_command(name, key);
            lines.push(format!("{command}  {}", note(&about.join("; "))));
        }
        if links.related.len() > listed {
            lines.push(note(&format!("{} related in all", links.related.len())));
        }
        let queries = links.queries.len();
        lines.extend(links.queries.into_iter().take(listed));
        if queries > listed {
            lines.push(note(&format!("{queries} more queries like these in all")));
        }

        let involved: BTreeSet<&str> = names
            .iter()
            .map(|name| name.as_str())
            .chain(links.actors.iter().map(String::as_str))
            .collect();
        let effects: Vec<String> = involved
            .iter()
            .filter_map(|name| Some((name, self.behavior.described.get(*name)?)))
            .flat_map(|(name, doc)| doc.reactions.iter().map(move |r| format!("ACTOR {name} {}", effect(r))))
            .collect();
        if !effects.is_empty() {
            lines.push(String::new());
            lines.push(note("what can happen"));
            lines.extend(effects);
        }
        if involved.is_empty() {
            lines.push(String::new());
            lines.push(note(&format!("no actor describes a relation with {ty}")));
        }
        Ok(lines.join("\n"))
    }

    /// Segue una relazione dagli oggetti trovati. `inverse`: gli oggetti
    /// sono quelli a cui la relazione punta.
    #[allow(clippy::too_many_arguments)]
    fn follow(
        &self,
        found: &[(Identity, Arc<crate::value::Fields>)],
        actor: &str,
        r: &Relation,
        inverse: bool,
        listed: usize,
        links: &mut Links,
    ) {
        let other = if inverse { actor } else { r.to.as_str() };
        let there = self.actor_type(other);
        let link = |id: &Identity| Link {
            verb: r.verb.clone(),
            to: r.to.clone(),
            inverse,
            found: vec![id.id.clone()],
            label: if inverse { r.to.clone() } else { actor.to_string() },
        };
        links.actors.insert(other.to_string());
        let Some(field) = &r.by else {
            for (id, _) in found {
                let Some(row) = self.object(id) else { continue };
                for group in &row.groups {
                    let Some((to, _)) = crate::relation::reverse(group, id) else {
                        continue;
                    };
                    if to.ty == *there && *group == crate::relation::edge(&to, &r.verb, !inverse) {
                        links.add(other, to.id, link(id), None);
                    }
                }
            }
            return;
        };
        // Il campo sta da una parte sola: con `ONE` nell'attore, con `MANY`
        // nell'altro.
        if r.many == inverse {
            for (id, fields) in found {
                if let Some(key) = fields.get(field).and_then(|v| crate::Key::from_value(v).ok()) {
                    links.add(other, key, link(id), Some(field));
                }
            }
            return;
        }
        let pointing: Vec<_> = found
            .iter()
            .map(|(id, _)| (id, self.views.index_set(there, field, &id.id.to_value())))
            .collect();
        let total: usize = pointing.iter().filter_map(|(_, ids)| (*ids)?).map(Members::len).sum();
        for (id, ids) in pointing {
            let key = key_text(&id.id);
            let sentence = |count: &str| {
                let me = format!("{}({key})", if inverse { &r.to } else { actor });
                note(&if inverse {
                    format!("{count}{other} {} {me}", r.verb)
                } else {
                    format!("{me} {} {count}{other}", r.verb)
                })
            };
            match ids {
                None => {
                    let line = format!("GET {there} SCAN WHERE {field} = {key}");
                    links.query(line, &sentence(""));
                }
                Some(None) => {}
                Some(Some(ids)) if total <= listed => {
                    for to in ids {
                        links.add(other, to.id.clone(), link(id), Some(field));
                    }
                }
                Some(Some(ids)) => {
                    let line = format!("GET {there} WHERE {field} = {key}");
                    links.query(line, &sentence(&format!("{} ", ids.len())));
                }
            }
        }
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
