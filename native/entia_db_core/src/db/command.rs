//! Comandi di catalogo, viste, timer e mailbox condivisi dagli adattatori.
use super::*;
use crate::Fields;
use actors::now;
use catalog::Clock;

pub enum Reply {
    Done,
    Policy(catalog::Policy),
    /// Oggetti letti in blocco: `None` per un'identità assente.
    Records(Vec<Option<(Identity, u64, Arc<Fields>)>>),
    Result(Output),
    Identities(Vec<Identity>),
    Rows(Vec<(Identity, Payload)>),
    Lease(String),
    Pending(Option<u64>),
    Mail(u64, String, Fields),
    Number(u64),
    Fields(Fields),
    Actions(Vec<String>),
    Schema(u64, migration::Schema, Fields),
    Migrations(Vec<(u64, String, String)>),
    Services(Vec<(String, u64, String)>),
    Jobs(Vec<super::after_commit::JobInfo>),
}

fn invalid(message: &str) -> Error {
    fail("invalid_param", message)
}
pub(super) fn name(t: &Term) -> Result<String> {
    let s = t.as_name().ok_or_else(|| invalid("expected a name"))?;
    check_name_len(s, "name")?;
    Ok(s.into())
}
fn policy(mode: &Term) -> Result<catalog::Policy> {
    use catalog::Policy;
    match mode {
        Term::Atom(m) if m == "memory" => Ok(Policy::Memory),
        Term::Atom(m) if m == "durable" => Ok(Policy::Durable),
        Term::Tuple(pair) if pair.len() == 2 && pair[0].is_atom("buffered") => {
            let ms = positive(&pair[1])?;
            if ms > u32::MAX as i64 {
                return Err(invalid("buffer interval too large"));
            }
            Ok(Policy::Buffered(ms as u64))
        }
        _ => Err(invalid("expected :memory, :durable or {:buffered, ms}")),
    }
}

fn index_fields(t: &Term) -> Result<Vec<String>> {
    let list = if let Term::List(items) = t {
        items.iter().map(name).collect::<Result<Vec<_>>>()?
    } else {
        vec![name(t)?]
    };
    if list.is_empty() || list.iter().collect::<BTreeSet<_>>().len() != list.len() {
        return Err(invalid("expected distinct index fields"));
    }
    Ok(list)
}

fn index_values(t: &Term, len: usize) -> Result<Vec<views::Scalar>> {
    let list = match t {
        Term::List(ts) | Term::Tuple(ts) => ts.as_slice(),
        _ => std::slice::from_ref(t),
    };
    if list.len() != len {
        return Err(invalid("one value per index field required"));
    }
    list.iter().map(|v| scalar(v).map(views::Scalar)).collect()
}

fn scalar(t: &Term) -> Result<Value> {
    let v = decode::scalar(t).ok_or_else(|| invalid("expected a scalar"))?;
    check_value(&v)?;
    Ok(v)
}
fn number(t: &Term) -> Result<Value> {
    let value = scalar(t)?;
    views::number(&value).ok_or_else(|| invalid("expected a number"))?;
    Ok(value)
}
fn integer(t: &Term) -> Result<i64> {
    if let Term::Int(n) = t {
        Ok(*n)
    } else {
        Err(invalid("expected an integer"))
    }
}
pub(super) fn positive(t: &Term) -> Result<i64> {
    let n = integer(t)?;
    if n <= 0 {
        return Err(invalid("expected a positive duration"));
    }
    Ok(n)
}

fn expiry(term: &Term, id: &Identity, timed: fn(i64) -> Definition) -> Result<Definition> {
    if let Term::Tuple(parts) = term {
        let [tag, event, by, key @ ..] = parts.as_slice() else {
            return Err(invalid("expected an event and key field"));
        };
        if !tag.is_atom("event") || key.len() > 1 {
            return Err(invalid("expected {:event, name, field[, key]}"));
        }
        let key = match key.first() {
            Some(value) => crate::Key::from_value(&scalar(value)?)?,
            None => id.id.clone(),
        };
        return Ok(Definition::UntilEvent(catalog::EventKey {
            event: name(event)?,
            by: name(by)?,
            key,
        }));
    }
    let at = now()
        .checked_add(positive(term)?)
        .ok_or_else(|| invalid("lifetime overflow"))?;
    Ok(timed(at))
}

fn names(t: &Term) -> Result<BTreeMap<String, String>> {
    let mut m = BTreeMap::new();
    for (from, to) in decode::pairs(t, "fields")? {
        if m.insert(name(from)?, name(to)?).is_some() {
            return Err(fail("duplicate_argument", "duplicate field"));
        }
    }
    Ok(m)
}
pub(super) fn schema_fields(t: &Term) -> Result<migration::Schema> {
    let schema = names(t)?;
    if schema.values().any(|kind| {
        !matches!(
            kind.as_str(),
            "integer" | "float" | "number" | "boolean" | "string" | "bytes"
        )
    }) {
        return Err(invalid("unsupported field type"));
    }
    Ok(schema)
}
pub(super) fn fields(t: &Term) -> Result<Fields> {
    let Term::Map(pairs) = t else {
        return Err(invalid("expected a map"));
    };
    if pairs.len() > crate::value::limits::MAX_FIELDS_PER_OBJECT {
        return Err(fail("limit_exceeded", "too many fields"));
    }
    let mut m = Fields::new();
    for (k, v) in pairs {
        if m.insert(name(k)?, scalar(v)?).is_some() {
            return Err(fail("duplicate_argument", "duplicate field"));
        }
    }
    Ok(m)
}

/// `:all`, `{:in, campi, [valori]}` oppure
/// `{:range, campi, min, max, include_min, include_max, decrescente}`.
fn member_query(t: &Term) -> Result<super::members::Query> {
    use super::members::Query;
    if t.is_atom("all") {
        return Ok(Query::All);
    }
    match t {
        Term::Tuple(parts) => match parts.as_slice() {
            [tag, fields, Term::List(values)] if tag.is_atom("in") => {
                let fields = index_fields(fields)?;
                let values = values
                    .iter()
                    .map(|v| index_values(v, fields.len()))
                    .collect::<Result<_>>()?;
                Ok(Query::In(fields, values))
            }
            [tag, fields, lower, upper, Term::Bool(min), Term::Bool(max), Term::Bool(descending)]
                if tag.is_atom("range") =>
            {
                let fields = index_fields(fields)?;
                Ok(Query::Range {
                    lower: index_values(lower, fields.len())?,
                    upper: index_values(upper, fields.len())?,
                    inclusive: (*min, *max),
                    descending: *descending,
                    fields,
                })
            }
            _ => Err(invalid("invalid member query")),
        },
        _ => Err(invalid("invalid member query")),
    }
}

fn write_op(db: &Database, t: &Term) -> Result<super::WriteOp> {
    use super::WriteOp;
    let Term::Tuple(items) = t else {
        return Err(invalid("expected a write operation tuple"));
    };
    let Some((kind, args)) = items.split_first() else {
        return Err(invalid("empty write operation"));
    };
    let state = |t| db.state_target(decode::identity(t)?);
    match (kind.as_name(), args) {
        (Some("append"), [ty, map]) => Ok(WriteOp::Append(name(ty)?, fields(map)?)),
        (Some("expect"), [id, Term::Nil]) => Ok(WriteOp::Expect(state(id)?, None)),
        (Some("expect"), [id, version]) => {
            let v = u64::try_from(integer(version)?).map_err(|_| invalid("negative version"))?;
            Ok(WriteOp::Expect(state(id)?, Some(v)))
        }
        (Some("members"), [ty, query, count, last, limit, since]) => {
            let size = |t: &Term| usize::try_from(integer(t)?).map_err(|_| invalid("negative count"));
            let prefix = match limit {
                Term::Nil => None,
                limit => Some((
                    size(limit)?,
                    match last {
                        Term::Nil => None,
                        key => Some(crate::Key::from_value(&scalar(key)?)?),
                    },
                )),
            };
            Ok(WriteOp::Members(Box::new(super::members::MemberCheck {
                ty: name(ty)?,
                query: member_query(query)?,
                count: size(count)?,
                prefix,
                since: u64::try_from(integer(since)?).map_err(|_| invalid("negative revision"))?,
                after: None,
            })))
        }
        (Some("put"), [id, map]) => Ok(WriteOp::Put(state(id)?, fields(map)?)),
        (Some("patch"), [id, map]) => Ok(WriteOp::Patch(state(id)?, fields(map)?)),
        (Some("patch"), [id, map, Term::List(removed)]) => {
            if removed.len() > crate::value::limits::MAX_FIELDS_PER_OBJECT {
                return Err(fail("limit_exceeded", "too many fields"));
            }
            let (map, removed) = (fields(map)?, removed.iter().map(name).collect::<Result<Vec<_>>>()?);
            if removed.iter().any(|n| map.contains_key(n)) {
                return Err(invalid("a patch cannot set and remove the same field"));
            }
            Ok(WriteOp::Revise(state(id)?, map, removed))
        }
        (Some("delete"), [id]) => Ok(WriteOp::Delete(state(id)?)),
        (Some("emit"), [n, map]) => Ok(WriteOp::Emit(name(n)?, fields(map)?)),
        (Some("send"), [id, n, map, delay]) => Ok(WriteOp::Send(
            decode::identity(id)?,
            name(n)?,
            fields(map)?,
            if *delay == Term::Nil { 0 } else { integer(delay)? },
        )),
        (Some("schedule"), [action, target, params, after, key, expires, priority, require]) => {
            let params = match params {
                Term::Nil => Params::new(),
                other => fields(other)?
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), Param::Value(v)))
                    .collect(),
            };
            let decl = crate::ast::ScheduleDecl {
                action: name(action)?,
                target: state(target)?,
                key: match key {
                    Term::Nil => None,
                    k => Some(name(k)?),
                },
                after_ms: integer(after)?,
                expires_ms: if *expires == Term::Nil { None } else { Some(integer(expires)?) },
                priority: if *priority == Term::Nil { 0 } else { integer(priority)? },
                require: match require {
                    Term::Nil => None,
                    Term::Str(s) => Some(s.clone()),
                    _ => return Err(invalid("require must be EAL text")),
                },
            };
            Ok(WriteOp::Schedule(Box::new(decl), params))
        }
        (Some("cancel_schedule"), [key]) => Ok(WriteOp::CancelSchedule(name(key)?)),
        (Some("ack"), [id, seq]) => Ok(WriteOp::Ack(
            decode::identity(id)?,
            u64::try_from(integer(seq)?).map_err(|_| invalid("negative message id"))?,
        )),
        _ => Err(invalid(
            "expected {:append, type, fields}, {:expect, id, version}, {:put, id, fields}, {:patch, id, fields}, {:delete, id}, {:send, id, name, payload, delay_ms} or {:ack, id, message_id}",
        )),
    }
}

impl Database {
    /// Un `{:write, ops, atomic, leases}` per il group commit: operazioni,
    /// RELAXED e lease. La chiave degli append si assegna allo staging.
    pub fn decode_write(&self, cmd: &Term) -> Result<Option<(Vec<super::WriteOp>, bool, Grants)>> {
        let Term::Tuple(items) = cmd else { return Ok(None) };
        let Some((tag, args)) = items.split_first() else {
            return Ok(None);
        };
        let (Some("write"), Some(Term::List(ops))) = (tag.as_name(), args.first()) else {
            return Ok(None);
        };
        // Forme non valide seguono la via ordinaria, che le rifiuta.
        if args.len() > 3 || args.get(1).is_some_and(|a| !matches!(a, Term::Bool(_))) {
            return Ok(None);
        }
        let relaxed = matches!(args.get(1), Some(Term::Bool(false)));
        let grants = match args.get(2) {
            Some(t) => decode::grants(t)?,
            None => Grants::default(),
        };
        let ops = ops.iter().map(|op| write_op(self, op)).collect::<Result<Vec<_>>>()?;
        Ok(Some((ops, relaxed, grants)))
    }

    /// Trasferimenti e reset aspettano solo i titolari coinvolti. Il rinnovo
    /// mantiene la stessa epoca. Riservare nuove epoche invece tocca il disco.
    pub fn command_waits(&mut self, cmd: &Term) -> bool {
        if self.staged.is_empty() {
            return false;
        }
        let Term::Tuple(items) = cmd else { return false };
        match items.as_slice() {
            [tag, target, _, Term::Nil, ..] if tag.as_name() == Some("claim") => {
                self.actors.epoch >= self.actors.epoch_reserved
                    || decode::identity(target).is_ok_and(|id| self.claim_waits(&id))
            }
            [tag, target, _] if tag.as_name() == Some("release") => {
                decode::identity(target).is_ok_and(|id| self.claim_waits(&id))
            }
            [tag, part] if tag.as_name() == Some("reset_partition") => {
                let Ok(part) = integer(part).and_then(|i| u32::try_from(i).map_err(|_| invalid("partition"))) else {
                    return false;
                };
                self.partition_waits(part)
            }
            _ => false,
        }
    }

    fn record_row(&self, id: Identity) -> Option<(Identity, u64, Arc<Fields>)> {
        let record = self.row(&id)?;
        let fields = Arc::clone(&record.fields);
        Some((id, record.version, fields))
    }

    /// Letture in blocco che non modificano lo stato: si eseguono in
    /// parallelo sotto un lock di lettura.
    ///
    /// * `{:fetch, [identity]}` restituisce una riga per identità, `nil` se assente;
    /// * `{:find, type, fields, values}` legge gli oggetti trovati da un indice;
    /// * `{:scan, type}` legge tutti gli oggetti di un tipo.
    pub fn read_command(&self, cmd: &Term) -> Result<Reply> {
        self.check_storage()?;
        let Term::Tuple(items) = cmd else {
            return Err(invalid("expected command tuple"));
        };
        let Some((tag, args)) = items.split_first() else {
            return Err(invalid("empty command"));
        };
        match (tag.as_name(), args) {
            (Some("state_target"), [target]) => {
                Ok(Reply::Identities(vec![self.state_target(decode::identity(target)?)?]))
            }
            (Some("check_lease"), [target, Term::Str(token)]) => {
                self.actors.authorize(&decode::identity(target)?, token)?;
                Ok(Reply::Done)
            }
            (Some("fetch"), [ty, Term::List(keys)]) => {
                let ty = crate::compact::Name::intern(&name(ty)?);
                let rows = keys
                    .iter()
                    .map(|t| {
                        let key = crate::Key::from_value(&scalar(t)?)?;
                        Ok(self.record_row(Identity::new(&ty, key)))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Reply::Records(rows))
            }
            (Some("fetch"), [Term::List(ids)]) => {
                let rows = ids
                    .iter()
                    .map(|t| Ok(self.record_row(decode::identity(t)?)))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Reply::Records(rows))
            }
            (Some("find_many"), [ty, field, Term::List(values)]) => {
                let ty = name(ty)?;
                let fields = index_fields(field)?;
                if self.views.index_unique(&ty, &fields).is_none() {
                    return Err(fail("not_found", "index does not exist"));
                }
                let mut rows = Vec::new();
                let mut seen = BTreeSet::new();
                for value in values {
                    let key = index_values(value, fields.len())?;
                    if seen.insert(key.clone()) {
                        let ids = self.views.lookup(&ty, &fields, &key).unwrap_or_default();
                        rows.extend(ids.into_iter().map(|id| self.record_row(id)));
                    }
                }
                Ok(Reply::Records(rows))
            }
            (Some("find"), [ty, field, value]) => {
                let fields = index_fields(field)?;
                let ids = self
                    .views
                    .lookup(&name(ty)?, &fields, &index_values(value, fields.len())?)
                    .ok_or_else(|| fail("not_found", "index does not exist"))?;
                Ok(Reply::Records(ids.into_iter().map(|id| self.record_row(id)).collect()))
            }
            (Some("check"), [Term::List(ops)]) => {
                let ops = ops.iter().map(|op| write_op(self, op)).collect::<Result<Vec<_>>>()?;
                self.view().check_reads(&ops)?;
                Ok(Reply::Done)
            }
            (Some("scan"), [ty] | [ty, _]) => {
                let limit = match args.get(1) {
                    None => usize::MAX,
                    Some(n) => usize::try_from(integer(n)?).map_err(|_| invalid("negative limit"))?,
                };
                let ids = self
                    .views
                    .types
                    .get(&name(ty)?)
                    .into_iter()
                    .flatten()
                    .take(limit)
                    .cloned();
                Ok(Reply::Records(ids.map(|id| self.record_row(id)).collect()))
            }
            (Some("world"), [selector]) => {
                let group = decode::group_key(selector)?;
                let world = self
                    .views
                    .worlds
                    .get(&group.name)
                    .ok_or_else(|| fail("not_found", "unknown world definition"))?;
                let mut fields = Fields::default();
                fields.insert("by", Value::str(&world.field));
                if let Some(grid) = &world.grid {
                    fields.insert("x", Value::str(&grid.x));
                    fields.insert("y", Value::str(&grid.y));
                    fields.insert("cell", Value::Float(grid.cell));
                }
                Ok(Reply::Fields(fields))
            }
            (Some("actor_members"), [target]) => Ok(Reply::Identities(self.actor_members(&decode::identity(target)?)?)),
            (Some("owner"), [target]) => {
                let owner = self.owner_of(&decode::identity(target)?)?;
                Ok(Reply::Identities(owner.into_iter().collect()))
            }
            (Some("persistence"), [target]) => Ok(Reply::Policy(self.object_policy(&decode::identity(target)?)?)),
            (Some("schema"), [ty]) => {
                let ty = name(ty)?;
                let schema = self
                    .behavior
                    .schemas
                    .get(&ty)
                    .ok_or_else(|| fail("not_found", "no schema"))?;
                Ok(Reply::Schema(
                    self.schema_versions[&ty],
                    schema.clone(),
                    self.behavior.defaults.get(&ty).cloned().unwrap_or_default(),
                ))
            }
            (Some("migrations"), []) => Ok(Reply::Migrations(
                self.migrations
                    .iter()
                    .map(|(v, (name, sum))| (*v, name.clone(), sum.clone()))
                    .collect(),
            )),
            (Some("services"), []) => Ok(Reply::Services(
                self.services
                    .iter()
                    .map(|(name, (v, data))| (name.clone(), *v, data.clone()))
                    .collect(),
            )),
            (Some("jobs"), []) => Ok(Reply::Jobs(self.job_info())),
            (Some("actions"), []) => Ok(Reply::Actions(self.actions.keys().cloned().collect())),
            (Some("rules"), []) => Ok(Reply::Actions(self.rules())),
            (Some("snapshot"), [selector, opts, mode]) => {
                let delivery = match mode.as_name() {
                    Some("binary") => Delivery::Binary,
                    Some("reference") => Delivery::Reference,
                    Some("materialized") => Delivery::Materialized,
                    _ => return Err(invalid("invalid snapshot delivery")),
                };
                Ok(Reply::Rows(self.snapshot(decode::watch(selector, opts)?, delivery)?))
            }
            (Some("members"), [group]) => {
                let (group, ty) = decode::group_selector(group)?;
                self.view_revision(&Selector::Group {
                    group: group.clone(),
                    ty: None,
                })?;
                Ok(Reply::Identities(Self::collect_ids(
                    self.groups.get(&group),
                    ty.as_deref(),
                )))
            }
            (Some("at"), [target, revision]) => {
                let id = decode::identity(target)?;
                let rev = u64::try_from(integer(revision)?).map_err(|_| invalid("negative revision"))?;
                if rev > self.revision || rev < self.revision - self.history_count() {
                    return Err(fail("not_found", "revision outside the history ring"));
                }
                let mut record = self.objects.get(&id);
                let mut source_revision = self.revision;
                for entry in self.history.iter().rev().take_while(|e| e.revision > rev) {
                    if let Some(ch) = entry.changes.iter().find(|c| c.identity == id) {
                        record = ch.before.as_ref();
                        source_revision = entry.revision - 1;
                    }
                }
                let record = record.ok_or_else(|| fail("not_found", "object missing at revision"))?;
                let mut fields = (*record.fields).clone();
                if let Some(since) = self.behavior.introduced.get(id.ty.as_str()) {
                    // Prima della dichiarazione lo stesso nome poteva comparire
                    // in una vecchia riga come campo libero, poi rimosso.
                    for (field, introduced) in since {
                        if *introduced <= rev && !fields.contains_key(field) {
                            let default = self.behavior.defaults[id.ty.as_str()].get(field).unwrap();
                            fields.insert(field, default.clone());
                        } else if rev < *introduced && *introduced <= source_revision {
                            fields.remove(field);
                        }
                    }
                }
                Ok(Reply::Fields(fields))
            }
            (Some("lookup"), [ty, field, value]) => {
                let fields = index_fields(field)?;
                let ids = self
                    .views
                    .lookup(&name(ty)?, &fields, &index_values(value, fields.len())?)
                    .ok_or_else(|| fail("not_found", "index does not exist"))?;
                Ok(Reply::Identities(ids))
            }
            (
                Some("range"),
                [ty, field, lo, hi, Term::Bool(left), Term::Bool(right), limit, Term::Bool(descending)],
            ) => {
                let limit = match limit {
                    Term::Nil => usize::MAX,
                    n => usize::try_from(integer(n)?).map_err(|_| invalid("negative limit"))?,
                };
                let fields = index_fields(field)?;
                let ids = self.views.range(
                    &name(ty)?,
                    &fields,
                    index_values(lo, fields.len())?,
                    index_values(hi, fields.len())?,
                    (*left, *right),
                    limit,
                    *descending,
                )?;
                Ok(Reply::Identities(ids))
            }
            _ => Err(invalid("invalid read command")),
        }
    }

    pub(super) fn existing(&self, id: &Identity) -> Result<&Record> {
        self.objects
            .get(id)
            .ok_or_else(|| fail("not_found", format!("missing object {id}")))
    }

    fn patch(&self, id: &Identity, values: Fields) -> Result<Vec<Change>> {
        let before = self
            .existing(id)?
            .with_defaults(self.behavior.defaults.get(id.ty.as_str()));
        let mut after = before.as_ref().clone();
        Arc::make_mut(&mut after.fields).extend(values);
        if after.fields.len() > crate::value::limits::MAX_FIELDS_PER_OBJECT {
            return Err(fail("limit_exceeded", "too many fields"));
        }
        Ok(if before.same_content(&after) {
            vec![]
        } else {
            vec![Change {
                identity: id.clone(),
                before: Some(before.into_owned()),
                after: Some(after),
            }]
        })
    }

    fn timer_target(&self, target: &Term, leases: &[Term]) -> Result<(Identity, Grants)> {
        let grants = match leases {
            [] => Grants::default(),
            [terms] => decode::grants(terms)?,
            _ => return Err(invalid("expected a list of leases")),
        };
        self.view().authorize(&grants)?;
        let id = self.state_target(decode::identity(target)?)?;
        // Anche la sola modifica di una scadenza richiede l'autorità sul record.
        let record = self.existing(&id)?;
        self.actors.guard(&id, grants.token(&id))?;
        if let Some(owner) = self.views.owner(&id, record)? {
            self.actors.guard(&owner, grants.token(&owner))?;
        }
        Ok((id, grants))
    }

    pub fn command(&mut self, cmd: &Term) -> Result<(Reply, Vec<Notification>)> {
        self.check_storage()?;
        if self.command_waits(cmd) {
            return Err(fail("lease_busy", "pending batch owns this identity"));
        }
        let Term::Tuple(items) = cmd else {
            return Err(invalid("expected command tuple"));
        };
        let Some((tag, args)) = items.split_first() else {
            return Err(invalid("empty command"));
        };
        let read = |r| Ok((r, vec![]));
        let mut edits = Edits::new();
        let mut changes = Vec::new();
        let mut output = Reply::Done;
        let mut prepared = None;
        let mut grants = Grants::default();
        match (tag.as_name(), args) {
            (Some("catalog_migrate"), [Term::List(files)]) => return self.catalog_migrate(files),
            (Some("policies"), [pairs]) => {
                let declarations = decode::pairs(pairs, "persistence")?
                    .into_iter()
                    .map(|(ty, p)| {
                        Ok(crate::ast::PolicyDecl {
                            name: name(ty)?,
                            group: None,
                            policy: policy(p)?,
                            force: false,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let outcome = self.define_policies(declarations)?;
                return Ok((Reply::Done, outcome.notifications));
            }
            (Some("persistence"), [target, p, mode, Term::Bool(force)]) => {
                let (name, group) = match target {
                    Term::Tuple(parts) if parts.len() == 2 && parts[0].is_atom("group") => {
                        let group = match mode.as_name() {
                            Some("override") => catalog::GroupMode::Override,
                            Some("at_least") => catalog::GroupMode::AtLeast,
                            _ => return Err(invalid("expected :at_least or :override")),
                        };
                        (name(&parts[1])?, Some(group))
                    }
                    _ if *mode == Term::Nil => (name(target)?, None),
                    _ => return Err(invalid("only explicit group families accept a mode")),
                };
                let declaration = crate::ast::PolicyDecl {
                    name,
                    group,
                    policy: policy(p)?,
                    force: *force,
                };
                let outcome = self.define_policies(vec![declaration])?;
                return Ok((Reply::Done, outcome.notifications));
            }
            (Some("flush"), []) => {
                self.flush()?;
                return read(Reply::Done);
            }
            (Some("define"), [n, Term::Str(src)]) => {
                let outcome = self.define_action(name(n)?, src.clone(), parser::parse_action(src)?)?;
                return Ok((Reply::Done, outcome.notifications));
            }
            (Some("handler"), [ty, n, Term::Str(src)]) => {
                let ty = match ty {
                    Term::Tuple(pair) if pair.len() == 2 && pair[0].is_atom("actor") => {
                        let family = name(&pair[1])?;
                        if !self.views.actors.contains_key(&family) {
                            return Err(fail("not_found", "unknown actor"));
                        }
                        format!("{ACTOR}{family}")
                    }
                    _ => name(ty)?,
                };
                edits.insert(Slot::Handler(ty, name(n)?), Some(Definition::Action(src.clone())));
            }
            (Some("reaction"), [ty, n, op, field, rhs, Term::Str(src)]) => {
                let op = name(op)?;
                if !matches!(op.as_str(), "lt" | "le" | "gt" | "ge" | "eq" | "ne") {
                    return Err(invalid("unknown predicate"));
                }
                edits.insert(
                    Slot::Reaction(name(ty)?, name(n)?),
                    Some(Definition::Reaction {
                        field: name(field)?,
                        rhs: scalar(rhs)?,
                        op,
                        src: src.clone(),
                    }),
                );
            }
            (Some("migrate"), [ty, version, spec, rename, values, Term::List(drop), Term::List(convert)]) => {
                let ty = name(ty)?;
                let current = self.schema_versions.get(&ty).copied().unwrap_or(0);
                if u64::try_from(integer(version)?).ok() != Some(current) {
                    return Err(fail(
                        "revision_conflict",
                        format!("expected current schema version {current}"),
                    ));
                }
                let schema = schema_fields(spec)?;
                let drop = drop.iter().map(name).collect::<Result<BTreeSet<_>>>()?;
                let convert = convert.iter().map(name).collect::<Result<BTreeSet<_>>>()?;
                changes = self.migrate(&ty, &schema, &names(rename)?, &fields(values)?, &drop, &convert)?;
                output = Reply::Number(self.schema_edit(ty, schema, &mut edits)?);
            }
            (Some("schema"), [ty, spec]) => {
                let ty = name(ty)?;
                let schema = schema_fields(spec)?;
                for id in self.views.types.get(&ty).into_iter().flatten() {
                    behavior::check_schema(&schema, &self.row(id).unwrap(), self.behavior.defaults.get(&ty))?;
                    if let Some(clocks) = self.actors.clocks.get(id) {
                        for (field, timer) in clocks {
                            if schema
                                .get(field)
                                .is_some_and(|k| k != "number" || matches!(timer, actors::FieldTimer::Remove(_)))
                            {
                                return Err(invalid("temporal fields require type number"));
                            }
                        }
                    }
                }
                self.schema_edit(ty, schema, &mut edits)?;
            }
            (Some("service"), [n, version, Term::Str(data)]) => {
                let n = name(n)?;
                let version = positive(version)? as u64;
                if self.services.get(&n).is_some_and(|(v, _)| *v >= version) {
                    return Err(fail("revision_conflict", "stale service definition"));
                }
                edits.insert(Slot::Service(n), Some(Definition::Service(version, data.clone())));
            }
            (Some("after_commit"), []) => return self.process_job(),
            // Il worker di persistenza: il flush avviene nella NIF, fuori dal lock.
            (Some("persist"), []) => return read(Reply::Pending(self.flush_delay())),
            (Some("write"), _) => {
                let (ops, relaxed, grants) = self
                    .decode_write(cmd)?
                    .ok_or_else(|| invalid("invalid write command"))?;
                let outcome = self.write_with(&ops, relaxed, &grants)?;
                return Ok((Reply::Number(outcome.revision), outcome.notifications));
            }
            (Some("tick"), []) => {
                self.actors.sweep();
                return read(Reply::Pending(self.delay()));
            }
            (Some(action @ ("index" | "ensure_index")), [ty, field, Term::Bool(unique)]) => {
                let (ty, field) = (name(ty)?, index_fields(field)?);
                if let Some(existing) = self.views.index_unique(&ty, &field) {
                    if action == "ensure_index" && existing == *unique {
                        return read(Reply::Done);
                    }
                    return Err(fail("already_exists", "index exists"));
                }
                if *unique {
                    let mut seen = BTreeSet::new();
                    for id in self.views.types.get(&ty).into_iter().flatten() {
                        if self
                            .actors
                            .clocks
                            .get(id)
                            .is_some_and(|c| field.iter().any(|f| c.contains_key(f)))
                        {
                            return Err(invalid("unique index on temporal field"));
                        }
                        if let Some(k) = views::Views::index_key(&field, &self.row(id).unwrap()) {
                            if !seen.insert(k) {
                                return Err(fail("unique_conflict", "existing duplicates"));
                            }
                        }
                    }
                }
                let slot = if field.len() == 1 {
                    Slot::Index(ty, field[0].clone())
                } else {
                    Slot::Composite(ty, field)
                };
                edits.insert(slot, Some(Definition::Index { unique: *unique }));
            }
            (Some("dynamic"), [n, ty, op, field, value]) => {
                let (n, ty, op, field, value) = (name(n)?, name(ty)?, name(op)?, name(field)?, scalar(value)?);
                if !matches!(op.as_str(), "lt" | "le" | "gt" | "ge" | "eq" | "ne") {
                    return Err(invalid("unknown predicate"));
                }
                if self.views.created.contains_key(&views::named(views::DYNAMIC, &n)) {
                    return Err(fail("already_exists", "dynamic group exists"));
                }
                edits.insert(Slot::Dynamic(n), Some(Definition::Dynamic { ty, op, field, value }));
            }
            (Some("aggregate"), [n, g, op, field, by]) => {
                // `{:family, nome}`: un aggregato per ogni gruppo nome(*).
                let over = match g {
                    Term::Tuple(parts) if parts.len() == 2 && parts[0].is_atom("family") => {
                        crate::ast::AggregateOver::Family(name(&parts[1])?)
                    }
                    _ => crate::ast::AggregateOver::Group(decode::group_key(g)?),
                };
                let field = if matches!(field, Term::Nil | Term::Bool(true)) {
                    None
                } else {
                    Some(name(field)?)
                };
                let by = if *by == Term::Nil { None } else { Some(name(by)?) };
                let decl = crate::ast::AggregateDecl {
                    name: name(n)?,
                    over,
                    op: name(op)?,
                    field,
                    by,
                };
                let (slot, def) = self.aggregate_definition(decl)?;
                edits.insert(slot, Some(def));
            }
            (Some("temporary"), [target, f, value, ms, leases @ ..]) => {
                let id;
                (id, grants) = self.timer_target(target, leases)?;
                let field = name(f)?;
                let ty = id.ty.as_str();
                self.views.check_timer_key(ty, &field)?;
                if self
                    .behavior
                    .schemas
                    .get(ty)
                    .is_some_and(|schema| schema.contains_key(&field))
                    || self.views.unique(ty, &field)
                {
                    return Err(invalid("temporary fields must be optional and non-unique"));
                }
                let deadline = expiry(ms, &id, Definition::FieldExpiry)?;
                changes = self.patch(&id, Fields::from([(field.clone(), scalar(value)?)]))?;
                edits.insert(Slot::Temporal(id, field), Some(deadline));
            }
            (Some("temporal"), [target, f, initial, rate, step, min, max, start, leases @ ..]) => {
                let id;
                (id, grants) = self.timer_target(target, leases)?;
                let field = name(f)?;
                if self
                    .behavior
                    .schemas
                    .get(id.ty.as_str())
                    .and_then(|schema| schema.get(&field))
                    .is_some_and(|k| k != "number")
                {
                    return Err(invalid("temporal fields require type number"));
                }
                if self.views.unique(&id.ty, &field) {
                    return Err(invalid("temporal fields cannot be unique"));
                }
                let bound = |t: &Term| if *t == Term::Nil { Ok(None) } else { number(t).map(Some) };
                let clock = Clock {
                    initial: number(initial)?,
                    rate: number(rate)?,
                    step: positive(step)?,
                    start: if *start == Term::Nil { now() } else { integer(start)? },
                    min: bound(min)?,
                    max: bound(max)?,
                };
                if clock
                    .min
                    .as_ref()
                    .zip(clock.max.as_ref())
                    .is_some_and(|(lo, hi)| views::matches(lo, "gt", hi))
                {
                    return Err(invalid("min exceeds max"));
                }
                changes = self.patch(&id, Fields::from([(field.clone(), clock.sample(now()).0)]))?;
                edits.insert(Slot::Temporal(id, field), Some(Definition::Temporal(clock)));
            }
            (Some("ttl"), [target, ms, leases @ ..]) => {
                let id;
                (id, grants) = self.timer_target(target, leases)?;
                let expires = if *ms == Term::Nil {
                    if matches!(self.ephemeral(&id), Some((_, Lifetime::After(_)))) {
                        return Err(invalid("an ephemeral actor requires a lifetime"));
                    }
                    None
                } else {
                    Some(expiry(ms, &id, Definition::Expires)?)
                };
                edits.insert(Slot::Expires(id), expires);
            }
            (Some("send"), [target, n, payload, due, repeat, filter]) => {
                let name = name(n)?;
                let payload = fields(payload)?;
                let every = if *repeat == Term::Nil {
                    None
                } else {
                    Some(positive(repeat)?)
                };
                let due = if *due == Term::Nil { now() } else { integer(due)? };
                let mut spec = decode::watch(target, filter)?;
                spec.validate()?;
                self.view_revision(&spec.selector)?;
                spec.normalize();
                if matches!(spec.selector.base(), Selector::Events(_)) {
                    return Err(invalid("invalid mailbox destination"));
                }
                let direct = matches!(spec.selector.base(), Selector::Object(_));
                let sub = Subscription::new(0, spec, Delivery::Delta);
                let mut seq = self.actors.sequence.max(self.revision);
                let mut count = 0;
                let bytes = name.len()
                    + payload
                        .iter()
                        .map(|(key, v)| {
                            key.len()
                                + match v {
                                    Value::Str(s) => s.len(),
                                    Value::Bytes(b) => b.len(),
                                    _ => 8,
                                }
                        })
                        .sum::<usize>();
                for id in self.candidates(&sub.spec) {
                    let r = self.existing(&id)?;
                    if !sub.visible(&id, r) {
                        continue;
                    }
                    count += 1;
                    if count > crate::value::limits::MAX_TOUCHED_OBJECTS
                        || bytes.saturating_mul(count) > 64 * 1024 * 1024
                    {
                        return Err(fail("limit_exceeded", "mailbox fan-out too large"));
                    }
                    seq = seq
                        .checked_add(1)
                        .ok_or_else(|| fail("overflow", "message sequence exhausted"))?;
                    edits.insert(
                        Slot::Message(id, seq),
                        Some(Definition::Message {
                            name: name.clone(),
                            payload: payload.clone(),
                            due,
                            every,
                        }),
                    );
                }
                if count == 0 {
                    return read(Reply::Number(0));
                }
                output = Reply::Number(if direct { seq } else { count as u64 });
            }
            (Some("claim"), [target, duration, token] | [target, duration, token, _]) => {
                let id = decode::identity(target)?;
                let renew = match token {
                    Term::Nil => None,
                    Term::Str(t) => Some(t.as_str()),
                    _ => return Err(invalid("token")),
                };
                let partition = match args.get(3) {
                    Some(p) => u32::try_from(integer(p)?).map_err(|_| invalid("partition"))?,
                    None => 0,
                };
                return read(Reply::Lease(self.claim_in(
                    id,
                    positive(duration)? as u64,
                    renew,
                    partition,
                )?));
            }
            (Some("watch_ready"), [family, Term::Bool(enabled)]) => {
                self.watch_ready(&name(family)?, *enabled)?;
                return read(Reply::Done);
            }
            (Some("ready_actors"), [family, limit]) => {
                let limit = positive(limit)?.min(1024) as usize;
                return read(Reply::Identities(self.ready_actors(&name(family)?, limit)?));
            }
            (Some("reset_partition"), [partition]) => {
                self.reset_partition(u32::try_from(integer(partition)?).map_err(|_| invalid("partition"))?)?;
                return read(Reply::Done);
            }
            (Some("release"), [target, Term::Str(token)]) => {
                let id = decode::identity(target)?;
                // Il timer OTP può arrivare dopo la scadenza. Rimuove solo
                // il proprio token, mai quello di un nuovo proprietario.
                let valid = self.actors.authorize(&id, token);
                if self.actors.leases.get(&id).is_some_and(|l| l.token == *token) {
                    self.actors.release(&id);
                }
                valid?;
                return read(Reply::Done);
            }
            (Some("peek"), [target, Term::Str(token)]) => {
                let id = decode::identity(target)?;
                self.actors.authorize(&id, token)?;
                if let Some(((due, n), Definition::Message { name, payload, .. })) =
                    self.actors.queues.get(&id).and_then(|q| q.first_key_value())
                {
                    let delay = due.saturating_sub(now());
                    if delay > 0 {
                        return read(Reply::Pending(Some(delay as u64)));
                    }
                    let reply = Reply::Mail(*n, name.clone(), payload.clone());
                    self.actors.leases.get_mut(&id).unwrap().inflight = Some((*due, *n));
                    self.actors.reindex(&id);
                    return read(reply);
                }
                return read(Reply::Pending(None));
            }
            (Some("ack"), [target, Term::Str(token), seq, update, Term::Bool(repeat)]) => {
                let update = if *update == Term::Nil {
                    None
                } else {
                    Some(fields(update)?)
                };
                let out = self.handle_mail(decode::identity(target)?, token, integer(seq)? as u64, update, *repeat)?;
                return Ok((Reply::Result(out.output), out.notifications));
            }
            _ => return read(self.read_command(cmd)?),
        }
        for (slot, definition) in &edits {
            if let Some(def @ (Definition::Action(_) | Definition::Reaction { .. })) = definition {
                prepared = Some(self.compile_program(slot, def, crate::parser::parse_action)?);
            }
        }
        // Valida anche eventuali cambiamenti di proprietario o di oggetti figli.
        // Tick e scadenze già autorizzati usano direttamente commit().
        if !changes.is_empty() {
            let rev = self
                .base_revision()
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "revision exhausted"))?;
            self.view().assign_groups(&mut changes, rev)?;
            let tokens = grants.tokens(changes.len());
            for change in &changes {
                self.view().guard_change(change, &tokens)?;
            }
        }
        // Anche cambiare il solo filtro di un evento invalida le proposte
        // concorrenti, pur lasciando invariata la versione del record.
        let changed_filter = edits
            .iter()
            .any(|(slot, d)| matches!(d, Some(Definition::UntilEvent(_))) || self.actors.event_expiry(slot));
        let outcome = self.commit_assigned(changes, vec![], edits, Output::None, CommitKind::Strongest)?;
        if changed_filter {
            self.catalog_epoch += 1;
        }
        if let Some(program) = prepared {
            self.install_program(program);
        }
        Ok((output, outcome.notifications))
    }
}
