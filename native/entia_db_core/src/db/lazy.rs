//! Migrazioni additive. L'intero piano e i checksum entrano nello stesso
//! commit di catalogo. Non si apre una seconda istanza e non si scrivono righe.
use super::*;
use crate::{ast::ActorDecl, compact::Name, value::limits, Fields};
use command::{fields, name, positive, schema_fields};

// I record possono avere campi non dichiarati. Manteniamo solo le frequenze
// dei nomi e delle larghezze fisiche (esclusi i campi lazy) per poter
// rifiutare collisioni e overflow senza scandire le istanze al deploy.
#[derive(Default)]
pub(super) struct Shape {
    names: HashMap<Name, usize>,
    widths: BTreeMap<usize, usize>,
}

impl behavior::Behavior {
    pub(super) fn index_fields(&mut self, id: &Identity, before: Option<&Record>, after: Option<&Record>) {
        if let (Some(a), Some(b)) = (before, after) {
            if Arc::ptr_eq(&a.fields, &b.fields) || a.fields.keys().eq(b.fields.keys()) {
                return;
            }
        }
        let ty = id.ty.as_str();
        let defaults = self.defaults.get(ty);
        let shape = self.shapes.entry(id.ty.clone()).or_default();
        for (record, add) in [(before, false), (after, true)] {
            let Some(r) = record else { continue };
            let mut width = 0;
            for k in r.fields.keys() {
                if defaults.is_some_and(|d| d.contains_key(k)) {
                    continue;
                }
                width += 1;
                if add {
                    *shape.names.entry(k.clone()).or_default() += 1;
                } else if let Some(n) = shape.names.get_mut(k) {
                    *n -= 1;
                    if *n == 0 {
                        shape.names.remove(k);
                    }
                }
            }
            if add {
                *shape.widths.entry(width).or_default() += 1;
            } else if let Some(n) = shape.widths.get_mut(&width) {
                *n -= 1;
                if *n == 0 {
                    shape.widths.remove(&width);
                }
            }
        }
        if shape.widths.is_empty() {
            self.shapes.remove(ty);
        }
    }

    // Nessun delta fittizio per milioni di righe. Le viste che possono
    // osservare un campo introdotto richiedono un nuovo snapshot.
    pub(super) fn defaults_since(&self, spec: &WatchSpec) -> u64 {
        let ty = match spec.selector.base() {
            Selector::Events(_) => return 0,
            Selector::Object(id) => Some(id.ty.as_str()),
            Selector::Type(ty) | Selector::Region { ty, .. } | Selector::Group { ty: Some(ty), .. } => {
                Some(ty.as_str())
            }
            _ => None,
        };
        let mut since = 0;
        for (kind, fields) in &self.introduced {
            for (field, rev) in fields {
                let local = ty.is_none_or(|t| t == kind)
                    && (spec.fields.as_ref().is_none_or(|fs| fs.contains(field))
                        || spec.filter.as_ref().is_some_and(|(f, _)| f == field)
                        || matches!(&spec.selector, Selector::Where { .. } | Selector::Region { .. }));
                if local || spec.related.iter().any(|rel| rel.fields.contains(field)) {
                    since = since.max(*rev);
                }
            }
        }
        since
    }
}

impl Database {
    /// Convalida il piano con lo stesso motore del deploy, senza file o runtime.
    pub fn validate_migrations(files: &[Term]) -> Result<()> {
        let storage = crate::store::MemoryStorage::new(0, 0, vec![], vec![]);
        let mut db = Self::with_storage(Box::new(storage), Options::default())?;
        db.catalog_migrate(files)?;
        Ok(())
    }

    /// Prova l'intero piano su una copia privata e controlla i dati dopo
    /// la riapertura. Non avvia il runtime dei job o dei messaggi.
    pub fn check_migrations(backup: impl AsRef<Path>, files: &[Term]) -> Result<(u64, u64)> {
        crate::store::check_catalog_copy(backup.as_ref(), |path| {
            let mut db = Self::open(path, Options::default())?;
            let count = match db.catalog_migrate(files)? {
                (Reply::Number(count), _) => count,
                _ => unreachable!(),
            };
            drop(db);
            let mut reopened = Self::open(path, Options::default())?;
            if !matches!(reopened.catalog_migrate(files)?, (Reply::Number(0), _)) {
                return Err(Error::storage("migration replay was not idempotent"));
            }
            for (id, record) in &reopened.objects {
                let ty = id.ty.as_str();
                if let Some(schema) = reopened.behavior.schemas.get(ty) {
                    let defaults = reopened.behavior.defaults.get(ty);
                    behavior::check_schema(schema, &record.with_defaults(defaults), defaults)?;
                }
            }
            Ok(count)
        })
    }

    fn add_lazy_fields(&self, ty: &str, spec: &Term, data: &Term, edits: &mut Edits, rev: u64) -> Result<()> {
        let additions = schema_fields(spec)?;
        let values = fields(data)?;
        if additions.is_empty() || additions.len() != values.len() {
            return Err(fail("invalid_param", "each added field needs a type and default"));
        }
        let schema_slot = Slot::Schema(ty.to_owned());
        let schema = edits.entry(schema_slot).or_insert_with(|| {
            Some(Definition::Schema(
                self.behavior.schemas.get(ty).cloned().unwrap_or_default(),
            ))
        });
        let Some(Definition::Schema(schema)) = schema else {
            unreachable!()
        };
        let shape = self.behavior.shapes.get(ty);
        for (key, kind) in additions {
            let value = values
                .get(&key)
                .ok_or_else(|| fail("invalid_param", "missing default"))?;
            if !matches!(value, Value::Null) && !behavior::matches_type(value, &kind) {
                return Err(fail("type_error", format!("default for {ty}.{key} must be {kind}")));
            }
            if shape.is_some_and(|s| s.names.contains_key(key.as_str())) || schema.insert(key.clone(), kind).is_some() {
                return Err(fail("already_exists", format!("{ty}.{key} already exists")));
            }
            if shape.is_some() {
                self.views.check_lazy_field(ty, &key)?;
            }
        }
        let declared = schema.len();
        let pending = edits
            .entry(Slot::LazyFields(ty.to_owned(), rev))
            .or_insert_with(|| Some(Definition::LazyFields(Fields::new())));
        let Some(Definition::LazyFields(pending)) = pending else {
            unreachable!()
        };
        pending.extend(values);
        let width = shape
            .and_then(|s| s.widths.keys().next_back())
            .copied()
            .unwrap_or_default();
        let total = width + pending.len() + self.behavior.defaults.get(ty).map_or(0, Fields::len);
        if declared.max(total) > limits::MAX_FIELDS_PER_OBJECT {
            return Err(fail("limit_exceeded", "too many fields"));
        }
        Ok(())
    }

    fn stage_catalog_op(&self, op: &Term, edits: &mut Edits, actors: &mut Vec<ActorDecl>, rev: u64) -> Result<()> {
        let invalid = || fail("invalid_param", "expected create_object, add_fields or create_actor");
        let Term::Tuple(items) = op else { return Err(invalid()) };
        let [tag, ty, args @ ..] = items.as_slice() else {
            return Err(invalid());
        };
        let ty = name(ty)?;
        if ty.is_empty() {
            return Err(invalid());
        }
        match (tag.as_name(), args) {
            (Some("create_object"), [spec]) => {
                let schema = schema_fields(spec)?;
                if schema.len() > limits::MAX_FIELDS_PER_OBJECT {
                    return Err(fail("limit_exceeded", "too many fields"));
                }
                let slot = Slot::Schema(ty.clone());
                if self.views.types.contains_key(&ty)
                    || self.behavior.schemas.contains_key(&ty)
                    || edits.contains_key(&slot)
                {
                    return Err(fail("already_exists", format!("object type {ty} already exists")));
                }
                edits.insert(slot, Some(Definition::Schema(schema)));
            }
            (Some("add_fields"), [spec, data]) => self.add_lazy_fields(&ty, spec, data, edits, rev)?,
            (Some("create_actor"), [state]) => {
                let state = name(state)?;
                if state.is_empty() || self.views.types.contains_key(&state) || self.views.actors.contains_key(&ty) {
                    return Err(fail(
                        "already_exists",
                        "expected a new actor and unpopulated state type",
                    ));
                }
                actors.push(ActorDecl {
                    name: ty,
                    family: None,
                    state: vec![state],
                    members: None,
                    mailbox: None,
                    lifetime: None,
                });
                return Ok(());
            }
            _ => return Err(invalid()),
        }
        let slot = Slot::SchemaVersion(ty.clone());
        let prev = match edits.get(&slot) {
            Some(Some(Definition::Version(v))) => *v,
            _ => self.schema_versions.get(&ty).copied().unwrap_or_default(),
        };
        let v = prev
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "schema version exhausted"))?;
        edits.insert(slot, Some(Definition::Version(v)));
        Ok(())
    }

    pub(super) fn catalog_migrate(&mut self, files: &[Term]) -> Result<(Reply, Vec<Notification>)> {
        let mut edits = Edits::new();
        let mut actors = Vec::new();
        let mut previous = 0;
        let mut applied = self.migrations.iter();
        let rev = self
            .revision
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        let conflict = || fail("revision_conflict", "migration history differs from the applied prefix");
        for file in files {
            let Term::Tuple(parts) = file else {
                return Err(conflict());
            };
            let [v, n, hash, Term::List(ops)] = parts.as_slice() else {
                return Err(conflict());
            };
            let (version, name, checksum) = (positive(v)? as u64, name(n)?, name(hash)?);
            if version <= previous {
                return Err(conflict());
            }
            previous = version;
            if let Some((&old, (title, sum))) = applied.next() {
                if old != version || title != &name || sum != &checksum {
                    return Err(conflict());
                }
                continue;
            }
            if ops.is_empty()
                || name.is_empty()
                || checksum.len() != 64
                || !checksum.bytes().all(|c| c.is_ascii_hexdigit())
            {
                return Err(fail(
                    "invalid_param",
                    "expected migration name, SHA-256 checksum and operations",
                ));
            }
            for op in ops {
                self.stage_catalog_op(op, &mut edits, &mut actors, rev)
                    .map_err(|mut error| {
                        error.message = format!("{version}_{name}.exs: {}", error.message);
                        error
                    })?;
            }
            edits.insert(Slot::Migration(version), Some(Definition::Migration { name, checksum }));
        }
        if applied.next().is_some() {
            return Err(conflict());
        }
        let count = files.len() - self.migrations.len();
        if count == 0 {
            return Ok((Reply::Number(0), vec![]));
        }
        let tree = if actors.is_empty() {
            None
        } else {
            let mut next = self.next_catalog();
            next.hierarchy = hierarchy::Hierarchy::build(&next.keyed, &next.within)?;
            self.stage_actors(&actors, &mut next, &mut edits)?;
            Some(next.hierarchy)
        };
        let mut outcome = self.commit_assigned(vec![], vec![], edits, Output::None, CommitKind::Strongest)?;
        if let Some(tree) = tree {
            self.views.hierarchy = tree;
        }
        outcome
            .notifications
            .extend(self.subs.invalidate_defaults(&self.behavior, rev));
        Ok((Reply::Number(count as u64), outcome.notifications))
    }
}
