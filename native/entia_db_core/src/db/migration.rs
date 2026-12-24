//! Sostituzione atomica dello schema e dei record del tipo.
use super::*;
use crate::{value::limits, Fields};

pub(super) type Schema = BTreeMap<String, String>;

/// Conversioni esplicite: nessun arrotondamento implicito di numeri interi.
fn convert_value(value: &Value, kind: &str) -> Option<Value> {
    match (value, kind) {
        (v, k) if v.type_name() == k || (k == "number" && views::number(v).is_some()) => Some(v.clone()),
        (Value::Str(s), "integer") => s.parse().ok().map(Value::Int),
        (Value::Str(s), "number" | "float") => s.parse::<f64>().ok().filter(|x| x.is_finite()).map(Value::Float),
        (Value::Str(s), "boolean") => s.parse().ok().map(Value::Bool),
        (Value::Int(i), "float") => {
            let f = Value::Float(*i as f64);
            value.lang_eq(&f).then_some(f)
        }
        (Value::Float(x), "integer") => {
            let i = Value::Int(*x as i64);
            value.lang_eq(&i).then_some(i)
        }
        (Value::Bool(_) | Value::Int(_) | Value::Float(_), "string") => Some(Value::str(&value.to_string())),
        _ => None,
    }
}

impl Database {
    pub(super) fn schema_edit(&self, ty: String, schema: Schema, edits: &mut Edits) -> Result<u64> {
        if let Some(defaults) = self.behavior.defaults.get(&ty) {
            for field in defaults.keys() {
                if schema.get(field.as_str()) != self.behavior.schemas[&ty].get(field.as_str()) {
                    return Err(fail("invalid_param", "cannot change or drop a lazy field"));
                }
            }
        }
        let v = self
            .schema_versions
            .get(&ty)
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "schema version exhausted"))?;
        edits.insert(Slot::SchemaVersion(ty.clone()), Some(Definition::Version(v)));
        edits.insert(Slot::Schema(ty), Some(Definition::Schema(schema)));
        Ok(v)
    }

    pub(super) fn migrate(
        &self,
        ty: &str,
        schema: &Schema,
        rename: &BTreeMap<String, String>,
        defaults: &Fields,
        drop: &BTreeSet<String>,
        convert: &BTreeSet<String>,
    ) -> Result<Vec<Change>> {
        let mut changes = Vec::new();
        if convert.iter().any(|k| !schema.contains_key(k)) {
            return Err(fail("invalid_param", "conversion requires a declared destination type"));
        }
        if rename.values().collect::<BTreeSet<_>>().len() != rename.len()
            || rename.iter().any(|(old, new)| drop.contains(old) || drop.contains(new))
        {
            return Err(fail("invalid_param", "ambiguous rename or drop"));
        }
        for id in self.views.types.get(ty).into_iter().flatten() {
            if let Some(clocks) = self.actors.clocks.get(id) {
                for (f, timer) in clocks {
                    if drop.contains(f)
                        || rename.contains_key(f)
                        || rename.values().any(|v| v == f)
                        || schema
                            .get(f)
                            .is_some_and(|kind| kind != "number" || matches!(timer, actors::FieldTimer::Remove(_)))
                    {
                        return Err(fail("invalid_param", "cannot change a temporal field"));
                    }
                }
            }
            let before = self.row(id).unwrap();
            let mut after = before.as_ref().clone();
            let fields = Arc::make_mut(&mut after.fields);
            for f in drop.iter().chain(rename.keys()) {
                fields.remove(f);
            }
            for (old, new) in rename {
                if let Some(v) = before.fields.get(old) {
                    if fields.insert(new, v.clone()).is_some() {
                        return Err(fail("already_exists", format!("{id}.{new} already exists")));
                    }
                }
            }
            for (f, v) in defaults {
                if !fields.contains_key(f) {
                    fields.insert(f, v.clone());
                }
            }
            for key in convert {
                if let Some(value) = fields.get_mut(key) {
                    *value = convert_value(value, &schema[key])
                        .ok_or_else(|| fail("type_error", format!("cannot convert {id}.{key} to {}", schema[key])))?;
                    check_value(value)?;
                }
            }
            if fields.len() > limits::MAX_FIELDS_PER_OBJECT {
                return Err(fail("limit_exceeded", "too many fields"));
            }
            behavior::check_schema(schema, &after, self.behavior.defaults.get(ty))?;
            if !before.same_content(&after) {
                self.actors.guard(id, None)?;
                changes.push(Change {
                    identity: id.clone(),
                    before: Some(before.into_owned()),
                    after: Some(after),
                });
            }
        }
        Ok(changes)
    }
}
