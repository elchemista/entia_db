use super::*;
use crate::value::check_name_len;
use crate::{Fields, Key};
use catalog::{Definition, Slot};
use std::cmp::Ordering as Cmp;

pub const DYNAMIC: &str = "\0dynamic";
pub const TOTAL: &str = "\0aggregate";
pub fn named(kind: &str, name: &str) -> Group {
    Group::new(kind, Key::Str(name.into()))
}

// Anche gli indici rispettano l'uguaglianza numerica di EAL (1 == 1.0).
#[derive(Debug, Clone)]
pub(super) struct Scalar(pub Value);
impl PartialEq for Scalar {
    fn eq(&self, b: &Self) -> bool {
        self.cmp(b) == Cmp::Equal
    }
}
impl Eq for Scalar {}
impl PartialOrd for Scalar {
    fn partial_cmp(&self, b: &Self) -> Option<Cmp> {
        Some(self.cmp(b))
    }
}
impl Ord for Scalar {
    fn cmp(&self, b: &Self) -> Cmp {
        match (&self.0, &b.0) {
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Bytes(a), Value::Bytes(b)) => a[..].cmp(&b[..]),
            (a, b) => a.lang_cmp(b).unwrap_or_else(|| a.type_name().cmp(b.type_name())),
        }
    }
}

pub fn number(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

pub fn matches(v: &Value, op: &str, rhs: &Value) -> bool {
    match op {
        "eq" => v.lang_eq(rhs),
        "ne" => !v.lang_eq(rhs),
        "lt" => v.lang_cmp(rhs).is_some_and(Cmp::is_lt),
        "le" => v.lang_cmp(rhs).is_some_and(Cmp::is_le),
        "gt" => v.lang_cmp(rhs).is_some_and(Cmp::is_gt),
        "ge" => v.lang_cmp(rhs).is_some_and(Cmp::is_ge),
        _ => false,
    }
}

#[derive(Default)]
struct Index {
    unique: bool,
    rows: BTreeMap<Vec<Scalar>, BTreeSet<Identity>>,
}

struct Rule {
    group: Group,
    op: String,
    value: Value,
}

#[derive(Default)]
pub(super) struct Views {
    pub types: HashMap<String, BTreeSet<Identity>>,
    indexes: HashMap<String, BTreeMap<Vec<String>, Index>>,
    rules: HashMap<String, BTreeMap<String, Vec<Rule>>>,
    pub created: HashMap<Group, u64>,
    totals: HashMap<Group, Vec<Aggregate>>,
    /// Gruppi a chiave per nome: campo e tipi.
    pub keyed: BTreeMap<String, (String, Vec<String>)>,
    /// Gruppi a chiave per tipo: `(nome, campo)`.
    keyed_by_type: HashMap<String, Vec<(String, String)>>,
    pub rows: HashMap<Identity, Record>,
}

impl Views {
    pub fn index_count(&self) -> usize {
        self.indexes.values().map(BTreeMap::len).sum()
    }
    pub fn index_key(fields: &[String], r: &Record) -> Option<Vec<Scalar>> {
        fields.iter().map(|f| r.fields.get(f).cloned().map(Scalar)).collect()
    }

    pub fn index_set(&self, ty: &str, field: &str, value: &Value) -> Option<Option<&BTreeSet<Identity>>> {
        let index = self.indexes.get(ty)?.get([field.to_owned()].as_slice())?;
        Some(index.rows.get([Scalar(value.clone())].as_slice()))
    }

    pub fn lookup(&self, ty: &str, fields: &[String], key: &[Scalar]) -> Option<Vec<Identity>> {
        let index = self.indexes.get(ty)?.get(fields)?;
        Some(index.rows.get(key).into_iter().flatten().cloned().collect())
    }

    pub fn range(
        &self,
        ty: &str,
        fields: &[String],
        lo: Vec<Scalar>,
        hi: Vec<Scalar>,
        inclusive: (bool, bool),
    ) -> Result<Vec<Identity>> {
        use std::ops::Bound::{Excluded, Included};
        let index = self
            .indexes
            .get(ty)
            .and_then(|i| i.get(fields))
            .ok_or_else(|| fail("not_found", "index does not exist"))?;
        if lo > hi
            || lo
                .iter()
                .zip(&hi)
                .any(|(a, b)| a.0.lang_cmp(&b.0).is_none() && a.0.type_name() != b.0.type_name())
        {
            return Err(fail("invalid_param", "range bounds must be ordered and comparable"));
        }
        if lo == hi && inclusive != (true, true) {
            return Ok(Vec::new());
        }
        let start = if inclusive.0 { Included(lo) } else { Excluded(lo) };
        let end = if inclusive.1 { Included(hi) } else { Excluded(hi) };
        Ok(index
            .rows
            .range((start, end))
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect())
    }

    pub fn unique(&self, ty: &str, field: &str) -> bool {
        self.indexes
            .get(ty)
            .is_some_and(|m| m.iter().any(|(fs, i)| i.unique && fs.iter().any(|f| f == field)))
    }
    pub fn index_unique(&self, ty: &str, fields: &[String]) -> Option<bool> {
        self.indexes.get(ty)?.get(fields).map(|index| index.unique)
    }

    pub fn check(&self, changes: &[Change]) -> Result<()> {
        // Verifica lo stato finale del batch, permettendo lo scambio di due chiavi.
        let mut touched = BTreeSet::new();
        let mut inserted = BTreeSet::new();
        for ch in changes {
            touched.insert(&ch.identity);
        }
        for ch in changes {
            let Some(after) = &ch.after else { continue };
            let Some(indexes) = self.indexes.get(ch.identity.ty.as_str()) else {
                continue;
            };
            for (field, index) in indexes {
                if !index.unique {
                    continue;
                }
                if let Some(k) = Self::index_key(field, after) {
                    if index
                        .rows
                        .get(&k)
                        .is_some_and(|ids| ids.iter().any(|i| !touched.contains(i)))
                        || !inserted.insert((&ch.identity.ty, field, k))
                    {
                        return Err(fail(
                            "unique_conflict",
                            format!("duplicate {}.{}", ch.identity.ty, field.join(",")),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    pub fn between(&self, ty: &str, field: &str, lo: f64, hi: f64) -> Option<Vec<Identity>> {
        let index = self.indexes.get(ty)?.get([field.to_owned()].as_slice())?;
        let mut ids: Vec<_> = index
            .rows
            .range(vec![Scalar(Value::Float(lo))]..=vec![Scalar(Value::Float(hi))])
            .flat_map(|(_, matches)| matches.iter().cloned())
            .collect();
        ids.sort();
        Some(ids)
    }

    /// Gruppo a chiave atteso: nessuno se il campo manca o non è una chiave.
    fn keyed_group(name: &str, field: &str, r: &Record) -> Option<Group> {
        let key = Key::from_value(r.fields.get(field)?).ok()?;
        Some(Group::new(name, key))
    }

    pub fn has_keyed(&self) -> bool {
        !self.keyed_by_type.is_empty()
    }

    /// Rifiuta `JOIN`, `LEAVE` e `MOVE` espliciti su un gruppo a chiave: la
    /// sua appartenenza segue il campo.
    pub fn check_keyed(&self, id: &Identity, before: Option<&Record>, after: &Record) -> Result<()> {
        let Some(keyed) = self.keyed_by_type.get(id.ty.as_str()) else {
            return Ok(());
        };
        for (name, field) in keyed {
            let family =
                |r: &Record| -> Vec<Group> { r.groups.iter().filter(|g| g.name == name.as_str()).cloned().collect() };
            if family(after) != before.map(family).unwrap_or_default() {
                return Err(fail(
                    "keyed_group",
                    format!("group `{name}` follows {}.{field}: change the field instead", id.ty),
                ));
            }
        }
        Ok(())
    }

    /// Ricalcola le appartenenze a chiave di un record.
    fn assign_keyed(&self, id: &Identity, r: &mut Record) {
        let Some(keyed) = self.keyed_by_type.get(id.ty.as_str()) else {
            return;
        };
        for (name, field) in keyed {
            let want = Self::keyed_group(name, field, r);
            if r.groups
                .iter()
                .any(|g| g.name == name.as_str() && Some(g) != want.as_ref())
            {
                r.groups.retain(|g| g.name != name.as_str() || Some(g) == want.as_ref());
            }
            if let Some(g) = want {
                r.groups.insert(g);
            }
        }
    }

    pub fn classify(&self, id: &Identity, before: Option<&Record>, r: &mut Record) {
        self.assign_keyed(id, r);
        if let Some(fields) = self.rules.get(id.ty.as_str()) {
            for (field, rules) in fields {
                let v = r.fields.get(field);
                if r.version != 0 && before.is_some_and(|old| old.fields.get(field) == v) {
                    continue;
                }
                for rule in rules {
                    if v.is_some_and(|v| matches(v, &rule.op, &rule.value)) {
                        r.groups.insert(rule.group.clone());
                    } else {
                        r.groups.remove(&rule.group);
                    }
                }
            }
        }
    }

    pub fn index(&mut self, id: &Identity, r: &Record, add: bool) {
        if add {
            self.types.entry(id.ty.to_string()).or_default().insert(id.clone());
        } else if let Some(ids) = self.types.get_mut(id.ty.as_str()) {
            ids.remove(id);
            if ids.is_empty() {
                self.types.remove(id.ty.as_str());
            }
        }
        if let Some(indexes) = self.indexes.get_mut(id.ty.as_str()) {
            for (field, index) in indexes {
                if let Some(k) = Self::index_key(field, r) {
                    if add {
                        index.rows.entry(k).or_default().insert(id.clone());
                    } else if let Some(ids) = index.rows.get_mut(&k) {
                        ids.remove(id);
                        if ids.is_empty() {
                            index.rows.remove(&k);
                        }
                    }
                }
            }
        }
    }

    pub fn has_totals(&self) -> bool {
        !self.totals.is_empty()
    }

    // Solo in caso di commit fallito: ripristina le statistiche dai dati
    // confermati. Le righe visibili e le appartenenze non sono ancora cambiate.
    pub fn rebuild_totals(&mut self, objects: &HashMap<Identity, Record>, groups: &HashMap<Group, BTreeSet<Identity>>) {
        for (group, defs) in &mut self.totals {
            for def in defs {
                def.states.clear();
                if def.by.is_none() {
                    def.states.insert(None, Stats::default());
                }
                for id in groups.get(group).into_iter().flatten() {
                    def.apply(&objects[id], true);
                }
            }
        }
    }

    pub fn publish_totals(&mut self, changes: &[Change], groups: &mut HashMap<Group, BTreeSet<Identity>>) {
        for ch in changes {
            let id = &ch.identity;
            if let Some(after) = &ch.after {
                for key in &after.groups {
                    groups.entry(key.clone()).or_default().insert(id.clone());
                }
                self.rows.insert(id.clone(), after.clone());
            } else if let Some(old) = self.rows.remove(id) {
                for key in &old.groups {
                    if let Some(set) = groups.get_mut(key) {
                        set.remove(id);
                    }
                }
            }
        }
    }

    pub fn reduce_changes(&mut self, entry: &mut LogEntry) {
        let mut touched = BTreeSet::new();
        for ch in &entry.changes {
            for (r, add) in [(ch.before.as_ref(), false), (ch.after.as_ref(), true)] {
                let Some(r) = r else { continue };
                for group in &r.groups {
                    if let Some(defs) = self.totals.get_mut(group) {
                        for (i, def) in defs.iter_mut().enumerate() {
                            if let (Some(a), Some(b)) = (&ch.before, &ch.after) {
                                if a.groups.contains(group)
                                    && b.groups.contains(group)
                                    && def
                                        .field
                                        .iter()
                                        .chain(&def.by)
                                        .all(|f| a.fields.get(f) == b.fields.get(f))
                                {
                                    continue;
                                }
                            }
                            if let Some(k) = def.apply(r, add) {
                                touched.insert((group.clone(), i, k));
                            }
                        }
                    }
                }
            }
        }
        for (group, i, bucket) in touched {
            let def = &self.totals[&group][i];
            let id = def.id(&bucket);
            let before = self.rows.get(&id).cloned();
            let after = def.row(&bucket, entry.revision);
            if matches!((&before, &after), (None, None))
                || matches!((&before,&after),(Some(a),Some(b)) if a.same_content(b))
            {
                continue;
            }
            entry.changes.push(Change {
                identity: id,
                before,
                after,
            });
        }
    }
}

impl Database {
    /// Rifiuta nomi ripetuti, tipi ripetuti e nomi non validi.
    pub(super) fn validate_keyed(&self, decls: &[crate::ast::KeyedDecl]) -> Result<()> {
        let mut names = BTreeSet::new();
        for d in decls {
            check_name_len(&d.name, "group")?;
            check_name_len(&d.field, "field")?;
            if d.name.starts_with('\0') || d.name.is_empty() || d.field.is_empty() || d.types.is_empty() {
                return Err(fail("invalid_param", "a keyed group needs a name, a field and types"));
            }
            if !names.insert(d.name.as_str()) {
                return Err(fail("duplicate_argument", format!("group `{}` declared twice", d.name)));
            }
            let mut types = BTreeSet::new();
            for ty in &d.types {
                check_name_len(ty, "type")?;
                if !types.insert(ty) {
                    return Err(fail("duplicate_argument", format!("type `{ty}` listed twice")));
                }
            }
        }
        Ok(())
    }

    /// Installa o ridefinisce i gruppi a chiave. Gli oggetti esistenti
    /// entrano, cambiano o lasciano i loro gruppi nello stesso commit, come
    /// per una scrittura qualsiasi. Una dichiarazione identica non fa nulla.
    pub(super) fn define_keyed(&mut self, decls: Vec<crate::ast::KeyedDecl>) -> Result<Outcome> {
        self.validate_keyed(&decls)?;
        let mut edits = Edits::new();
        let mut rows: BTreeMap<Identity, Record> = BTreeMap::new();
        for d in decls {
            let old = match self.views.keyed.get(&d.name) {
                Some((field, types)) if *field == d.field && *types == d.types => continue,
                Some((_, types)) => types.clone(),
                None => Vec::new(),
            };
            for ty in old.iter().chain(&d.types) {
                let keyed = d.types.contains(ty);
                for id in self.views.types.get(ty).into_iter().flatten() {
                    let r = rows.entry(id.clone()).or_insert_with(|| self.objects[id].clone());
                    r.groups.retain(|g| g.name != d.name.as_str());
                    if let Some(g) = keyed.then(|| Views::keyed_group(&d.name, &d.field, r)).flatten() {
                        r.groups.insert(g);
                    }
                }
            }
            edits.insert(
                Slot::Keyed(d.name),
                Some(Definition::Keyed {
                    field: d.field,
                    types: d.types,
                }),
            );
        }
        if edits.is_empty() {
            return Ok(Outcome {
                output: Output::None,
                revision: self.revision,
                committed: false,
                notifications: Vec::new(),
            });
        }
        // Versione già assegnata: il commit non ricontrolla queste
        // appartenenze con la definizione precedente.
        let new_rev = self
            .revision
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        let changes = rows
            .into_iter()
            .filter(|(id, r)| self.objects[id].groups != r.groups)
            .map(|(id, mut after)| {
                after.version = new_rev;
                Change {
                    before: self.objects.get(&id).cloned(),
                    identity: id,
                    after: Some(after),
                }
            })
            .collect();
        self.commit(
            changes,
            Vec::new(),
            edits,
            Output::None,
            persistence::CommitKind::Strongest,
        )
    }

    pub(super) fn install_view(&mut self, slot: Slot, def: Definition) {
        match (slot, def) {
            (Slot::Index(ty, field), def @ Definition::Index { .. }) => {
                self.install_view(Slot::Composite(ty, vec![field]), def);
            }
            (Slot::Composite(ty, field), Definition::Index { unique }) => {
                let mut index = Index {
                    unique,
                    ..Index::default()
                };
                for id in self.views.types.get(&ty).into_iter().flatten() {
                    if let Some(k) = Views::index_key(&field, &self.objects[id]) {
                        index.rows.entry(k).or_default().insert(id.clone());
                    }
                }
                self.views.indexes.entry(ty).or_default().insert(field, index);
            }
            (Slot::Dynamic(name), Definition::Dynamic { ty, op, field, value }) => {
                let group = named(DYNAMIC, &name);
                self.views.created.insert(group.clone(), self.revision);
                for id in self.views.types.get(&ty).into_iter().flatten() {
                    let r = self.objects.get_mut(id).unwrap();
                    if r.fields.get(&field).is_some_and(|v| matches(v, &op, &value)) {
                        self.groups.entry(group.clone()).or_default().insert(id.clone());
                        r.groups.insert(group.clone());
                    }
                }
                self.views
                    .rules
                    .entry(ty)
                    .or_default()
                    .entry(field)
                    .or_default()
                    .push(Rule { group, op, value });
            }
            (Slot::Keyed(name), Definition::Keyed { field, types }) => {
                for entries in self.views.keyed_by_type.values_mut() {
                    entries.retain(|(n, _)| *n != name);
                }
                self.views.keyed_by_type.retain(|_, entries| !entries.is_empty());
                for ty in &types {
                    self.views
                        .keyed_by_type
                        .entry(ty.clone())
                        .or_default()
                        .push((name.clone(), field.clone()));
                }
                // Le appartenenze sono già nei record salvati o nelle
                // modifiche dello stesso commit: qui si allinea solo la RAM.
                for ty in &types {
                    let ids: Vec<Identity> = self.views.types.get(ty).into_iter().flatten().cloned().collect();
                    for id in ids {
                        let r = self.objects.get_mut(&id).unwrap();
                        let old = r.groups.clone();
                        self.views.assign_keyed(&id, r);
                        if r.groups != old {
                            for g in old.iter() {
                                if let Some(set) = self.groups.get_mut(g) {
                                    set.remove(&id);
                                    if set.is_empty() {
                                        self.groups.remove(g);
                                    }
                                }
                            }
                            for g in r.groups.iter() {
                                self.groups.entry(g.clone()).or_default().insert(id.clone());
                            }
                        }
                    }
                }
                self.views.keyed.insert(name, (field, types));
            }
            (Slot::Aggregate(name), Definition::Aggregate { group, op, field, by }) => {
                let key = named(TOTAL, &name);
                self.views.created.insert(key.clone(), self.revision);
                let mut def = Aggregate {
                    name,
                    op,
                    field,
                    by,
                    states: BTreeMap::new(),
                };
                if def.by.is_none() {
                    def.states.insert(None, Stats::default());
                }
                for id in self.groups.get(&group).into_iter().flatten() {
                    def.apply(&self.objects[id], true);
                }
                for bucket in def.states.keys() {
                    let id = def.id(bucket);
                    self.groups.entry(key.clone()).or_default().insert(id.clone());
                    self.views.rows.insert(id, def.row(bucket, self.revision).unwrap());
                }
                self.views.totals.entry(group).or_default().push(def);
            }
            _ => unreachable!("validated view definition"),
        }
    }
}

struct Aggregate {
    name: String,
    op: String,
    field: Option<String>,
    by: Option<String>,
    states: BTreeMap<Option<Key>, Stats>,
}

#[derive(Default)]
struct Stats {
    count: i64,
    integers: i128,
    floats: i64,
    sum: f64,
    extrema: BTreeMap<Scalar, usize>,
}

impl Aggregate {
    fn id(&self, key: &Option<Key>) -> Identity {
        match key {
            None => Identity::new(TOTAL, Key::Str(self.name.as_str().into())),
            Some(k) => Identity::new(format!("{TOTAL}\0{}", self.name), k.clone()),
        }
    }

    fn apply(&mut self, r: &Record, add: bool) -> Option<Option<Key>> {
        let bucket = match &self.by {
            Some(by) => Some(Key::from_value(r.fields.get(by)?).ok()?),
            None => None,
        };
        let v = if let Some(field) = &self.field {
            let x = r.fields.get(field)?;
            if self.op != "count" {
                number(x)?;
            }
            x.clone()
        } else {
            Value::Int(1)
        };
        let s = self.states.entry(bucket.clone()).or_default();
        let sign = if add { 1 } else { -1 };
        s.count += sign;
        match self.op.as_str() {
            "min" | "max" => {
                let k = Scalar(v);
                if add {
                    *s.extrema.entry(k).or_default() += 1;
                } else if let Some(n) = s.extrema.get_mut(&k) {
                    *n -= 1;
                    if *n == 0 {
                        s.extrema.remove(&k);
                    }
                }
            }
            "sum" | "avg" => match v {
                Value::Int(i) => s.integers += i as i128 * sign as i128,
                Value::Float(x) => {
                    s.floats += sign;
                    s.sum += x * sign as f64;
                    if s.floats == 0 {
                        s.sum = 0.0;
                    }
                }
                _ => {}
            },
            _ => {}
        }
        if bucket.is_some() && s.count == 0 {
            self.states.remove(&bucket);
        }
        Some(bucket)
    }

    fn row(&self, bucket: &Option<Key>, version: u64) -> Option<Record> {
        let s = self.states.get(bucket)?;
        let sum = s.integers as f64 + s.sum;
        let value = match self.op.as_str() {
            "count" => Value::Int(s.count),
            "sum" if s.floats == 0 && i64::try_from(s.integers).is_ok() => Value::Int(s.integers as i64),
            "sum" => Value::Float(sum),
            "avg" if s.count > 0 => Value::Float(sum / s.count as f64),
            "min" => s
                .extrema
                .first_key_value()
                .map(|(k, _)| k.0.clone())
                .unwrap_or(Value::Null),
            "max" => s
                .extrema
                .last_key_value()
                .map(|(k, _)| k.0.clone())
                .unwrap_or(Value::Null),
            _ => Value::Null,
        };
        let mut fields = Fields::new();
        fields.insert(
            "value",
            if check_value(&value).is_ok() {
                value
            } else {
                Value::Null
            },
        );
        if let Some(k) = bucket {
            fields.insert("key", k.to_value());
        }
        Some(Record {
            fields: Arc::new(fields),
            groups: crate::value::Groups::from([named(TOTAL, &self.name)]),
            version,
        })
    }
}
