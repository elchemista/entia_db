use super::*;
use crate::value::check_name_len;
use crate::{Fields, Key};
use catalog::{Definition, Slot};
use std::cmp::Ordering as Cmp;

pub const DYNAMIC: &str = "\0dynamic";
pub const TOTAL: &str = "\0aggregate";
/// Segnaposto interno per gli aggregati di famiglia.
const FAMILY: &str = "\0family";
pub fn named(kind: &str, name: &str) -> Group {
    Group::new(kind, Key::Str(name.into()))
}

// Anche gli indici rispettano l'uguaglianza numerica di EAL (1 == 1.0).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Scalar(pub Value);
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
        order(&self.0, &b.0)
    }
}

/// Ordine totale degli indici: i tipi diversi seguono il nome del tipo. NaN
/// non è un valore salvabile e fa da estremo superiore negli intervalli.
pub(crate) fn order(a: &Value, b: &Value) -> Cmp {
    let top = |v: &Value| matches!(v, Value::Float(f) if f.is_nan());
    match (a, b) {
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        (Value::Bytes(a), Value::Bytes(b)) => a[..].cmp(&b[..]),
        (a, b) => a
            .lang_cmp(b)
            .unwrap_or_else(|| top(a).cmp(&top(b)).then_with(|| a.type_name().cmp(b.type_name()))),
    }
}

pub fn number(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

pub(super) fn cell_coordinates(x: &str, y: &str, cell: f64, r: &Record) -> Option<(i64, i64)> {
    let x = number(r.fields.get(x)?)?;
    let y = number(r.fields.get(y)?)?;
    let (cx, cy) = ((x / cell).floor(), (y / cell).floor());
    if !(cx.is_finite() && cy.is_finite()) {
        return None;
    }
    Some((cx as i64, cy as i64))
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
    rows: BTreeMap<Vec<Scalar>, Members>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ActorDef {
    pub family: Option<String>,
    pub state: Vec<String>,
    pub members: Option<String>,
    pub mailbox: Option<catalog::Policy>,
    pub lifetime: Option<crate::ast::Lifetime>,
}

struct Rule {
    group: Group,
    op: String,
    value: Value,
}

#[derive(Default)]
pub(crate) struct Views {
    pub(super) hierarchy: hierarchy::Hierarchy,
    pub(super) worlds: world::Worlds,
    pub types: HashMap<String, Members>,
    indexes: HashMap<String, BTreeMap<Vec<String>, Index>>,
    rules: HashMap<String, BTreeMap<String, Vec<Rule>>>,
    pub created: HashMap<Group, u64>,
    totals: HashMap<Group, Vec<Aggregate>>,
    /// Aggregati su ogni gruppo di una famiglia (`OVER GROUP famiglia(*)`).
    family_totals: HashMap<String, Vec<Aggregate>>,
    /// Gruppi a chiave per nome: campo e tipi.
    pub keyed: BTreeMap<String, (String, Vec<String>)>,
    /// Gruppi spaziali: nome -> (tipi, campo x, campo y, lato della cella).
    pub spatial: BTreeMap<String, (Vec<String>, String, String, f64)>,
    /// `WITHIN`: famiglia di gruppi a chiave -> tipo dell'oggetto che la contiene.
    pub within: BTreeMap<String, String>,
    /// Attori: la famiglia di gruppi a chiave che possiedono e la policy
    /// della mailbox.
    pub actors: BTreeMap<String, ActorDef>,
    /// Gruppi a chiave per tipo: `(nome, campo)`.
    keyed_by_type: HashMap<String, Vec<(String, String)>>,
    pub rows: HashMap<Identity, Record>,
    /// Righe degli aggregati calcolate per revisioni preparate ma non ancora
    /// pubblicate: la revisione successiva del lotto parte da queste, non da
    /// quelle visibili ai lettori.
    staged_rows: HashMap<Identity, Option<Record>>,
    // Il journal conserva i soli contributi modificati, anche per min/max.
    undo: Vec<AggregateUndo>,
}

impl Views {
    pub fn parent(&self, ty: &str, family: &str) -> Option<(&str, &str)> {
        self.hierarchy.parent(ty, family)
    }
    pub fn child_groups(&self, ty: &str) -> &[String] {
        self.hierarchy.children(ty)
    }
    pub fn nested(&self, ty: &str, family: &str) -> Option<(&str, Option<&str>)> {
        self.hierarchy.nested(ty, family)
    }

    /// Byte stimati degli indici, per tipo.
    pub(super) fn index_memory(&self, mut members: impl FnMut(&Members) -> usize) -> Vec<(String, usize)> {
        let mut totals = Vec::new();
        for (ty, indexes) in &self.indexes {
            let mut bytes = 0;
            for index in indexes.values() {
                bytes += memory::tree(
                    index.rows.len(),
                    std::mem::size_of::<Vec<Value>>() + std::mem::size_of::<Members>(),
                );
                for (key, rows) in &index.rows {
                    bytes += memory::BLOCK + key.len() * std::mem::size_of::<Value>() + members(rows);
                }
            }
            totals.push((ty.clone(), bytes));
        }
        totals
    }

    pub fn index_count(&self) -> usize {
        self.indexes.values().map(BTreeMap::len).sum()
    }
    pub fn index_key(fields: &[String], r: &Record) -> Option<Vec<Scalar>> {
        fields.iter().map(|f| r.fields.get(f).cloned().map(Scalar)).collect()
    }

    pub fn indexes(&self, ty: &str) -> Vec<&[String]> {
        self.indexes
            .get(ty)
            .into_iter()
            .flatten()
            .map(|(fields, _)| fields.as_slice())
            .collect()
    }

    pub fn index_set(&self, ty: &str, field: &str, value: &Value) -> Option<Option<&Members>> {
        let index = self.indexes.get(ty)?.get([field.to_owned()].as_slice())?;
        Some(index.rows.get([Scalar(value.clone())].as_slice()))
    }

    pub fn index_rows(&self, ty: &str, fields: &[String]) -> Option<&BTreeMap<Vec<Scalar>, Members>> {
        Some(&self.indexes.get(ty)?.get(fields)?.rows)
    }

    pub fn lookup(&self, ty: &str, fields: &[String], key: &[Scalar]) -> Option<Vec<Identity>> {
        let index = self.indexes.get(ty)?.get(fields)?;
        Some(index.rows.get(key).into_iter().flatten().cloned().collect())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn range(
        &self,
        ty: &str,
        fields: &[String],
        lo: Vec<Scalar>,
        hi: Vec<Scalar>,
        inclusive: (bool, bool),
        limit: usize,
        descending: bool,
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
        let ids = index.rows.range((start, end)).flat_map(|(_, ids)| ids.iter());
        Ok(if descending {
            ids.rev().take(limit).cloned().collect()
        } else {
            ids.take(limit).cloned().collect()
        })
    }

    pub fn unique(&self, ty: &str, field: &str) -> bool {
        self.indexes
            .get(ty)
            .is_some_and(|m| m.iter().any(|(fs, i)| i.unique && fs.iter().any(|f| f == field)))
    }
    pub fn index_unique(&self, ty: &str, fields: &[String]) -> Option<bool> {
        self.indexes.get(ty)?.get(fields).map(|index| index.unique)
    }

    pub fn overlay_keys(&self, changes: &[Change], keys: &mut super::overlay::UniqueKeys) {
        if self.indexes.is_empty() {
            return;
        }
        // Prima libera le vecchie chiavi, anche nel caso di scambio fra due record.
        for add in [false, true] {
            for ch in changes {
                let Some(row) = (if add { &ch.after } else { &ch.before }) else {
                    continue;
                };
                let Some(indexes) = self.indexes.get(ch.identity.ty.as_str()) else {
                    continue;
                };
                for (field, index) in indexes {
                    if !index.unique {
                        continue;
                    }
                    if let Some(value) = Self::index_key(field, row) {
                        let key = (ch.identity.ty.to_string(), field.clone(), value);
                        if add {
                            keys.insert(key, ch.identity.clone());
                        } else {
                            keys.remove(&key);
                        }
                    }
                }
            }
        }
    }

    /// Chiavi univoche di un oggetto che nel frattempo il database ha
    /// cambiato: per il fork valgono ancora.
    pub fn keep_keys(&self, id: &Identity, row: &Record, keys: &mut super::overlay::UniqueKeys) {
        for (fields, index) in self.indexes.get(id.ty.as_str()).into_iter().flatten() {
            if let (true, Some(value)) = (index.unique, Self::index_key(fields, row)) {
                keys.entry((id.ty.to_string(), fields.clone(), value))
                    .or_insert_with(|| id.clone());
            }
        }
    }

    pub fn check_overlay(&self, changes: &[Change], overlay: Option<&BatchOverlay>) -> Result<()> {
        if self.indexes.is_empty() {
            return Ok(());
        }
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
                    if index.rows.get(&k).is_some_and(|ids| {
                        ids.iter()
                            .any(|i| !touched.contains(i) && !overlay.is_some_and(|o| o.objects.contains_key(i)))
                    }) || overlay
                        .and_then(|o| o.unique.get(&(ch.identity.ty.to_string(), field.clone(), k.clone())))
                        .is_some_and(|id| !touched.contains(id))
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

    // Una modifica del solo catalogo non può ricostruire una vista esistente.
    pub(super) fn check_lazy_field(&self, ty: &str, field: &str) -> Result<()> {
        self.check_timer_key(ty, field)?;
        if self
            .indexes
            .get(ty)
            .is_some_and(|indexes| indexes.keys().any(|keys| keys.iter().any(|key| key == field)))
            || self.rules.get(ty).is_some_and(|rules| rules.contains_key(field))
            || self.worlds.uses_coordinate(ty, field)
            || self
                .spatial
                .values()
                .any(|(types, x, y, _)| (x == field || y == field) && types.iter().any(|t| t == ty))
            || self
                .totals
                .values()
                .chain(self.family_totals.values())
                .flatten()
                .any(|a| a.field.as_deref() == Some(field) || a.by.as_deref() == Some(field))
        {
            return Err(fail(
                "invalid_param",
                format!("{ty}.{field} already used by an index or view"),
            ));
        }
        Ok(())
    }

    pub fn check_timer_key(&self, ty: &str, field: &str) -> Result<()> {
        if self.worlds.uses_key(ty, field)
            || self
                .keyed_by_type
                .get(ty)
                .is_some_and(|groups| groups.iter().any(|(_, key)| key == field))
        {
            return Err(fail(
                "invalid_param",
                "a world or group key cannot be a temporary field",
            ));
        }
        Ok(())
    }

    pub fn has_keyed(&self) -> bool {
        !self.keyed_by_type.is_empty() || !self.spatial.is_empty() || !self.worlds.is_empty()
    }

    /// Cella `"cx:cy"` delle coordinate del record, se numeriche.
    pub fn spatial_group(name: &str, x: &str, y: &str, cell: f64, r: &Record) -> Option<Group> {
        let (cx, cy) = cell_coordinates(x, y, cell, r)?;
        Some(Group::new(name, Key::Str(format!("{cx}:{cy}").as_str().into())))
    }

    fn assign_spatial(&self, id: &Identity, before: Option<&Record>, r: &mut Record) {
        for (name, (types, x, y, cell)) in &self.spatial {
            if !types.iter().any(|t| t == id.ty.as_str()) {
                continue;
            }
            if r.version != 0
                && before.is_some_and(|old| {
                    old.groups == r.groups
                        && old.fields.get(x) == r.fields.get(x)
                        && old.fields.get(y) == r.fields.get(y)
                })
            {
                continue;
            }
            let want = Self::spatial_group(name, x, y, *cell, r);
            r.groups.retain(|g| g.name != name.as_str() || Some(g) == want.as_ref());
            if let Some(g) = want {
                r.groups.insert(g);
            }
        }
    }

    /// Rifiuta `JOIN`, `LEAVE` e `MOVE` espliciti su un gruppo a chiave: la
    /// sua appartenenza segue il campo.
    pub fn check_keyed(&self, id: &Identity, before: Option<&Record>, after: &Record) -> Result<()> {
        self.worlds.check(id, before, after)?;
        if before.is_some_and(|r| r.groups == after.groups) {
            return Ok(());
        }
        let family =
            |name: &str, r: &Record| -> Vec<Group> { r.groups.iter().filter(|g| g.name == name).cloned().collect() };
        for name in self.hierarchy.inherited(id.ty.as_str()) {
            if family(name, after) != before.map(|b| family(name, b)).unwrap_or_default() {
                return Err(fail(
                    "keyed_group",
                    format!(
                        "group `{name}` is inherited by {} from its container: move the container instead",
                        id.ty
                    ),
                ));
            }
        }
        for (name, (types, ..)) in &self.spatial {
            if types.iter().any(|t| t == id.ty.as_str())
                && family(name, after) != before.map(|b| family(name, b)).unwrap_or_default()
            {
                return Err(fail(
                    "keyed_group",
                    format!("spatial group `{name}` follows the coordinates of {}", id.ty),
                ));
            }
        }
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

    /// Il tipo appartiene alla famiglia, direttamente o per eredità.
    pub fn in_family(&self, ty: &str, family: &str) -> bool {
        self.keyed
            .get(family)
            .is_some_and(|(_, types)| types.iter().any(|t| t == ty))
            || self.hierarchy.parent(ty, family).is_some()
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
        self.worlds.assign(id, before, r);
        if !self.spatial.is_empty() {
            self.assign_spatial(id, before, r);
        }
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

    /// Aggiorna solo gli indici che hanno cambiato chiave. Il tipo
    /// dell'identità resta invariato durante una modifica.
    pub fn index(&mut self, id: &Identity, before: Option<&Record>, after: Option<&Record>) {
        if before.is_none() && after.is_some() {
            self.types.entry(id.ty.to_string()).or_default().insert(id.clone());
        } else if after.is_none() {
            if let Some(ids) = self.types.get_mut(id.ty.as_str()) {
                ids.remove(id);
                if ids.is_empty() {
                    self.types.remove(id.ty.as_str());
                }
            }
        }
        if let Some(indexes) = self.indexes.get_mut(id.ty.as_str()) {
            for (field, index) in indexes {
                if let (Some(a), Some(b)) = (before, after) {
                    if field.iter().all(|f| a.fields.get(f) == b.fields.get(f)) {
                        continue;
                    }
                }
                if let Some(k) = before.and_then(|r| Self::index_key(field, r)) {
                    if let Some(ids) = index.rows.get_mut(&k) {
                        ids.remove(id);
                        if ids.is_empty() {
                            index.rows.remove(&k);
                        }
                    }
                }
                if let Some(k) = after.and_then(|r| Self::index_key(field, r)) {
                    index.rows.entry(k).or_default().insert(id.clone());
                }
            }
        }
    }

    pub fn has_totals(&self) -> bool {
        !self.totals.is_empty() || !self.family_totals.is_empty()
    }

    pub fn savepoint(&self) -> usize {
        self.undo.len()
    }

    /// Evita sia la scansione del database sia l'arrotondamento che una
    /// sottrazione inversa introdurrebbe nelle somme in virgola mobile.
    pub fn rollback(&mut self, mark: usize) {
        while self.undo.len() > mark {
            match self.undo.pop().unwrap() {
                AggregateUndo::Row(id, Some(old)) => {
                    self.staged_rows.insert(id, old);
                }
                AggregateUndo::Row(id, None) => {
                    self.staged_rows.remove(&id);
                }
                AggregateUndo::Contribution {
                    group,
                    index,
                    bucket,
                    previous,
                } => {
                    let def = if group.name == FAMILY {
                        let Key::Str(name) = group.key else { unreachable!() };
                        &mut self.family_totals.get_mut(&*name).unwrap()[index]
                    } else {
                        &mut self.totals.get_mut(&group).unwrap()[index]
                    };
                    if let Some((count, integers, floats, sum, lost, extreme)) = previous {
                        let stats = def.states.entry(bucket).or_default();
                        stats.count = count;
                        stats.integers = integers;
                        stats.floats = floats;
                        stats.sum = sum;
                        stats.lost = lost;
                        if let Some((key, n)) = extreme {
                            if n == 0 {
                                stats.extrema.remove(&key);
                            } else {
                                stats.extrema.insert(key, n);
                            }
                        }
                    } else {
                        def.states.remove(&bucket);
                    }
                }
            }
        }
    }

    pub fn publish_totals(&mut self, changes: &[Change], groups: &mut HashMap<Group, Members>) {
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

    /// Aggiorna gli accumulatori con le modifiche agli oggetti e restituisce
    /// i bucket toccati.
    fn accumulate(&mut self, changes: &[Change], staging: bool) -> BTreeSet<(Group, usize, Bucket)> {
        // Chiave del gruppo nel set dei toccati: per una famiglia il nome.
        let family_mark = |name: &str| Group::new(FAMILY, Key::Str(name.into()));
        let mut touched = BTreeSet::new();
        for ch in changes {
            for (r, add) in [(ch.before.as_ref(), false), (ch.after.as_ref(), true)] {
                let Some(r) = r else { continue };
                for group in &r.groups {
                    let fixed = self.totals.get_mut(group).map(|d| (d, None));
                    let family = self
                        .family_totals
                        .get_mut(group.name.as_str())
                        .map(|d| (d, Some(&group.key)));
                    for (defs, key) in fixed.into_iter().chain(family) {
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
                            let owner = if key.is_some() {
                                family_mark(group.name.as_str())
                            } else {
                                group.clone()
                            };
                            let journal = staging.then_some((&mut self.undo, &owner, i));
                            if let Some(k) = def.apply(r, add, key, journal) {
                                touched.insert((owner, i, k));
                            }
                        }
                    }
                }
            }
        }
        touched
    }

    pub fn clear_staged(&mut self) {
        self.staged_rows.clear();
        self.undo.clear();
    }

    /// Aggiunge al registro le righe degli aggregati cambiate. Con `staging`
    /// la revisione non è ancora pubblicata: le sue righe restano nell'overlay
    /// del lotto, da cui parte la revisione successiva.
    pub fn reduce_changes(&mut self, entry: &mut LogEntry, staging: bool) {
        let touched = self.accumulate(&entry.changes, staging);
        for (group, i, bucket) in touched {
            let def = if group.name == FAMILY {
                let Key::Str(name) = &group.key else { unreachable!() };
                &self.family_totals[&**name][i]
            } else {
                &self.totals[&group][i]
            };
            let id = def.id(&bucket);
            let before = match self.staged_rows.get(&id) {
                Some(row) => row.clone(),
                None => self.rows.get(&id).cloned(),
            };
            let after = def.row(&bucket, entry.revision);
            if matches!((&before, &after), (None, None))
                || matches!((&before,&after),(Some(a),Some(b)) if a.same_content(b))
            {
                continue;
            }
            if staging {
                let old = self.staged_rows.insert(id.clone(), after.clone());
                self.undo.push(AggregateUndo::Row(id.clone(), old));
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

    pub(super) fn next_catalog(&self) -> Views {
        Views {
            keyed: self.views.keyed.clone(),
            within: self.views.within.clone(),
            actors: self.views.actors.clone(),
            worlds: self.views.worlds.clone(),
            ..Default::default()
        }
    }

    /// Compila il nuovo albero a parte. Appartenenze dirette, ereditate e
    /// vincoli di proprietà devono entrare nella stessa revisione.
    pub(super) fn stage_groups(
        &self,
        groups: Vec<crate::ast::KeyedDecl>,
        worlds: Vec<crate::ast::WorldDecl>,
        actors: &[crate::ast::ActorDecl],
    ) -> Result<(Vec<Change>, Edits, hierarchy::Hierarchy)> {
        self.validate_keyed(&groups)?;
        let mut next = self.next_catalog();
        let mut edits = Edits::new();
        let affected = next.worlds.stage(self, worlds, &mut edits)?;
        for d in groups {
            if next.worlds.contains(&d.name) {
                return Err(fail("already_exists", format!("`{}` is a world", d.name)));
            }
            if next.within.get(&d.name) != d.within.as_ref() {
                if let Some(parent) = &d.within {
                    next.within.insert(d.name.clone(), parent.clone());
                } else {
                    next.within.remove(&d.name);
                }
                edits.insert(Slot::Within(d.name.clone()), d.within.map(Definition::Within));
            }
            if next
                .keyed
                .get(&d.name)
                .is_some_and(|(field, types)| *field == d.field && *types == d.types)
            {
                continue;
            }
            next.keyed.insert(d.name.clone(), (d.field.clone(), d.types.clone()));
            edits.insert(
                Slot::Keyed(d.name),
                Some(Definition::Keyed {
                    field: d.field,
                    types: d.types,
                }),
            );
        }
        next.hierarchy = hierarchy::Hierarchy::build(&next.keyed, &next.within)?;
        self.stage_actors(actors, &mut next, &mut edits)?;
        let mut changes = Vec::new();
        if edits.is_empty() {
            return Ok((changes, edits, next.hierarchy));
        }
        for (name, (field, types)) in &next.keyed {
            for ty in types {
                next.keyed_by_type
                    .entry(ty.clone())
                    .or_default()
                    .push((name.clone(), field.clone()));
            }
        }
        let rev = self
            .revision
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        let regroup = edits.keys().any(|slot| !matches!(slot, Slot::World(_)));
        for (ty, ids) in &self.views.types {
            if !affected.contains(ty)
                && (!regroup || (!self.views.keyed_by_type.contains_key(ty) && !next.keyed_by_type.contains_key(ty)))
            {
                continue;
            }
            for id in ids {
                let current = self.row(id).unwrap();
                let current = current.as_ref();
                if let Some(clocks) = self.actors.clocks.get(id) {
                    for (field, timer) in clocks {
                        if matches!(timer, actors::FieldTimer::Remove(_)) {
                            next.check_timer_key(ty, field)?;
                        }
                    }
                }
                let mut after = current.clone();
                after
                    .groups
                    .retain(|group| !self.views.in_family(ty, &group.name) || next.in_family(ty, &group.name));
                next.assign_keyed(id, &mut after);
                if affected.contains(ty) {
                    self.views.worlds.clear(ty, &mut after);
                    next.worlds.require_keys(id, &after)?;
                    next.worlds.assign(id, None, &mut after);
                }
                after.version = rev;
                changes.push(Change {
                    identity: id.clone(),
                    before: Some(current.clone()),
                    after: Some(after),
                });
            }
        }
        next.hierarchy.propagate(&self.view(), &mut changes, rev)?;
        for change in &changes {
            let before = change.before.as_ref().unwrap();
            let after = change.after.as_ref().unwrap();
            let old = self.views.owner(&change.identity, before)?;
            let new = next.owner(&change.identity, after)?;
            if old != new || after.groups != before.groups {
                self.actors.guard(&change.identity, None)?;
                for owner in old.iter().chain(&new) {
                    self.actors.guard(owner, None)?;
                }
            }
        }
        changes.retain(|ch| ch.before.as_ref().map(|r| &r.groups) != ch.after.as_ref().map(|r| &r.groups));
        Ok((changes, edits, next.hierarchy))
    }

    /// Valida i gruppi spaziali, anche contro le famiglie `keyed` dichiarate
    /// nello stesso testo.
    pub(super) fn check_spatial(&self, decls: &[crate::ast::SpatialDecl], keyed: &BTreeSet<String>) -> Result<()> {
        for d in decls {
            check_name_len(&d.name, "group")?;
            for name in d.types.iter().chain([&d.x, &d.y]) {
                check_name_len(name, "name")?;
            }
            if self.views.keyed.contains_key(&d.name)
                || keyed.contains(&d.name)
                || d.types.is_empty()
                || !(d.cell.is_finite() && d.cell > 0.0)
            {
                return Err(fail("invalid_param", format!("invalid spatial group `{}`", d.name)));
            }
        }
        Ok(())
    }

    /// Installa o ridefinisce i gruppi spaziali. Gli oggetti esistenti
    /// entrano nella loro cella nello stesso commit.
    pub(super) fn define_spatial(&mut self, decls: Vec<crate::ast::SpatialDecl>) -> Result<Outcome> {
        let mut edits = Edits::new();
        let mut rows: BTreeMap<Identity, Record> = BTreeMap::new();
        self.check_spatial(&decls, &BTreeSet::new())?;
        for d in decls {
            let def = (d.types.clone(), d.x.clone(), d.y.clone(), d.cell);
            let old = self.views.spatial.get(&d.name).cloned();
            if old.as_ref() == Some(&def) {
                continue;
            }
            let old_types = old.map(|o| o.0).unwrap_or_default();
            for ty in old_types.iter().chain(&d.types) {
                for id in self.views.types.get(ty).into_iter().flatten() {
                    let r = rows
                        .entry(id.clone())
                        .or_insert_with(|| self.row(id).unwrap().into_owned());
                    r.groups.retain(|g| g.name != d.name.as_str());
                    if d.types.contains(ty) {
                        if let Some(g) = Views::spatial_group(&d.name, &d.x, &d.y, d.cell, r) {
                            r.groups.insert(g);
                        }
                    }
                }
            }
            edits.insert(
                Slot::Spatial(d.name),
                Some(Definition::Spatial {
                    types: d.types,
                    x: d.x,
                    y: d.y,
                    cell: d.cell,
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
                    before: self.row(&id).map(|r| r.into_owned()),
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
            (Slot::Spatial(name), Definition::Spatial { types, x, y, cell }) => {
                self.views.spatial.insert(name, (types, x, y, cell));
            }
            (Slot::Index(ty, field), def @ Definition::Index { .. }) => {
                self.install_view(Slot::Composite(ty, vec![field]), def);
            }
            (Slot::Composite(ty, field), Definition::Index { unique }) => {
                let mut index = Index {
                    unique,
                    ..Index::default()
                };
                for id in self.views.types.get(&ty).into_iter().flatten() {
                    if let Some(k) = Views::index_key(&field, &self.row(id).unwrap()) {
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
                    if r.fields
                        .get(&field)
                        .or_else(|| self.behavior.defaults.get(&ty)?.get(&field))
                        .is_some_and(|v| matches(v, &op, &value))
                    {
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
                self.views.keyed.insert(name, (field, types));
            }
            (Slot::Aggregate(name), Definition::Aggregate { group, op, field, by }) => {
                let mut def = Aggregate::new(name, op, field, by, false);
                for id in self.groups.get(&group).into_iter().flatten() {
                    def.apply(&self.row(id).unwrap(), true, None, None);
                }
                self.publish_aggregate(&def);
                self.views.totals.entry(group).or_default().push(def);
            }
            (Slot::Aggregate(name), Definition::FamilyAggregate { family, op, field, by }) => {
                let mut def = Aggregate::new(name, op, field, by, true);
                for (group, ids) in self.groups.iter().filter(|(g, _)| g.name == family.as_str()) {
                    for id in ids {
                        def.apply(&self.row(id).unwrap(), true, Some(&group.key), None);
                    }
                }
                self.publish_aggregate(&def);
                self.views.family_totals.entry(family).or_default().push(def);
            }
            _ => unreachable!("validated view definition"),
        }
    }
}

/// Bucket di un aggregato: chiave del gruppo (solo per una famiglia) e
/// chiave di `BY`.
type Bucket = (Option<Key>, Option<Key>);

type PriorStats = (i64, i128, i64, f64, f64, Option<(Scalar, usize)>);
enum AggregateUndo {
    Row(Identity, Option<Option<Record>>),
    Contribution {
        group: Group,
        index: usize,
        bucket: Bucket,
        previous: Option<PriorStats>,
    },
}

struct Aggregate {
    name: String,
    op: String,
    field: Option<String>,
    by: Option<String>,
    /// Un aggregato per ogni gruppo di una famiglia.
    family: bool,
    states: BTreeMap<Bucket, Stats>,
}

/// Le somme float si tengono divise per 2^64. La scala è una potenza di due,
/// quindi non cambia gli arrotondamenti (salvo valori sotto 1e-288), e una
/// somma temporaneamente oltre il massimo torna esatta quando rientra.
const SCALE: f64 = 1.0 / 18_446_744_073_709_551_616.0;

#[derive(Default)]
struct Stats {
    count: i64,
    integers: i128,
    floats: i64,
    sum: f64,
    /// Parte persa dagli arrotondamenti (Neumaier): togliere un valore
    /// grande non deve cancellare i piccoli rimasti.
    lost: f64,
    extrema: BTreeMap<Scalar, usize>,
}

impl Database {
    /// Valida un aggregato e ne prepara la definizione per il catalogo.
    pub(super) fn aggregate_definition(&self, d: crate::ast::AggregateDecl) -> Result<(Slot, Definition)> {
        use crate::ast::AggregateOver;
        if !matches!(d.op.as_str(), "count" | "sum" | "min" | "max" | "avg") || (d.op != "count" && d.field.is_none()) {
            return Err(fail("invalid_param", "invalid aggregate"));
        }
        if self.views.created.contains_key(&named(TOTAL, &d.name)) {
            return Err(fail("already_exists", "aggregate exists"));
        }
        let def = match d.over {
            AggregateOver::Group(group) => {
                if group.name == TOTAL {
                    return Err(fail("invalid_param", "invalid aggregate"));
                }
                self.view_revision(&crate::subscription::Selector::Group {
                    group: group.clone(),
                    ty: None,
                })?;
                Definition::Aggregate {
                    group,
                    op: d.op,
                    field: d.field,
                    by: d.by,
                }
            }
            AggregateOver::Family(family) => {
                check_name_len(&family, "group")?;
                if family.is_empty() || family.starts_with('\0') {
                    return Err(fail("invalid_param", "invalid aggregate family"));
                }
                Definition::FamilyAggregate {
                    family,
                    op: d.op,
                    field: d.field,
                    by: d.by,
                }
            }
        };
        Ok((Slot::Aggregate(d.name), def))
    }

    fn publish_aggregate(&mut self, def: &Aggregate) {
        let key = named(TOTAL, &def.name);
        self.views.created.insert(key.clone(), self.revision);
        for bucket in def.states.keys() {
            let id = def.id(bucket);
            self.groups.entry(key.clone()).or_default().insert(id.clone());
            self.views.rows.insert(id, def.row(bucket, self.revision).unwrap());
        }
    }
}

impl Aggregate {
    fn new(name: String, op: String, field: Option<String>, by: Option<String>, family: bool) -> Self {
        let mut def = Aggregate {
            name,
            op,
            field,
            by,
            family,
            states: BTreeMap::new(),
        };
        def.reset();
        def
    }

    /// Un aggregato semplice senza `BY` ha sempre la sua riga, anche vuota.
    fn reset(&mut self) {
        self.states.clear();
        if self.by.is_none() && !self.family {
            self.states.insert((None, None), Stats::default());
        }
    }

    fn id(&self, bucket: &Bucket) -> Identity {
        match bucket {
            (None, None) => Identity::new(TOTAL, Key::Str(self.name.as_str().into())),
            (None, Some(k)) | (Some(k), None) => Identity::new(format!("{TOTAL}\0{}", self.name), k.clone()),
            (Some(g), Some(k)) => Identity::new(
                format!("{TOTAL}\0{}", self.name),
                Key::Str(format!("{g}/{k}").as_str().into()),
            ),
        }
    }

    fn apply(
        &mut self,
        r: &Record,
        add: bool,
        group: Option<&Key>,
        journal: Option<(&mut Vec<AggregateUndo>, &Group, usize)>,
    ) -> Option<Bucket> {
        let by = match &self.by {
            Some(by) => Some(Key::from_value(r.fields.get(by)?).ok()?),
            None => None,
        };
        let bucket = (group.cloned(), by);
        let v = if let Some(field) = &self.field {
            let x = r.fields.get(field)?;
            if self.op != "count" {
                number(x)?;
            }
            x.clone()
        } else {
            Value::Int(1)
        };
        if let Some((undo, group, index)) = journal {
            let previous = self.states.get(&bucket).map(|s| {
                let extreme = matches!(self.op.as_str(), "min" | "max").then(|| {
                    let key = Scalar(v.clone());
                    let count = s.extrema.get(&key).copied().unwrap_or_default();
                    (key, count)
                });
                (s.count, s.integers, s.floats, s.sum, s.lost, extreme)
            });
            undo.push(AggregateUndo::Contribution {
                group: group.clone(),
                index,
                bucket: bucket.clone(),
                previous,
            });
        }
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
                    let x = x * sign as f64 * SCALE;
                    let total = s.sum + x;
                    s.lost += if s.sum.abs() >= x.abs() {
                        (s.sum - total) + x
                    } else {
                        (x - total) + s.sum
                    };
                    s.sum = total;
                    if s.floats == 0 {
                        (s.sum, s.lost) = (0.0, 0.0);
                    }
                }
                _ => {}
            },
            _ => {}
        }
        if bucket != (None, None) && s.count == 0 {
            self.states.remove(&bucket);
        }
        Some(bucket)
    }

    fn row(&self, bucket: &Bucket, version: u64) -> Option<Record> {
        let s = self.states.get(bucket)?;
        let sum = s.integers as f64 * SCALE + (s.sum + s.lost);
        let value = match self.op.as_str() {
            "count" => Value::Int(s.count),
            "sum" if s.floats == 0 && i64::try_from(s.integers).is_ok() => Value::Int(s.integers as i64),
            "sum" => Value::Float(sum / SCALE),
            "avg" if s.count > 0 => Value::Float(sum / s.count as f64 / SCALE),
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
        if let Some(g) = &bucket.0 {
            fields.insert("group", g.to_value());
        }
        if let Some(k) = &bucket.1 {
            fields.insert("key", k.to_value());
        }
        Some(Record {
            fields: Arc::new(fields),
            groups: crate::value::Groups::from([named(TOTAL, &self.name)]),
            version,
        })
    }
}
