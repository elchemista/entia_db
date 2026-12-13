use super::*;
use views::Scalar;

// Una chiave primaria di instradamento (tipo, identità o gruppo), seguita
// da campo e valore per i predicati di uguaglianza.
#[derive(Default)]
pub(super) struct Watchers {
    all: BTreeSet<u64>,
    filters: HashMap<String, BTreeMap<Scalar, BTreeSet<u64>>>,
}

impl Watchers {
    pub fn insert(&mut self, sub: &Subscription) {
        if let Some((field, v)) = &sub.spec.filter {
            self.filters
                .entry(field.clone())
                .or_default()
                .entry(Scalar(v.clone()))
                .or_default()
                .insert(sub.id);
        } else {
            self.all.insert(sub.id);
        }
    }

    pub fn candidates(&self, row: &Record, ids: &mut BTreeSet<u64>) {
        ids.extend(&self.all);
        for (field, values) in &self.filters {
            if let Some(v) = row.fields.get(field) {
                if let Some(matches) = values.get(&Scalar(v.clone())) {
                    ids.extend(matches);
                }
            }
        }
    }

    pub fn remove(&mut self, sub: &Subscription) -> bool {
        if let Some((field, v)) = &sub.spec.filter {
            if let Some(values) = self.filters.get_mut(field) {
                let k = Scalar(v.clone());
                if let Some(set) = values.get_mut(&k) {
                    set.remove(&sub.id);
                    if set.is_empty() {
                        values.remove(&k);
                    }
                }
                if values.is_empty() {
                    self.filters.remove(field);
                }
            }
        } else {
            self.all.remove(&sub.id);
        }
        self.filters.is_empty() && self.all.is_empty()
    }
}
