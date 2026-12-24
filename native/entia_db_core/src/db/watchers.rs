//! Indici delle sottoscrizioni attive. Ogni vista distinta viene indicizzata
//! una volta, anche se la seguono molti processi.
use super::*;
use std::collections::HashSet;
use views::Scalar;

// Una chiave primaria di instradamento (tipo, identità o gruppo), seguita
// da campo e valore per i predicati di uguaglianza.
#[derive(Default)]
struct Watchers {
    all: BTreeSet<u64>,
    filters: HashMap<String, BTreeMap<Scalar, BTreeSet<u64>>>,
}

impl Watchers {
    pub fn insert(&mut self, sub: &Subscription) {
        if let Some((field, v)) = sub.spec.local_filter() {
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

    fn candidates(&self, row: &Record, add: &mut impl FnMut(&u64)) {
        self.all.iter().for_each(&mut *add);
        for (field, values) in &self.filters {
            if let Some(v) = row.fields.get(field) {
                if let Some(matches) = values.get(&Scalar(v.clone())) {
                    matches.iter().for_each(&mut *add);
                }
            }
        }
    }

    pub fn remove(&mut self, sub: &Subscription) -> bool {
        if let Some((field, v)) = sub.spec.local_filter() {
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

/// L'id della prima sottoscrizione identifica la vista fino all'ultima
/// disiscrizione. I destinatari effettivi restano sempre separati.
struct LiveView {
    sub: Subscription,
    listeners: BTreeSet<u64>,
    // Permette di rimuovere una vista visitando solo le sue dipendenze.
    links: HashSet<(Identity, Identity)>,
}

#[derive(Default)]
pub(super) struct Subscriptions {
    by_id: HashMap<u64, u64>,
    by_spec: HashMap<Arc<str>, Vec<u64>>,
    views: HashMap<u64, LiveView>,
    by_type: HashMap<String, Watchers>,
    by_object: HashMap<Identity, Watchers>,
    by_group: HashMap<Group, Watchers>,
    events: BTreeSet<u64>,
    /// Oggetto seguito -> (vista, riga che legge l'oggetto).
    related_by_object: HashMap<Identity, HashSet<(u64, Identity)>>,
    links: u64,
    candidates: u64,
    rows: u64,
}

/// Una riga può essere raggiunta sia direttamente che da diversi oggetti
/// collegati. La si confronta una volta sola per vista e revisione.
#[derive(Default)]
pub(super) struct Targets<'a> {
    views: BTreeMap<u64, BTreeSet<Identity>>,
    changed: HashMap<&'a Identity, &'a Change>,
}

impl Database {
    pub(super) fn register(&mut self, sub: Subscription) {
        if self.subs.attach(&sub) {
            return;
        }
        let rows = if sub.spec.related.is_empty() {
            Vec::new()
        } else {
            self.candidates(&sub.spec)
        };
        let id = sub.id;
        self.subs.insert(sub);
        for row in rows {
            if let Some(record) = self.objects.get(&row) {
                self.subs.update_row(id, &row, None, Some(record));
            }
        }
    }
}

impl Subscriptions {
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    pub fn get(&self, id: &u64) -> Option<&Subscription> {
        Some(&self.views[self.by_id.get(id)?].sub)
    }

    pub(super) fn invalidate_defaults(&mut self, behavior: &behavior::Behavior, rev: u64) -> Vec<Notification> {
        let ids: Vec<_> = self
            .views
            .values()
            .filter(|v| behavior.defaults_since(&v.sub.spec) == rev)
            .flat_map(|v| v.listeners.iter().copied())
            .collect();
        ids.into_iter()
            .map(|subscription| {
                self.remove(subscription);
                Notification {
                    subscription,
                    message: Message::ResyncRequired,
                }
            })
            .collect()
    }

    pub fn diagnostics(&self) -> [(&'static str, u64); 4] {
        [
            ("related_objects", self.related_by_object.len() as u64),
            ("related_dependencies", self.links),
            ("related_candidates", self.candidates),
            ("related_rows", self.rows),
        ]
    }

    fn attach(&mut self, sub: &Subscription) -> bool {
        let Some(ids) = self.by_spec.get(&sub.share_key) else {
            return false;
        };
        for id in ids {
            let view = self.views.get_mut(id).unwrap();
            // Debug abbrevia i valori binari, quindi la chiave da sola
            // non prova che i due predicati siano identici.
            if view.sub.delivery == sub.delivery && view.sub.spec == sub.spec {
                view.listeners.insert(sub.id);
                self.by_id.insert(sub.id, *id);
                return true;
            }
        }
        false
    }

    fn insert(&mut self, sub: Subscription) {
        let id = sub.id;
        match sub.index_key() {
            IndexKey::Type(ty) => self.by_type.entry(ty).or_default().insert(&sub),
            IndexKey::Object(obj) => self.by_object.entry(obj).or_default().insert(&sub),
            IndexKey::Group(group) => self.by_group.entry(group).or_default().insert(&sub),
            IndexKey::Events => {
                self.events.insert(id);
            }
        }
        self.by_id.insert(id, id);
        self.by_spec.entry(sub.share_key.clone()).or_default().push(id);
        self.views.insert(
            id,
            LiveView {
                sub,
                listeners: BTreeSet::from([id]),
                links: HashSet::new(),
            },
        );
    }

    pub fn remove(&mut self, id: u64) -> bool {
        let Some(key) = self.by_id.remove(&id) else {
            return false;
        };
        let view = self.views.get_mut(&key).unwrap();
        view.listeners.remove(&id);
        if !view.listeners.is_empty() {
            return true;
        }
        let LiveView { sub, links, .. } = self.views.remove(&key).unwrap();
        let same = self.by_spec.get_mut(&sub.share_key).unwrap();
        same.retain(|v| *v != key);
        if same.is_empty() {
            self.by_spec.remove(&sub.share_key);
        }
        match sub.index_key() {
            IndexKey::Type(ty) => remove_index(&mut self.by_type, &ty, &sub),
            IndexKey::Object(obj) => remove_index(&mut self.by_object, &obj, &sub),
            IndexKey::Group(group) => remove_index(&mut self.by_group, &group, &sub),
            IndexKey::Events => {
                self.events.remove(&key);
            }
        }
        self.links -= links.len() as u64;
        for (peer, row) in links {
            remove_link(&mut self.related_by_object, &peer, key, row);
        }
        true
    }

    /// Solo il prefisso pubblicato modifica l'indice. SIMULATE e i lotti
    /// annullati non spostano le dipendenze.
    pub fn update(&mut self, targets: &Targets) {
        for (&key, rows) in &targets.views {
            if rows.is_empty() {
                continue;
            }
            self.candidates += 1;
            self.rows += rows.len() as u64;
            for row in rows {
                if let Some(ch) = targets.changed.get(row) {
                    self.update_row(key, row, ch.before.as_ref(), ch.after.as_ref());
                }
            }
        }
    }

    fn update_row(&mut self, key: u64, row: &Identity, before: Option<&Record>, after: Option<&Record>) {
        let view = self.views.get_mut(&key).unwrap();
        let before = before.filter(|r| view.sub.matches_source(row, r));
        let after = after.filter(|r| view.sub.matches_source(row, r));
        // Le appartenenze includono gli archi. Se cambiano soltanto campi
        // estranei al selettore, le dipendenze restano le stesse.
        if before.map(|r| &r.groups) == after.map(|r| &r.groups) {
            return;
        }
        for rel in &view.sub.spec.related {
            if let Some(peer) = before.and_then(|r| rel.peer(r)) {
                if view.links.remove(&(peer.clone(), row.clone())) {
                    remove_link(&mut self.related_by_object, &peer, key, row.clone());
                    self.links -= 1;
                }
            }
        }
        for rel in &view.sub.spec.related {
            if let Some(peer) = after.and_then(|r| rel.peer(r)) {
                if view.links.insert((peer.clone(), row.clone())) {
                    self.related_by_object
                        .entry(peer)
                        .or_default()
                        .insert((key, row.clone()));
                    self.links += 1;
                }
            }
        }
    }

    pub fn route<'a>(&self, entry: &'a LogEntry) -> Targets<'a> {
        let mut targets = Targets::default();
        if self.is_empty() {
            return targets;
        }
        let mut relational = false;
        for ch in &entry.changes {
            let id = &ch.identity;
            for row in ch.before.iter().chain(ch.after.iter()) {
                let mut add = |&key: &u64| {
                    let sub = &self.views[&key].sub;
                    if sub.spec.related.is_empty() {
                        targets.views.entry(key).or_default();
                    } else if sub.matches_source(id, row) {
                        targets.views.entry(key).or_default().insert(id.clone());
                        relational = true;
                    }
                };
                if let Some(w) = self.by_type.get(id.ty.as_str()) {
                    w.candidates(row, &mut add);
                }
                if let Some(w) = self.by_object.get(id) {
                    w.candidates(row, &mut add);
                }
                for group in &row.groups {
                    if let Some(w) = self.by_group.get(group) {
                        w.candidates(row, &mut add);
                    }
                }
            }
            if let Some(dependents) = self.related_by_object.get(id) {
                for (key, row) in dependents {
                    targets.views.entry(*key).or_default().insert(row.clone());
                }
                relational = true;
            }
        }
        if !entry.events.is_empty() {
            for id in &self.events {
                targets.views.entry(*id).or_default();
            }
        }
        if relational {
            targets.changed = entry.changes.iter().map(|ch| (&ch.identity, ch)).collect();
        }
        targets
    }

    pub fn notifications<'a>(
        &self,
        instance: u64,
        entry: &'a LogEntry,
        targets: &Targets<'a>,
        now: Lookup<'a>,
    ) -> Vec<Notification> {
        let work: Vec<_> = targets
            .views
            .iter()
            .map(|(key, rows)| (&self.views[key], rows))
            .collect();
        let compute = |(view, rows): &(&LiveView, &BTreeSet<Identity>)| {
            if rows.is_empty() {
                view.sub.changes_for(instance, entry, now)
            } else {
                view.sub
                    .related_changes(instance, entry.revision, rows, &targets.changed, now)
            }
        };
        let computed: Vec<_> = if work.len() > 1 && entry.changes.len().max(1) * work.len() >= PARALLEL_MIN_WORK {
            work.par_iter().map(compute).collect()
        } else {
            work.iter().map(compute).collect()
        };
        let mut notifications = Vec::new();
        for ((view, _), changes) in work.into_iter().zip(computed) {
            if changes.is_empty() {
                continue;
            }
            for &subscription in &view.listeners {
                notifications.push(Notification {
                    subscription,
                    message: Message::Delta {
                        revision: entry.revision,
                        changes: changes.clone(),
                    },
                });
            }
        }
        notifications.sort_unstable_by_key(|n| n.subscription);
        notifications
    }
}

fn remove_link(index: &mut HashMap<Identity, HashSet<(u64, Identity)>>, peer: &Identity, key: u64, row: Identity) {
    if let Some(deps) = index.get_mut(peer) {
        deps.remove(&(key, row));
        if deps.is_empty() {
            index.remove(peer);
        }
    }
}

fn remove_index<K: std::hash::Hash + Eq>(map: &mut HashMap<K, Watchers>, key: &K, sub: &Subscription) {
    if map.get_mut(key).is_some_and(|set| set.remove(sub)) {
        map.remove(key);
    }
}
