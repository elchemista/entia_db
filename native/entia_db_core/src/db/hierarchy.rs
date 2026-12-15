//! Percorsi WITHIN compilati al cambio del catalogo. I record mantengono
//! solo la chiave del contenitore e le appartenenze indicizzate.
use super::*;
use crate::Key;

#[derive(Default)]
pub(super) struct Hierarchy {
    // Tipo figlio -> famiglia ereditata -> (campo, tipo padre).
    paths: HashMap<String, BTreeMap<String, (String, String)>>,
    children: HashMap<String, Vec<String>>,
    depth: HashMap<String, usize>,
}

impl Hierarchy {
    pub fn build(keyed: &BTreeMap<String, (String, Vec<String>)>, within: &BTreeMap<String, String>) -> Result<Self> {
        let mut tree = Self::default();
        let mut direct: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        let mut pending = BTreeMap::new();
        for (family, (field, types)) in keyed {
            for ty in types {
                direct.entry(ty).or_default().insert(family);
                if let Some(parent) = within.get(family) {
                    pending
                        .entry(ty.as_str())
                        .or_insert_with(Vec::new)
                        .push((field, parent));
                }
            }
            if let Some(parent) = within.get(family) {
                tree.children.entry(parent.clone()).or_default().push(family.clone());
            }
        }
        // Ordine topologico, senza limiti di profondità impliciti.
        while !pending.is_empty() {
            let Some(&ty) = pending
                .iter()
                .find(|(_, parents)| parents.iter().all(|(_, p)| !pending.contains_key(p.as_str())))
                .map(|(ty, _)| ty)
            else {
                return Err(fail("invalid_param", "cyclic WITHIN groups"));
            };
            let mut paths = BTreeMap::new();
            let mut depth = 0;
            for (field, parent) in pending.remove(ty).unwrap() {
                depth = depth.max(tree.depth.get(parent).copied().unwrap_or(0) + 1);
                let families = direct.get(parent.as_str()).into_iter().flatten().copied().chain(
                    tree.paths
                        .get(parent)
                        .into_iter()
                        .flat_map(|m| m.keys().map(String::as_str)),
                );
                for family in families {
                    if direct[ty].contains(family)
                        || paths
                            .insert(family.to_owned(), (field.clone(), parent.clone()))
                            .is_some()
                    {
                        return Err(fail(
                            "already_exists",
                            format!("ambiguous WITHIN path from {ty} to {family}"),
                        ));
                    }
                }
            }
            tree.depth.insert(ty.into(), depth);
            tree.paths.insert(ty.into(), paths);
        }
        Ok(tree)
    }

    pub fn inherited(&self, ty: &str) -> impl Iterator<Item = &String> {
        self.paths.get(ty).into_iter().flat_map(|m| m.keys())
    }

    pub fn parent(&self, ty: &str, family: &str) -> Option<(&str, &str)> {
        self.paths
            .get(ty)?
            .get(family)
            .map(|(field, parent)| (field.as_str(), parent.as_str()))
    }

    pub fn children(&self, ty: &str) -> &[String] {
        self.children.get(ty).map_or(&[], Vec::as_slice)
    }

    /// Prima i contenitori, poi i figli. Si parte dal contenuto corrente
    /// sotto il lock di commit, mai da una copia presa durante la proposta.
    pub fn propagate(&self, db: &Database, changes: &mut Vec<Change>, revision: u64) {
        if self.children.is_empty() || changes.is_empty() {
            return;
        }
        let depth = |id: &Identity| self.depth.get(id.ty.as_str()).copied().unwrap_or(0);
        let mut pending = HashMap::with_capacity(changes.len());
        let mut queue = BTreeSet::new();
        for (i, ch) in changes.iter().enumerate() {
            pending.insert(ch.identity.clone(), i);
            queue.insert((depth(&ch.identity), i));
        }
        let original = changes.len();
        while let Some((_, i)) = queue.pop_first() {
            let ch = &changes[i];
            if let (Some(paths), Some(row)) = (self.paths.get(ch.identity.ty.as_str()), &ch.after) {
                let mut groups = row.groups.clone();
                groups.retain(|g| !paths.contains_key(g.name.as_str()));
                for (family, (field, parent)) in paths {
                    let Some(key) = row.fields.get(field).and_then(|v| Key::from_value(v).ok()) else {
                        continue;
                    };
                    let container = Identity::new(parent.as_str(), key);
                    let source = match pending.get(&container) {
                        Some(&index) => changes[index].after.as_ref(),
                        None => db.working_object(&container),
                    };
                    if let Some(group) = source.and_then(|r| r.groups.iter().find(|g| g.name == family.as_str())) {
                        groups.insert(group.clone());
                    }
                }
                changes[i].after.as_mut().unwrap().groups = groups;
            }
            let ch = &changes[i];
            if ch.before.as_ref().map(|r| &r.groups) == ch.after.as_ref().map(|r| &r.groups) {
                continue;
            }
            let id = ch.identity.clone();
            for family in self.children(id.ty.as_str()) {
                let group = Group::new(family.as_str(), id.id.clone());
                for member in &db.working_members(&group) {
                    if pending.contains_key(member) || !self.paths.contains_key(member.ty.as_str()) {
                        continue;
                    }
                    let before = db.working_object(member).expect("group member");
                    let mut after = before.clone();
                    after.version = revision;
                    pending.insert(member.clone(), changes.len());
                    queue.insert((depth(member), changes.len()));
                    changes.push(Change {
                        identity: member.clone(),
                        before: Some(before.clone()),
                        after: Some(after),
                    });
                }
            }
        }
        // Un cambio di gruppo estraneo alla gerarchia non tocca la versione del figlio.
        let mut i = 0;
        changes.retain(|ch| {
            i += 1;
            i <= original || ch.before.as_ref().map(|r| &r.groups) != ch.after.as_ref().map(|r| &r.groups)
        });
    }
}
