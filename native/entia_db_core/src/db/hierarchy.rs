//! Percorsi WITHIN compilati al cambio del catalogo. I record mantengono
//! solo la chiave del contenitore e le appartenenze indicizzate.
use super::*;
use crate::Key;

#[derive(Default)]
pub(super) struct Hierarchy {
    /// Proprietario diretto o ereditato, compilato insieme ai percorsi WITHIN.
    pub(super) owners: HashMap<String, ownership::Owner>,
    // Tipo figlio -> famiglia ereditata -> (campo, tipo padre).
    paths: HashMap<String, BTreeMap<String, (String, String)>>,
    children: HashMap<String, Vec<String>>,
    depth: HashMap<String, usize>,
    /// Annidamento sullo stesso tipo (`DEFINE GROUP orbit BY parent_id FOR
    /// body WITHIN body`): tipo -> (famiglia, campo del contenitore).
    nest: HashMap<String, (String, String)>,
    /// Famiglie che un oggetto annidato riceve dal contenitore dello stesso
    /// tipo quando non le ha da sé: (famiglia, campo della chiave propria, se
    /// la famiglia è diretta). La famiglia di annidamento non si eredita.
    fallback: HashMap<String, Vec<(String, Option<String>)>>,
}

/// Profondità massima di un annidamento sullo stesso tipo.
const MAX_NESTING: usize = 32;

impl Hierarchy {
    pub fn build(keyed: &BTreeMap<String, (String, Vec<String>)>, within: &BTreeMap<String, String>) -> Result<Self> {
        let mut tree = Self::default();
        let mut direct: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        let mut pending = BTreeMap::new();
        for (family, (field, types)) in keyed {
            for ty in types {
                direct.entry(ty).or_default().insert(family);
                if let Some(parent) = within.get(family) {
                    if parent == ty {
                        // Un albero di oggetti dello stesso tipo: la profondità
                        // è dell'istanza, non del tipo.
                        if tree.nest.insert(ty.clone(), (family.clone(), field.clone())).is_some() {
                            return Err(fail(
                                "already_exists",
                                format!("{ty} is nested in itself by more than one group"),
                            ));
                        }
                        continue;
                    }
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
        for (ty, (nesting, _)) in &tree.nest {
            let own = keyed
                .iter()
                .filter(|(family, (_, types))| *family != nesting && types.iter().any(|t| t == ty))
                .map(|(family, (field, _))| (family.clone(), Some(field.clone())));
            let inherited = tree
                .paths
                .get(ty)
                .into_iter()
                .flat_map(|m| m.keys())
                .map(|family| (family.clone(), None));
            tree.fallback.insert(ty.clone(), own.chain(inherited).collect());
        }
        Ok(tree)
    }

    /// Per un oggetto di `ty` senza chiave propria della famiglia: il campo
    /// che porta al contenitore dello stesso tipo, e quello della chiave
    /// propria se la famiglia è diretta.
    pub fn nested(&self, ty: &str, family: &str) -> Option<(&str, Option<&str>)> {
        let (_, field) = self.nest.get(ty)?;
        let (_, own) = self.fallback.get(ty)?.iter().find(|(f, _)| f == family)?;
        Some((field.as_str(), own.as_deref()))
    }

    fn affects(&self, ty: &str) -> bool {
        self.paths.contains_key(ty) || self.nest.contains_key(ty)
    }

    /// Distanza dalla radice lungo l'annidamento sullo stesso tipo, sui
    /// valori di questo commit. Un ciclo tra istanze è un errore.
    fn instance_depth(
        &self,
        db: &Database,
        changes: &[Change],
        pending: &HashMap<Identity, usize>,
        id: &Identity,
    ) -> Result<usize> {
        let Some((_, field)) = self.nest.get(id.ty.as_str()) else {
            return Ok(0);
        };
        let mut current = id.clone();
        let mut depth = 0;
        loop {
            let row = match pending.get(&current) {
                Some(&i) => changes[i].after.as_ref(),
                None => db.working_object(&current),
            };
            let Some(key) = row
                .and_then(|r| r.fields.get(field))
                .and_then(|v| Key::from_value(v).ok())
            else {
                return Ok(depth);
            };
            let parent = Identity::new(id.ty.as_str(), key);
            if parent == *id {
                return Err(fail(
                    "cyclic_containment",
                    format!("{id} would contain itself through `{field}`"),
                ));
            }
            depth += 1;
            if depth > MAX_NESTING {
                return Err(fail(
                    "limit_exceeded",
                    format!("{id} is nested more than {MAX_NESTING} levels deep"),
                ));
            }
            current = parent;
        }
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

    /// Prima i contenitori, poi i figli: per tipo e, nello stesso tipo, per
    /// profondità dell'istanza. Si parte dal contenuto corrente sotto il lock
    /// di commit, mai da una copia presa durante la proposta.
    pub fn propagate(&self, db: &Database, changes: &mut Vec<Change>, revision: u64) -> Result<()> {
        if self.children.is_empty() || changes.is_empty() {
            return Ok(());
        }
        let depth = |id: &Identity| self.depth.get(id.ty.as_str()).copied().unwrap_or(0);
        let mut pending = HashMap::with_capacity(changes.len());
        for (i, ch) in changes.iter().enumerate() {
            pending.insert(ch.identity.clone(), i);
        }
        let mut queue = BTreeSet::new();
        for (i, ch) in changes.iter().enumerate() {
            let nested = self.instance_depth(db, changes, &pending, &ch.identity)?;
            queue.insert((depth(&ch.identity), nested, i));
        }
        let original = changes.len();
        while let Some((_, _, i)) = queue.pop_first() {
            let ch = &changes[i];
            if let Some(row) = &ch.after {
                if self.affects(ch.identity.ty.as_str()) {
                    let groups = self.inherit(db, changes, &pending, &ch.identity, row);
                    changes[i].after.as_mut().unwrap().groups = groups;
                }
            }
            let ch = &changes[i];
            if ch.before.as_ref().map(|r| &r.groups) == ch.after.as_ref().map(|r| &r.groups) {
                continue;
            }
            let id = ch.identity.clone();
            for family in self.children(id.ty.as_str()) {
                let group = Group::new(family.as_str(), id.id.clone());
                for member in &db.working_members(&group) {
                    if pending.contains_key(member) || !self.affects(member.ty.as_str()) {
                        continue;
                    }
                    let before = db.working_row(member).expect("group member").into_owned();
                    let mut after = before.clone();
                    after.version = revision;
                    let index = changes.len();
                    pending.insert(member.clone(), index);
                    changes.push(Change {
                        identity: member.clone(),
                        before: Some(before.clone()),
                        after: Some(after),
                    });
                    let nested = self.instance_depth(db, changes, &pending, member)?;
                    queue.insert((depth(member), nested, index));
                }
            }
        }
        // Un cambio di gruppo estraneo alla gerarchia non tocca la versione del figlio.
        let mut i = 0;
        changes.retain(|ch| {
            i += 1;
            i <= original || ch.before.as_ref().map(|r| &r.groups) != ch.after.as_ref().map(|r| &r.groups)
        });
        Ok(())
    }

    /// I gruppi ereditati di un record: dai contenitori di altro tipo, poi,
    /// per le famiglie che ancora mancano, dal contenitore dello stesso tipo.
    fn inherit(
        &self,
        db: &Database,
        changes: &[Change],
        pending: &HashMap<Identity, usize>,
        id: &Identity,
        row: &Record,
    ) -> crate::compact::Groups {
        let container = |identity: &Identity| match pending.get(identity) {
            Some(&index) => changes[index].after.as_ref(),
            None => db.working_object(identity),
        };
        let key_of = |field: &str| row.fields.get(field).and_then(|v| Key::from_value(v).ok());
        let mut groups = row.groups.clone();
        if let Some(paths) = self.paths.get(id.ty.as_str()) {
            groups.retain(|g| !paths.contains_key(g.name.as_str()));
            for (family, (field, parent)) in paths {
                let Some(key) = key_of(field) else {
                    continue;
                };
                let source = container(&Identity::new(parent.as_str(), key));
                if let Some(group) = source.and_then(|r| r.groups.iter().find(|g| g.name == family.as_str())) {
                    groups.insert(group.clone());
                }
            }
        }
        if let (Some((_, field)), Some(fallback)) = (self.nest.get(id.ty.as_str()), self.fallback.get(id.ty.as_str())) {
            // Una chiave diretta vuota non tiene il gruppo: lo riceve dal contenitore.
            for (family, own) in fallback {
                if own.as_deref().is_some_and(|f| key_of(f).is_none()) {
                    groups.retain(|g| g.name != family.as_str());
                }
            }
            let parent = key_of(field).map(|key| Identity::new(id.ty.as_str(), key));
            if let Some(source) = parent.filter(|p| p != id).as_ref().and_then(container) {
                for (family, _) in fallback {
                    if groups.iter().any(|g| g.name == family.as_str()) {
                        continue;
                    }
                    if let Some(group) = source.groups.iter().find(|g| g.name == family.as_str()) {
                        groups.insert(group.clone());
                    }
                }
            }
        }
        groups
    }
}
