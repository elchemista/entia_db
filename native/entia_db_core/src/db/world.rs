//! Mondi indicizzati per tipo. Una famiglia pubblica per l'istanza e una
//! famiglia interna per le celle, senza ownership né processi aggiuntivi.
use super::*;
use crate::{ast::WorldDecl, Key};

impl WorldDecl {
    fn clear(&self, row: &mut Record) {
        row.groups.retain(|g| {
            g.name != self.name.as_str() && g.name.as_str().strip_prefix("\0world\0") != Some(self.name.as_str())
        });
    }

    pub(super) fn validate(&self) -> Result<()> {
        check_name_len(&self.name, "world")?;
        check_name_len(&self.field, "world key")?;
        if self
            .persistence
            .is_some_and(|p| !p.valid() || p == catalog::Policy::Memory)
        {
            return Err(fail("invalid_param", "WORLD requires DURABLE or BUFFERED persistence"));
        }
        if self.types.is_empty() {
            return Err(fail("invalid_param", "a world needs at least one type"));
        }
        let mut types = BTreeSet::new();
        for ty in &self.types {
            check_name_len(ty, "type")?;
            if !types.insert(ty) {
                return Err(fail("duplicate_argument", format!("type `{ty}` listed twice")));
            }
        }
        if let Some(grid) = &self.grid {
            check_name_len(&grid.x, "x field")?;
            check_name_len(&grid.y, "y field")?;
            if grid.x == grid.y
                || grid.x == self.field
                || grid.y == self.field
                || !(grid.cell > 0.0 && grid.cell.is_finite())
            {
                return Err(fail(
                    "invalid_param",
                    "a world grid needs distinct fields and a positive cell size",
                ));
            }
        }
        Ok(())
    }
}

fn cell_family(name: &str) -> String {
    format!("\0world\0{name}")
}

/// Chiavi tipizzate: 7 e "7" sono mondi diversi, anche nella stessa cella.
/// Le ultime due componenti sono sempre interi, anche se la chiave contiene ':'.
fn cell_key(key: &Key, cx: i64, cy: i64) -> Key {
    let encoded = match key {
        Key::Int(i) => format!("i{i}:{cx}:{cy}"),
        Key::Str(s) => format!("s{s}:{cx}:{cy}"),
    };
    Key::Str(encoded.into())
}

pub(crate) fn cell_group(name: &str, key: &Key, cx: i64, cy: i64) -> Group {
    Group::new(cell_family(name), cell_key(key, cx, cy))
}

#[derive(Clone, Default)]
pub(super) struct Worlds {
    definitions: HashMap<String, Arc<WorldDecl>>,
    by_type: HashMap<String, Vec<Arc<WorldDecl>>>,
}

impl Worlds {
    pub fn is_empty(&self) -> bool {
        self.definitions.is_empty()
    }

    pub fn get(&self, name: &str) -> Option<&WorldDecl> {
        self.definitions.get(name).map(Arc::as_ref)
    }

    pub fn uses_coordinate(&self, ty: &str, field: &str) -> bool {
        self.by_type.get(ty).is_some_and(|worlds| {
            worlds.iter().any(|world| {
                world
                    .grid
                    .as_ref()
                    .is_some_and(|grid| grid.x == field || grid.y == field)
            })
        })
    }

    pub fn uses_key(&self, ty: &str, field: &str) -> bool {
        self.by_type
            .get(ty)
            .is_some_and(|worlds| worlds.iter().any(|world| world.field == field))
    }

    pub fn contains(&self, name: &str) -> bool {
        self.definitions.contains_key(name)
    }

    pub fn defaults(&self) -> HashMap<String, catalog::Policy> {
        self.by_type
            .iter()
            .filter_map(|(ty, worlds)| {
                let policy = worlds
                    .iter()
                    .filter_map(|w| w.persistence)
                    .reduce(catalog::Policy::strongest)?;
                Some((ty.clone(), policy))
            })
            .collect()
    }

    pub fn install(&mut self, world: WorldDecl) {
        let world = Arc::new(world);
        if let Some(old) = self.definitions.insert(world.name.clone(), world.clone()) {
            for ty in &old.types {
                let list = self.by_type.get_mut(ty).unwrap();
                list.retain(|w| w.name != old.name);
                if list.is_empty() {
                    self.by_type.remove(ty);
                }
            }
        }
        for ty in &world.types {
            self.by_type.entry(ty.clone()).or_default().push(world.clone());
        }
    }

    pub fn check(&self, id: &Identity, before: Option<&Record>, after: &Record) -> Result<()> {
        if self.definitions.is_empty() {
            return Ok(());
        }
        // Anche un tipo non dichiarato non deve poter entrare con JOIN.
        let membership = |g: &&Group| self.contains(&g.name);
        if !before.is_some_and(|r| r.groups == after.groups)
            && after
                .groups
                .iter()
                .filter(membership)
                .ne(before.into_iter().flat_map(|r| r.groups.iter()).filter(membership))
        {
            return Err(fail("keyed_group", "world membership follows the world key"));
        }
        self.require_keys(id, after)
    }

    pub fn require_keys(&self, id: &Identity, row: &Record) -> Result<()> {
        for world in self.by_type.get(id.ty.as_str()).into_iter().flatten() {
            let value = row.fields.get(&world.field).ok_or_else(|| {
                fail(
                    "missing_field",
                    format!("{id} needs `{}` for world `{}`", world.field, world.name),
                )
            })?;
            Key::from_value(value)?;
        }
        Ok(())
    }

    pub fn assign(&self, id: &Identity, before: Option<&Record>, row: &mut Record) {
        let Some(worlds) = self.by_type.get(id.ty.as_str()) else {
            return;
        };
        for world in worlds {
            // Cambiare carico, carburante o stato non ricostruisce le chiavi.
            if row.version != 0
                && before.is_some_and(|old| {
                    let same = |field: &str| old.fields.get(field) == row.fields.get(field);
                    old.groups == row.groups
                        && same(&world.field)
                        && world.grid.as_ref().is_none_or(|grid| same(&grid.x) && same(&grid.y))
                })
            {
                continue;
            }
            let key = row.fields.get(&world.field).and_then(|v| Key::from_value(v).ok());
            let cell = world.grid.as_ref().and_then(|grid| {
                let (cx, cy) = views::cell_coordinates(&grid.x, &grid.y, grid.cell, row)?;
                Some(cell_group(&world.name, key.as_ref()?, cx, cy))
            });
            world.clear(row);
            if let Some(k) = key {
                row.groups.insert(Group::new(world.name.as_str(), k));
            }
            if let Some(group) = cell {
                row.groups.insert(group);
            }
        }
    }

    /// Compila il nuovo catalogo prima di toccare i dati. Restituisce i tipi
    /// interessati, comprese le vecchie appartenenze da rimuovere.
    pub fn stage(&mut self, db: &Database, worlds: Vec<WorldDecl>, edits: &mut Edits) -> Result<BTreeSet<String>> {
        let mut affected = BTreeSet::new();
        let mut seen = BTreeSet::new();
        for world in worlds {
            world.validate()?;
            if !seen.insert(world.name.clone()) {
                return Err(fail(
                    "duplicate_argument",
                    format!("world `{}` declared twice", world.name),
                ));
            }
            if let Some(old) = self.definitions.get(&world.name) {
                if **old == world {
                    continue;
                }
                affected.extend(old.types.iter().cloned());
            } else if db.views.keyed.contains_key(&world.name)
                || db.views.spatial.contains_key(&world.name)
                || db.groups.keys().any(|g| g.name == world.name.as_str())
            {
                return Err(fail("already_exists", format!("group `{}` already exists", world.name)));
            }
            affected.extend(world.types.iter().cloned());
            let definition = match world.persistence {
                Some(p) => Definition::WorldPolicy(world.clone(), p),
                None => Definition::World(world.clone()),
            };
            edits.insert(Slot::World(world.name.clone()), Some(definition));
            self.install(world);
        }
        Ok(affected)
    }

    pub fn clear(&self, ty: &str, row: &mut Record) {
        for world in self.by_type.get(ty).into_iter().flatten() {
            world.clear(row);
        }
    }
}
