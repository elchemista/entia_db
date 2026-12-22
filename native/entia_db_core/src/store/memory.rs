//! Storage in sola RAM per i fork: carica uno stato di partenza e accetta
//! ogni commit senza scrivere nulla.
use super::{Loaded, Storage};
use crate::db::catalog::{Definition, Edits, Slot};
use crate::error::Result;
use crate::subscription::Change;
use crate::value::{Identity, Record};

pub struct MemoryStorage {
    loaded: Option<Loaded>,
    catalog: Vec<(Slot, Definition)>,
}

impl MemoryStorage {
    pub fn new(db_id: u128, revision: u64, objects: Vec<(Identity, Record)>, catalog: Vec<(Slot, Definition)>) -> Self {
        MemoryStorage {
            loaded: Some(Loaded {
                db_id,
                revision,
                reserved: revision,
                wal_discarded: 0,
                objects,
            }),
            catalog,
        }
    }
}

impl Storage for MemoryStorage {
    fn load(&mut self) -> Result<Loaded> {
        Ok(self.loaded.take().unwrap_or_default())
    }

    fn commit(&mut self, _revision: u64, _changes: &[Change]) -> Result<()> {
        Ok(())
    }

    fn catalog(&self) -> Result<Vec<(Slot, Definition)>> {
        Ok(self.catalog.clone())
    }

    fn commit_all(&mut self, _revision: u64, _changes: &[Change], _edits: &Edits) -> Result<()> {
        Ok(())
    }
}
