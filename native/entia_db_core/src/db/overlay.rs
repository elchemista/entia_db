//! Vista privata del prefisso del lotto. Conserva soltanto le identità
//! modificate, i delta di appartenenza e le chiavi univoche interessate.
//! Il lock esclusivo serve durante la validazione, mai durante l'I/O.
use super::*;
use crate::exec::ReadState;

pub(super) type UniqueKeys = BTreeMap<(String, Vec<String>, Vec<views::Scalar>), Identity>;

#[derive(Default)]
pub(crate) struct BatchOverlay {
    pub objects: HashMap<Identity, Option<Record>>,
    pub groups: HashMap<Group, BTreeMap<Identity, bool>>,
    pub(super) unique: UniqueKeys,
    pub catalog: Edits,
    pub sequence: u64,
    pub epoch: u64,
    pub released: BTreeSet<Identity>,
    pub active: bool,
    pub indexed: usize,
}

impl BatchOverlay {
    pub(super) fn extend(&mut self, staged: &persistence::Staged, views: &views::Views) {
        let changes = &staged.entry.changes[..staged.object_count];
        for ch in changes {
            let id = &ch.identity;
            let (before, after) = (ch.before.as_ref(), ch.after.as_ref());
            for (record, other, add) in [(before, after, false), (after, before, true)] {
                if let Some(record) = record {
                    for group in &record.groups {
                        if !other.is_some_and(|r| r.groups.contains(group)) {
                            self.groups.entry(group.clone()).or_default().insert(id.clone(), add);
                        }
                    }
                }
            }
            self.objects.insert(id.clone(), ch.after.clone());
        }
        views.overlay_keys(changes, &mut self.unique);
        for (slot, value) in &staged.edits {
            if let Slot::Message(_, seq) = slot {
                self.sequence = self.sequence.max(*seq);
            }
            self.catalog.insert(slot.clone(), value.clone());
        }
        if staged.edits.keys().any(changes_epoch) {
            self.epoch += 1;
        }
        self.released.extend(staged.released.iter().cloned());
        self.indexed += 1;
    }
}

pub(super) fn changes_epoch(slot: &Slot) -> bool {
    !matches!(
        slot,
        Slot::Message(..) | Slot::Temporal(..) | Slot::Expires(..) | Slot::Job(..)
    )
}

impl Database {
    pub(super) fn overlay(&self) -> Option<&BatchOverlay> {
        self.overlay.active.then_some(&self.overlay)
    }

    pub(super) fn working_object(&self, id: &Identity) -> Option<&Record> {
        match self.overlay().and_then(|o| o.objects.get(id)) {
            Some(row) => row.as_ref(),
            None => self.objects.get(id),
        }
    }

    pub(super) fn working_members(&self, group: &Group) -> Vec<Identity> {
        self.committed().members(group)
    }

    pub(super) fn same_group(&self, group: &Group, seen: &[Identity]) -> bool {
        if self.overlay().is_some_and(|o| o.groups.contains_key(group)) {
            self.working_members(group) == seen
        } else {
            self.groups.get(group).map_or(seen.is_empty(), |m| m.iter().eq(seen))
        }
    }

    pub(super) fn working_revision(&self) -> u64 {
        if self.overlay.active {
            self.base_revision()
        } else {
            self.revision
        }
    }

    pub(super) fn working_epoch(&self) -> u64 {
        self.catalog_epoch + self.overlay().map_or(0, |o| o.epoch)
    }

    pub(super) fn message_sequence(&self) -> u64 {
        self.actors
            .sequence
            .max(self.working_revision())
            .max(self.overlay().map_or(0, |o| o.sequence))
    }

    pub(super) fn authorize(&self, grants: &Grants) -> Result<()> {
        if self
            .overlay()
            .is_some_and(|o| grants.0.iter().any(|(id, _)| o.released.contains(id)))
        {
            return Err(fail("lease_expired", "lease released by a previous revision"));
        }
        grants.authorize(&self.actors)
    }
}
