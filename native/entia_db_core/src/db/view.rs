//! Lo stato visto da un'azione: il database pubblicato, corretto da un
//! livello privato di modifiche. Il livello è quello del lotto in scrittura
//! oppure quello di un fork virtuale.
use super::*;
use std::cell::RefCell;

#[derive(Clone, Copy)]
pub(crate) struct View<'a> {
    db: &'a Database,
    pub(super) overlay: Option<&'a BatchOverlay>,
    revision: u64,
    pub(super) scans: Option<&'a RefCell<crate::exec::Scans>>,
}

impl std::ops::Deref for View<'_> {
    type Target = Database;
    fn deref(&self) -> &Database {
        self.db
    }
}

impl<'a> View<'a> {
    pub(super) fn new(
        db: &'a Database,
        overlay: &'a BatchOverlay,
        revision: u64,
        scans: &'a RefCell<crate::exec::Scans>,
    ) -> Self {
        View {
            db,
            overlay: Some(overlay),
            revision,
            scans: Some(scans),
        }
    }

    pub(super) fn database(&self) -> &'a Database {
        self.db
    }

    /// Ultima revisione visibile in questa vista.
    pub(super) fn working_revision(&self) -> u64 {
        self.revision
    }
}

impl Database {
    /// Stato pubblicato, più le revisioni già preparate mentre se ne prepara
    /// un'altra dello stesso lotto.
    pub(crate) fn view(&self) -> View<'_> {
        let active = self.overlay.active;
        View {
            db: self,
            overlay: active.then_some(&self.overlay),
            revision: if active { self.base_revision() } else { self.revision },
            scans: None,
        }
    }
}
