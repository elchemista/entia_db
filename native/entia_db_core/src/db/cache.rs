//! Lettura progressiva per una vista ETS. Ogni pagina è ordinata rispetto
//! ai delta, ma non trattiene uno snapshot del database tra due richieste.

use super::*;
use crate::Fields;
use std::ops::Bound::{Excluded, Included, Unbounded};

pub struct CacheCursor {
    subscription: u64,
    after: Option<Identity>,
    last: Option<Identity>,
}

pub struct CachePage {
    pub revision: u64,
    pub rows: Vec<(Identity, Arc<Fields>)>,
    pub done: bool,
}

impl Database {
    /// Registra prima i delta. Un limite superiore fisso garantisce che una
    /// sequenza continua di append non prolunghi il caricamento.
    pub fn subscribe_cache(&mut self, spec: WatchSpec) -> Result<(u64, CacheCursor)> {
        if spec.on != EventMask::ALL || matches!(spec.selector.base(), Selector::Events(_)) {
            return Err(Error::new(
                "invalid_selector",
                Phase::Subscribe,
                "cache requires a complete row stream",
            ));
        }
        let (id, _) = self.subscribe(spec, Delivery::Delta, Some(self.revision))?;
        let spec = &self.subs.get(&id).expect("cache subscription").spec;
        let last = match spec.selector.base() {
            Selector::Object(id) => Some(id.clone()),
            _ => self.candidate_set(spec).and_then(|set| set.last()).cloned(),
        };
        Ok((
            id,
            CacheCursor {
                subscription: id,
                after: None,
                last,
            },
        ))
    }

    /// Al massimo `limit` candidati, inclusi quelli scartati dal filtro.
    /// Il consumatore applica i delta fino a `revision` prima della pagina.
    pub fn cache_page(&self, cursor: &mut CacheCursor, limit: usize) -> Result<CachePage> {
        if limit == 0 {
            return Err(fail("invalid_param", "cache batch_size must be positive"));
        }
        let sub = self
            .subs
            .get(&cursor.subscription)
            .ok_or_else(|| fail("closed", "cache is closed"))?;
        let mut page = CachePage {
            revision: self.revision,
            rows: Vec::new(),
            done: true,
        };
        let Some(last) = cursor.last.as_ref() else {
            return Ok(page);
        };
        let mut visit = |id: &Identity| {
            if let Some(record) = self
                .row(id)
                .or_else(|| self.views.rows.get(id).map(std::borrow::Cow::Borrowed))
            {
                let record = sub.augment(record, &|id| self.row(id));
                let record = record.as_ref();
                if sub.visible(id, record) {
                    let fields = match sub.spec.fields.as_deref() {
                        None => Arc::clone(&record.fields),
                        names => Arc::new(project(&record.fields, names)),
                    };
                    page.rows.push((id.clone(), fields));
                }
            }
        };
        if let Selector::Object(id) = sub.spec.selector.base() {
            visit(id);
        } else if let Some(set) = self.candidate_set(&sub.spec) {
            let start = cursor.after.as_ref().map_or(Unbounded, Excluded);
            let mut candidates = set.range(start, Included(last));
            let mut scanned = None;
            for id in candidates.by_ref().take(limit) {
                visit(id);
                scanned = Some(id);
            }
            page.done = candidates.next().is_none();
            cursor.after = scanned.cloned();
        }
        if page.done {
            cursor.last = None;
        }
        Ok(page)
    }
}
