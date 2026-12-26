//! Controllo dei risultati di una lettura: il commit di una transazione
//! verifica non solo le versioni dei record letti, ma anche che indice,
//! intervallo o scansione restituiscano ancora gli stessi oggetti.
use super::*;
use crate::Key;
use std::borrow::Cow;
use views::Scalar;

/// Una lettura alla revisione `since` vale ancora se oggi trova lo stesso
/// numero di record e nessuno è stato modificato dopo: chi entra ha una
/// versione più recente, chi esce riduce il conto. Il costo non dipende dalle
/// chiavi lette, che non serve rispedire.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MemberCheck {
    pub(crate) ty: String,
    pub(crate) query: Query,
    pub(crate) count: usize,
    /// Con un limite conta solo il prefisso letto. Se un suo record esce ne
    /// scorre dentro uno vecchio: lo rivela l'ultima chiave.
    pub(crate) prefix: Option<(usize, Option<Key>)>,
    pub(crate) since: u64,
    /// La lettura cominciava dopo questo punto.
    pub(crate) after: Option<crate::exec::Cursor>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Query {
    All,
    /// Oggetti del tipo per chiave, estremi inclusi.
    Ids {
        lower: Option<Key>,
        upper: Option<Key>,
        descending: bool,
    },
    In(Vec<String>, BTreeSet<Vec<Scalar>>),
    /// Membri di un gruppo del tipo richiesto, per chiave.
    Members {
        group: Group,
        descending: bool,
    },
    Range {
        fields: Vec<String>,
        lower: Vec<Scalar>,
        upper: Vec<Scalar>,
        inclusive: (bool, bool),
        descending: bool,
    },
}

impl MemberCheck {
    pub(super) fn approx_bytes(&self) -> u64 {
        let values = |key: &[Scalar]| key.iter().map(|v| crate::subscription::value_bytes(&v.0)).sum::<u64>();
        self.ty.len() as u64
            + match &self.query {
                Query::All => 0,
                Query::Members { group, .. } => 64 + group.name.len() as u64,
                Query::Ids { lower, upper, .. } => {
                    let key = |k: &Key| crate::subscription::value_bytes(&k.to_value());
                    lower.iter().chain(upper).map(key).sum()
                }
                Query::In(_, keys) => keys.iter().map(|k| values(k)).sum(),
                Query::Range { lower, upper, .. } => values(lower) + values(upper),
            }
    }
}

#[derive(Default)]
struct Seen<'a> {
    count: usize,
    last: Option<&'a Key>,
}

impl<'a> Seen<'a> {
    fn accept(&mut self, check: &MemberCheck, id: &'a Identity, row: &Record) -> bool {
        self.count += 1;
        self.last = Some(&id.id);
        row.version <= check.since && self.count <= check.count
    }
}

impl Query {
    /// Chiave dell'indice se il record appartiene al risultato.
    pub(crate) fn entry(&self, id: &Identity, row: &Record) -> Option<Vec<Scalar>> {
        match self {
            Query::All => Some(Vec::new()),
            Query::Members { group, .. } => row.groups.contains(group).then(Vec::new),
            Query::Ids { lower, upper, .. } => (lower.as_ref().is_none_or(|k| id.id >= *k)
                && upper.as_ref().is_none_or(|k| id.id <= *k))
            .then(Vec::new),
            Query::In(fields, values) => views::Views::index_key(fields, row).filter(|k| values.contains(k)),
            Query::Range {
                fields,
                lower,
                upper,
                inclusive,
                ..
            } => views::Views::index_key(fields, row)
                .filter(|k| (k > lower || (k == lower && inclusive.0)) && (k < upper || (k == upper && inclusive.1))),
        }
    }
}

type Keyed<'a> = Box<dyn Iterator<Item = (Option<&'a Vec<Scalar>>, &'a Identity)> + 'a>;

impl crate::exec::Committed<'_> {
    /// Oggetti dello stato pubblicato che la lettura trova, nel suo ordine.
    fn published<'q>(
        &'q self,
        ty: &'q str,
        query: &'q Query,
        cursor: Option<&'q crate::exec::Cursor>,
    ) -> Result<Keyed<'q>> {
        let index = |fields: &[String]| {
            self.views
                .index_rows(ty, fields)
                .ok_or_else(|| fail("not_found", "index does not exist"))
        };
        let all = self.views.types.get(ty);
        Ok(match query {
            Query::All => Box::new(all.into_iter().flatten().map(|id| (None, id))),
            Query::Members { group, descending } => {
                use std::ops::Bound::{Excluded, Included, Unbounded};
                let members = self.groups.get(group);
                let after = cursor.map(|(_, id)| id);
                // Nel gruppo i tipi sono in ordine: il più piccolo id possibile
                // apre quelli richiesti.
                let first = Identity::new(ty, Key::Int(i64::MIN));
                let ids = members.map(|ids| match (after, *descending) {
                    (Some(id), false) => ids.range(Excluded(id), Unbounded),
                    (Some(id), true) => ids.range(Included(&first), Excluded(id)),
                    (None, _) => ids.range(Included(&first), Unbounded),
                });
                let ids = ids.into_iter().flatten();
                if *descending {
                    Box::new(ids.rev().skip_while(|id| id.ty != *ty).map(|id| (None, id)))
                } else {
                    Box::new(ids.take_while(|id| id.ty == *ty).map(|id| (None, id)))
                }
            }
            Query::Ids {
                lower,
                upper,
                descending,
            } => {
                use std::ops::Bound::{Excluded, Included, Unbounded};
                let bound = |key: &Option<Key>| key.clone().map(|key| Identity::new(ty, key));
                let (lower, upper) = (bound(lower), bound(upper));
                let mut from = lower.as_ref().map_or(Unbounded, Included);
                let mut to = upper.as_ref().map_or(Unbounded, Included);
                if let Some((_, id)) = cursor {
                    *(if *descending { &mut to } else { &mut from }) = Excluded(id);
                }
                let ids = all.map(|ids| ids.range(from, to));
                let ids = ids.into_iter().flatten();
                if *descending {
                    Box::new(ids.rev().map(|id| (None, id)))
                } else {
                    Box::new(ids.map(|id| (None, id)))
                }
            }
            Query::In(fields, values) => {
                let rows = index(fields)?;
                Box::new(
                    values
                        .iter()
                        .flat_map(|key| rows.get(key).into_iter().flatten().map(move |id| (Some(key), id))),
                )
            }
            Query::Range {
                fields,
                lower,
                upper,
                inclusive,
                descending,
            } => {
                use std::ops::Bound::{Excluded, Included};
                let rows = index(fields)?;
                // BTreeMap::range non accetta un intervallo vuoto o invertito.
                if lower > upper || (lower == upper && *inclusive != (true, true)) {
                    return Ok(Box::new(std::iter::empty()));
                }
                use std::ops::Bound::Unbounded;
                let mut from = if inclusive.0 { Included(lower) } else { Excluded(lower) };
                let mut to = if inclusive.1 { Included(upper) } else { Excluded(upper) };
                // Il resto degli oggetti con la chiave del cursore, poi le altre.
                let mut same = None;
                if let Some((key, id)) = cursor {
                    if key < lower || key > upper || (key == lower && !inclusive.0) || (key == upper && !inclusive.1) {
                        return Err(fail("invalid_param", "the page position is outside the index range"));
                    }
                    let (start, end) = if *descending {
                        to = Excluded(key);
                        (Unbounded, Excluded(id))
                    } else {
                        from = Excluded(key);
                        (Excluded(id), Unbounded)
                    };
                    same = rows.get(key).map(|ids| (key, ids.range(start, end)));
                }
                let same = same
                    .into_iter()
                    .flat_map(|(key, ids)| ids.map(move |id| (Some(key), id)));
                let entries = rows
                    .range::<Vec<Scalar>, _>((from, to))
                    .flat_map(|(key, ids)| ids.iter().map(move |id| (Some(key), id)));
                if *descending {
                    Box::new(same.rev().chain(entries.rev()))
                } else {
                    Box::new(same.chain(entries))
                }
            }
        })
    }

    /// Come [`Self::published`], con i record. Nel group commit vede anche le
    /// revisioni precedenti del lotto.
    pub(crate) fn matching<'q>(
        &'q self,
        ty: &'q str,
        query: &'q Query,
        cursor: Option<&'q crate::exec::Cursor>,
    ) -> Result<crate::exec::Entries<'q>> {
        let base = self
            .published(ty, query, cursor)?
            .map(|(key, id)| (key.map_or(&[][..], Vec::as_slice), id, &self.objects[id]));
        let overlay = self.overlay.map(|o| &o.objects);
        let changed: Vec<_> = overlay.into_iter().flatten().filter(|(id, _)| id.ty == *ty).collect();
        if changed.is_empty() {
            return Ok(Box::new(base.map(|(key, id, row)| (Cow::Borrowed(key), id, row))));
        }
        let descending = matches!(
            query,
            Query::Range { descending: true, .. }
                | Query::Ids { descending: true, .. }
                | Query::Members { descending: true, .. }
        );
        let mut staged: Vec<(Vec<Scalar>, &Identity, &Record)> = changed
            .into_iter()
            .filter_map(|(id, row)| {
                let row = row.as_ref()?;
                Some((query.entry(id, &row.with_defaults(self.defaults.get(ty)))?, id, row))
            })
            .filter(|(key, id, _)| {
                cursor.is_none_or(|(at, last)| {
                    let order = (key, *id).cmp(&(at, last));
                    if descending {
                        order.is_lt()
                    } else {
                        order.is_gt()
                    }
                })
            })
            .collect();
        staged.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
        if descending {
            staged.reverse();
        }
        let mut base = base
            .filter(move |(_, id, _)| !overlay.is_some_and(|rows| rows.contains_key(*id)))
            .peekable();
        let mut staged = staged.into_iter().peekable();
        Ok(Box::new(std::iter::from_fn(move || {
            let published = match (base.peek(), staged.peek()) {
                (Some(a), Some(b)) => {
                    let order = (a.0, a.1).cmp(&(b.0.as_slice(), b.1));
                    if descending {
                        order.is_gt()
                    } else {
                        order.is_lt()
                    }
                }
                (next, _) => next.is_some(),
            };
            if published {
                base.next().map(|(key, id, row)| (Cow::Borrowed(key), id, row))
            } else {
                staged.next().map(|(key, id, row)| (Cow::Owned(key), id, row))
            }
        })))
    }
}

impl Database {}

impl<'a> View<'a> {
    /// `revision_conflict` se la lettura darebbe oggi un altro risultato.
    pub(super) fn check_members(&self, check: &MemberCheck) -> Result<()> {
        let limit = check.prefix.as_ref().map_or(usize::MAX, |(limit, _)| *limit);
        let state = self.committed();
        let mut seen = Seen::default();
        let unchanged = state
            .matching(&check.ty, &check.query, check.after.as_ref())?
            .take(limit)
            .all(|(_, id, row)| seen.accept(check, id, row));
        let same_end = match &check.prefix {
            Some((_, last)) => seen.last == last.as_ref(),
            None => true,
        };
        if unchanged && seen.count == check.count && same_end {
            Ok(())
        } else {
            Err(fail(
                "revision_conflict",
                format!("the `{}` records matching a previous read have changed", check.ty),
            ))
        }
    }

    /// Verifica più letture alla stessa revisione, senza scrivere.
    pub(super) fn check_reads(&self, ops: &[WriteOp]) -> Result<()> {
        for op in ops {
            match op {
                WriteOp::Members(check) => self.check_members(check)?,
                WriteOp::Expect(id, version) => {
                    if self.working_object(id).map(|r| r.version) != *version {
                        return Err(fail(
                            "revision_conflict",
                            format!("object {id} changed after it was read"),
                        ));
                    }
                }
                _ => return Err(fail("invalid_param", "expected read checks")),
            }
        }
        Ok(())
    }
}
