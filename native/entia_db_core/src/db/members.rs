//! Controllo dei risultati di una lettura: il commit di una transazione
//! verifica non solo le versioni dei record letti, ma anche che indice,
//! intervallo o scansione restituiscano ancora gli stessi oggetti.
use super::*;
use crate::Key;
use views::Scalar;

/// Una lettura alla revisione `since` vale ancora se oggi trova lo stesso
/// numero di record e nessuno è stato modificato dopo: chi entra ha una
/// versione più recente, chi esce riduce il conto. Il costo non dipende dalle
/// chiavi lette, che non serve rispedire.
#[derive(Debug, Clone)]
pub struct MemberCheck {
    pub(super) ty: String,
    pub(super) query: Query,
    pub(super) count: usize,
    /// Con un limite conta solo il prefisso letto. Se un suo record esce ne
    /// scorre dentro uno vecchio: lo rivela l'ultima chiave.
    pub(super) prefix: Option<(usize, Option<Key>)>,
    pub(super) since: u64,
}

#[derive(Debug, Clone)]
pub(super) enum Query {
    All,
    In(Vec<String>, BTreeSet<Vec<Scalar>>),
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
    fn entry(&self, row: &Record) -> Option<Vec<Scalar>> {
        match self {
            Query::All => Some(Vec::new()),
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

type Entries<'a> = Box<dyn Iterator<Item = (Option<&'a Vec<Scalar>>, &'a Identity)> + 'a>;

impl Database {
    /// Record pubblicati che la lettura trova, nel suo ordine.
    fn matching<'a>(&'a self, check: &'a MemberCheck) -> Result<Entries<'a>> {
        let index = |fields: &[String]| {
            self.views
                .index_rows(&check.ty, fields)
                .ok_or_else(|| fail("not_found", "index does not exist"))
        };
        Ok(match &check.query {
            Query::All => Box::new(
                self.views
                    .types
                    .get(&check.ty)
                    .into_iter()
                    .flatten()
                    .map(|id| (None, id)),
            ),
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
                let from = if inclusive.0 { Included(lower) } else { Excluded(lower) };
                let to = if inclusive.1 { Included(upper) } else { Excluded(upper) };
                let entries = rows
                    .range::<Vec<Scalar>, _>((from, to))
                    .flat_map(|(key, ids)| ids.iter().map(move |id| (Some(key), id)));
                if *descending {
                    Box::new(entries.rev())
                } else {
                    Box::new(entries)
                }
            }
        })
    }

    /// `revision_conflict` se la lettura darebbe oggi un altro risultato. Nel
    /// group commit vede anche le revisioni precedenti del lotto.
    pub(super) fn check_members(&self, check: &MemberCheck) -> Result<()> {
        let limit = check.prefix.as_ref().map_or(usize::MAX, |(limit, _)| *limit);
        let mut seen = Seen::default();
        let overlay = self.overlay().map(|o| &o.objects);
        let staged: Vec<_> = overlay
            .into_iter()
            .flatten()
            .filter(|(id, _)| id.ty == *check.ty)
            .collect();
        let unchanged = if staged.is_empty() {
            self.matching(check)?
                .take(limit)
                .all(|(_, id)| seen.accept(check, id, &self.objects[id]))
        } else {
            let mut found: Vec<(Vec<Scalar>, &Identity, &Record)> = self
                .matching(check)?
                .filter(|(_, id)| !overlay.is_some_and(|rows| rows.contains_key(*id)))
                .take(limit)
                .map(|(key, id)| (key.cloned().unwrap_or_default(), id, &self.objects[id]))
                .collect();
            for (id, row) in staged {
                if let Some(row) = row {
                    found.extend(check.query.entry(row).map(|key| (key, id, row)));
                }
            }
            found.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
            if matches!(check.query, Query::Range { descending: true, .. }) {
                found.reverse();
            }
            found
                .into_iter()
                .take(limit)
                .all(|(_, id, row)| seen.accept(check, id, row))
        };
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
