//! Query di EAL: scelta dell'indice, filtro, ordine e limite.
//!
//! L'indice restringe soltanto i candidati: il filtro intero si valuta su
//! ognuno, quindi il risultato non dipende dal percorso scelto.

use super::*;
use crate::db::members::{MemberCheck, Query};
use crate::db::views::{order, Scalar};
use crate::lint::uses_row;

/// Oggetto esaminato da una query, con i valori lazy già inclusi.
#[derive(Debug)]
pub(super) struct Row {
    pub id: Identity,
    pub fields: Arc<Fields>,
}

/// Vincoli su un campo ricavati dai termini in `AND` del filtro. Gli estremi
/// sono coppie (valore, incluso).
#[derive(Default)]
struct Bounds {
    eq: Option<Value>,
    lower: Option<(Value, bool)>,
    upper: Option<(Value, bool)>,
}

struct Access {
    query: Query,
    /// Il percorso segue già l'ordine richiesto: ci si può fermare al limite.
    ordered: bool,
}

/// Maggiore di ogni valore salvabile (vedi [`order`]).
const TOP: Value = Value::Float(f64::NAN);

fn conjuncts<'e>(e: &'e Expr, out: &mut Vec<(&'e str, BinOp, &'e Expr)>) {
    let field = |e: &'e Expr| match e {
        Expr::Field(FieldRef {
            target: Target::Row,
            field,
        }) => Some(field.as_str()),
        Expr::Id(Target::Row) => Some("id"),
        _ => None,
    };
    let Expr::Bin(op, a, b) = e else { return };
    if *op == BinOp::And {
        conjuncts(a, out);
        conjuncts(b, out);
        return;
    }
    let flipped = match op {
        BinOp::Eq => BinOp::Eq,
        BinOp::Lt => BinOp::Gt,
        BinOp::Le => BinOp::Ge,
        BinOp::Gt => BinOp::Lt,
        BinOp::Ge => BinOp::Le,
        _ => return,
    };
    if let (Some(name), false) = (field(a), uses_row(b)) {
        out.push((name, *op, b));
    } else if let (Some(name), false) = (field(b), uses_row(a)) {
        out.push((name, flipped, a));
    }
}

/// Estremi `[lower, upper)` delle chiavi con questo prefisso e intervallo.
fn key_range(prefix: Vec<Scalar>, bounds: Option<&Bounds>) -> (Vec<Scalar>, Vec<Scalar>) {
    let number = |v: &Value| matches!(v, Value::Int(_) | Value::Float(_));
    let (mut lower, mut upper) = (prefix.clone(), prefix);
    let bounds = bounds.map(|b| (b.lower.as_ref(), b.upper.as_ref()));
    match bounds {
        None | Some((None, None)) => upper.push(Scalar(TOP)),
        Some((lo, hi)) => {
            // Un estremo assente resta nel tipo dell'altro.
            match (lo, hi) {
                (Some((v, inclusive)), _) => {
                    lower.push(Scalar(v.clone()));
                    if !inclusive {
                        lower.push(Scalar(TOP));
                    }
                }
                (None, Some((v, _))) if number(v) => lower.push(Scalar(Value::Float(f64::NEG_INFINITY))),
                (None, _) => lower.push(Scalar(Value::str(""))),
            }
            match (hi, lo) {
                (Some((v, inclusive)), _) => {
                    upper.push(Scalar(v.clone()));
                    if *inclusive {
                        upper.push(Scalar(TOP));
                    }
                }
                (None, Some((v, _))) if number(v) => upper.push(Scalar(Value::Float(f64::INFINITY))),
                (None, _) => upper.push(Scalar(TOP)),
            }
        }
    }
    (lower, upper)
}

impl<S: ReadState> Tx<'_, S> {
    pub(super) fn row(&self) -> Result<Arc<Row>> {
        self.row
            .borrow()
            .clone()
            .ok_or_else(|| exec_err("invalid_ast", "a field without an object is valid only inside a query"))
    }

    /// Valuta con l'oggetto legato ai nomi soli. In un filtro (`lenient`) un
    /// campo assente vale NULL e la logica ha tre valori, vedi [`Self::known`].
    pub(super) fn with_row<T>(
        &self,
        row: Option<Arc<Row>>,
        lenient: bool,
        eval: impl FnOnce(&Self) -> Result<T>,
    ) -> Result<T> {
        let row = self.row.replace(row);
        let previous = self.lenient.replace(lenient);
        let out = eval(self);
        self.lenient.set(previous);
        self.row.replace(row);
        out
    }

    /// Confronto dentro un filtro, `None` se ignoto: un operando assente o di
    /// tipo diverso non è né uguale né diverso. Così un campo scritto male non
    /// sceglie mai un oggetto, neppure con `!=` o `NOT`. Solo il letterale
    /// `null` verifica l'assenza.
    pub(super) fn known(&self, op: BinOp, a: (&Expr, &Value), b: (&Expr, &Value)) -> Option<bool> {
        use std::cmp::Ordering::Equal;
        let absent = |e: &Expr| matches!(e, Expr::Lit(Value::Null));
        let equality = matches!(op, BinOp::Eq | BinOp::Ne);
        let (x, y) = (a.1, b.1);
        if equality && (absent(a.0) || absent(b.0)) {
            return Some((*x == Value::Null && *y == Value::Null) == (op == BinOp::Eq));
        }
        let ord = match (x, y) {
            (Value::Bool(_), Value::Bool(_)) | (Value::Bytes(_), Value::Bytes(_)) if equality => order(x, y),
            _ => x.lang_cmp(y)?,
        };
        Some(match op {
            BinOp::Eq => ord == Equal,
            BinOp::Ne => ord != Equal,
            BinOp::Lt => ord.is_lt(),
            BinOp::Le => ord.is_le(),
            BinOp::Gt => ord.is_gt(),
            _ => ord.is_ge(),
        })
    }

    /// `AND` e `OR` a tre valori: decide l'operando noto che basta da solo.
    pub(super) fn logic(&self, op: BinOp, a: &Expr, b: &Expr) -> Result<Value> {
        let decisive = Value::Bool(op == BinOp::Or);
        let operand = |e: &Expr| match self.eval(e)? {
            v @ (Value::Bool(_) | Value::Null) => Ok(v),
            other => Err(exec_err(
                "type_error",
                format!("expected a boolean, got {}", other.type_name()),
            )),
        };
        let left = operand(a)?;
        if left == decisive {
            return Ok(left);
        }
        let right = operand(b)?;
        Ok(if right == decisive || left != Value::Null {
            right
        } else {
            Value::Null
        })
    }

    /// Un valore di tipo diverso da quello dichiarato nello schema non può
    /// corrispondere: è un errore del chiamante, non un risultato vuoto.
    fn check_schema(&self, ty: &str, e: &Expr) -> Result<()> {
        let Some(schema) = self.base.schema(ty) else {
            return Ok(());
        };
        match e {
            Expr::Not(a) => self.check_schema(ty, a),
            Expr::Bin(BinOp::And | BinOp::Or, a, b) => {
                self.check_schema(ty, a)?;
                self.check_schema(ty, b)
            }
            Expr::Bin(BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge, a, b) => {
                for (field, other) in [(a, b), (b, a)] {
                    let (Expr::Field(f), Expr::Lit(_) | Expr::Param(_)) = (&**field, &**other) else {
                        continue;
                    };
                    let Some(declared) = schema.get(&f.field).filter(|_| f.target == Target::Row) else {
                        continue;
                    };
                    let value = self.eval(other)?;
                    let numeric = |ty: &str| matches!(ty, "integer" | "float" | "number");
                    let given = value.type_name();
                    if value != Value::Null && given != declared && !(numeric(given) && numeric(declared)) {
                        return Err(exec_err(
                            "type_error",
                            format!("{ty}.{} is declared {declared} but is compared with a {given}", f.field),
                        ));
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Vincoli del filtro, `None` se un termine non può mai essere vero.
    fn bounds<'e>(&self, filter: Option<&'e Expr>) -> Result<Option<BTreeMap<&'e str, Bounds>>> {
        let mut terms = Vec::new();
        if let Some(filter) = filter {
            conjuncts(filter, &mut terms);
        }
        let mut out: BTreeMap<&str, Bounds> = BTreeMap::new();
        for (field, op, e) in terms {
            // `campo = null` cerca gli assenti, che gli indici non contengono.
            if matches!(e, Expr::Lit(Value::Null)) {
                continue;
            }
            let value = self.with_row(None, true, |tx| tx.eval(e))?;
            let possible = match op {
                BinOp::Eq => value != Value::Null,
                _ => matches!(value, Value::Int(_) | Value::Float(_) | Value::Str(_)),
            };
            if !possible {
                return Ok(None);
            }
            let b = out.entry(field).or_default();
            match op {
                BinOp::Eq => b.eq = b.eq.take().or(Some(value)),
                BinOp::Gt | BinOp::Ge => b.lower = b.lower.take().or(Some((value, op == BinOp::Ge))),
                _ => b.upper = b.upper.take().or(Some((value, op == BinOp::Le))),
            }
        }
        Ok(Some(out))
    }

    /// Percorso con meno candidati fra gli indici e l'ordine per `id`.
    fn access(&self, select: &Select, bounds: &BTreeMap<&str, Bounds>, limited: bool) -> Result<Access> {
        let (field, descending) = match &select.order {
            Some((field, descending)) => (field.as_str(), *descending),
            None => ("id", false),
        };
        // Preferenze: chiave esatta, vincolo su un indice, intervallo di `id`,
        // percorso intero. A parità, più uguaglianze, un intervallo, l'ordine.
        let ids = bounds.get("id");
        let key = |v: &Value| Key::from_value(v).ok();
        let exact = ids.and_then(|b| b.eq.as_ref()).and_then(key);
        let lower = exact
            .clone()
            .or_else(|| ids.and_then(|b| b.lower.as_ref()).and_then(|(v, _)| key(v)));
        let upper = exact
            .clone()
            .or_else(|| ids.and_then(|b| b.upper.as_ref()).and_then(|(v, _)| key(v)));
        let rank = match (&exact, &lower, &upper) {
            (Some(_), ..) => 3,
            (_, None, None) => 0,
            _ => 1,
        };
        let ordered = field == "id";
        let mut best = (rank, 0, false, ordered);
        let mut access = Access {
            query: Query::Ids {
                lower,
                upper,
                descending: ordered && descending,
            },
            ordered,
        };
        for fields in self.base.indexes(&select.ty) {
            // Un indice composto omette chi non ha tutti i suoi campi: serve
            // solo se la query li esclude comunque.
            if !fields.iter().all(|f| f == field || bounds.contains_key(f.as_str())) {
                continue;
            }
            let prefix: Vec<Scalar> = fields
                .iter()
                .map_while(|f| bounds.get(f.as_str())?.eq.clone().map(Scalar))
                .collect();
            let equal = prefix.len();
            let next = fields.get(equal);
            let range = next.and_then(|f| bounds.get(f.as_str()));
            let ordered = match next {
                None => field == "id",
                Some(f) => f == field && equal + 1 == fields.len(),
            };
            let constrained = equal > 0 || range.is_some();
            let score = (if constrained { 2 } else { 0 }, equal, range.is_some(), ordered);
            if score > best {
                best = score;
                let (lower, upper) = key_range(prefix, range);
                access = Access {
                    query: Query::Range {
                        fields: fields.to_vec(),
                        lower,
                        upper,
                        inclusive: (true, false),
                        descending: ordered && descending,
                    },
                    ordered,
                };
            }
        }
        let bounded = best.0 > 0 || (select.filter.is_none() && limited && access.ordered);
        if !bounded && !select.scan {
            return Err(exec_err(
                "index_required",
                format!(
                    "no index serves this query on `{}`: create one, use IN group, or add SCAN to visit every object",
                    select.ty
                ),
            ));
        }
        Ok(access)
    }

    /// Aggiunge l'oggetto al risultato se supera il filtro.
    fn offer(&self, select: &Select, id: &Identity, record: &Record, rows: &mut Vec<Arc<Row>>) -> Result<()> {
        self.charge(1)?;
        let record = record.with_defaults(self.base.defaults(&id.ty));
        if let Some((field, _)) = &select.order {
            if field != "id" && !record.fields.contains_key(field) {
                return Ok(());
            }
        }
        let row = Arc::new(Row {
            id: id.clone(),
            fields: Arc::clone(&record.fields),
        });
        let keep = match &select.filter {
            Some(filter) => self.with_row(Some(Arc::clone(&row)), true, |tx| tx.boolean(filter))?,
            None => true,
        };
        if keep {
            rows.push(row);
        }
        Ok(())
    }

    /// Oggetti scelti dalla query, comprese le scritture della transazione.
    /// Più di `cap` oggetti sono un errore, mai un risultato troncato.
    pub(super) fn select(&self, select: &Select, cap: usize) -> Result<Vec<Arc<Row>>> {
        let limit = match &select.limit {
            None => None,
            Some(e) => match self.eval(e)? {
                Value::Int(n) if n >= 0 => Some(usize::try_from(n).unwrap_or(usize::MAX)),
                _ => return Err(exec_err("type_error", "LIMIT must be a non-negative integer")),
            },
        };
        if let Some(filter) = &select.filter {
            self.check_schema(&select.ty, filter)?;
        }
        let Some(bounds) = self.bounds(select.filter.as_ref())? else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        if let Some(group) = &select.group {
            for id in self.members(&self.group(group)?, Some(&select.ty))? {
                if let Some(record) = self.read(&id) {
                    self.offer(select, &id, record, &mut rows)?;
                }
            }
        } else {
            let access = self.access(select, &bounds, limit.is_some())?;
            let stop = limit.unwrap_or(usize::MAX).min(cap.saturating_add(1));
            let (mut count, mut last, mut complete) = (0, None, true);
            {
                let mut entries = self.base.entries(&select.ty, &access.query)?;
                loop {
                    if access.ordered && rows.len() >= stop {
                        complete = false;
                        break;
                    }
                    let Some((id, record)) = entries.next() else { break };
                    count += 1;
                    last = Some(&id.id);
                    if self.writes.contains_key(id) {
                        self.charge(1)?;
                    } else {
                        self.offer(select, id, record, &mut rows)?;
                    }
                }
            }
            self.queries.borrow_mut().push(MemberCheck {
                ty: select.ty.clone(),
                count,
                prefix: (!complete).then(|| (count, last.cloned())),
                since: self.base.revision(),
                query: access.query,
            });
            for (id, record) in &self.writes {
                if let (true, Some(record)) = (id.ty == select.ty, record) {
                    self.offer(select, id, record, &mut rows)?;
                }
            }
        }
        let field = select.order.as_ref().filter(|(field, _)| field != "id");
        rows.sort_by(|a, b| {
            let by_field = match field {
                Some((f, _)) => match (a.fields.get(f), b.fields.get(f)) {
                    (Some(a), Some(b)) => order(a, b),
                    _ => std::cmp::Ordering::Equal,
                },
                None => std::cmp::Ordering::Equal,
            };
            by_field.then_with(|| a.id.cmp(&b.id))
        });
        if matches!(select.order, Some((_, true))) {
            rows.reverse();
        }
        rows.truncate(limit.unwrap_or(usize::MAX));
        if rows.len() > cap {
            return Err(exec_err(
                "limit_exceeded",
                format!("a query returns or changes at most {cap} objects: narrow it or add LIMIT"),
            ));
        }
        Ok(rows)
    }
}
