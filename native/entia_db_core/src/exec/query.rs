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

#[derive(Default)]
struct Selected {
    rows: Arc<Vec<Arc<Row>>>,
    fold: Fold,
}

/// Vincoli su un campo ricavati dai termini in `AND` del filtro. Gli estremi
/// sono coppie (valore, incluso).
#[derive(Default)]
struct Bounds {
    eq: Option<Value>,
    lower: Option<(Value, bool)>,
    upper: Option<(Value, bool)>,
}

/// Punto di una scansione: chiave dell'indice e oggetto già esaminato.
pub type Cursor = (Vec<Scalar>, Identity);

/// Lettura di una query sullo stato confermato, sospesa o conclusa.
#[derive(Debug, Clone)]
struct Scan {
    query: Query,
    order: Option<(String, bool)>,
    limit: Option<usize>,
    rows: Arc<Vec<Arc<Row>>>,
    fold: Fold,
    count: usize,
    last: Option<Key>,
    cursor: Option<Cursor>,
    work: usize,
    bytes: usize,
    visits: usize,
    complete: bool,
    done: bool,
    arranged: bool,
}

/// Scansioni di un'azione su un fork, nell'ordine in cui le esegue. Il fork
/// vede uno stato fermo: un'azione interrotta ricomincia, ritrova qui le
/// letture già fatte e continua l'ultima da dove era arrivata.
#[derive(Debug, Default)]
pub(crate) struct Scans {
    done: Vec<Scan>,
    deadline: Option<std::time::Instant>,
}

impl Scans {
    /// Tempo per cui un'azione trattiene il database prima di cedere il passo.
    const SLICE: std::time::Duration = std::time::Duration::from_micros(500);

    pub(crate) fn start(&mut self) {
        self.deadline = Some(std::time::Instant::now() + Self::SLICE);
    }

    pub(crate) fn clear(&mut self) {
        self.done.clear();
    }

    /// Ordina i risultati lunghi mentre il database è libero.
    pub(crate) fn arrange(&mut self) {
        for scan in self.done.iter_mut().filter(|s| s.done && !s.arranged) {
            arrange(Arc::make_mut(&mut scan.rows), scan.order.as_ref(), scan.limit);
            scan.arranged = true;
        }
    }

    fn expired(&self) -> bool {
        self.deadline.is_some_and(|at| std::time::Instant::now() >= at)
    }

    /// Una lettura conclusa resta per le prossime riprese, una sospesa si
    /// sposta: copiare le righe tratterrebbe il database.
    fn resume(&mut self, nth: usize, query: &Query) -> Option<Scan> {
        let saved = self.done.get(nth).filter(|scan| scan.query == *query)?;
        if saved.done {
            return Some(saved.clone());
        }
        self.done.truncate(nth + 1);
        self.done.pop()
    }

    fn save(&mut self, nth: usize, scan: Scan) {
        self.done.truncate(nth);
        self.done.push(scan);
    }
}

/// Ordine richiesto, a parità la chiave nello stesso verso, poi il limite.
fn arrange(rows: &mut Vec<Arc<Row>>, by: Option<&(String, bool)>, limit: Option<usize>) {
    let field = by.filter(|(field, _)| field != "id");
    // Al contrario, per ritrovare già ordinato ciò che lo era.
    let descending = by.is_some_and(|(_, descending)| *descending);
    rows.sort_by(|a, b| {
        let by_field = match field {
            Some((f, _)) => match (a.fields.get(f), b.fields.get(f)) {
                (Some(a), Some(b)) => order(a, b),
                _ => std::cmp::Ordering::Equal,
            },
            None => std::cmp::Ordering::Equal,
        };
        let ord = by_field.then_with(|| a.id.cmp(&b.id));
        if descending {
            ord.reverse()
        } else {
            ord
        }
    });
    rows.truncate(limit.unwrap_or(usize::MAX));
}

/// Punto raggiunto da una pagina: il valore che ordina e la chiave.
type Position = (Value, Key);

/// Ciò che una query deve restituire.
#[derive(Default, Clone, Copy)]
struct Wanted<'p> {
    limit: Option<usize>,
    paged: bool,
    after: Option<&'p Position>,
    aggregate: Option<(&'p str, Option<&'p str>)>,
}

/// Impronta della query (FNV-1a): un segnalibro vale solo per la sua.
struct Print(u64);

impl std::io::Write for Print {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Print {
    fn add(&mut self, value: &impl serde::Serialize) -> Result<()> {
        postcard::to_io(value, self)
            .map(|_| ())
            .map_err(|_| exec_err("invalid_param", "cannot encode the query"))
    }
}

// Incrementare quando cambia la codifica della posizione o dell'impronta.
const CURSOR_VERSION: u8 = 1;

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Base64 per URL, senza riempimento: il segnalibro passa ovunque com'è.
fn encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 4 / 3 + 3);
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - chunk.len()));
        for i in 0..=chunk.len() {
            out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
        }
    }
    out
}

fn decode(text: &str) -> Option<Vec<u8>> {
    if text.len() > limits::MAX_CURSOR_BYTES || text.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    for chunk in text.as_bytes().chunks(4) {
        let mut n = 0u32;
        for byte in chunk {
            n = n << 6 | ALPHABET.iter().position(|a| a == byte)? as u32;
        }
        n <<= 6 * (4 - chunk.len());
        let bytes = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
        if bytes[chunk.len() - 1..].iter().any(|b| *b != 0) {
            return None;
        }
        out.extend(&bytes[..chunk.len() - 1]);
    }
    Some(out)
}

pub(crate) fn page_size(value: &Value) -> Result<usize> {
    match value {
        Value::Int(n) if *n > 0 && *n as u64 <= limits::MAX_QUERY_ROWS as u64 => Ok(*n as usize),
        _ => Err(exec_err(
            "type_error",
            format!("PAGE needs an integer from 1 to {}", limits::MAX_QUERY_ROWS),
        )),
    }
}

/// Il formato del cursore è verificabile prima di conoscere i parametri.
/// L'impronta della query, invece, dipende dai parametri dell'esecuzione.
pub(crate) fn read_cursor(token: &Value) -> Result<(u64, Position)> {
    let read = match token {
        Value::Str(text) => decode(text),
        _ => None,
    };
    read.and_then(|bytes| {
        let ((version, print, position), tail) = postcard::take_from_bytes::<(u8, u64, Position)>(&bytes).ok()?;
        (version == CURSOR_VERSION
            && tail.is_empty()
            && check_value(&position.0).is_ok()
            && Key::from_value(&position.1.to_value()).is_ok())
        .then_some((print, position))
    })
    .ok_or_else(|| exec_err("invalid_param", "AFTER needs the `next` of a previous page"))
}

struct Access {
    query: Query,
    /// Dove comincia una pagina successiva alla prima.
    start: Option<Cursor>,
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
    fn access(&self, select: &Select, bounds: &BTreeMap<&str, Bounds>, wanted: Wanted<'_>) -> Result<Access> {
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
        // Se tutti i risultati hanno lo stesso valore, decide solo la chiave.
        let by_id = field == "id" || bounds.get(field).is_some_and(|b| b.eq.is_some());
        let ordered = by_id || exact.is_some();
        // Una pagina ha senso solo su un percorso già ordinato.
        let lead = |ordered: bool| wanted.paged && ordered;
        let mut best = (lead(ordered), rank, 0, false, ordered);
        let mut access = Access {
            query: Query::Ids {
                lower,
                upper,
                descending: ordered && descending,
            },
            ordered,
            start: None,
        };
        for fields in self.base.indexes(&select.ty) {
            // Gli indici fisici su id descrivono il payload, non la chiave EAL.
            if fields.iter().any(|f| f == "id") {
                continue;
            }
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
                None => by_id,
                Some(f) => f == field && equal + 1 == fields.len(),
            };
            let constrained = equal > 0 || range.is_some();
            let score = (
                lead(ordered),
                if constrained { 2 } else { 0 },
                equal,
                range.is_some(),
                ordered,
            );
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
                    start: None,
                };
            }
        }
        let bounded = best.1 > 0 || (select.filter.is_none() && wanted.limit.is_some() && access.ordered);
        let sorted = !wanted.paged || access.ordered;
        if bounded && !sorted && !select.scan {
            // L'indice che serve: prima le uguaglianze, poi l'ordine.
            let mut needed: Vec<&str> = bounds
                .iter()
                .filter(|(f, b)| b.eq.is_some() && **f != "id" && **f != field)
                .map(|(f, _)| *f)
                .collect();
            if field != "id" {
                needed.push(field);
            }
            return Err(exec_err(
                "index_required",
                format!(
                    "PAGE needs the rows already in order: create an index on `{}` ({}), or add SCAN to sort every page",
                    select.ty,
                    needed.join(", ")
                ),
            ));
        }
        if !bounded && !select.scan {
            return Err(exec_err(
                "index_required",
                format!(
                    "no index serves this query on `{}`: create one, use IN group, or add SCAN to visit every object",
                    select.ty
                ),
            ));
        }
        if let (Some((value, key)), true) = (wanted.after, access.ordered) {
            let at = match &access.query {
                Query::Range { fields, .. } => fields
                    .iter()
                    .map(|f| match bounds.get(f.as_str()).and_then(|b| b.eq.as_ref()) {
                        Some(eq) if f != field => Scalar(eq.clone()),
                        _ => Scalar(value.clone()),
                    })
                    .collect(),
                _ => Vec::new(),
            };
            access.start = Some((at, Identity::new(select.ty.as_str(), key.clone())));
        }
        Ok(access)
    }

    /// Valore del segnalibro per questa riga.
    fn position(select: &Select, row: &Row) -> Position {
        let value = select
            .order
            .as_ref()
            .filter(|(field, _)| field != "id")
            .and_then(|(field, _)| row.fields.get(field));
        (value.cloned().unwrap_or(Value::Null), row.id.id.clone())
    }

    /// La riga viene dopo il segnalibro, nel verso della query?
    fn follows(select: &Select, row: &Row, after: &Position) -> bool {
        let at = Self::position(select, row);
        let ord = order(&at.0, &after.0).then_with(|| at.1.cmp(&after.1));
        match &select.order {
            Some((_, true)) => ord.is_lt(),
            _ => ord.is_gt(),
        }
    }

    /// Cambia con il tipo, il filtro, i valori dei suoi parametri e l'ordine.
    fn print(&self, select: &Select) -> Result<u64> {
        fn names<'e>(e: &'e Expr, out: &mut BTreeSet<&'e str>) {
            let target = |t: &'e Target, out: &mut BTreeSet<&'e str>| match t {
                Target::Param(p) => {
                    out.insert(p);
                }
                Target::Literal { id, .. } => names(id, out),
                Target::Row => {}
            };
            match e {
                Expr::Param(p) => {
                    out.insert(p);
                }
                Expr::Field(f) => target(&f.target, out),
                Expr::Id(t) | Expr::Exists(t) | Expr::Is(t, _) => target(t, out),
                Expr::InGroup(t, g) => {
                    target(t, out);
                    names(&g.key, out);
                }
                Expr::Not(a) | Expr::Neg(a) => names(a, out),
                Expr::Bin(_, a, b) => {
                    names(a, out);
                    names(b, out);
                }
                Expr::Reduce { group, .. } => names(&group.key, out),
                Expr::Lit(_) | Expr::Aggregate { .. } => {}
            }
        }
        let mut print = Print(0xcbf2_9ce4_8422_2325);
        let order = select.order.as_ref().filter(|(field, desc)| field != "id" || *desc);
        print.add(&(&select.ty, &select.group, &select.filter, order))?;
        let mut used = BTreeSet::new();
        if let Some(group) = &select.group {
            names(&group.key, &mut used);
        }
        if let Some(filter) = &select.filter {
            names(filter, &mut used);
        }
        for name in used {
            print.add(&name)?;
            match self.param(name)? {
                Param::Ref(object) => print.add(&Param::Object(object.identity.clone()))?,
                other => print.add(other)?,
            }
        }
        Ok(print.0)
    }

    /// Una pagina e il segnalibro della successiva, assente dopo l'ultima.
    pub(super) fn page(&self, select: &Select, size: &Expr) -> Result<(Vec<Arc<Row>>, Option<String>)> {
        let size = page_size(&self.eval(size)?)?;
        let print = self.print(select)?;
        // Un segnalibro base64 può superare il limite delle normali stringhe.
        // Solo un parametro diretto di AFTER usa il limite dedicato.
        let token = match &select.after {
            Some(Expr::Param(name)) => {
                let Param::Value(value) = self.param(name)? else {
                    return Err(exec_err("invalid_param", "AFTER needs the next position of a page"));
                };
                self.charge(1)?;
                self.charge_bytes(value)?;
                Some(value.clone())
            }
            other => other.as_ref().map(|e| self.eval(e)).transpose()?,
        };
        let after = match token {
            None | Some(Value::Null) => None,
            Some(token) => {
                let (made_for, position) = read_cursor(&token)?;
                if made_for != print {
                    return Err(exec_err("invalid_param", "this `next` belongs to a different query"));
                }
                Some(position)
            }
        };
        let wanted = Wanted {
            limit: Some(size + 1),
            paged: true,
            after: after.as_ref(),
            aggregate: None,
        };
        let mut rows = Arc::unwrap_or_clone(self.select_rows(select, usize::MAX, wanted)?.rows);
        let more = rows.len() > size;
        rows.truncate(size);
        let next = rows
            .last()
            .filter(|_| more)
            .map(|row| {
                postcard::to_stdvec(&(CURSOR_VERSION, print, Self::position(select, row)))
                    .map(|bytes| encode(&bytes))
                    .map_err(|_| exec_err("invalid_param", "cannot encode the page position"))
            })
            .transpose()?;
        Ok((rows, next))
    }

    /// Restituisce la riga se supera il filtro.
    fn candidate(&self, select: &Select, id: &Identity, record: &Record) -> Result<Option<Arc<Row>>> {
        self.charge(1)?;
        let record = record.with_defaults(self.base.defaults(&id.ty));
        if let Some((field, _)) = &select.order {
            if field != "id" && !record.fields.contains_key(field) {
                return Ok(None);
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
        Ok(keep.then_some(row))
    }

    /// Legge lo stato confermato lungo il percorso scelto. Su un fork si ferma
    /// quando scade il tempo e riprende alla prossima esecuzione.
    fn scan(&self, select: &Select, access: Access, nth: usize, stop: usize, wanted: Wanted<'_>) -> Result<Scan> {
        /// Righe fra un controllo dell'orologio e il successivo.
        const CHECK: usize = 64;
        /// Oltre, conviene ordinare senza trattenere il database.
        const LONG: usize = 1024;
        let saved = self
            .scans
            .and_then(|scans| scans.borrow_mut().resume(nth, &access.query));
        // COUNT non dipende dall'ordine. Per le altre riduzioni preserva
        // l'ordine per chiave anche con indici secondari e scritture proprie.
        let streaming = wanted
            .aggregate
            .filter(|(op, _)| *op == "count" || (access.ordered && self.writes.is_empty()));
        let start = access.start;
        let mut scan = saved.unwrap_or_else(|| Scan {
            query: access.query,
            order: select.order.clone(),
            // Le righe prima del segnalibro si tolgono dopo.
            limit: wanted.limit.filter(|_| start.is_some() || wanted.after.is_none()),
            rows: Arc::default(),
            fold: Fold::default(),
            count: 0,
            last: None,
            cursor: start.clone(),
            work: 0,
            bytes: 0,
            visits: 0,
            complete: true,
            done: false,
            arranged: false,
        });
        let started = (self.work.get(), self.bytes.get(), self.visits.get());
        self.charge(scan.work)?;
        self.charge_size(scan.bytes)?;
        self.visit(scan.visits)?;
        if scan.done {
            return Ok(scan);
        }
        let mut rows = Arc::unwrap_or_clone(std::mem::take(&mut scan.rows));
        let mut interrupted = false;
        {
            let cursor = scan.cursor.take();
            let mut entries = self.base.entries(&select.ty, &scan.query, cursor.as_ref())?;
            let mut seen = 0;
            loop {
                if access.ordered && rows.len() >= stop {
                    scan.complete = false;
                    break;
                }
                let Some((key, id, record)) = entries.next() else { break };
                seen += 1;
                scan.last = Some(id.id.clone());
                if self.writes.contains_key(id) {
                    self.charge(1)?;
                } else if let Some((op, field)) = streaming.filter(|_| select.filter.is_none()) {
                    self.charge(1)?;
                    let record = record.with_defaults(self.base.defaults(&id.ty));
                    scan.fold.add(op, field, id, &record.fields)?;
                } else if let Some(row) = self.candidate(select, id, record)? {
                    if let Some((op, field)) = streaming {
                        scan.fold.add(op, field, id, &row.fields)?;
                    } else {
                        rows.push(row);
                    }
                }
                if seen % CHECK == 0 && self.scans.is_some_and(|scans| scans.borrow().expired()) {
                    scan.cursor = Some((key.into_owned(), id.clone()));
                    interrupted = true;
                    break;
                }
            }
            scan.count += seen;
        }
        scan.work = self.work.get() - started.0;
        scan.bytes = self.bytes.get() - started.1;
        scan.visits = self.visits.get() - started.2;
        scan.done = !interrupted;
        interrupted |= rows.len() > LONG;
        scan.rows = Arc::new(rows);
        if let Some(scans) = self.scans {
            scans.borrow_mut().save(nth, scan.clone());
            if interrupted {
                return Err(exec_err("interrupted", "the action yields to other processes"));
            }
        }
        Ok(scan)
    }

    /// Oggetti scelti dalla query, comprese le scritture della transazione.
    /// Più di `cap` oggetti sono un errore, mai un risultato troncato.
    pub(super) fn select(&self, select: &Select, cap: usize) -> Result<Arc<Vec<Arc<Row>>>> {
        let limit = match &select.limit {
            None => None,
            Some(e) => match self.eval(e)? {
                Value::Int(n) if n >= 0 => Some(usize::try_from(n).unwrap_or(usize::MAX)),
                _ => return Err(exec_err("type_error", "LIMIT must be a non-negative integer")),
            },
        };
        let wanted = Wanted {
            limit,
            ..Default::default()
        };
        Ok(self.select_rows(select, cap, wanted)?.rows)
    }

    pub(super) fn aggregate(&self, select: &Select, op: &str, field: Option<&str>) -> Result<Value> {
        let wanted = Wanted {
            aggregate: Some((op, field)),
            ..Default::default()
        };
        let Selected { rows, mut fold } = self.select_rows(select, usize::MAX, wanted)?;
        for row in rows.iter() {
            fold.add(op, field, &row.id, &row.fields)?;
        }
        fold.finish(op)
    }

    fn select_rows(&self, select: &Select, cap: usize, wanted: Wanted<'_>) -> Result<Selected> {
        let limit = wanted.limit;
        if let Some(filter) = &select.filter {
            self.check_schema(&select.ty, filter)?;
        }
        let Some(bounds) = self.bounds(select.filter.as_ref())? else {
            return Ok(Selected::default());
        };
        let mut fold = Fold::default();
        let mut rows: Arc<Vec<Arc<Row>>> = Arc::default();
        let mut arranged = false;
        let mut walked = false;
        let mut own = Vec::new();
        let by_id = select.order.as_ref().is_none_or(|(field, _)| field == "id");
        // I membri sono già in ordine di chiave: una pagina non li legge tutti.
        // Con scritture in corso l'appartenenza va invece ricalcolata.
        let walk = match &select.group {
            Some(group) if by_id && limit.is_some() && self.writes.is_empty() => Some(Access {
                query: Query::Members {
                    group: self.group(group)?,
                    descending: matches!(select.order, Some((_, true))),
                },
                start: wanted
                    .after
                    .map(|(_, key)| (Vec::new(), Identity::new(select.ty.as_str(), key.clone()))),
                ordered: true,
            }),
            _ => None,
        };
        if let (Some(group), None) = (&select.group, &walk) {
            for id in self.members(&self.group(group)?, Some(&select.ty))? {
                if let Some(record) = self.read(&id) {
                    own.extend(self.candidate(select, &id, record)?);
                }
            }
        } else {
            let access = match walk {
                Some(access) => access,
                None => self.access(select, &bounds, wanted)?,
            };
            let start = access.start.clone();
            walked = start.is_some();
            let stop = limit.unwrap_or(usize::MAX).min(cap.saturating_add(1));
            let nth = self.selects.replace(self.selects.get() + 1);
            let scan = self.scan(select, access, nth, stop, wanted)?;
            fold = scan.fold;
            self.queries.borrow_mut().push(MemberCheck {
                ty: select.ty.clone(),
                count: scan.count,
                prefix: (!scan.complete).then_some((scan.count, scan.last)),
                since: self.base.revision(),
                query: scan.query,
                after: start,
            });
            (rows, arranged) = (scan.rows, scan.arranged);
            for (id, record) in &self.writes {
                if let (true, Some(record)) = (id.ty == select.ty, record) {
                    own.extend(self.candidate(select, id, record)?);
                }
            }
        }
        let unordered_page = wanted.after.is_some() && !walked;
        if !arranged || !own.is_empty() || unordered_page {
            let rows = Arc::make_mut(&mut rows);
            rows.append(&mut own);
            if let Some(after) = wanted.after {
                rows.retain(|row| Self::follows(select, row, after));
            }
            arrange(rows, select.order.as_ref(), limit);
        }
        if rows.len() > cap {
            return Err(exec_err(
                "limit_exceeded",
                format!("a query returns or changes at most {cap} objects: narrow it or add LIMIT"),
            ));
        }
        Ok(Selected { rows, fold })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Database, Options, Term};

    #[test]
    fn resume_uses_the_index_key_even_when_the_value_is_lazy() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(dir.path().join("db.redb"), Options::default()).unwrap();
        let rows: Vec<_> = (1..=129)
            .map(|id| crate::db::WriteOp::Put(Identity::new("player", Key::Int(id)), Fields::new()))
            .collect();
        db.write(&rows).unwrap();
        let field = Term::str("mana");
        let add = Term::tuple(vec![
            Term::atom("add_fields"),
            Term::str("player"),
            Term::List(vec![Term::tuple(vec![field.clone(), Term::str("integer")])]),
            Term::Map(vec![(field.clone(), Term::Int(0))]),
        ]);
        let migration = Term::tuple(vec![
            Term::Int(20261224090000),
            Term::str("magic"),
            Term::str(&"a".repeat(64)),
            Term::List(vec![add]),
        ]);
        db.command(&Term::tuple(vec![
            Term::atom("catalog_migrate"),
            Term::List(vec![migration]),
        ]))
        .unwrap();
        db.command(&Term::tuple(vec![
            Term::atom("index"),
            Term::str("player"),
            Term::List(vec![field]),
            Term::Bool(false),
        ]))
        .unwrap();

        let view = db.view();
        let base = view.committed();
        let params = Params::new();
        let plan = db.prepare_text("RETURN SUM player.id WHERE mana = 0").unwrap();
        // Scadenza già raggiunta, quindi una sospensione ogni 64 candidati.
        let scans = RefCell::new(Scans {
            deadline: Some(std::time::Instant::now()),
            ..Default::default()
        });
        for seen in [64, 128] {
            let mut tx = Tx::new(&base, &params);
            tx.scans = Some(&scans);
            assert_eq!(tx.run(&plan.action).unwrap_err().code, "interrupted");
            let saved = &scans.borrow().done[0];
            assert_eq!(
                saved.cursor,
                Some((vec![Scalar(Value::Int(0))], Identity::new("player", Key::Int(seen))))
            );
            assert!(saved.rows.is_empty());
        }
        let mut tx = Tx::new(&base, &params);
        tx.scans = Some(&scans);
        tx.run(&plan.action).unwrap();
        assert_eq!(tx.output, PendingOutput::Value(Value::Int(129 * 130 / 2)));
    }
}
