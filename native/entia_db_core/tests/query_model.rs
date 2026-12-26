//! Query casuali confrontate con un modello indipendente dal motore: filtri a
//! tre valori, ordine, limiti, scritture, concorrenza e group commit.

mod common;
use common::*;
use entia_db_core::db::Proposal;
use entia_db_core::*;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % n
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

type Model = BTreeMap<Key, BTreeMap<String, Value>>;

// ---- Modello ----------------------------------------------------------------

#[derive(Debug, Clone)]
enum Operand {
    Field(&'static str),
    Lit(Value),
}

#[derive(Debug, Clone)]
enum Filter {
    Cmp(Operand, &'static str, Operand),
    And(Box<Filter>, Box<Filter>),
    Or(Box<Filter>, Box<Filter>),
    Not(Box<Filter>),
}

const FIELDS: [&str; 4] = ["a", "b", "c", "id"];

fn literal(rng: &mut Rng) -> Value {
    match rng.below(10) {
        0 => Value::Float(1.5),
        1 => Value::Float(2.0),
        2 => Value::str("x"),
        3 => Value::str(""),
        4 => Value::Bool(true),
        n => Value::Int(n as i64 - 6),
    }
}

fn filter(rng: &mut Rng, depth: usize) -> Filter {
    match rng.below(if depth == 0 { 1 } else { 6 }) {
        2 | 3 => Filter::And(filter(rng, depth - 1).into(), filter(rng, depth - 1).into()),
        4 => Filter::Or(filter(rng, depth - 1).into(), filter(rng, depth - 1).into()),
        5 => Filter::Not(filter(rng, depth - 1).into()),
        _ => {
            let field = *rng.pick(&FIELDS);
            let op = *rng.pick(&["=", "=", "=", "!=", "<", "<=", ">", ">="]);
            let equality = op == "=" || op == "!=";
            let other = match rng.below(8) {
                0 if equality => Operand::Lit(Value::Null),
                1 => Operand::Field(if rng.below(2) == 0 { "d" } else { "copy" }),
                _ => Operand::Lit(match literal(rng) {
                    Value::Bool(_) if !equality => Value::Int(1),
                    v => v,
                }),
            };
            if rng.below(4) == 0 {
                Filter::Cmp(other, op, Operand::Field(field))
            } else {
                Filter::Cmp(Operand::Field(field), op, other)
            }
        }
    }
}

fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    let number = |v: &Value| match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    };
    match (a, b) {
        (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
        (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
        _ => number(a)?.partial_cmp(&number(b)?),
    }
}

fn eval(f: &Filter, key: &Key, row: &BTreeMap<String, Value>) -> Option<bool> {
    let get = |o: &Operand| match o {
        Operand::Field("id") => key.to_value(),
        Operand::Field(f) => row.get(*f).cloned().unwrap_or(Value::Null),
        Operand::Lit(v) => v.clone(),
    };
    match f {
        Filter::Not(a) => eval(a, key, row).map(|b| !b),
        Filter::And(a, b) => match (eval(a, key, row), eval(b, key, row)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        Filter::Or(a, b) => match (eval(a, key, row), eval(b, key, row)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
        Filter::Cmp(a, op, b) => {
            let (x, y) = (get(a), get(b));
            if matches!(a, Operand::Lit(Value::Null)) || matches!(b, Operand::Lit(Value::Null)) {
                return Some((x == Value::Null && y == Value::Null) == (*op == "="));
            }
            let ord = compare(&x, &y)?;
            let boolean = matches!(x, Value::Bool(_));
            Some(match *op {
                "=" => ord.is_eq(),
                "!=" => ord.is_ne(),
                _ if boolean => return None,
                "<" => ord.is_lt(),
                "<=" => ord.is_le(),
                ">" => ord.is_gt(),
                _ => ord.is_ge(),
            })
        }
    }
}

/// Ordine fra valori di tipi diversi, come negli indici.
fn total(a: &Value, b: &Value) -> Ordering {
    compare(a, b).unwrap_or_else(|| {
        let rank = |v: &Value| match v {
            Value::Bool(_) => 0,
            Value::Int(_) | Value::Float(_) => 1,
            Value::Null => 2,
            _ => 3,
        };
        rank(a).cmp(&rank(b))
    })
}

#[derive(Debug, Clone)]
struct Query {
    filter: Option<Filter>,
    order: Option<(&'static str, bool)>,
    limit: Option<usize>,
}

fn query(rng: &mut Rng) -> Query {
    Query {
        filter: (rng.below(12) > 0).then(|| filter(rng, 3)),
        order: (rng.below(2) == 0).then(|| (*rng.pick(&FIELDS), rng.below(2) == 0)),
        limit: (rng.below(2) == 0).then(|| rng.below(6)),
    }
}

impl Query {
    fn select(&self, model: &Model) -> Vec<Key> {
        let mut keys: Vec<&Key> = model
            .iter()
            .filter(|(k, row)| self.filter.as_ref().is_none_or(|f| eval(f, k, row) == Some(true)))
            .filter(|(_, row)| self.order.is_none_or(|(f, _)| f == "id" || row.contains_key(f)))
            .map(|(k, _)| k)
            .collect();
        if let Some((field, descending)) = self.order {
            if field != "id" {
                keys.sort_by(|a, b| total(&model[*a][field], &model[*b][field]).then_with(|| a.cmp(b)));
            }
            if descending {
                keys.reverse();
            }
        }
        keys.into_iter()
            .take(self.limit.unwrap_or(usize::MAX))
            .cloned()
            .collect()
    }

    fn clauses(&self, scan: bool) -> String {
        let mut out = String::new();
        if scan {
            out += " SCAN";
        }
        if let Some(f) = &self.filter {
            out += &format!(" WHERE {}", text(f));
        }
        if let Some((f, descending)) = self.order {
            out += &format!(" ORDER BY {f}{}", if descending { " DESC" } else { "" });
        }
        if let Some(n) = self.limit {
            out += &format!(" LIMIT {n}");
        }
        out
    }
}

fn show(v: &Value) -> String {
    match v {
        Value::Float(f) => format!("{f:?}"),
        v => v.to_string(),
    }
}

fn text(f: &Filter) -> String {
    let side = |o: &Operand| match o {
        Operand::Field(f) => f.to_string(),
        Operand::Lit(v) => show(v),
    };
    match f {
        Filter::Cmp(a, op, b) => format!("{} {op} {}", side(a), side(b)),
        Filter::And(a, b) => format!("({}) AND ({})", text(a), text(b)),
        Filter::Or(a, b) => format!("({}) OR ({})", text(a), text(b)),
        Filter::Not(a) => format!("NOT ({})", text(a)),
    }
}

fn term(f: &Filter) -> Term {
    let side = |o: &Operand| match o {
        Operand::Field(f) => Term::tuple(vec![Term::atom("field"), Term::str(f)]),
        Operand::Lit(Value::Null) => Term::Nil,
        Operand::Lit(Value::Bool(b)) => Term::Bool(*b),
        Operand::Lit(Value::Int(i)) => Term::Int(*i),
        Operand::Lit(Value::Float(x)) => Term::Float(*x),
        Operand::Lit(Value::Str(s)) => Term::str(s),
        Operand::Lit(v) => panic!("unused literal {v:?}"),
    };
    let node = |op: &str, args: Vec<Term>| {
        let mut items = vec![Term::atom(op)];
        items.extend(args);
        Term::tuple(items)
    };
    match f {
        Filter::Cmp(a, op, b) => node(if *op == "=" { "==" } else { op }, vec![side(a), side(b)]),
        Filter::And(a, b) => node("and", vec![term(a), term(b)]),
        Filter::Or(a, b) => node("or", vec![term(a), term(b)]),
        Filter::Not(a) => node("not", vec![term(a)]),
    }
}

// ---- Motore -----------------------------------------------------------------

fn index(db: &mut Database, fields: &[&str]) {
    db.command(&Term::tuple(vec![
        Term::atom("index"),
        Term::str("t"),
        Term::List(fields.iter().map(|f| Term::str(f)).collect()),
        Term::Bool(false),
    ]))
    .expect("index");
}

fn random_row(rng: &mut Rng) -> BTreeMap<String, Value> {
    ["a", "b", "c"]
        .iter()
        .filter_map(|f| {
            let value = if rng.below(12) == 0 { Value::Null } else { literal(rng) };
            (rng.below(6) > 0).then(|| (f.to_string(), value))
        })
        .collect()
}

fn random_key(rng: &mut Rng) -> Key {
    match rng.below(40) {
        n if n % 6 == 0 => Key::Str(format!("k{n}").into()),
        n => Key::Int(n as i64 - 3),
    }
}

/// Lo stesso contenuto con e senza indici, e il suo modello.
fn world(rng: &mut Rng, dir: &tempfile::TempDir) -> (Database, Database, Model) {
    let model: Model = (0..45).map(|_| (random_key(rng), random_row(rng))).collect();
    let mut plain = open(dir);
    let ops: Vec<_> = model
        .iter()
        .map(|(k, row)| {
            let fields = row.iter().map(|(f, v)| (f.clone(), v.clone())).collect();
            db::WriteOp::Put(Identity::new("t", k.clone()), fields)
        })
        .collect();
    plain.write(&ops).unwrap();
    let mut indexed = plain.fork().unwrap();
    for fields in [&["a"][..], &["b"], &["a", "b"], &["b", "a"], &["a", "c", "b"], &["c"]] {
        index(&mut indexed, fields);
    }
    (plain, indexed, model)
}

fn found(out: Outcome) -> Vec<Key> {
    match out.output {
        Output::Rows(rows) => rows.into_iter().map(|(k, _)| k).collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn state(db: &mut Database) -> Model {
    let Output::Rows(rows) = run(db, "GET t SCAN").output else {
        panic!("expected rows")
    };
    rows.into_iter()
        .map(|(k, f)| (k, f.iter().map(|(n, v)| (n.to_string(), v.clone())).collect()))
        .collect()
}

/// Una scrittura casuale: testo EAL ed effetto sul modello.
fn write(rng: &mut Rng, model: &mut Model) -> String {
    let show_key = |k: &Key| k.to_value().to_string();
    match rng.below(5) {
        0 => {
            let (key, row) = (random_key(rng), random_row(rng));
            if row.is_empty() {
                return write(rng, model);
            }
            let set: Vec<String> = row.iter().map(|(f, v)| format!("{f} = {}", show(v))).collect();
            let text = format!("UPSERT t({}) WITH {}", show_key(&key), set.join(", "));
            model.entry(key).or_default().extend(row);
            text
        }
        1 | 2 => {
            let q = query(rng);
            for key in q.select(model) {
                model.remove(&key);
            }
            format!("DELETE t{}", q.clauses(true))
        }
        _ => {
            let (q, value) = (query(rng), literal(rng));
            let field = *rng.pick(&["a", "b", "c"]);
            for key in q.select(model) {
                let id = key.to_value();
                let row = model.get_mut(&key).unwrap();
                row.insert(field.into(), value.clone());
                row.insert("copy".into(), id);
            }
            if rng.below(2) == 0 {
                format!("UPDATE t{} SET {field} = {}, copy = id", q.clauses(true), show(&value))
            } else {
                format!("UPDATE t SET {field} = {}, copy = id{}", show(&value), q.clauses(true))
            }
        }
    }
}

#[test]
fn random_queries_match_the_model() {
    let mut rng = Rng(11);
    let (mut hits, mut served) = (0, 0);
    for _ in 0..6 {
        let dir = tempfile::tempdir().unwrap();
        let (mut plain, mut indexed, model) = world(&mut rng, &dir);
        for _ in 0..1500 {
            let q = query(&mut rng);
            let expected = q.select(&model);
            hits += usize::from(!expected.is_empty());
            let scan = format!("GET t{}", q.clauses(true));
            assert_eq!(found(run(&mut plain, &scan)), expected, "plain: {scan}");
            assert_eq!(found(run(&mut indexed, &scan)), expected, "indexed: {scan}");

            // Senza SCAN: o serve un indice, o il risultato è lo stesso.
            let strict = format!("GET t{}", q.clauses(false));
            match indexed.execute_text(&strict, Params::new()) {
                Ok(out) => {
                    served += 1;
                    assert_eq!(found(out), expected, "strict: {strict}");
                }
                Err(e) => assert_eq!(e.code, "index_required", "{strict}: {e}"),
            }
            let filter = q
                .filter
                .as_ref()
                .map_or(String::new(), |f| format!(" WHERE {}", text(f)));
            let all = Query {
                order: None,
                limit: None,
                ..q.clone()
            }
            .select(&model)
            .len();
            let count = format!("RETURN COUNT t SCAN{filter}");
            assert_eq!(value(&run(&mut indexed, &count)), Value::Int(all as i64), "{count}");
        }
    }
    // Il generatore copre davvero i casi interessanti.
    assert!(hits > 3000 && served > 2000, "hits {hits}, served {served}");
}

#[test]
fn text_and_ast_are_the_same_query() {
    let mut rng = Rng(5);
    for _ in 0..3000 {
        let f = filter(&mut rng, 4);
        let ast = Term::tuple(vec![
            Term::atom("eal"),
            Term::Int(1),
            Term::tuple(vec![
                Term::atom("delete"),
                Term::tuple(vec![
                    Term::atom("query"),
                    Term::str("t"),
                    Term::List(vec![Term::tuple(vec![Term::atom("where"), term(&f)])]),
                ]),
            ]),
        ]);
        let text = format!("DELETE t WHERE {}", text(&f));
        assert_eq!(
            decode::action(&ast).unwrap(),
            parser::parse_action(&text).unwrap(),
            "{text}"
        );
    }
}

/// Blocchi di più scritture: ogni istruzione vede le precedenti.
#[test]
fn random_blocks_match_the_model() {
    let mut rng = Rng(23);
    for _ in 0..12 {
        let dir = tempfile::tempdir().unwrap();
        let (plain, indexed, start) = world(&mut rng, &dir);
        for _ in 0..25 {
            let mut model = start.clone();
            let steps: Vec<String> = (0..1 + rng.below(5)).map(|_| write(&mut rng, &mut model)).collect();
            let q = query(&mut rng);
            let block = format!("ATOMIC {}\nGET t{} END", steps.join("\n"), q.clauses(true));
            for source in [&plain, &indexed] {
                let mut db = source.fork().unwrap();
                assert_eq!(found(run(&mut db, &block)), q.select(&model), "{block}");
                assert_eq!(state(&mut db), model, "{block}");
            }
        }
    }
}

/// Un'azione proposta prima di altri commit dà lo stesso stato di
/// un'esecuzione in ordine, anche con lo stato aggiornato da fantasmi.
#[test]
fn concurrent_actions_are_serializable() {
    let mut rng = Rng(37);
    let grants = Grants::default();
    for _ in 0..12 {
        let dir = tempfile::tempdir().unwrap();
        let (_, indexed, start) = world(&mut rng, &dir);
        for _ in 0..40 {
            let mut db = indexed.fork().unwrap();
            let mut scratch = start.clone();
            // Il primo commit cambia il modello prima dell'azione proposta.
            let others: Vec<String> = (0..1 + rng.below(3)).map(|_| write(&mut rng, &mut scratch)).collect();
            let action = write(&mut rng, &mut scratch);
            let plan = db.prepare_text(&action).unwrap();
            let proposal = db.propose(&plan, Params::new(), &grants).unwrap();
            // Senza effetti l'azione è già conclusa, prima degli altri commit.
            let Proposal::Commit(pending) = proposal else { continue };
            for other in &others {
                run(&mut db, other);
            }
            db.finish(&plan, pending, &grants).unwrap();
            assert_eq!(state(&mut db), scratch, "{others:?} then {action}");
        }
    }
}

/// Lo stesso in un lotto: le richieste vedono le revisioni non pubblicate.
#[test]
fn group_commit_is_serializable() {
    let mut rng = Rng(41);
    let grants = Grants::default();
    let mut staged = 0;
    for _ in 0..40 {
        let dir = tempfile::tempdir().unwrap();
        let (_, indexed, mut model) = world(&mut rng, &dir);
        let mut db = indexed;
        let mut texts = Vec::new();
        let mut requests = Vec::new();
        for _ in 0..6 {
            let mut next = model.clone();
            let action = write(&mut rng, &mut next);
            let plan = Arc::new(db.prepare_text(&action).unwrap());
            let Proposal::Commit(pending) = db.propose(&plan, Params::new(), &grants).unwrap() else {
                continue;
            };
            model = next;
            texts.push(action);
            requests.push(Request::Action {
                plan,
                pending: Box::new(pending),
                grants: grants.clone(),
                expected: None,
            });
        }
        db.begin_group();
        for request in requests {
            match db.stage_request(request) {
                Staging::Staged(_) => staged += 1,
                Staging::Done(done) => {
                    done.unwrap();
                }
            }
        }
        if let Some(group) = db.take_group().unwrap() {
            group.write().unwrap();
        }
        db.end_group(true);
        assert_eq!(state(&mut db), model, "{texts:?}");
    }
    assert!(staged > 100, "only {staged} staged requests");
}

/// Tutte le pagine di una query, seguendo i segnalibri.
fn pages(db: &mut Database, text: &str, size: usize) -> Result<Vec<Key>> {
    let mut keys = Vec::new();
    let mut after = Param::Value(Value::Null);
    loop {
        let text = format!("GET {text} PAGE $size AFTER $after");
        let given = params(vec![("size", int(size as i64)), ("after", after)]);
        let Output::Page { rows, next } = db.execute_text(&text, given)?.output else {
            panic!("expected a page")
        };
        assert!(rows.len() <= size, "{text}");
        assert!(
            next.is_none() || rows.len() == size,
            "{text}: short page before the end"
        );
        keys.extend(rows.into_iter().map(|(k, _)| k));
        match next {
            Some(token) => after = Param::Value(Value::Str(token.into())),
            None => return Ok(keys),
        }
    }
}

/// Le pagine messe in fila sono la lista intera: nessuna riga persa o doppia,
/// con ogni indice, ordine, verso e dimensione.
#[test]
fn pages_make_the_whole_list() {
    let mut rng = Rng(71);
    let (mut served, mut long) = (0, 0);
    for _ in 0..6 {
        let dir = tempfile::tempdir().unwrap();
        let (mut plain, mut indexed, model) = world(&mut rng, &dir);
        for _ in 0..500 {
            let q = Query {
                limit: None,
                ..query(&mut rng)
            };
            let expected = q.select(&model);
            let size = 1 + rng.below(7);
            long += usize::from(expected.len() > size);
            let scan = format!("t{}", q.clauses(true));
            assert_eq!(pages(&mut plain, &scan, size).unwrap(), expected, "plain: {scan}");
            assert_eq!(pages(&mut indexed, &scan, size).unwrap(), expected, "indexed: {scan}");
            let strict = format!("t{}", q.clauses(false));
            match pages(&mut indexed, &strict, size) {
                Ok(found) => {
                    served += 1;
                    assert_eq!(found, expected, "strict: {strict}");
                }
                Err(e) => assert_eq!(e.code, "index_required", "{strict}: {e}"),
            }
        }
    }
    assert!(served > 300 && long > 800, "served {served}, long {long}");
}

/// Una pagina dentro un blocco vede le scritture precedenti.
#[test]
fn a_page_sees_the_writes_of_its_block() {
    let mut rng = Rng(83);
    for _ in 0..8 {
        let dir = tempfile::tempdir().unwrap();
        let (plain, indexed, start) = world(&mut rng, &dir);
        for _ in 0..25 {
            let q = Query {
                limit: None,
                ..query(&mut rng)
            };
            let before = q.select(&start);
            let size = 1 + rng.below(5);
            if before.len() <= size {
                continue;
            }
            let mut model = start.clone();
            let change = write(&mut rng, &mut model);
            for source in [&plain, &indexed] {
                let mut db = source.fork().unwrap();
                let first = format!("GET t{} PAGE {size}", q.clauses(true));
                let Output::Page { next: Some(next), .. } = run(&mut db, &first).output else {
                    panic!("expected more pages")
                };
                // Ciò che segue l'ultima riga della prima pagina, dopo la modifica.
                let last = &before[size - 1];
                let row = &start[last];
                let after = |k: &Key| {
                    let ord = match q.order {
                        Some((f, _)) if f != "id" => total(&model[k][f], &row[f]).then_with(|| k.cmp(last)),
                        _ => k.cmp(last),
                    };
                    if matches!(q.order, Some((_, true))) {
                        ord.is_lt()
                    } else {
                        ord.is_gt()
                    }
                };
                let expected: Vec<Key> = q.select(&model).into_iter().filter(after).take(size).collect();
                let block = format!("ATOMIC {change} {first} AFTER \"{next}\" END");
                let Output::Page { rows, .. } = run(&mut db, &block).output else {
                    panic!("expected a page")
                };
                let found: Vec<Key> = rows.into_iter().map(|(k, _)| k).collect();
                assert_eq!(found, expected, "{block}");
            }
        }
    }
}

/// Un fork virtuale si comporta come una copia intera fatta nello stesso
/// istante, mentre il database vero continua a cambiare.
#[test]
fn virtual_forks_match_full_copies() {
    let mut rng = Rng(53);
    for _ in 0..25 {
        let dir = tempfile::tempdir().unwrap();
        let (_, indexed, mut live) = world(&mut rng, &dir);
        let mut db = indexed.fork().unwrap();
        for _ in 0..rng.below(4) {
            let text = write(&mut rng, &mut live);
            run(&mut db, &text);
        }
        let mut trial = db.virtual_fork().unwrap();
        let mut copy = db.begin_fork().unwrap();
        let copied = live.clone();
        let mut forked = live.clone();
        for _ in 0..12 {
            for _ in 0..rng.below(4) {
                let text = write(&mut rng, &mut live);
                run(&mut db, &text);
            }
            let text = write(&mut rng, &mut forked);
            let q = query(&mut rng);
            let read = format!("GET t{}", q.clauses(true));
            let script = format!("SIMULATE DO {text}\n{read}\nGET t SCAN END");
            let Output::Steps { steps, .. } = in_fork(&db, &mut trial, &script) else {
                panic!("expected steps")
            };
            let keys = |o: &Output| match o {
                Output::Rows(rows) => rows.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
                other => panic!("expected rows, got {other:?}"),
            };
            assert_eq!(keys(&steps[1].result), q.select(&forked), "{script}");
            let Output::Rows(rows) = &steps[2].result else {
                panic!("expected rows")
            };
            let seen: Model = rows
                .iter()
                .map(|(k, f)| (k.clone(), f.iter().map(|(n, v)| (n.to_string(), v.clone())).collect()))
                .collect();
            assert_eq!(seen, forked, "{script}");
        }
        assert_eq!(state(&mut db), live);
        // La copia iniziata prima di quelle scritture non le contiene.
        while copy.advance(&db).unwrap() {}
        assert_eq!(state(&mut copy.finish().unwrap()), copied);
    }
}

/// Nessuna sequenza di parole manda in panico il parser, e ogni rifiuto dice
/// dove si trova l'errore.
#[test]
fn mutated_queries_never_panic() {
    let vocabulary = [
        "GET", "UPDATE", "DELETE", "UPSERT", "t", "t(1)", "WHERE", "SCAN", "ORDER", "BY", "DESC", "LIMIT", "FIELDS",
        "SET", "WITH", "IN", "group", "g(1)", "a", "id", "=", "!=", "<", ">=", "AND", "OR", "NOT", "(", ")", ",", ".",
        "1", "-", "1.5", "\"x\"", "null", "true", "$p", "COUNT", "SUM", "RETURN", "ATOMIC", "END", "EXISTS", "IS", ";",
    ];
    let seeds = [
        "GET t WHERE a = 1 AND NOT ( b > 2 OR id = \"x\" ) ORDER BY a DESC LIMIT 5 FIELDS a , b",
        "UPDATE t IN group g(1) SCAN WHERE a = $p SET a = a + 1 , b = null",
        "ATOMIC DELETE t WHERE a = 1 LIMIT 2 ; UPSERT t(1) WITH a = 1 END",
        "RETURN ( COUNT t SCAN WHERE a = 1 ) + SUM t . a WHERE b = 2 AS total",
    ];
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let mut rng = Rng(3);
    let (mut accepted, mut rejected) = (0, 0);
    for _ in 0..40_000 {
        let mut words: Vec<&str> = rng.pick(&seeds).split(' ').collect();
        for _ in 0..1 + rng.below(4) {
            let at = rng.below(words.len());
            match rng.below(4) {
                0 if words.len() > 1 => {
                    words.remove(at);
                }
                1 => words.insert(at, *rng.pick(&vocabulary[..])),
                2 => {
                    let other = rng.below(words.len());
                    words.swap(at, other);
                }
                _ => words[at] = *rng.pick(&vocabulary[..]),
            }
        }
        let text = words.join(" ");
        match db.prepare_text(&text) {
            Ok(_) => accepted += 1,
            Err(e) => {
                rejected += 1;
                assert!(e.position.is_some(), "{text}: {e}");
            }
        }
    }
    assert!(accepted > 1000 && rejected > 10_000, "{accepted} / {rejected}");
    // Anche i testi troncati a metà di una parola.
    for seed in seeds {
        for end in 0..seed.len() {
            let _ = db.prepare_text(&seed[..end]);
        }
    }
}
