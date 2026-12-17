//! Materializzazione in blocco e letture brevi a costo limitato.
use super::{
    atoms, core, encode_value, raw, Arc, Atom, DbResource, Encoder, Env, Ordering, RefResource, ResourceArc, Term,
};

// Le righe di uno stesso schema hanno in genere le stesse chiavi ordinate.
// I termini dei nomi possono essere condivisi per tutta la chiamata NIF,
// anche quando le righe contengono valori diversi.
#[derive(Default)]
pub(super) struct BatchMaps<'env, 'row> {
    previous: Option<&'row core::Fields>,
    keys: Vec<Term<'env>>,
    values: Vec<Term<'env>>,
}

impl<'env, 'row> BatchMaps<'env, 'row> {
    pub(super) fn encode(&mut self, env: Env<'env>, fields: &'row core::Fields) -> Term<'env> {
        if !self
            .previous
            .is_some_and(|prev| prev.len() == fields.len() && prev.keys().eq(fields.keys()))
        {
            self.keys.clear();
            self.keys.extend(fields.keys().map(|name| name.encode(env)));
            self.previous = Some(fields);
        }
        self.values.clear();
        self.values
            .extend(fields.values().map(|value| encode_value(env, value)));
        Term::map_from_term_arrays(env, &self.keys, &self.values).expect("distinct field names")
    }
}

// Il percorso sullo scheduler normale non aspetta lock, non esegue timer
// e non decodifica richieste di dimensioni arbitrarie. Se uno dei limiti
// fallisce, Elixir ripete la lettura con execute su DirtyIo.
fn short_name(term: Term<'_>) -> Option<&str> {
    let binary = term.decode::<rustler::Binary>().ok()?;
    if binary.len() > core::value::limits::MAX_NAME_BYTES {
        return None;
    }
    let text = std::str::from_utf8(binary.as_slice()).ok()?;
    core::value::check_name_len(text, "name").ok()?;
    Some(text)
}

const SHORT_FIELDS: usize = 64;
const SHORT_TEXT_BYTES: usize = 16_384;

fn short_value<'a>(env: Env<'a>, value: &core::Value, budget: &mut usize) -> Option<Term<'a>> {
    match value {
        core::Value::Str(s) => *budget = budget.checked_sub(s.len())?,
        core::Value::Bytes(bytes) => return raw::try_encode(env, bytes),
        _ => {}
    }
    Some(encode_value(env, value))
}

fn short_fields<'a>(env: Env<'a>, fields: &core::Fields) -> Option<Term<'a>> {
    if fields.len() > SHORT_FIELDS {
        return None;
    }
    let mut budget = SHORT_TEXT_BYTES;
    let mut keys = Vec::with_capacity(fields.len());
    let mut values = Vec::with_capacity(fields.len());
    for (name, value) in fields {
        budget = budget.checked_sub(name.len())?;
        let encoded = short_value(env, value, &mut budget)?;
        keys.push(name.encode(env));
        values.push(encoded);
    }
    Term::map_from_term_arrays(env, &keys, &values).ok()
}

pub(super) fn short_read<'a>(
    env: Env<'a>,
    target: Term<'a>,
    op: Atom,
    ty: Term<'a>,
    key: Term<'a>,
) -> Option<Term<'a>> {
    if let Ok(resource) = target.decode::<ResourceArc<RefResource>>() {
        let snapshot = &resource.snapshot;
        if op == atoms::fields() {
            return Some((atoms::ok(), short_fields(env, snapshot.fields())?).encode(env));
        }
        if op != atoms::fetch() || snapshot.projection().is_some_and(|p| p.len() > SHORT_FIELDS) {
            return None;
        }
        let mut budget = SHORT_TEXT_BYTES;
        return match snapshot.fetch(short_name(key)?).ok()? {
            Some(value) => Some((atoms::ok(), short_value(env, value, &mut budget)?).encode(env)),
            None => Some(atoms::error().encode(env)),
        };
    }
    let fetch = op == atoms::fetch();
    let actor = op == atoms::actor();
    if !fetch && !actor && op != atoms::get() {
        return None;
    }
    let start = std::time::Instant::now();
    let db = target.decode::<ResourceArc<DbResource>>().ok()?;
    let ty = short_name(ty)?;
    let id = if let Ok(n) = key.decode::<i64>() {
        core::Key::Int(n)
    } else {
        core::Key::Str(Arc::from(short_name(key)?))
    };
    let guard = db.db.try_read().ok()?;
    let database = guard.as_ref()?;
    if database.check_storage().is_err() || database.needs_advance() {
        return None;
    }
    let ty = if actor { database.state_type(ty).ok()? } else { ty };
    let Some(record) = database.lookup_object(ty, id) else {
        return fetch.then(|| (atoms::ok(), [atoms::nil()].as_slice(), database.revision()).encode(env));
    };
    let fields = short_fields(env, &record.fields)?;
    if fetch {
        let row = (key, record.version, fields).encode(env);
        Some((atoms::ok(), [row].as_slice(), database.revision()).encode(env))
    } else {
        db.executions.fetch_add(1, Ordering::Relaxed);
        db.execute_us
            .fetch_add(start.elapsed().as_micros() as u64, Ordering::Relaxed);
        Some((atoms::ok(), fields).encode(env))
    }
}
