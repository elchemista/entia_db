//! core -> termini BEAM.
use super::*;

pub(super) fn encode_binary<'a>(env: Env<'a>, bytes: Arc<Vec<u8>>) -> Term<'a> {
    ResourceArc::new(BinaryResource(bytes))
        .make_binary(env, |r| r.0.as_slice())
        .encode(env)
}

pub(super) fn encode_error<'a>(env: Env<'a>, err: &core::Error) -> Term<'a> {
    let code = Atom::from_str(env, err.code)
        .map(|a| a.encode(env))
        .unwrap_or_else(|_| atoms::unknown().encode(env));
    let phase = Atom::from_str(env, err.phase.as_str())
        .map(|a| a.encode(env))
        .unwrap_or_else(|_| atoms::unknown().encode(env));
    let position = match err.position {
        Some(p) => (p.line, p.column).encode(env),
        None => atoms::nil().encode(env),
    };
    let path = match &err.path {
        Some(p) => p.encode(env),
        None => atoms::nil().encode(env),
    };
    let details = make_tuple(env, &[code, phase, err.message.encode(env), position, path]);
    (atoms::error(), details).encode(env)
}

pub(super) fn reply<'a>(env: Env<'a>, result: Res<Term<'a>>) -> Term<'a> {
    match result {
        Ok(term) => term,
        Err(err) => encode_error(env, &err),
    }
}

pub(super) fn encode_value<'a>(env: Env<'a>, v: &core::Value) -> Term<'a> {
    match v {
        core::Value::Null => atoms::nil().encode(env),
        core::Value::Bool(b) => b.encode(env),
        core::Value::Int(i) => i.encode(env),
        core::Value::Float(x) => x.encode(env),
        core::Value::Str(s) => (**s).encode(env),
        core::Value::Bytes(bytes) => raw::encode(env, bytes),
    }
}

pub(super) fn encode_key<'a>(env: Env<'a>, k: &core::Key) -> Term<'a> {
    match k {
        core::Key::Int(i) => i.encode(env),
        core::Key::Str(s) => (**s).encode(env),
    }
}

/// In una cella o in un delta molte identità consecutive condividono il
/// tipo. Riusa la stessa coppia di termini solo per la durata della risposta.
pub(super) fn identity_encoder<'a, 'b>(env: Env<'a>) -> impl FnMut(&'b core::Identity) -> Term<'a> {
    let mut previous = None;
    move |id| {
        let ty = id.ty.as_str();
        let key = encode_key(env, &id.id);
        if ty == "\0aggregate" {
            return (atoms::aggregate(), key).encode(env);
        }
        let (kind, name) = match previous {
            Some((last, pair)) if last == ty => pair,
            _ => {
                let (kind, name) = if let Some(name) = ty.strip_prefix("\0aggregate\0") {
                    (atoms::aggregate(), name)
                } else if let Some(name) = ty.strip_prefix(core::db::ACTOR) {
                    (atoms::actor(), name)
                } else {
                    (atoms::object(), ty)
                };
                let pair = (kind.encode(env), name.encode(env));
                previous = Some((ty, pair));
                pair
            }
        };
        make_tuple(env, &[kind, name, key])
    }
}

pub(super) fn encode_identity<'a>(env: Env<'a>, id: &core::Identity) -> Term<'a> {
    identity_encoder(env)(id)
}

pub(super) fn encode_pairs<'a, 'b, K: AsRef<str> + ?Sized + 'b>(
    env: Env<'a>,
    pairs: impl Iterator<Item = (&'b K, &'b core::Value)>,
) -> Term<'a> {
    let (keys, values): (Vec<_>, Vec<_>) = pairs
        .map(|(k, v)| (k.as_ref().encode(env), encode_value(env, v)))
        .unzip();
    Term::map_from_term_arrays(env, &keys, &values).unwrap_or_else(|_| {
        // Un risultato EAL con nomi duplicati mantiene l'ultimo valore.
        keys.into_iter()
            .zip(values)
            .fold(Term::map_new(env), |map, (key, value)| {
                map.map_put(key, value).expect("map_put on a map")
            })
    })
}

pub(super) fn encode_ref<'a>(env: Env<'a>, snapshot: &Arc<core::ObjectSnapshot>) -> Term<'a> {
    ResourceArc::new(RefResource {
        snapshot: Arc::clone(snapshot),
        binary: Default::default(),
    })
    .encode(env)
}

pub(super) fn encode_payload<'a>(env: Env<'a>, p: &core::Payload) -> Term<'a> {
    match p {
        core::Payload::Binary(bytes) => encode_binary(env, bytes.bytes().clone()),
        core::Payload::Fields(f) => encode_pairs(env, f.iter()),
        core::Payload::Ref(r) => encode_ref(env, r),
    }
}

/// Stato di un oggetto in una simulazione: campi, appartenenze e versione.
pub(super) fn encode_record<'a>(env: Env<'a>, r: &Option<core::Record>) -> Term<'a> {
    match r {
        None => atoms::nil().encode(env),
        Some(r) => {
            let groups: Vec<Term> = r
                .groups
                .iter()
                .filter(|g| !g.name.starts_with('\0'))
                .map(|g| {
                    make_tuple(
                        env,
                        &[atoms::group().encode(env), g.name.encode(env), encode_key(env, &g.key)],
                    )
                })
                .collect();
            let mut m = Term::map_new(env);
            m = m
                .map_put(atoms::fields().encode(env), encode_pairs(env, r.fields.iter()))
                .unwrap();
            m = m.map_put(atoms::groups().encode(env), groups.encode(env)).unwrap();
            m = m.map_put(atoms::version().encode(env), r.version.encode(env)).unwrap();
            m
        }
    }
}

pub(super) fn encode_event<'a>(env: Env<'a>, e: &core::Event) -> Term<'a> {
    make_tuple(
        env,
        &[
            atoms::event().encode(env),
            e.name.encode(env),
            encode_pairs(env, e.fields.iter().map(|(k, v)| (k, v))),
        ],
    )
}

fn encode_changes<'a>(env: Env<'a>, changes: &[core::Change]) -> Vec<Term<'a>> {
    changes
        .iter()
        .map(|c| {
            Term::map_new(env)
                .map_put(atoms::object(), encode_identity(env, &c.identity))
                .and_then(|m| m.map_put(atoms::before(), encode_record(env, &c.before)))
                .and_then(|m| m.map_put(atoms::after(), encode_record(env, &c.after)))
                .expect("map_put on a map")
        })
        .collect()
}

fn encode_fired<'a>(env: Env<'a>, fired: &[core::exec::Fired]) -> Vec<Term<'a>> {
    let nil = atoms::nil().encode(env);
    fired
        .iter()
        .map(|f| {
            let object = f.subject.as_ref().map_or(nil, |s| encode_identity(env, s));
            Term::map_new(env)
                .map_put(atoms::rule(), &f.rule)
                .and_then(|m| m.map_put(atoms::object(), object))
                .and_then(|m| m.map_put(atoms::event(), f.event.as_ref().map_or(nil, |e| e.encode(env))))
                .and_then(|m| m.map_put(atoms::depth(), f.depth))
                .expect("map_put on a map")
        })
        .collect()
}

fn encode_mail<'a>(env: Env<'a>, mail: &[(core::Identity, String, i64)]) -> Vec<Term<'a>> {
    mail.iter()
        .map(|(id, name, delay)| (encode_identity(env, id), name, delay).encode(env))
        .collect()
}

fn encode_schedules<'a>(env: Env<'a>, schedules: &[core::db::PlannedSchedule]) -> Vec<Term<'a>> {
    use super::core::db::PlannedSchedule;
    schedules
        .iter()
        .map(|s| {
            let map = Term::map_new(env);
            match s {
                PlannedSchedule::Set {
                    action,
                    target,
                    after_ms,
                } => map
                    .map_put(atoms::action(), action)
                    .and_then(|m| m.map_put(atoms::target(), encode_identity(env, target)))
                    .and_then(|m| m.map_put(atoms::after(), after_ms)),
                PlannedSchedule::Cancel(key) => map.map_put(atoms::cancel(), key),
            }
            .expect("map_put on a map")
        })
        .collect()
}

fn encode_step<'a>(env: Env<'a>, step: &core::db::Step) -> Term<'a> {
    let events: Vec<Term> = step.events.iter().map(|e| encode_event(env, e)).collect();
    Term::map_new(env)
        .map_put(atoms::result(), encode_output(env, &step.result))
        .and_then(|m| m.map_put(atoms::changes(), encode_changes(env, &step.changes)))
        .and_then(|m| m.map_put(atoms::events(), events))
        .and_then(|m| m.map_put(atoms::fired(), encode_fired(env, &step.fired)))
        .and_then(|m| m.map_put(atoms::mail(), encode_mail(env, &step.mail)))
        .and_then(|m| m.map_put(atoms::schedules(), encode_schedules(env, &step.schedules)))
        .and_then(|m| m.map_put(atoms::failed(), step.failed.clone()))
        .expect("map_put on a map")
}

pub(super) fn encode_output<'a>(env: Env<'a>, out: &core::Output) -> Term<'a> {
    match out {
        core::Output::None => atoms::nil().encode(env),
        core::Output::Value(v) => encode_value(env, v),
        core::Output::Map(m) => encode_pairs(env, m.iter().map(|(k, v)| (k, v))),
        core::Output::Rows(rows) => {
            let rows: Vec<Term> = rows
                .iter()
                .map(|(key, fields)| {
                    let id = key.to_value();
                    let fields = fields.iter().map(|(k, v)| (AsRef::<str>::as_ref(k), v));
                    encode_pairs(env, std::iter::once(("id", &id)).chain(fields))
                })
                .collect();
            rows.encode(env)
        }
        core::Output::Catalog(rows) => rows
            .iter()
            .map(|row| {
                row.iter().fold(Term::map_new(env), |map, (name, info)| {
                    let info = match info {
                        core::db::Info::Text(s) => s.encode(env),
                        core::db::Info::Number(n) => n.encode(env),
                        core::db::Info::Bool(b) => b.encode(env),
                        core::db::Info::List(names) => names.encode(env),
                        core::db::Info::Map(m) => m.iter().fold(Term::map_new(env), |map, (k, v)| {
                            map.map_put(k, v).expect("map_put on a map")
                        }),
                    };
                    map.map_put(name, info).expect("map_put on a map")
                })
            })
            .collect::<Vec<Term>>()
            .encode(env),
        core::Output::Steps { steps, changes } => {
            let result = steps
                .last()
                .map_or(atoms::nil().encode(env), |step| encode_output(env, &step.result));
            let steps: Vec<Term> = steps.iter().map(|step| encode_step(env, step)).collect();
            Term::map_new(env)
                .map_put(atoms::steps(), steps)
                .and_then(|m| m.map_put(atoms::result(), result))
                .and_then(|m| m.map_put(atoms::changes(), encode_changes(env, changes)))
                .expect("map_put on a map")
        }
        core::Output::Ref(r) => encode_ref(env, r),
        core::Output::Validation { params } => {
            let mut map = Term::map_new(env);
            for (name, usage) in params {
                let kind = match usage {
                    core::ParamUse::Value => atoms::value(),
                    core::ParamUse::Object => atoms::object(),
                    core::ParamUse::Any => atoms::any(),
                };
                map = map
                    .map_put(name.encode(env), kind.encode(env))
                    .expect("map_put on a map");
            }
            let mut out = Term::map_new(env);
            out = out.map_put(atoms::params().encode(env), map).expect("map_put on a map");
            out
        }
        core::Output::Simulation {
            result,
            changes,
            events,
            fired,
            mail,
            schedules,
            subscriptions,
            basis,
        } => {
            let changes = encode_changes(env, changes);
            let events: Vec<Term> = events.iter().map(|e| encode_event(env, e)).collect();
            let mut m = Term::map_new(env);
            m = m
                .map_put(atoms::result().encode(env), encode_output(env, result))
                .unwrap();
            m = m.map_put(atoms::changes().encode(env), changes.encode(env)).unwrap();
            m = m.map_put(atoms::events().encode(env), events.encode(env)).unwrap();
            let fired = encode_fired(env, fired);
            m = m.map_put(atoms::fired().encode(env), fired.encode(env)).unwrap();
            let mail = encode_mail(env, mail);
            m = m.map_put(atoms::mail().encode(env), mail.encode(env)).unwrap();
            m = m.map_put(atoms::schedules(), encode_schedules(env, schedules)).unwrap();
            m = m
                .map_put(atoms::subscriptions().encode(env), subscriptions.encode(env))
                .unwrap();
            let bytes = basis.to_bytes();
            let mut bin = rustler::OwnedBinary::new(bytes.len());
            bin.as_mut_slice().copy_from_slice(&bytes);
            m = m
                .map_put(atoms::basis().encode(env), bin.release(env).encode(env))
                .unwrap();
            m
        }
    }
}

pub(super) fn encode_message<'a>(env: Env<'a>, id: u64, message: &core::Message) -> Term<'a> {
    let mut encode_id = identity_encoder(env);
    match message {
        core::Message::Snapshot { revision, rows } => {
            let rows: Vec<Term> = rows
                .iter()
                .map(|(i, p)| make_tuple(env, &[encode_id(i), encode_payload(env, p)]))
                .collect();
            make_tuple(
                env,
                &[
                    atoms::snapshot().encode(env),
                    id.encode(env),
                    revision.encode(env),
                    rows.encode(env),
                ],
            )
        }
        core::Message::Delta { revision, changes } => {
            let changes: Vec<Term> = changes
                .iter()
                .map(|c| match c {
                    core::RowChange::Enter { identity, payload } => make_tuple(
                        env,
                        &[
                            atoms::enter().encode(env),
                            encode_id(identity),
                            encode_payload(env, payload),
                        ],
                    ),
                    core::RowChange::Change {
                        identity,
                        payload,
                        removed,
                    } => make_tuple(
                        env,
                        &[
                            atoms::change().encode(env),
                            encode_id(identity),
                            encode_payload(env, payload),
                            removed.encode(env),
                        ],
                    ),
                    core::RowChange::Exit { identity } => {
                        make_tuple(env, &[atoms::exit().encode(env), encode_id(identity)])
                    }
                    core::RowChange::Event(e) => encode_event(env, e),
                })
                .collect();
            make_tuple(
                env,
                &[
                    atoms::delta().encode(env),
                    id.encode(env),
                    revision.encode(env),
                    changes.encode(env),
                ],
            )
        }
        core::Message::ResyncRequired => make_tuple(env, &[atoms::resync_required().encode(env), id.encode(env)]),
    }
}

pub(super) fn encode_reply<'a>(env: Env<'a>, reply: core::db::Reply) -> Term<'a> {
    use super::core::db::Reply;
    match reply {
        Reply::Result(result) => encode_output(env, &result),
        Reply::Actions(names) => names.encode(env),
        Reply::Services(services) => services.encode(env),
        Reply::Migrations(rows) => rows.encode(env),
        Reply::Schema(version, schema, defaults) => (
            version,
            schema.into_iter().collect::<HashMap<_, _>>(),
            encode_pairs(env, defaults.iter()),
        )
            .encode(env),
        Reply::Jobs(jobs) => jobs
            .into_iter()
            .map(|j| (j.id, j.origin, j.name, j.attempts, j.error, j.failed))
            .collect::<Vec<_>>()
            .encode(env),
        Reply::Done => atoms::ok().encode(env),
        Reply::Policy(policy) => {
            use super::core::db::catalog::Policy;
            match policy {
                Policy::Memory => atoms::memory().encode(env),
                Policy::Buffered(ms) => (atoms::buffered(), ms).encode(env),
                Policy::Durable => atoms::durable().encode(env),
            }
        }
        Reply::Records(rows) => {
            let mut maps = BatchMaps::default();
            rows.iter()
                .map(|row| match row {
                    Some((id, version, fields)) => {
                        (encode_key(env, &id.id), version, maps.encode(env, fields)).encode(env)
                    }
                    None => atoms::nil().encode(env),
                })
                .collect::<Vec<_>>()
                .encode(env)
        }
        Reply::Identities(ids) => ids.iter().map(identity_encoder(env)).collect::<Vec<_>>().encode(env),
        Reply::Rows(rows) => {
            let mut encode_id = identity_encoder(env);
            rows.iter()
                .map(|(id, p)| (encode_id(id), encode_payload(env, p)).encode(env))
                .collect::<Vec<_>>()
                .encode(env)
        }
        Reply::Lease(token) => token.encode(env),
        Reply::Pending(delay) => (atoms::pending(), delay).encode(env),
        Reply::Mail(n, name, fields) => (atoms::mail(), n, name, encode_pairs(env, fields.iter())).encode(env),
        Reply::Number(n) => n.encode(env),
        Reply::Fields(fields) => encode_pairs(env, fields.iter()),
    }
}
