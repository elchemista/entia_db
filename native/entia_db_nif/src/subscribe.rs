//! Sottoscrizioni, conferme e cursori delle cache.
use super::*;

/// Finestra in byte predefinita di una sottoscrizione con `max_pending`.
pub(super) const DEFAULT_PENDING_BYTES: u64 = 64 * 1024 * 1024;

// Il marcatore occupa la stessa coda ordinata dei delta. Il worker applica
// la pagina al marcatore, dopo i commit inclusi nella lettura e prima dei
// successivi. La pagina stessa torna come risultato della NIF, senza una
// seconda copia nella mailbox. La codifica avviene fuori da tutti i lock.
pub(super) fn cache_read<'a>(env: Env<'a>, sub: &SubResource, op: Atom, params: Term<'a>) -> Res<Term<'a>> {
    let page = {
        let guard = sub.db.read_db();
        let db = guard.as_ref().ok_or_else(closed)?;
        db.check_storage()?;
        let mut state = sub.db.subs();
        let owner = state.subscribers.get_mut(&sub.id).ok_or_else(closed)?;
        if owner.pid != env.pid() {
            return Err(arg_error("only the cache worker can advance its cursor"));
        }
        let (page, marker) = if op == atoms::cache_page() {
            let limit = params
                .decode::<usize>()
                .map_err(|_| arg_error("invalid cache batch_size"))?;
            let mut cursor = owner.cursor.take().ok_or_else(|| arg_error("no active cache cursor"))?;
            // Il lock di lettura stabilizza la sottoscrizione. Le altre
            // cache possono avanzare e confermare delta in parallelo.
            drop(state);
            let page = db.cache_page(&mut cursor, limit)?;
            if !page.done {
                sub.db.subs().subscribers.get_mut(&sub.id).ok_or_else(closed)?.cursor = Some(cursor);
            }
            (Some(page), (op, sub.id).encode(env))
        } else {
            drop(state);
            (None, (op, sub.id, db.revision(), params).encode(env))
        };
        let subscribers = sub.db.subs();
        if !sub.db.delivery.queue_marker(&subscribers, sub.id, env.pid(), marker) {
            drop(subscribers);
            // Corsia vuota o budget esaurito. Non accodare oltre il limite.
            sub.db.delivery.drain_lane(sub.id);
            env.send(&env.pid(), marker).map_err(|_| closed())?;
        }
        page
    };
    let Some(page) = page else {
        return Ok(atoms::ok().encode(env));
    };
    let mut maps = BatchMaps::default();
    let mut encode_id = identity_encoder(env);
    let rows = page
        .rows
        .iter()
        .map(|(id, fields)| ((sub.id, encode_id(id)), maps.encode(env, fields)).encode(env))
        .collect::<Vec<_>>();
    Ok((atoms::ok(), (page.revision, rows, page.done)).encode(env))
}

pub(super) fn execute_sub<'a>(
    env: Env<'a>,
    sub: &ResourceArc<SubResource>,
    action: Term<'a>,
    params: Term<'a>,
) -> Res<Term<'a>> {
    let op: Atom = action
        .decode()
        .map_err(|_| arg_error("subscription operations are :info"))?;
    if op == atoms::cache_page() || op == atoms::cache_sync() {
        return cache_read(env, sub, op, params);
    }
    if op == atoms::demand() {
        let n = params
            .decode::<u64>()
            .map_err(|_| arg_error("expected an acknowledgement count"))?;
        let mut state = sub.db.subs();
        let s = state.subscribers.get_mut(&sub.id).ok_or_else(closed)?;
        if s.window.is_none() || n == 0 || n > s.unacked {
            return Err(arg_error("invalid acknowledgement count"));
        }
        s.unacked -= n;
        if s.byte_window.is_some() {
            let freed: u64 = s.sizes.drain(..n as usize).sum();
            s.unacked_bytes -= freed;
        }
        return Ok((atoms::ok(), s.unacked).encode(env));
    }
    if op != atoms::info() {
        return Err(arg_error("subscription operations are :info"));
    }
    let active = sub.db.subs().subscribers.contains_key(&sub.id);
    let mut m = Term::map_new(env);
    m = m.map_put(atoms::id().encode(env), sub.id.encode(env)).unwrap();
    m = m.map_put(atoms::closed().encode(env), (!active).encode(env)).unwrap();
    Ok((atoms::ok(), m).encode(env))
}

/// `selector` è un testo `WATCH` oppure un selettore strutturato.
/// `opts`: `fields`, `where`, `on`, `delivery` e `since`.
#[rustler::nif(schedule = "DirtyIo")]
pub(super) fn subscribe<'a>(env: Env<'a>, db: ResourceArc<DbResource>, selector: Term<'a>, opts: Term<'a>) -> Term<'a> {
    let result = (|| {
        let (cache, opts) = match opts.decode::<(Atom, Term)>() {
            Ok((tag, opts)) if tag == atoms::cache() => (true, opts),
            _ => (false, opts),
        };
        let mut opts = decode_opts(opts)?;
        // `max_pending: :infinity` esclude la finestra predefinita del database.
        let window = match opts.remove("max_pending") {
            None => db.default_window,
            Some(t) if t.decode::<Atom>().is_ok_and(|a| a == atoms::infinity()) => None,
            Some(t) => Some(
                t.decode::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| arg_error("max_pending must be positive or :infinity"))?,
            ),
        };
        // La finestra in byte vale solo con conferme (`demand`): senza
        // indicazioni una finestra a conteggio ha un limite sicuro in byte.
        let byte_window = match opts.remove("max_pending_bytes") {
            None => window.and(Some(db.default_bytes.unwrap_or(DEFAULT_PENDING_BYTES))),
            Some(t) if t.decode::<Atom>().is_ok_and(|a| a == atoms::infinity()) => None,
            Some(t) => Some(
                t.decode::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| arg_error("max_pending_bytes must be positive or :infinity"))?,
            ),
        };
        if byte_window.is_some() && window.is_none() {
            return Err(arg_error("max_pending_bytes requires max_pending"));
        }
        let delivery = match opts.remove("delivery") {
            None => core::Delivery::Delta,
            Some(t) => match t.decode::<Atom>() {
                Ok(a) if a == atoms::delta_mode() => core::Delivery::Delta,
                Ok(a) if a == atoms::binary() => core::Delivery::Binary,
                Ok(a) if a == atoms::reference() => core::Delivery::Reference,
                Ok(a) if a == atoms::materialized() => core::Delivery::Materialized,
                _ => {
                    return Err(core::Error::new(
                        "invalid_selector",
                        core::Phase::Subscribe,
                        "delivery must be :delta, :reference, :binary or :materialized",
                    ))
                }
            },
        };
        let since = match opts.remove("since") {
            None => None,
            Some(t) if t.decode::<Atom>().is_ok_and(|a| a == atoms::nil()) => None,
            Some(t) => Some(t.decode::<u64>().map_err(|_| arg_error("since must be a revision"))?),
        };
        let spec = if selector.is_binary() {
            if !opts.is_empty() {
                return Err(core::Error::new(
                    "invalid_selector",
                    core::Phase::Subscribe,
                    "a WATCH text accepts only the delivery and since options",
                ));
            }
            let text: String = selector
                .decode()
                .map_err(|_| arg_error("WATCH text must be valid UTF-8"))?;
            core::Database::parse_watch(&text)?
        } else {
            let rest: Vec<(core::Term, core::Term)> = opts
                .into_iter()
                .map(|(k, v)| Ok((core::Term::Atom(k), to_core(v, 0)?)))
                .collect::<Res<_>>()?;
            core::decode::watch(&to_core(selector, 0)?, &core::Term::Map(rest))?
        };
        let pid = env.pid();
        let mut state = Session::new(env, &db);
        advance(env, &db, &mut state)?;
        let (slot, subs) = state.parts();
        let database = slot.as_mut().ok_or_else(closed)?;
        if db.delivery.available(subs) < delivery::TERMINAL {
            return Err(overloaded("delivery queue has no room for a subscription"));
        }
        db.delivery.start()?;
        let (id, messages, cursor) = if cache {
            if since.is_some() || delivery != core::Delivery::Delta {
                return Err(arg_error("cache requires a complete delta stream"));
            }
            let (id, cursor) = database.subscribe_cache(spec)?;
            (id, Vec::new(), Some(Box::new(cursor)))
        } else {
            let (id, messages) = database.subscribe(spec, delivery, since)?;
            (id, messages, None)
        };
        let registered = !matches!(
            messages.first(),
            Some(core::Notification {
                message: core::Message::ResyncRequired,
                ..
            })
        );
        if registered {
            let monitor = db.monitor(Some(env), &pid);
            subs.subscribers.insert(
                id,
                Subscriber {
                    pid,
                    monitor,
                    window,
                    unacked: 0,
                    byte_window,
                    unacked_bytes: 0,
                    sizes: std::collections::VecDeque::new(),
                    cursor,
                },
            );
            deliver(env, &db, slot, subs, messages);
        } else {
            subs.outbox_bytes += delivery::TERMINAL;
            subs.outbox.push((
                Outgoing {
                    pid,
                    id,
                    message: DeliveryJob::Notification(core::Message::ResyncRequired),
                },
                delivery::TERMINAL,
            ));
        }
        let sub = ResourceArc::new(SubResource { db: db.clone(), id });
        Ok((atoms::ok(), (id, sub)).encode(env))
    })();
    reply(env, result)
}

#[rustler::nif(schedule = "DirtyIo")]
pub(super) fn unsubscribe(env: Env, sub: ResourceArc<SubResource>) -> Atom {
    let mut state = Session::new(env, &sub.db);
    let (slot, subs) = state.parts();
    if let Some(s) = subs.subscribers.remove(&sub.id) {
        if let Some(m) = s.monitor {
            sub.db.demonitor(Some(env), &m);
        }
    }
    if let Some(db) = slot.as_mut() {
        db.unsubscribe(sub.id);
    }
    atoms::ok()
}
