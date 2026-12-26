//! Operazioni su database, piani e riferimenti (`execute_nif`).
use super::*;

#[rustler::nif(schedule = "DirtyIo", name = "execute_nif")]
pub(super) fn execute<'a>(env: Env<'a>, target: Term<'a>, action: Term<'a>, params: Term<'a>) -> Term<'a> {
    let op = action.decode::<Atom>().ok();
    let result = if op == Some(atoms::verify_backup()) {
        file_path(target).and_then(core::store::verify_backup).map(|info| {
            let mut m = Term::map_new(env);
            m = m.map_put(atoms::db_id(), format!("{:032x}", info.db_id)).unwrap();
            m = m.map_put(atoms::revision(), info.revision).unwrap();
            m = m.map_put(atoms::objects(), info.objects).unwrap();
            m = m.map_put(atoms::history_count(), info.history_count).unwrap();
            m = m.map_put(atoms::compressed(), info.compressed).unwrap();
            (atoms::ok(), m).encode(env)
        })
    } else if op == Some(atoms::validate_migrations()) || op == Some(atoms::check_migrations()) {
        to_core(params, 0).and_then(|plan| {
            let core::Term::List(files) = plan else {
                return Err(arg_error("expected migration files"));
            };
            if op == Some(atoms::validate_migrations()) {
                core::Database::validate_migrations(&files)?;
                return Ok((atoms::ok(), files.len()).encode(env));
            }
            let (count, objects) = core::Database::check_migrations(file_path(target)?, &files)?;
            Ok((atoms::ok(), count, objects).encode(env))
        })
    } else if let Ok(db) = target.decode::<ResourceArc<DbResource>>() {
        // Si misurano le azioni dell'applicazione, senza contare tick e letture di diagnostica.
        if op.is_some() {
            return reply(env, execute_db(env, &db, action, params));
        }
        let start = std::time::Instant::now();
        let result = execute_db(env, &db, action, params);
        db.execute_us
            .fetch_add(start.elapsed().as_micros() as u64, Ordering::Relaxed);
        db.executions.fetch_add(1, Ordering::Relaxed);
        if result.is_err() {
            db.errors.fetch_add(1, Ordering::Relaxed);
        }
        result
    } else if let Ok(r) = target.decode::<ResourceArc<RefResource>>() {
        execute_ref(env, &r, action, params)
    } else if let Ok(sub) = target.decode::<ResourceArc<SubResource>>() {
        execute_sub(env, &sub, action, params)
    } else if let Ok(plan) = target.decode::<ResourceArc<PlanResource>>() {
        execute_plan(env, &plan.plan, action)
    } else {
        Err(arg_error(
            "execute expects a database, a plan, a reference or a subscription",
        ))
    };
    reply(env, result)
}

/// Parametri richiesti e modalità di un piano preparato. Non tocca il database.
pub(super) fn execute_plan<'a>(env: Env<'a>, plan: &core::Plan, action: Term<'a>) -> Res<Term<'a>> {
    if !action.decode::<Atom>().is_ok_and(|a| a == atoms::info()) {
        return Err(arg_error("plan operations are :info"));
    }
    let mut params = Term::map_new(env);
    for (name, usage) in &plan.params {
        let kind = match usage {
            core::ParamUse::Value => atoms::value(),
            core::ParamUse::Object => atoms::object(),
            core::ParamUse::Any => atoms::any(),
        };
        params = params.map_put(name.encode(env), kind.encode(env)).unwrap();
    }
    let mode = match plan.action.mode {
        core::ast::Mode::Execute => atoms::execute_mode(),
        core::ast::Mode::Validate => atoms::validate(),
        core::ast::Mode::Simulate => atoms::simulate(),
    };
    let mut m = Term::map_new(env);
    m = m.map_put(atoms::params().encode(env), params).unwrap();
    m = m.map_put(atoms::mode().encode(env), mode.encode(env)).unwrap();
    m = m
        .map_put(atoms::instance().encode(env), plan.instance().encode(env))
        .unwrap();
    Ok((atoms::ok(), m).encode(env))
}

pub(super) fn execute_db<'a>(
    env: Env<'a>,
    db: &ResourceArc<DbResource>,
    action: Term<'a>,
    params: Term<'a>,
) -> Res<Term<'a>> {
    if let Ok(op) = action.decode::<Atom>() {
        // Identità dell'istanza aperta, senza attendere il lock del database.
        if op == atoms::instance() {
            if db.closed.load(Ordering::Acquire) {
                return Err(closed());
            }
            return Ok((atoms::ok(), db.instance).encode(env));
        }
        if op == atoms::namespace() {
            let guard = db.read_db();
            return Ok((atoms::ok(), guard.as_ref().ok_or_else(closed)?.namespace()).encode(env));
        }
        if op == atoms::backup() {
            return backup(env, db, params);
        }
        if op == atoms::memory() {
            return memory(env, db);
        }
        if op == atoms::metrics() {
            return metrics(env, db);
        }
        if op == atoms::due() {
            return due_work(env, db);
        }
        if op == atoms::take_ready() {
            return take_ready(env, db, params);
        }
        if op == atoms::read() {
            return read_command(env, db, params);
        }
        if op == atoms::info() {
            return info(env, db);
        }
        if op == atoms::command() {
            return run_command(env, db, params);
        }
    }
    run_action(env, db, action, params)
}

pub(super) fn backup<'a>(env: Env<'a>, db: &ResourceArc<DbResource>, params: Term<'a>) -> Res<Term<'a>> {
    let (path, gzip) = match get_tuple(params).ok().as_deref() {
        Some([path, gzip]) => (
            file_path(*path)?,
            gzip.decode::<bool>()
                .map_err(|_| arg_error("expected boolean compression"))?,
        ),
        _ => (file_path(params)?, false),
    };
    let _copy = db.backups.read().unwrap_or_else(|e| e.into_inner());
    let backup = {
        let mut state = Session::new(env, db);
        advance(env, db, &mut state)?;
        let (slot, _) = state.parts();
        slot.as_mut().ok_or_else(closed)?.begin_backup()?
    };
    // Il lock del database protegge solo flush e apertura della vista redb.
    let revision = backup.write_backup(path.as_ref(), gzip)?;
    Ok((atoms::ok(), revision).encode(env))
}

pub(super) fn memory<'a>(env: Env<'a>, db: &ResourceArc<DbResource>) -> Res<Term<'a>> {
    let guard = db.read_db();
    let types = guard.as_ref().ok_or_else(closed)?.memory();
    drop(guard);
    let mut m = Term::map_new(env);
    for (ty, usage) in types {
        let mut row = Term::map_new(env);
        for (key, value) in [
            (atoms::objects(), usage.objects),
            (atoms::fields(), usage.fields),
            (atoms::memberships(), usage.memberships),
        ] {
            row = row.map_put(key, value).unwrap();
        }
        m = m.map_put(ty, row).unwrap();
    }
    Ok((atoms::ok(), m).encode(env))
}

pub(super) fn metrics<'a>(env: Env<'a>, db: &ResourceArc<DbResource>) -> Res<Term<'a>> {
    let lanes = {
        let l = db.delivery.lanes();
        (l.backlog, l.bytes, l.lanes.len() as u64, l.peak, l.workers as u64)
    };
    let guard = db.read_db();
    let database = guard.as_ref().ok_or_else(closed)?;
    let m = database.metrics();
    let queue = {
        let p = db.pipeline();
        (
            p.queue.len() as u64,
            p.bytes,
            p.high_water,
            p.rejected,
            p.max_batch_bytes,
            p.waits,
            p.wait_us,
            p.due_advances,
        )
    };
    let stats = [
        ("executions", db.executions.load(Ordering::Relaxed)),
        ("execution_errors", db.errors.load(Ordering::Relaxed)),
        ("execute_us", db.execute_us.load(Ordering::Relaxed)),
        ("commits", m.commits),
        ("changes", m.changes),
        ("notifications", m.notifications),
        ("retries", m.retries),
        ("persistence_us", m.persistence_us),
        ("commit_us", m.commit_us),
        ("max_commit_us", m.max_commit_us),
        ("p50_commit_us", m.percentile(50)),
        ("p95_commit_us", m.percentile(95)),
        ("p99_commit_us", m.percentile(99)),
        ("publish_us", m.publish_us),
        ("batches", m.batches),
        ("batched_commits", m.batched),
        ("max_batch", m.max_batch),
        ("commit_queue", queue.0),
        ("commit_queue_bytes", queue.1),
        ("commit_queue_peak_bytes", queue.2),
        ("commit_overloaded", queue.3),
        ("max_batch_bytes", queue.4),
        ("pipeline_waits", queue.5),
        ("pipeline_wait_us", queue.6),
        ("due_advances", queue.7),
        ("delivery_backlog", lanes.0),
        ("delivery_bytes", lanes.1),
        ("delivery_lanes", lanes.2),
        ("delivery_peak_bytes", lanes.3),
        ("delivery_workers", lanes.4),
        ("resyncs", db.resyncs.load(Ordering::Relaxed)),
    ];
    let mut map = Term::map_new(env);
    for (key, value) in stats.into_iter().chain(database.diagnostics()) {
        map = map.map_put(Atom::from_str(env, key).unwrap(), value).unwrap();
    }
    Ok((atoms::ok(), map).encode(env))
}

/// Il coordinatore del runtime: cosa è dovuto e fra quanto il resto. Nessun
/// avanzamento dei timer, così un risveglio non produce commit.
pub(super) fn due_work<'a>(env: Env<'a>, db: &ResourceArc<DbResource>) -> Res<Term<'a>> {
    let guard = db.read_db();
    let database = guard.as_ref().ok_or_else(closed)?;
    database.check_storage()?;
    let work = database.due_work();
    Ok((
        atoms::ok(),
        (
            work.partitions,
            work.mail,
            work.actions,
            work.flush,
            work.leases,
            work.activate,
        ),
    )
        .encode(env))
}

/// Una partizione del runtime: un lotto di messaggi dovuti, marcati in volo.
pub(super) fn take_ready<'a>(env: Env<'a>, db: &ResourceArc<DbResource>, params: Term<'a>) -> Res<Term<'a>> {
    let (partition, limit): (u32, usize) = params.decode().map_err(|_| arg_error("expected {partition, limit}"))?;
    let mut state = Session::new(env, db);
    advance(env, db, &mut state)?;
    let (slot, _) = state.parts();
    let database = slot.as_mut().ok_or_else(closed)?;
    let (ready, next) = database.take_ready(partition, limit);
    drop(state);
    let messages: Vec<Term> = ready
        .iter()
        .map(|r| {
            (
                r.token.as_str(),
                encode_identity(env, &r.identity),
                r.seq,
                r.name.as_str(),
                encode_pairs(env, r.payload.iter()),
            )
                .encode(env)
        })
        .collect();
    Ok((atoms::ok(), messages, next).encode(env))
}

pub(super) fn read_command<'a>(env: Env<'a>, db: &ResourceArc<DbResource>, params: Term<'a>) -> Res<Term<'a>> {
    let cmd = to_core(params, 0)?;
    if !matches!(&cmd, core::Term::Tuple(parts) if parts.first().is_some_and(|tag| tag.is_atom("migrations"))) {
        advance_if_due(env, db)?;
    }
    let guard = db.read_db();
    let database = guard.as_ref().ok_or_else(closed)?;
    let reply = database.read_command(&cmd)?;
    let rev = database.revision();
    // La risposta conserva Arc immutabili alla revisione appena letta.
    drop(guard);
    Ok((atoms::ok(), encode_reply(env, reply), rev).encode(env))
}

pub(super) fn info<'a>(env: Env<'a>, db: &ResourceArc<DbResource>) -> Res<Term<'a>> {
    advance_if_due(env, db)?;
    let guard = db.read_db();
    let database = guard.as_ref().ok_or_else(closed)?;
    let mut m = Term::map_new(env);
    m = m.map_put(atoms::namespace(), database.namespace()).unwrap();
    m = m
        .map_put(atoms::persistent_history(), database.persistent_history())
        .unwrap();
    m = m
        .map_put(
            atoms::db_id().encode(env),
            format!("{:032x}", database.db_id()).encode(env),
        )
        .unwrap();
    m = m
        .map_put(atoms::instance().encode(env), database.instance().encode(env))
        .unwrap();
    m = m
        .map_put(atoms::revision().encode(env), database.revision().encode(env))
        .unwrap();
    m = m
        .map_put(atoms::log_start().encode(env), database.log_start().encode(env))
        .unwrap();
    m = m
        .map_put(
            atoms::history_capacity().encode(env),
            database.history_capacity().encode(env),
        )
        .unwrap();
    m = m
        .map_put(atoms::history_count().encode(env), database.history_count().encode(env))
        .unwrap();
    m = m
        .map_put(atoms::objects().encode(env), database.object_count().encode(env))
        .unwrap();
    m = m
        .map_put(
            atoms::subscriptions().encode(env),
            database.subscription_count().encode(env),
        )
        .unwrap();
    Ok((atoms::ok(), m).encode(env))
}

pub(super) fn run_command<'a>(env: Env<'a>, db: &ResourceArc<DbResource>, params: Term<'a>) -> Res<Term<'a>> {
    let cmd = to_core(params, 0)?;
    // Le scritture in blocco passano dal group commit.
    let write = db.read_db().as_ref().ok_or_else(closed)?.decode_write(&cmd)?;
    if let Some((ops, relaxed, grants)) = write {
        advance_if_due(env, db)?;
        return group_commit(env, db, core::Request::Write { ops, relaxed, grants }, ReplyKind::Write);
    }
    // Lease fast path: claim, rinnovo, rilascio e reset di partizione
    // restano indipendenti tranne quando trasferiscono l'autorità su
    // un'identità interessata dal lotto in volo.
    if matches!(&cmd, core::Term::Tuple(parts)
        if parts.first().is_some_and(|tag| ["claim", "release", "reset_partition"].iter().any(|t| tag.is_atom(t))))
    {
        let mut state = Session::lead(env, db);
        if state.parts().0.as_mut().ok_or_else(closed)?.command_waits(&cmd) {
            drop(state);
            state = Session::new(env, db);
        }
        let (slot, _) = state.parts();
        let database = slot.as_mut().ok_or_else(closed)?;
        let (reply, _) = database.command(&cmd)?;
        let rev = database.revision();
        drop(state);
        return Ok((atoms::ok(), encode_reply(env, reply), rev).encode(env));
    }
    let mut state = Session::new(env, db);
    // A catalog plan does not sample clocks or run expirations on an offline file.
    if !matches!(&cmd, core::Term::Tuple(parts) if parts.first().is_some_and(|tag| tag.is_atom("catalog_migrate"))) {
        advance(env, db, &mut state)?;
    }
    let (slot, subs) = state.parts();
    let database = slot.as_mut().ok_or_else(closed)?;
    let (reply, events) = database.command(&cmd)?;
    // Solo il worker di EntiaDB.Runtime esegue il flush delle scritture
    // buffered: lo prepara qui e lo scrive dopo aver rilasciato il lock,
    // così letture e commit buffered non attendono l'fsync.
    let flush = if matches!(&cmd, core::Term::Tuple(parts) if parts.first().is_some_and(|tag| tag.is_atom("persist"))) {
        database.take_flush()?
    } else {
        None
    };
    let rev = database.revision();
    let wake = flush.is_none() && database.take_wakeup();
    deliver(env, db, slot, subs, events);
    drop(state);
    if let Some(flush) = flush {
        // In caso di errore le scritture tornano in coda per il prossimo tentativo.
        flush.write()?;
    }
    let reply = encode_reply(env, reply);
    if wake {
        return Ok((atoms::ok(), reply, rev, atoms::wake()).encode(env));
    }
    Ok((atoms::ok(), reply, rev).encode(env))
}

/// Le dichiarazioni del catalogo sono serializzate insieme ai commit.
pub(super) fn define<'a>(env: Env<'a>, db: &ResourceArc<DbResource>, text: &str, params: Term<'a>) -> Res<Term<'a>> {
    if !to_params(params)?.is_empty() {
        return Err(arg_error("catalog statements take no parameters"));
    }
    let mut state = Session::new(env, db);
    advance(env, db, &mut state)?;
    let (slot, subs) = state.parts();
    let database = slot.as_mut().ok_or_else(closed)?;
    let mut outcome = database.catalog_text(text)?;
    let wake = database.take_wakeup();
    let notifications = std::mem::take(&mut outcome.notifications);
    deliver(env, db, slot, subs, notifications);
    drop(state);
    if wake {
        return Ok((atoms::ok(), atoms::ok(), outcome.revision, atoms::wake()).encode(env));
    }
    Ok((atoms::ok(), atoms::ok(), outcome.revision).encode(env))
}

/// Esegue i passi su un fork virtuale. Il lock di lettura dura poco per volta
/// e chi attende di scrivere passa sempre prima.
fn run_fork<'a>(
    env: Env<'a>,
    db: &ResourceArc<DbResource>,
    fork: &mut core::db::Fork,
    steps: Vec<core::ast::Action>,
    params: Term<'a>,
    grants: &core::Grants,
) -> Res<Term<'a>> {
    let revision = fork.revision();
    let output = core::db::run_steps(fork, steps, &to_params(params)?, grants, &mut |work| {
        db.yield_to_writers();
        work(db.read_db().as_ref().ok_or_else(closed)?);
        Ok(())
    })?;
    Ok(answer(env, revision, &output))
}

/// Una lettura lunga cede il passo a chi scrive, come una simulazione.
fn read(db: &ResourceArc<DbResource>, plan: &core::Plan, params: core::Params) -> Res<core::Outcome> {
    if core::db::is_long_read(plan) {
        let mut fork = db.read_db().as_ref().ok_or_else(closed)?.virtual_fork()?;
        return core::db::read_long(&mut fork, plan, &params, &mut |work| {
            db.yield_to_writers();
            work(db.read_db().as_ref().ok_or_else(closed)?);
            Ok(())
        });
    }
    let guard = db.read_db();
    match guard
        .as_ref()
        .ok_or_else(closed)?
        .propose(plan, params, &core::Grants::default())?
    {
        core::db::Proposal::Done(outcome) => Ok(outcome),
        core::db::Proposal::Commit(_) => Err(arg_error("expected a query")),
    }
}

fn answer<'a>(env: Env<'a>, revision: u64, output: &core::Output) -> Term<'a> {
    (atoms::ok(), encode_output(env, output), revision).encode(env)
}

/// La ricerca può cedere il lock. Se una scrittura ne ha cambiato la
/// revisione, ripeti ricerca e descrizione insieme per garantire il progresso.
fn show_at_revision(db: &ResourceArc<DbResource>, text: &str, params: core::Params) -> Res<(u64, core::Output)> {
    let guard = db.read_db();
    let database = guard.as_ref().ok_or_else(closed)?;
    let revision = database.revision();
    let Some(search) = database.show_search(text)? else {
        return Ok((revision, database.show(text, params)?));
    };
    drop(guard);
    let found = read(db, &search.plan, params.clone())?;
    let guard = db.read_db();
    let database = guard.as_ref().ok_or_else(closed)?;
    if revision == found.revision && revision == database.revision() {
        return Ok((revision, database.explain(&search, found.output)?));
    }
    Ok((database.revision(), database.show(text, params)?))
}

/// I fork con nome sono database separati, ognuno con i propri processi
/// Elixir: il comando torna analizzato a chi li gestisce.
fn fork_command<'a>(env: Env<'a>, text: &str) -> Res<Term<'a>> {
    use super::core::ast::ForkStmt;
    let command = match core::parser::parse_fork(text)? {
        ForkStmt::Create { name, persist } => (atoms::create(), name, persist).encode(env),
        ForkStmt::Run(name, text) => (atoms::run(), name, text).encode(env),
        ForkStmt::Steps(name, steps) => (atoms::steps(), name, steps).encode(env),
        ForkStmt::Drop(name) => (atoms::drop(), name).encode(env),
        ForkStmt::List => atoms::list().encode(env),
    };
    Ok((atoms::fork(), command).encode(env))
}

pub(super) fn run_action<'a>(
    env: Env<'a>,
    db: &ResourceArc<DbResource>,
    action: Term<'a>,
    params: Term<'a>,
) -> Res<Term<'a>> {
    // `{:expecting, base, azione}`: esegue solo se lo stato letto dalla
    // simulazione non è cambiato.
    let mut expected = None;
    let mut action = action;
    if let Ok(parts) = get_tuple(action) {
        if let [head, basis, inner] = parts.as_slice() {
            if head.decode::<Atom>().is_ok_and(|a| a == atoms::expecting()) {
                let bin = basis
                    .decode::<rustler::Binary>()
                    .map_err(|_| arg_error("expected a simulation basis"))?;
                expected = Some(core::Basis::from_bytes(bin.as_slice())?);
                action = *inner;
            }
        }
    }
    // `{:leased, identità, token, azione}` oppure `{:granted, [{identità, token}], azione}`.
    let mut grants = core::Grants::default();
    if let Ok(parts) = get_tuple(action) {
        match parts.as_slice() {
            [head, id, token, inner] if head.decode::<Atom>().is_ok_and(|a| a == atoms::leased()) => {
                grants.0.push((
                    to_identity(*id)?.ok_or_else(|| arg_error("expected lease identity"))?,
                    token.decode::<String>().map_err(|_| arg_error("invalid token"))?,
                ));
                action = *inner;
            }
            [head, list, inner] if head.decode::<Atom>().is_ok_and(|a| a == atoms::granted()) => {
                for item in list
                    .decode::<Vec<Term>>()
                    .map_err(|_| arg_error("expected a list of leases"))?
                {
                    match get_tuple(item).ok().as_deref() {
                        Some([id, token]) => grants.0.push((
                            to_identity(*id)?.ok_or_else(|| arg_error("expected lease identity"))?,
                            token.decode::<String>().map_err(|_| arg_error("invalid token"))?,
                        )),
                        _ => return Err(arg_error("expected {identity, token}")),
                    }
                }
                action = *inner;
            }
            _ => {}
        }
    }
    let text = action.is_binary().then(|| eal_text(action)).transpose()?;
    if let Some(text) = text {
        if grants.0.is_empty() && core::parser::is_catalog(text) {
            if expected.is_some() {
                return Err(arg_error("a simulation basis applies to one action"));
            }
            return define(env, db, text, params);
        }
        let show = core::parser::is_show(text);
        let simulation = core::parser::is_simulation(text);
        let fork = core::parser::is_fork(text);
        if (show || simulation || fork) && expected.is_some() {
            return Err(arg_error("a simulation basis applies to one action"));
        }
        if fork {
            return fork_command(env, text);
        }
        if show {
            let params = to_params(params)?;
            let (revision, output) = show_at_revision(db, text, params)?;
            return Ok(answer(env, revision, &output));
        }
        if simulation {
            let steps = core::parser::parse_simulation(text)?;
            advance_if_due(env, db)?;
            let mut fork = db.read_db().as_ref().ok_or_else(closed)?.virtual_fork()?;
            return run_fork(env, db, &mut fork, steps, params, &grants);
        }
    }
    let params = to_params(params)?;
    let registered = match get_tuple(action).ok().as_deref() {
        Some([tag, n, mode]) if tag.decode::<Atom>().is_ok_and(|a| a == atoms::registered()) => {
            Some((param_name(*n)?, param_name(*mode)?))
        }
        _ => None,
    };
    let registered = match registered {
        None => text.and_then(core::parser::parse_registered).map(|(name, mode)| {
            let mode = match mode {
                core::ast::Mode::Execute => "execute",
                core::ast::Mode::Simulate => "simulate",
                core::ast::Mode::Validate => "validate",
            };
            (name, mode.to_string())
        }),
        given => given,
    };
    let resource = action.decode::<ResourceArc<PlanResource>>().ok();
    let prepared = if resource.is_none() && registered.is_none() {
        Some(prepare_input(db.instance, action)?)
    } else {
        None
    };
    advance_if_due(env, db)?;
    let stored = match registered {
        Some((name, mode)) => {
            let mut stored = db.read_db().as_ref().ok_or_else(closed)?.registered(&name)?;
            match mode.as_str() {
                "validate" => Arc::make_mut(&mut stored).action.mode = core::ast::Mode::Validate,
                "simulate" => Arc::make_mut(&mut stored).action.mode = core::ast::Mode::Simulate,
                "execute" => {}
                _ => return Err(arg_error("invalid action mode")),
            }
            Some(stored)
        }
        None => None,
    };
    let plan: &core::Plan = if let Some(stored) = &stored {
        stored
    } else if let Some(r) = &resource {
        &r.plan
    } else {
        prepared.as_ref().unwrap()
    };
    if grants.0.is_empty() && expected.is_none() && core::db::is_long_read(plan) {
        let outcome = read(db, plan, params)?;
        return Ok(encode_commit(env, ReplyKind::Action, outcome, false));
    }
    // Fase parallela: l'azione gira sotto il lock di lettura, insieme alle
    // altre. Solo se ha effetti si prende il lock di scrittura per il commit.
    let proposal = db
        .read_db()
        .as_ref()
        .ok_or_else(closed)?
        .propose(plan, params, &grants)?;
    match proposal {
        core::db::Proposal::Done(outcome) => {
            if let Some(basis) = &expected {
                db.read_db().as_ref().ok_or_else(closed)?.check_basis(basis)?;
            }
            Ok(encode_commit(env, ReplyKind::Action, outcome, false))
        }
        // Group commit: il controllo della base e la riesecuzione di una
        // proposta superata avvengono nella preparazione del lotto.
        core::db::Proposal::Commit(pending) => {
            let plan = stored.clone().unwrap_or_else(|| Arc::new(plan.clone()));
            group_commit(
                env,
                db,
                core::Request::Action {
                    plan,
                    pending: Box::new(pending),
                    grants,
                    expected,
                },
                ReplyKind::Action,
            )
        }
    }
}

pub(super) fn execute_ref<'a>(
    env: Env<'a>,
    resource: &RefResource,
    action: Term<'a>,
    params: Term<'a>,
) -> Res<Term<'a>> {
    let snapshot = &resource.snapshot;
    let op: Atom = action
        .decode()
        .map_err(|_| arg_error("reference operations are :fetch, :fields and :info"))?;
    if op == atoms::fetch() {
        let field = param_name(params)?;
        Ok(match snapshot.fetch(&field)? {
            Some(v) => (atoms::ok(), encode_value(env, v)).encode(env),
            None => atoms::error().encode(env),
        })
    } else if op == atoms::binary() {
        let bytes = resource
            .binary
            .get_or_init(|| Arc::new(core::binary::encode(snapshot.fields(), None)));
        Ok((atoms::ok(), encode_binary(env, bytes.clone())).encode(env))
    } else if op == atoms::fields() {
        Ok((atoms::ok(), encode_pairs(env, snapshot.fields().iter())).encode(env))
    } else if op == atoms::info() {
        let mut m = Term::map_new(env);
        m = m
            .map_put(atoms::identity().encode(env), encode_identity(env, &snapshot.identity))
            .unwrap();
        m = m
            .map_put(atoms::revision().encode(env), snapshot.revision.encode(env))
            .unwrap();
        m = m
            .map_put(atoms::version().encode(env), snapshot.version.encode(env))
            .unwrap();
        let projection = match snapshot.projection() {
            Some(p) => p.encode(env),
            None => atoms::all().encode(env),
        };
        m = m.map_put(atoms::projection().encode(env), projection).unwrap();
        Ok((atoms::ok(), m).encode(env))
    } else {
        Err(arg_error("reference operations are :fetch, :fields and :info"))
    }
}
