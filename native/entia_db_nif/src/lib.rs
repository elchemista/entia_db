//! Adattatore Rustler di EntiaDB.
//!
//! Espone `open`, `check_eal`, `prepare`, `execute`, `try_read`, `subscribe`,
//! `unsubscribe` e `close`. Il linguaggio e l'esecutore vivono in
//! `entia_db_core`; qui si convertono solo termini, risorse ed errori.
//! I nomi forniti dagli utenti restano binary: l'adattatore crea atomi solo
//! dall'insieme chiuso dei codici di errore.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use entia_db_core as core;
use rustler::types::tuple::{get_tuple, make_tuple};
use rustler::{Atom, Encoder, Env, LocalPid, MapIterator, Monitor, Resource, ResourceArc, Term, TermType};

mod commit;
mod decode;
mod delivery;
mod encode;
mod execute;
mod limits;
mod raw;
mod read;
mod session;
mod subscribe;

use commit::*;
use decode::*;
use encode::*;
use read::{short_read, BatchMaps};
use session::*;
use subscribe::execute_sub;

mod atoms {
    rustler::atoms! {
        ok, error, nil, object, snapshot, delta, resync_required, enter, change, exit, event,
        registered, wake, queued, entia_db_commit, command, leased, granted, expecting, basis, actor, infinity, due, take_ready, pending, mail, binary, bytes, demand, aggregate, backup, restore,
        metrics, verify_backup, check_migrations, validate_migrations, namespace, persistent_history, compressed, cache, cache_page, cache_sync, retry, durable, buffered, memory, memberships,
        delta_mode = "delta", reference, materialized,
        get, fetch, fields, info, read, id, identity, revision, version, projection, instance, db_id,
        log_start, history_capacity, history_count, objects, subscriptions, closed, result, changes, events, before, after,
        params, value, all, unknown, group, groups, mode, validate, simulate, rule, depth, fired,
        any, page, rows, next, steps, fork, create, run, drop, list, schedules, action, target, cancel, failed,
        execute_mode = "execute"
    }
}

fn overloaded(message: &str) -> core::Error {
    core::Error::new("overloaded", core::Phase::Execute, message)
}

fn arg_error(message: impl Into<String>) -> core::Error {
    core::Error::new("invalid_param", core::Phase::Validate, message)
}

type Res<T> = Result<T, core::Error>;

fn closed() -> core::Error {
    core::Error::new("closed", core::Phase::Execute, "the database is closed")
}

#[rustler::nif(schedule = "DirtyIo")]
fn open<'a>(env: Env<'a>, path: Term<'a>, opts: Term<'a>) -> Term<'a> {
    let result = (|| {
        let opts = decode_opts(opts)?;
        let mut options = core::Options::default();
        let mut default_window = None;
        let mut default_bytes = None;
        let mut commit = limits::Commit::default();
        let mut delivery = limits::Delivery::default();
        if opts.contains_key("history") && opts.contains_key("log_retention") {
            return Err(arg_error("use either history or log_retention, not both"));
        }
        for (k, v) in &opts {
            match k.as_str() {
                "commit" => commit = limits::Commit::parse(*v)?,
                "delivery" => delivery = limits::Delivery::parse(*v)?,
                "persistent_history" => {
                    options.persistent_history = Some(
                        v.decode::<bool>()
                            .map_err(|_| arg_error("persistent_history must be boolean"))?,
                    )
                }
                "namespace" => options.namespace = Some(param_name(*v)?),
                "max_pending" => {
                    default_window = Some(
                        v.decode::<u64>()
                            .ok()
                            .filter(|n| *n > 0)
                            .ok_or_else(|| arg_error("max_pending must be positive"))?,
                    )
                }
                "max_pending_bytes" => {
                    default_bytes = Some(
                        v.decode::<u64>()
                            .ok()
                            .filter(|n| *n > 0)
                            .ok_or_else(|| arg_error("max_pending_bytes must be positive"))?,
                    )
                }
                "history" | "log_retention" => {
                    options.log_retention = v
                        .decode::<u64>()
                        .map_err(|_| arg_error("history must be a non-negative integer"))?
                }
                "wal" => {
                    options.wal_checkpoint_bytes =
                        match v.decode::<bool>() {
                            Ok(true) => 4 * 1024 * 1024,
                            Ok(false) => 0,
                            Err(_) => v.decode::<u64>().ok().filter(|n| *n > 0).ok_or_else(|| {
                                arg_error("wal must be boolean or a positive checkpoint size in bytes")
                            })?,
                        }
                }
                "temporal_interval" => {
                    options.temporal_interval = v
                        .decode::<u64>()
                        .map_err(|_| arg_error("temporal_interval must be a non-negative integer"))?
                }
                other => return Err(arg_error(format!("unknown option `{other}`"))),
            }
        }
        let db = match get_tuple(path).ok().as_deref() {
            Some([tag, source, dest]) if tag.decode::<Atom>().is_ok_and(|a| a == atoms::restore()) => {
                core::Database::restore(file_path(*source)?, file_path(*dest)?, options)?
            }
            _ => core::Database::open(file_path(path)?, options)?,
        };
        let resource = new_resource(db, default_window, default_bytes, commit, delivery);
        Ok((atoms::ok(), resource).encode(env))
    })();
    reply(env, result)
}

/// Copia isolata in RAM del database: le azioni sul fork non lo toccano.
#[rustler::nif(schedule = "DirtyCpu")]
fn fork(env: Env, db: ResourceArc<DbResource>) -> Term {
    let result = (|| {
        // Il catalogo si legge da redb a una revisione pubblicata. Gli oggetti
        // si copiano a fette, senza fermare chi scrive.
        let mut snapshot = Session::new(env, &db)
            .parts()
            .0
            .as_ref()
            .ok_or_else(closed)?
            .begin_fork()?;
        loop {
            db.yield_to_writers();
            if !snapshot.advance(db.read_db().as_ref().ok_or_else(closed)?)? {
                break;
            }
        }
        let forked = snapshot.finish()?;
        Ok((
            atoms::ok(),
            new_resource(
                forked,
                db.default_window,
                db.default_bytes,
                db.limits,
                db.delivery.config,
            ),
        )
            .encode(env))
    })();
    reply(env, result)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn check_eal<'a>(env: Env<'a>, source: Term<'a>, validate: bool) -> Term<'a> {
    let result = (|| {
        if validate && source.is_tuple() {
            prepare_input(0, source)?;
        } else {
            let text = eal_text(source)?;
            if validate {
                core::parser::validate(text)?;
            } else {
                core::parser::check_syntax(text)?;
            }
        }
        Ok(atoms::ok().encode(env))
    })();
    reply(env, result)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn prepare<'a>(env: Env<'a>, db: ResourceArc<DbResource>, action: Term<'a>) -> Term<'a> {
    let result = (|| {
        if db.closed.load(Ordering::Acquire) {
            return Err(closed());
        }
        let plan = prepare_input(db.instance, action)?;
        Ok((atoms::ok(), ResourceArc::new(PlanResource { plan })).encode(env))
    })();
    reply(env, result)
}

#[rustler::nif]
fn try_read<'a>(env: Env<'a>, target: Term<'a>, op: Atom, ty: Term<'a>, key: Term<'a>) -> Term<'a> {
    short_read(env, target, op, ty, key).unwrap_or_else(|| atoms::retry().encode(env))
}

#[rustler::nif(schedule = "DirtyIo")]
fn close<'a>(env: Env<'a>, db: ResourceArc<DbResource>) -> Term<'a> {
    let _exclusive = db.backups.write().unwrap_or_else(|e| e.into_inner());
    let mut state = Session::new(env, &db);
    let (slot, subs) = state.parts();
    // Dopo un errore incerto già restituito si può solo rilasciare il file.
    // Se l'incertezza nasce invece dal flush di close, segnalarla al chiamante.
    if let Some(database) = slot.as_mut().filter(|db| db.check_storage().is_ok()) {
        if let Err(e) = database.flush() {
            return encode_error(env, &e);
        }
    }
    db.closed.store(true, Ordering::Release);
    db.delivery.stop();
    for (_, s) in subs.subscribers.drain() {
        if let Some(m) = s.monitor {
            db.demonitor(Some(env), &m);
        }
    }
    // Il drop chiude redb e rilascia il file. Riferimenti e binary già
    // consegnati restano leggibili perché non dipendono dall'istanza.
    *slot = None;
    atoms::ok().encode(env)
}

rustler::init!("Elixir.EntiaDB.Native");
