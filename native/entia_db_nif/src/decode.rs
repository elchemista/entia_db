//! Termini BEAM -> core.
use super::*;

pub(super) fn to_core(term: Term, depth: usize) -> Res<core::Term> {
    if depth > 64 {
        return Err(core::Error::new(
            "limit_exceeded",
            core::Phase::Parse,
            "term nested too deeply",
        ));
    }
    Ok(match term.get_type() {
        TermType::Atom => {
            let name = term.atom_to_string().map_err(|_| arg_error("invalid atom"))?;
            match name.as_str() {
                "nil" => core::Term::Nil,
                "true" => core::Term::Bool(true),
                "false" => core::Term::Bool(false),
                _ => core::Term::Atom(name),
            }
        }
        TermType::Binary => core::Term::Str(
            term.decode::<String>()
                .map_err(|_| core::Error::new("type_error", core::Phase::Parse, "binaries must be valid UTF-8"))?,
        ),
        TermType::Integer => {
            core::Term::Int(term.decode::<i64>().map_err(|_| {
                core::Error::new("out_of_range", core::Phase::Parse, "integer outside the 64-bit range")
            })?)
        }
        TermType::Float => core::Term::Float(term.decode::<f64>().map_err(|_| arg_error("invalid float"))?),
        TermType::List => {
            let items: Vec<Term> = term.decode().map_err(|_| arg_error("improper list"))?;
            core::Term::List(items.into_iter().map(|t| to_core(t, depth + 1)).collect::<Res<_>>()?)
        }
        TermType::Tuple => {
            let items = get_tuple(term).map_err(|_| arg_error("invalid tuple"))?;
            if let [tag, data] = items.as_slice() {
                if tag.decode::<Atom>().is_ok_and(|t| t == atoms::bytes()) {
                    return Ok(core::Term::Bytes(raw::decode(*data)?));
                }
            }
            core::Term::Tuple(items.into_iter().map(|t| to_core(t, depth + 1)).collect::<Res<_>>()?)
        }
        TermType::Map => {
            let iter = MapIterator::new(term).ok_or_else(|| arg_error("invalid map"))?;
            core::Term::Map(
                iter.map(|(k, v)| Ok((to_core(k, depth + 1)?, to_core(v, depth + 1)?)))
                    .collect::<Res<_>>()?,
            )
        }
        other => {
            return Err(core::Error::new(
                "type_error",
                core::Phase::Parse,
                format!("unsupported term type {other:?}"),
            ))
        }
    })
}

pub(super) fn to_value(term: Term) -> Res<core::Value> {
    core::decode::scalar(&to_core(term, 0)?).ok_or_else(|| {
        core::Error::new(
            "type_error",
            core::Phase::Validate,
            "values must be nil, booleans, numbers, strings or {:bytes, binary}",
        )
    })
}

pub(super) fn to_identity(term: Term) -> Res<Option<core::Identity>> {
    let Ok(items) = get_tuple(term) else { return Ok(None) };
    match items.as_slice() {
        [tag, ty, id] if tag.decode::<Atom>().is_ok_and(|a| a == atoms::object()) => {
            let ty = match to_core(*ty, 0)? {
                core::Term::Str(s) | core::Term::Atom(s) => s,
                _ => return Err(arg_error("object types must be strings or atoms")),
            };
            let key = core::Key::from_value(&to_value(*id)?)?;
            Ok(Some(core::Identity::new(ty, key)))
        }
        [tag, name, id] if tag.decode::<Atom>().is_ok_and(|a| a == atoms::actor()) => {
            let name = match to_core(*name, 0)? {
                core::Term::Str(s) | core::Term::Atom(s) => s,
                _ => return Err(arg_error("actor names must be strings or atoms")),
            };
            let key = core::Key::from_value(&to_value(*id)?)?;
            Ok(Some(core::db::actor_identity(&name, key)))
        }
        _ => Ok(None),
    }
}

pub(super) fn param_name(term: Term) -> Res<String> {
    match to_core(term, 0)? {
        core::Term::Str(s) | core::Term::Atom(s) => Ok(s),
        _ => Err(arg_error("parameter names must be strings or atoms")),
    }
}

pub(super) fn to_params(term: Term) -> Res<core::Params> {
    let pairs: Vec<(Term, Term)> = if term.is_map() {
        MapIterator::new(term)
            .ok_or_else(|| arg_error("invalid map"))?
            .collect()
    } else if term.is_list() || term.is_empty_list() {
        let items: Vec<Term> = term.decode().map_err(|_| arg_error("improper list"))?;
        items
            .into_iter()
            .map(|t| match get_tuple(t).ok().as_deref() {
                Some([k, v]) => Ok((*k, *v)),
                _ => Err(arg_error("params must be a map or a keyword list")),
            })
            .collect::<Res<_>>()?
    } else {
        return Err(arg_error("params must be a map or a keyword list"));
    };
    let mut out = core::Params::new();
    for (k, v) in pairs {
        let name = param_name(k)?;
        let param = if let Ok(r) = v.decode::<ResourceArc<RefResource>>() {
            core::Param::Ref(Arc::clone(&r.snapshot))
        } else if let Some(identity) = to_identity(v)? {
            core::Param::Object(identity)
        } else {
            core::Param::Value(to_value(v)?)
        };
        if out.insert(name.clone(), param).is_some() {
            return Err(core::Error::new(
                "duplicate_argument",
                core::Phase::Validate,
                format!("parameter `{name}` given twice"),
            ));
        }
    }
    Ok(out)
}

pub(super) fn decode_opts<'a>(term: Term<'a>) -> Res<HashMap<String, Term<'a>>> {
    let mut out = HashMap::new();
    if term.is_map() {
        for (k, v) in MapIterator::new(term).ok_or_else(|| arg_error("invalid options"))? {
            let key = param_name(k)?;
            if out.insert(key.clone(), v).is_some() {
                return Err(core::Error::new(
                    "duplicate_argument",
                    core::Phase::Validate,
                    format!("option `{key}` given twice"),
                ));
            }
        }
    } else if term.is_list() || term.is_empty_list() {
        let items: Vec<Term> = term.decode().map_err(|_| arg_error("improper list"))?;
        for t in items {
            match get_tuple(t).ok().as_deref() {
                Some([k, v]) => {
                    let key = param_name(*k)?;
                    if out.insert(key.clone(), *v).is_some() {
                        return Err(core::Error::new(
                            "duplicate_argument",
                            core::Phase::Validate,
                            format!("option `{key}` given twice"),
                        ));
                    }
                }
                _ => return Err(arg_error("options must be a keyword list or a map")),
            }
        }
    } else {
        return Err(arg_error("options must be a keyword list or a map"));
    }
    Ok(out)
}

pub(super) fn file_path(term: Term) -> Res<String> {
    term.decode::<String>()
        .ok()
        .filter(|s| !s.is_empty() && !s.contains('\0'))
        .ok_or_else(|| arg_error("expected a non-empty UTF-8 file path without NUL bytes"))
}

pub(super) fn eal_text(action: Term<'_>) -> Res<&str> {
    action
        .decode()
        .map_err(|_| core::Error::new("type_error", core::Phase::Parse, "action text must be valid UTF-8"))
}

/// Analizza e valida un'azione. Non tocca lo stato del database, quindi non
/// richiede il lock.
pub(super) fn prepare_input(instance: u64, action: Term) -> Res<core::Plan> {
    let parsed = if action.is_binary() {
        core::parser::parse_action(eal_text(action)?)?
    } else if let Some([_, text, size, after]) = get_tuple(action).ok().as_deref().filter(|parts| {
        parts
            .first()
            .is_some_and(|tag| tag.decode::<Atom>().ok() == Some(atoms::page()))
    }) {
        let text = text
            .decode::<String>()
            .map_err(|_| arg_error("expected a UTF-8 GET query"))?;
        core::parser::parse_page(&text, param_name(*size)?, param_name(*after)?)?
    } else {
        core::decode::action(&to_core(action, 0)?)?
    };
    core::plan::validate(parsed, instance)
}
