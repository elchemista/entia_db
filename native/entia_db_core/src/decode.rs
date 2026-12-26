//! Decodifica dell'AST strutturato e dei selettori da [`Term`].
//!
//! Formato dell'AST (versione 1), con nomi dati come stringhe o atomi:
//!
//! ```text
//! {:eal, 1, action}
//! action  := {:atomic, [stmt]} | {:validate, action} | {:simulate, action} | stmt
//! stmt    := {:require, expr} | {:create, target} | {:create, target, assigns}
//!          | {:get, target} | {:get, target, opts} | {:update, target, assigns}
//!          | {:delete, target} | {:set, field, expr} | {:remove, field}
//!          | {:increase, field, expr} | {:decrease, field, expr}
//!          | {:join, target, group} | {:leave, target, group}
//!          | {:move, target, group, group} | {:emit, name} | {:emit, name, assigns}
//!          | {:return, [item]} | {:return_ref, target} | {:return_ref, target, [name]}
//!          | {:upsert, target, assigns} | {:get, query} | {:get, query, [fields: [name]]}
//!          | {:update, query, assigns} | {:delete, query}
//!          | {:execute, name} | {:execute, name, [{name, expr | target}]}
//! query   := {:query, type, clauses}
//! clauses := [where: expr, in: group, order: name | {name, :asc | :desc},
//!             limit: expr, page: expr, after: expr, scan: boolean]
//! target  := {:param, name} | {:object, type, expr}
//! field   := {:field, target, name}
//!            ({:field, name} in una query: campo dell'oggetto esaminato)
//! group   := {:group, name, expr}
//! item    := expr | {:as, expr, name}
//! assigns := [{name, expr}] | %{name => expr}
//! opts    := %{fields: [name], ref: boolean} | [fields: [name], ref: boolean]
//! expr    := scalare | {:lit, scalare} | {:param, name} | field | {:id, target}
//!          | {:not, expr} | {:neg, expr} | {op, expr, expr} | {:is, target, type}
//!          | {:exists, target} | {:in, target, group} | {:count, query}
//!          | {:sum | :min | :max | :avg, query, name}
//! op      := :== | :!= | :< | :<= | :> | :>= | :+ | :- | :* | :/ | :and | :or
//! ```

use crate::ast::*;
use crate::error::{Error, Phase, Result};
use crate::subscription::{EventMask, Selector, WatchSpec};
use crate::term::Term;
use crate::value::{check_name_len, limits, Group, Identity, Key, Value};

fn invalid(path: &str, msg: impl Into<String>) -> Error {
    Error::new("invalid_ast", Phase::Parse, msg).at_path(path)
}

/// Decodifica un'azione nel formato `{:eal, 1, action}`.
pub fn action(term: &Term) -> Result<Action> {
    let items = tuple(term, "$")?;
    match items {
        [tag, version, body] if tag.is_atom("eal") => {
            match version {
                Term::Int(v) if *v == AST_VERSION => {}
                Term::Int(v) => {
                    return Err(Error::new(
                        "unsupported_version",
                        Phase::Parse,
                        format!("AST version {v} is not supported (expected {AST_VERSION})"),
                    )
                    .at_path("$[1]"))
                }
                _ => return Err(invalid("$[1]", "AST version must be an integer")),
            }
            let mut d = Decoder { depth: 0 };
            d.action(body, "$[2]", Mode::Execute)
        }
        _ => Err(invalid("$", "expected {:eal, version, action}")),
    }
}

fn tuple<'a>(term: &'a Term, path: &str) -> Result<&'a [Term]> {
    match term {
        Term::Tuple(items) => Ok(items),
        other => Err(invalid(path, format!("expected a tuple, got {}", other.describe()))),
    }
}

fn name(term: &Term, path: &str) -> Result<String> {
    let s = term
        .as_name()
        .ok_or_else(|| invalid(path, "expected a name (string or atom)"))?;
    check_name_len(s, "name").map_err(|e| e.at_path(path))?;
    Ok(s.to_string())
}

fn name_list(term: &Term, path: &str) -> Result<Vec<String>> {
    match term {
        Term::List(items) if !items.is_empty() => items
            .iter()
            .enumerate()
            .map(|(i, t)| name(t, &format!("{path}[{i}]")))
            .collect(),
        _ => Err(invalid(path, "expected a non-empty list of names")),
    }
}

/// Elementi di una mappa o di una lista di coppie, in ordine.
pub(crate) fn pairs<'a>(term: &'a Term, path: &str) -> Result<Vec<(&'a Term, &'a Term)>> {
    match term {
        Term::Map(entries) => {
            let mut out: Vec<_> = entries.iter().map(|(k, v)| (k, v)).collect();
            // L'ordine delle mappe BEAM non è significativo: ordiniamo per nome.
            out.sort_by(|a, b| a.0.as_name().cmp(&b.0.as_name()));
            Ok(out)
        }
        Term::List(items) => items
            .iter()
            .enumerate()
            .map(|(i, t)| match t {
                Term::Tuple(kv) if kv.len() == 2 => Ok((&kv[0], &kv[1])),
                _ => Err(invalid(&format!("{path}[{i}]"), "expected a {name, value} pair")),
            })
            .collect(),
        _ => Err(invalid(path, "expected a map or a list of pairs")),
    }
}

pub fn scalar(term: &Term) -> Option<Value> {
    Some(match term {
        Term::Nil => Value::Null,
        Term::Bool(b) => Value::Bool(*b),
        Term::Int(i) => Value::Int(*i),
        Term::Float(x) => Value::Float(*x),
        Term::Str(s) => Value::str(s),
        Term::Bytes(b) => Value::Bytes(b.clone()),
        _ => return None,
    })
}

fn is_query(term: &Term) -> bool {
    matches!(term, Term::Tuple(items) if items.first().is_some_and(|t| t.is_atom("query")))
}

struct Decoder {
    depth: usize,
}

impl Decoder {
    fn action(&mut self, term: &Term, path: &str, mode: Mode) -> Result<Action> {
        if let Term::Tuple(items) = term {
            match items.as_slice() {
                [tag, inner] if tag.is_atom("validate") || tag.is_atom("simulate") => {
                    if mode != Mode::Execute {
                        return Err(invalid(path, "VALIDATE and SIMULATE cannot be nested"));
                    }
                    let mode = if tag.is_atom("validate") {
                        Mode::Validate
                    } else {
                        Mode::Simulate
                    };
                    return self.action(inner, &format!("{path}[1]"), mode);
                }
                [tag, tail @ ..] if tag.is_atom("atomic") => {
                    let (stmts, relaxed) = match tail {
                        [Term::List(stmts)] => (stmts, false),
                        [flag, Term::List(stmts)] if flag.is_atom("relaxed") || flag.is_atom("strongest") => {
                            (stmts, flag.is_atom("relaxed"))
                        }
                        _ => {
                            return Err(invalid(
                                path,
                                "expected {:atomic, [statements]} or {:atomic, mode, [statements]}",
                            ))
                        }
                    };
                    let index = tail.len();
                    if stmts.len() > limits::MAX_STATEMENTS {
                        return Err(Error::new("limit_exceeded", Phase::Parse, "too many statements").at_path(path));
                    }
                    let stmts = stmts
                        .iter()
                        .enumerate()
                        .map(|(i, s)| self.stmt(s, &format!("{path}[{index}][{i}]")))
                        .collect::<Result<Vec<_>>>()?;
                    return Ok(Action {
                        mode,
                        atomic: true,
                        relaxed,
                        stmts,
                    });
                }
                _ => {}
            }
        }
        let stmt = self.stmt(term, path)?;
        Ok(Action {
            mode,
            atomic: false,
            relaxed: false,
            stmts: vec![stmt],
        })
    }

    fn stmt(&mut self, term: &Term, path: &str) -> Result<Stmt> {
        let items = tuple(term, path)?;
        let tag = items.first().and_then(|t| match t {
            Term::Atom(a) => Some(a.as_str()),
            _ => None,
        });
        let tag = tag.ok_or_else(|| invalid(path, "a statement must start with an atom"))?;
        let p = |i: usize| format!("{path}[{i}]");
        let arity = items.len();
        let kind = match (tag, arity) {
            ("execute", 2 | 3) => StmtKind::Execute {
                action: name(&items[1], &p(1))?,
                args: match items.get(2) {
                    None => Vec::new(),
                    Some(args) => pairs(args, &p(2))?
                        .into_iter()
                        .map(|(k, v)| {
                            let arg = match v {
                                Term::Tuple(t) if t.first().is_some_and(|t| t.is_atom("object")) => {
                                    Arg::Object(self.target(v, &p(2))?)
                                }
                                Term::Tuple(t) if t.len() == 2 && t[0].is_atom("param") => {
                                    Arg::Param(name(&t[1], &p(2))?)
                                }
                                _ => Arg::Value(self.expr(v, &p(2))?),
                            };
                            Ok((name(k, &p(2))?, arg))
                        })
                        .collect::<Result<_>>()?,
                },
            },
            ("require", 2) => StmtKind::Require(self.expr(&items[1], &p(1))?),
            ("create", 2) => StmtKind::Create {
                target: self.target(&items[1], &p(1))?,
                fields: Vec::new(),
            },
            ("create", 3) => StmtKind::Create {
                target: self.target(&items[1], &p(1))?,
                fields: self.assigns(&items[2], &p(2))?,
            },
            ("get", 2 | 3) if is_query(&items[1]) => {
                let mut fields = None;
                if let Some(opts) = items.get(2) {
                    for (k, v) in pairs(opts, &p(2))? {
                        match k.as_name() {
                            Some("fields") => fields = Some(name_list(v, &p(2))?),
                            _ => return Err(invalid(&p(2), "unknown GET option for a query")),
                        }
                    }
                }
                StmtKind::Find {
                    select: self.select(&items[1], &p(1))?,
                    fields,
                }
            }
            ("update", 3) if is_query(&items[1]) => StmtKind::UpdateAll {
                select: self.select(&items[1], &p(1))?,
                fields: self.assigns(&items[2], &p(2))?,
            },
            ("delete", 2) if is_query(&items[1]) => StmtKind::DeleteAll(self.select(&items[1], &p(1))?),
            ("upsert", 3) => StmtKind::Upsert {
                target: self.target(&items[1], &p(1))?,
                fields: self.assigns(&items[2], &p(2))?,
            },
            ("get", 2) => StmtKind::Get {
                target: self.target(&items[1], &p(1))?,
                fields: None,
                as_ref: false,
            },
            ("get", 3) => {
                let target = self.target(&items[1], &p(1))?;
                let (mut fields, mut as_ref) = (None, false);
                for (k, v) in pairs(&items[2], &p(2))? {
                    match k.as_name() {
                        Some("fields") => fields = Some(name_list(v, &p(2))?),
                        Some("ref") => match v {
                            Term::Bool(b) => as_ref = *b,
                            _ => return Err(invalid(&p(2), "`ref` must be a boolean")),
                        },
                        _ => return Err(invalid(&p(2), "unknown GET option")),
                    }
                }
                StmtKind::Get { target, fields, as_ref }
            }
            ("update", 3) => StmtKind::Update {
                target: self.target(&items[1], &p(1))?,
                fields: self.assigns(&items[2], &p(2))?,
            },
            ("delete", 2) => StmtKind::Delete(self.target(&items[1], &p(1))?),
            ("set", 3) => StmtKind::Set {
                field: self.field(&items[1], &p(1))?,
                value: self.expr(&items[2], &p(2))?,
            },
            ("remove", 2) => StmtKind::Remove(self.field(&items[1], &p(1))?),
            ("increase", 3) => StmtKind::Increase {
                field: self.field(&items[1], &p(1))?,
                by: self.expr(&items[2], &p(2))?,
            },
            ("decrease", 3) => StmtKind::Decrease {
                field: self.field(&items[1], &p(1))?,
                by: self.expr(&items[2], &p(2))?,
            },
            ("link" | "unlink", 4) => StmtKind::Link {
                source: self.target(&items[1], &p(1))?,
                kind: name(&items[2], &p(2))?,
                target: self.target(&items[3], &p(3))?,
                remove: tag == "unlink",
            },
            ("join", 3) => StmtKind::Join {
                target: self.target(&items[1], &p(1))?,
                group: self.group(&items[2], &p(2))?,
            },
            ("leave", 3) => StmtKind::Leave {
                target: self.target(&items[1], &p(1))?,
                group: self.group(&items[2], &p(2))?,
            },
            ("move", 4) => StmtKind::Move {
                target: self.target(&items[1], &p(1))?,
                from: self.group(&items[2], &p(2))?,
                to: self.group(&items[3], &p(3))?,
            },
            ("send", 4 | 5) => StmtKind::Send {
                target: self.target(&items[1], &p(1))?,
                name: name(&items[2], &p(2))?,
                fields: self.assigns(&items[3], &p(3))?,
                delay_ms: match items.get(4) {
                    None => 0,
                    Some(Term::Int(n)) => *n,
                    _ => return Err(invalid(path, "expected message delay in milliseconds")),
                },
            },
            ("emit", 2) => StmtKind::Emit {
                name: name(&items[1], &p(1))?,
                fields: Vec::new(),
            },
            ("emit", 3) => StmtKind::Emit {
                name: name(&items[1], &p(1))?,
                fields: self.assigns(&items[2], &p(2))?,
            },
            ("return", 2) => match &items[1] {
                Term::List(list) if !list.is_empty() => StmtKind::Return(
                    list.iter()
                        .enumerate()
                        .map(|(i, t)| self.return_item(t, &format!("{}[{i}]", p(1))))
                        .collect::<Result<_>>()?,
                ),
                _ => return Err(invalid(&p(1), "RETURN expects a non-empty list")),
            },
            ("return_ref", 2) => StmtKind::ReturnRef {
                target: self.target(&items[1], &p(1))?,
                fields: None,
            },
            ("return_ref", 3) => StmtKind::ReturnRef {
                target: self.target(&items[1], &p(1))?,
                fields: Some(name_list(&items[2], &p(2))?),
            },
            _ => {
                return Err(invalid(
                    path,
                    format!("unknown statement `{tag}` with {} elements", arity),
                ))
            }
        };
        Ok(Stmt {
            kind,
            loc: Loc::Path(path.to_string()),
        })
    }

    fn select(&mut self, term: &Term, path: &str) -> Result<Box<Select>> {
        let [_, ty, clauses] = tuple(term, path)? else {
            return Err(invalid(path, "expected {:query, type, clauses}"));
        };
        let mut select = Box::new(Select::all(name(ty, &format!("{path}[1]"))?));
        let at = format!("{path}[2]");
        let mut seen = std::collections::BTreeSet::new();
        for (index, (k, v)) in pairs(clauses, &at)?.into_iter().enumerate() {
            if !seen.insert(k.as_name()) {
                return Err(Error::new("duplicate_argument", Phase::Parse, "query clause given twice").at_path(&at));
            }
            match (k.as_name(), v) {
                (Some(key @ ("where" | "limit" | "page" | "after")), v) => {
                    let path = match clauses {
                        Term::Map(_) => format!("{at}.{key}"),
                        _ => format!("{at}[{index}][1]"),
                    };
                    let (expr, loc) = match key {
                        "where" => (&mut select.filter, &mut select.loc.filter),
                        "limit" => (&mut select.limit, &mut select.loc.limit),
                        "page" => (&mut select.page, &mut select.loc.page),
                        _ => (&mut select.after, &mut select.loc.after),
                    };
                    *expr = Some(self.expr(v, &path)?);
                    *loc = Loc::Path(path);
                }
                (Some("in"), v) => select.group = Some(self.group(v, &at)?),
                (Some("scan"), Term::Bool(scan)) => select.scan = *scan,
                (Some("order"), Term::Tuple(order)) => {
                    select.order = match order.as_slice() {
                        [field, dir] if matches!(dir.as_name(), Some("asc" | "desc")) => {
                            Some((name(field, &at)?, dir.as_name() == Some("desc")))
                        }
                        _ => return Err(invalid(&at, "expected {name, :asc | :desc}")),
                    }
                }
                (Some("order"), field) => select.order = Some((name(field, &at)?, false)),
                _ => return Err(invalid(&at, "unknown query clause")),
            }
        }
        Ok(select)
    }

    fn return_item(&mut self, term: &Term, path: &str) -> Result<ReturnItem> {
        if let Term::Tuple(items) = term {
            if let [tag, expr, n] = items.as_slice() {
                if tag.is_atom("as") {
                    return Ok(ReturnItem {
                        expr: self.expr(expr, &format!("{path}[1]"))?,
                        name: Some(name(n, &format!("{path}[2]"))?),
                    });
                }
            }
        }
        Ok(ReturnItem {
            expr: self.expr(term, path)?,
            name: None,
        })
    }

    fn assigns(&mut self, term: &Term, path: &str) -> Result<Assigns> {
        pairs(term, path)?
            .into_iter()
            .enumerate()
            .map(|(i, (k, v))| {
                let p = format!("{path}[{i}]");
                Ok((name(k, &p)?, self.expr(v, &p)?))
            })
            .collect()
    }

    fn target(&mut self, term: &Term, path: &str) -> Result<Target> {
        match tuple(term, path)? {
            [tag, n] if tag.is_atom("param") => Ok(Target::Param(name(n, &format!("{path}[1]"))?)),
            [tag, ty, id] if tag.is_atom("object") => Ok(Target::Literal {
                ty: name(ty, &format!("{path}[1]"))?,
                id: Box::new(self.expr(id, &format!("{path}[2]"))?),
            }),
            _ => Err(invalid(path, "expected {:param, name} or {:object, type, id}")),
        }
    }

    fn field(&mut self, term: &Term, path: &str) -> Result<FieldRef> {
        match tuple(term, path)? {
            [tag, target, f] if tag.is_atom("field") => {
                let field = name(f, &format!("{path}[2]"))?;
                if field == "id" {
                    return Err(invalid(path, "`id` is part of the identity and cannot be modified"));
                }
                Ok(FieldRef {
                    target: self.target(target, &format!("{path}[1]"))?,
                    field,
                })
            }
            _ => Err(invalid(path, "expected {:field, target, name}")),
        }
    }

    fn group(&mut self, term: &Term, path: &str) -> Result<GroupRef> {
        match tuple(term, path)? {
            [tag, n, key] if tag.is_atom("group") => Ok(GroupRef {
                name: name(n, &format!("{path}[1]"))?,
                key: self.expr(key, &format!("{path}[2]"))?,
            }),
            _ => Err(invalid(path, "expected {:group, name, key}")),
        }
    }

    fn expr(&mut self, term: &Term, path: &str) -> Result<Expr> {
        self.depth += 1;
        if self.depth > limits::MAX_DEPTH {
            return Err(Error::new("limit_exceeded", Phase::Parse, "expression nested too deeply").at_path(path));
        }
        let out = self.expr_inner(term, path);
        self.depth -= 1;
        out
    }

    fn expr_inner(&mut self, term: &Term, path: &str) -> Result<Expr> {
        if let Some(v) = scalar(term) {
            return Ok(Expr::Lit(v));
        }
        let items = tuple(term, path)?;
        let p = |i: usize| format!("{path}[{i}]");
        let tag = match items.first() {
            Some(Term::Atom(a)) => a.as_str(),
            _ => return Err(invalid(path, "an expression tuple must start with an atom")),
        };
        Ok(match (tag, items.len()) {
            ("lit", 2) => Expr::Lit(scalar(&items[1]).ok_or_else(|| invalid(&p(1), "expected a scalar literal"))?),
            ("param", 2) => Expr::Param(name(&items[1], &p(1))?),
            ("field", 2) => {
                let field = name(&items[1], &p(1))?;
                if field == "id" {
                    Expr::Id(Target::Row)
                } else {
                    Expr::Field(FieldRef {
                        target: Target::Row,
                        field,
                    })
                }
            }
            ("count", 2) if is_query(&items[1]) => Expr::Aggregate {
                op: tag.to_string(),
                field: None,
                select: self.select(&items[1], &p(1))?,
            },
            ("sum" | "min" | "max" | "avg", 3) if is_query(&items[1]) => Expr::Aggregate {
                op: tag.to_string(),
                field: Some(name(&items[2], &p(2))?),
                select: self.select(&items[1], &p(1))?,
            },
            ("field", 3) => {
                let target = self.target(&items[1], &p(1))?;
                let field = name(&items[2], &p(2))?;
                if field == "id" {
                    Expr::Id(target)
                } else {
                    Expr::Field(FieldRef { target, field })
                }
            }
            ("id", 2) => Expr::Id(self.target(&items[1], &p(1))?),
            ("not", 2) => Expr::Not(Box::new(self.expr(&items[1], &p(1))?)),
            ("neg", 2) => Expr::Neg(Box::new(self.expr(&items[1], &p(1))?)),
            ("is", 3) => Expr::Is(self.target(&items[1], &p(1))?, name(&items[2], &p(2))?),
            ("exists", 2) => Expr::Exists(self.target(&items[1], &p(1))?),
            ("in", 3) => Expr::InGroup(self.target(&items[1], &p(1))?, Box::new(self.group(&items[2], &p(2))?)),
            (op, 3) => match BinOp::from_symbol(op) {
                Some(op) => Expr::Bin(
                    op,
                    Box::new(self.expr(&items[1], &p(1))?),
                    Box::new(self.expr(&items[2], &p(2))?),
                ),
                None => return Err(invalid(path, format!("unknown operator `{op}`"))),
            },
            (other, _) => return Err(invalid(path, format!("unknown expression `{other}`"))),
        })
    }
}

/// Decodifica un selettore strutturato con le opzioni di sottoscrizione.
///
/// `selector` è `{:object, type, id}`, `{:group, name, key}`,
/// `{:group, name, key, type}` oppure `{:events, name | nil}`.
/// `opts` può contenere `fields`, `where: {field, value}` e `on`.
/// `{:object, tipo, id}` oppure `{:actor, nome, chiave}` (lease e mailbox).
pub(crate) fn identity(t: &Term) -> Result<Identity> {
    match tuple(t, "object")? {
        [tag, ty, key] if tag.is_atom("object") => Ok(Identity::new(
            name(ty, "type")?,
            Key::from_value(&scalar(key).ok_or_else(|| invalid("object", "invalid id"))?)?,
        )),
        [tag, n, key] if tag.is_atom("actor") => Ok(crate::db::actor_identity(
            &name(n, "actor")?,
            Key::from_value(&scalar(key).ok_or_else(|| invalid("actor", "invalid key"))?)?,
        )),
        _ => Err(invalid("object", "expected {:object, type, id} or {:actor, name, key}")),
    }
}

/// Lista di lease `[{identità, token}]`.
pub(crate) fn grants(t: &Term) -> Result<crate::db::Grants> {
    let Term::List(items) = t else {
        return Err(invalid("leases", "expected a list of {identity, token}"));
    };
    items
        .iter()
        .map(|item| match tuple(item, "lease")? {
            [id, Term::Str(token)] => Ok((identity(id)?, token.clone())),
            _ => Err(invalid("lease", "expected {identity, token}")),
        })
        .collect::<Result<Vec<_>>>()
        .map(crate::db::Grants)
}

pub(crate) fn group_selector(t: &Term) -> Result<(Group, Option<String>)> {
    let parts = tuple(t, "group")?;
    let (keys, ty) = match parts {
        [tag, _, _, ty] if tag.is_atom("group") => (&parts[..3], ty),
        [tag, _, _, _, _, ty] if tag.is_atom("world_cell") => (&parts[..5], ty),
        _ => return Ok((group_parts(parts)?, None)),
    };
    Ok((
        group_parts(keys)?,
        if *ty == Term::Nil {
            None
        } else {
            Some(name(ty, "selector")?)
        },
    ))
}

pub(crate) fn group_key(t: &Term) -> Result<Group> {
    group_parts(tuple(t, "group")?)
}

fn group_parts(parts: &[Term]) -> Result<Group> {
    use crate::db::views::{named, DYNAMIC, TOTAL};
    match parts {
        [tag, n, k, Term::Int(cx), Term::Int(cy)] if tag.is_atom("world_cell") => {
            let key = Key::from_value(&scalar(k).ok_or_else(|| invalid("world", "invalid key"))?)?;
            Ok(crate::db::world::cell_group(&name(n, "world")?, &key, *cx, *cy))
        }
        [tag, n, k] if tag.is_atom("group") => Ok(Group::new(
            name(n, "group")?,
            Key::from_value(&scalar(k).ok_or_else(|| invalid("group", "invalid key"))?)?,
        )),
        [tag, n] if tag.is_atom("dynamic") || tag.is_atom("group") => Ok(named(DYNAMIC, &name(n, "dynamic")?)),
        [tag, n] if tag.is_atom("aggregate") => Ok(named(TOTAL, &name(n, "aggregate")?)),
        [tag, anchor, kind, dir] if tag.is_atom("relation") && (dir.is_atom("incoming") || dir.is_atom("outgoing")) => {
            Ok(crate::relation::edge(
                &identity(anchor)?,
                &name(kind, "relation")?,
                dir.is_atom("incoming"),
            ))
        }
        _ => Err(invalid(
            "group",
            "expected a group, dynamic group, relation or aggregate",
        )),
    }
}

pub fn watch(selector: &Term, opts: &Term) -> Result<WatchSpec> {
    let sel_err = |msg: &str| Error::new("invalid_selector", Phase::Subscribe, msg.to_string());
    let key = |t: &Term| -> Result<Key> {
        let v = scalar(t).ok_or_else(|| sel_err("keys must be integers or strings"))?;
        Key::from_value(&v).map_err(|e| e.with_phase(Phase::Subscribe))
    };
    let selector = match selector {
        Term::Tuple(items) => match items.as_slice() {
            [tag, ty, id] if tag.is_atom("object") => Selector::Object(Identity::new(name(ty, "selector")?, key(id)?)),
            [tag, ty] if tag.is_atom("type") => Selector::Type(name(ty, "selector")?),
            [tag, Term::List(groups)] if tag.is_atom("intersection") && !groups.is_empty() => {
                Selector::Intersection(groups.iter().map(group_key).collect::<Result<_>>()?)
            }
            [tag, ty, x, y, r, xf, yf] if tag.is_atom("region") => {
                let coord = |t: &Term| {
                    scalar(t)
                        .as_ref()
                        .and_then(crate::db::views::number)
                        .filter(|v| v.is_finite())
                        .ok_or_else(|| sel_err("expected a finite coordinate"))
                };
                let radius = coord(r)?;
                if radius < 0.0 {
                    return Err(sel_err("negative radius"));
                }
                Selector::Region {
                    ty: name(ty, "type")?,
                    x: coord(x)?,
                    y: coord(y)?,
                    radius,
                    x_field: name(xf, "field")?,
                    y_field: name(yf, "field")?,
                }
            }
            [tag, ..]
                if tag.is_atom("group")
                    || tag.is_atom("world_cell")
                    || tag.is_atom("dynamic")
                    || tag.is_atom("relation")
                    || tag.is_atom("aggregate") =>
            {
                let (group, ty) = group_selector(selector)?;
                Selector::Group { group, ty }
            }
            [tag, Term::Nil] if tag.is_atom("events") => Selector::Events(None),
            [tag, n] if tag.is_atom("events") => Selector::Events(Some(name(n, "selector")?)),
            _ => {
                return Err(sel_err(
                    "expected {:object, type, id}, {:group, name, key} or {:events, name}",
                ))
            }
        },
        _ => return Err(sel_err("a selector must be a tuple")),
    };
    let mut spec = WatchSpec {
        selector,
        related: Vec::new(),
        filter: None,
        fields: None,
        on: EventMask::ALL,
    };
    let opt_pairs = match opts {
        Term::Nil => Vec::new(),
        other => pairs(other, "opts").map_err(|e| e.with_phase(Phase::Subscribe))?,
    };
    let mut seen = std::collections::BTreeSet::new();
    for (k, v) in opt_pairs {
        let key_name = k.as_name().ok_or_else(|| sel_err("option names must be atoms"))?;
        if !seen.insert(key_name.to_string()) {
            return Err(Error::new(
                "duplicate_argument",
                Phase::Subscribe,
                format!("option `{key_name}` given twice"),
            ));
        }
        match key_name {
            "fields" => spec.fields = Some(name_list(v, "fields").map_err(|e| e.with_phase(Phase::Subscribe))?),
            // `related: [alias: {relazione, :outgoing | :incoming, [campi]}]`.
            "related" => {
                for (alias, def) in pairs(v, "related").map_err(|e| e.with_phase(Phase::Subscribe))? {
                    let Term::Tuple(parts) = def else {
                        return Err(sel_err("`related` expects {relation, :outgoing | :incoming, fields}"));
                    };
                    let [kind, dir, fields] = parts.as_slice() else {
                        return Err(sel_err("`related` expects {relation, :outgoing | :incoming, fields}"));
                    };
                    let outgoing = match dir.as_name() {
                        Some("outgoing") => true,
                        Some("incoming") => false,
                        _ => return Err(sel_err("relation direction must be :outgoing or :incoming")),
                    };
                    spec.related.push(crate::subscription::Related {
                        alias: name(alias, "related")?,
                        kind: name(kind, "related")?,
                        outgoing,
                        fields: name_list(fields, "related").map_err(|e| e.with_phase(Phase::Subscribe))?,
                    });
                }
            }
            "where" => match v {
                Term::Tuple(fv) if fv.len() == 3 => {
                    let value = scalar(&fv[2]).ok_or_else(|| sel_err("expected a scalar"))?;
                    spec.predicate(&name(&fv[0], "where")?, name(&fv[1], "where")?, value)?;
                }
                Term::Tuple(fv) if fv.len() == 2 => {
                    let value = scalar(&fv[1]).ok_or_else(|| sel_err("`where` compares a field with a scalar"))?;
                    spec.filter = Some((name(&fv[0], "where")?, value));
                }
                Term::Nil => {}
                _ => return Err(sel_err("`where` must be {field, value}")),
            },
            "on" => {
                let mut mask = EventMask::NONE;
                let list = match v {
                    Term::List(l) => l,
                    _ => return Err(sel_err("`on` must be a list of :enter, :change, :exit")),
                };
                for t in list {
                    let flag = match t.as_name() {
                        Some("enter") => &mut mask.enter,
                        Some("change") => &mut mask.change,
                        Some("exit") => &mut mask.exit,
                        _ => return Err(sel_err("`on` accepts :enter, :change and :exit")),
                    };
                    if std::mem::replace(flag, true) {
                        return Err(Error::new(
                            "duplicate_argument",
                            Phase::Subscribe,
                            "event kind listed twice",
                        ));
                    }
                }
                spec.on = mask;
            }
            other => return Err(sel_err(&format!("unknown subscription option `{other}`"))),
        }
    }
    Ok(spec)
}
