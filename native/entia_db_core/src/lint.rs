//! Controlli statici delle query: frasi ben formate ma quasi certamente
//! sbagliate, da fermare prima che leggano o modifichino oggetti.

use crate::ast::*;
use crate::error::{Error, Phase, Result};
use crate::value::Value;

/// Tipo noto senza eseguire. `Any` per parametri e campi.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Any,
    Null,
    Bool,
    Number,
    Text,
    Bytes,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Any => "value",
            Kind::Null => "null",
            Kind::Bool => "boolean",
            Kind::Number => "number",
            Kind::Text => "string",
            Kind::Bytes => "bytes",
        }
    }
}

fn wrong(msg: impl Into<String>) -> Error {
    Error::new("type_error", Phase::Validate, msg)
}

/// L'espressione dipende dall'oggetto esaminato?
pub(crate) fn uses_row(e: &Expr) -> bool {
    let target = |t: &Target| match t {
        Target::Row => true,
        Target::Param(_) => false,
        Target::Literal { id, .. } => uses_row(id),
    };
    match e {
        Expr::Lit(_) | Expr::Param(_) => false,
        Expr::Field(f) => target(&f.target),
        Expr::Id(t) | Expr::Exists(t) | Expr::Is(t, _) => target(t),
        Expr::InGroup(t, g) => target(t) || uses_row(&g.key),
        Expr::Not(a) | Expr::Neg(a) => uses_row(a),
        Expr::Bin(_, a, b) => uses_row(a) || uses_row(b),
        Expr::Reduce { group, .. } => uses_row(&group.key),
        // La validazione esclude query annidate.
        Expr::Aggregate { .. } => true,
    }
}

pub(crate) fn filter(e: &Expr) -> Result<()> {
    condition(e, "WHERE")?;
    if !uses_row(e) {
        return Err(wrong(
            "WHERE does not read any field of the object, so it selects all or nothing: use SCAN without WHERE to select all",
        ));
    }
    Ok(())
}

pub(crate) fn assignment(e: &Expr) -> Result<()> {
    kind(e).map(|_| ())
}

pub(crate) fn after(e: &Expr) -> Result<()> {
    match e {
        Expr::Lit(Value::Null) => Ok(()),
        Expr::Lit(value) => crate::exec::read_cursor(value)
            .map(drop)
            .map_err(|e| e.with_phase(Phase::Validate)),
        _ => Ok(()),
    }
}

pub(crate) fn page(e: &Expr) -> Result<()> {
    match e {
        Expr::Lit(value) => crate::exec::page_size(value)
            .map(drop)
            .map_err(|e| e.with_phase(Phase::Validate)),
        _ if matches!(kind(e)?, Kind::Any | Kind::Number) => Ok(()),
        _ => Err(wrong("PAGE needs a positive integer")),
    }
}

pub(crate) fn limit(e: &Expr) -> Result<()> {
    match (e, kind(e)?) {
        (Expr::Lit(Value::Int(n)), _) if *n >= 0 => Ok(()),
        (Expr::Lit(_), _) | (_, Kind::Null | Kind::Bool | Kind::Text | Kind::Bytes) => {
            Err(wrong("LIMIT needs a non-negative integer"))
        }
        _ => Ok(()),
    }
}

fn condition(e: &Expr, place: &str) -> Result<()> {
    if let Expr::Lit(Value::Bool(_)) = e {
        return Err(wrong(format!(
            "a constant in {place} has no effect: write a condition on a field, or separate assignments with commas"
        )));
    }
    match kind(e)? {
        Kind::Bool | Kind::Any => Ok(()),
        other => Err(wrong(format!("{place} needs a condition, got a {}", other.name()))),
    }
}

fn number(operand: Kind, op: &str) -> Result<()> {
    match operand {
        Kind::Number | Kind::Any => Ok(()),
        other => Err(wrong(format!("`{op}` needs numbers, got a {}", other.name()))),
    }
}

fn target(t: &Target) -> Result<()> {
    match t {
        Target::Literal { id, .. } => kind(id).map(|_| ()),
        Target::Param(_) | Target::Row => Ok(()),
    }
}

fn kind(e: &Expr) -> Result<Kind> {
    Ok(match e {
        Expr::Lit(v) => match v {
            Value::Null => Kind::Null,
            Value::Bool(_) => Kind::Bool,
            Value::Int(_) | Value::Float(_) => Kind::Number,
            Value::Str(_) => Kind::Text,
            Value::Bytes(_) => Kind::Bytes,
        },
        Expr::Param(_) => Kind::Any,
        Expr::Field(f) => {
            target(&f.target)?;
            Kind::Any
        }
        Expr::Id(t) => {
            target(t)?;
            Kind::Any
        }
        Expr::Is(t, _) | Expr::Exists(t) => {
            target(t)?;
            Kind::Bool
        }
        Expr::InGroup(t, g) => {
            target(t)?;
            kind(&g.key)?;
            Kind::Bool
        }
        Expr::Reduce { op, group, .. } => {
            kind(&group.key)?;
            if op == "count" || op == "sum" {
                Kind::Number
            } else {
                Kind::Any
            }
        }
        Expr::Aggregate { .. } => Kind::Any,
        Expr::Not(a) => {
            condition(a, "NOT")?;
            Kind::Bool
        }
        Expr::Neg(a) => {
            number(kind(a)?, "-")?;
            Kind::Number
        }
        Expr::Bin(op @ (BinOp::And | BinOp::Or), a, b) => {
            let place = if *op == BinOp::And { "AND" } else { "OR" };
            condition(a, place)?;
            condition(b, place)?;
            Kind::Bool
        }
        Expr::Bin(op @ (BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div), a, b) => match (op, kind(a)?, kind(b)?) {
            (BinOp::Add, Kind::Text, Kind::Text | Kind::Any) | (BinOp::Add, Kind::Any, Kind::Text) => Kind::Text,
            (BinOp::Add, Kind::Any, Kind::Any) => Kind::Any,
            (_, left, right) => {
                number(left, op.symbol())?;
                number(right, op.symbol())?;
                Kind::Number
            }
        },
        Expr::Bin(op, a, b) => {
            compare(*op, a, b)?;
            Kind::Bool
        }
    })
}

fn constant(e: &Expr) -> bool {
    match e {
        Expr::Lit(_) => true,
        Expr::Neg(a) | Expr::Not(a) => constant(a),
        Expr::Bin(_, a, b) => constant(a) && constant(b),
        Expr::Id(Target::Literal { id, .. }) => constant(id),
        _ => false,
    }
}

fn compare(op: BinOp, a: &Expr, b: &Expr) -> Result<()> {
    let (left, right) = (kind(a)?, kind(b)?);
    let known = |k: Kind| !matches!(k, Kind::Any | Kind::Null);
    if known(left) && known(right) && left != right {
        return Err(wrong(format!(
            "a {} never equals a {}: check the quotes",
            left.name(),
            right.name()
        )));
    }
    if constant(a) && constant(b) {
        return Err(wrong("a comparison between two constants has no effect"));
    }
    if a == b {
        return Err(wrong("a value compared with itself has no effect"));
    }
    if !matches!(op, BinOp::Eq | BinOp::Ne) {
        for side in [left, right] {
            match side {
                Kind::Null => return Err(wrong("nothing is less or greater than null: use `= null` or `!= null`")),
                Kind::Bool | Kind::Bytes => {
                    return Err(wrong(format!("a {} has no order: use `=` or `!=`", side.name())));
                }
                _ => {}
            }
        }
    }
    Ok(())
}
