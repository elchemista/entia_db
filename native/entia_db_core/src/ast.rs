//! AST versionato di Entia Action Language. Testo e AST strutturato
//! producono gli stessi nodi e attraversano lo stesso validatore.

use crate::error::{Error, Pos};
use crate::value::Value;

/// Versione del formato AST strutturato accettato dal motore.
pub const AST_VERSION: i64 = 1;

/// Origine di un nodo, usata solo per la diagnostica.
///
/// Due `Loc` sono sempre uguali: così un'azione scritta in testo e la stessa
/// azione inviata come AST risultano identiche nel confronto.
#[derive(Debug, Clone, Default)]
pub enum Loc {
    #[default]
    None,
    Text(Pos),
    Path(String),
}

impl PartialEq for Loc {
    fn eq(&self, _other: &Loc) -> bool {
        true
    }
}

impl Loc {
    pub fn attach(&self, err: Error) -> Error {
        match self {
            Loc::None => err,
            Loc::Text(pos) => err.at(*pos),
            Loc::Path(path) => err.at_path(path),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Execute,
    Validate,
    Simulate,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Action {
    pub mode: Mode,
    /// `true` per un blocco `ATOMIC … END`, `false` per una singola istruzione.
    /// Anche una singola istruzione è eseguita in modo atomico.
    pub atomic: bool,
    pub stmts: Vec<Stmt>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Stmt {
    pub kind: StmtKind,
    pub loc: Loc,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Target {
    /// `$ship`: un parametro che contiene un'identità o un `ObjectRef`.
    Param(String),
    /// `fleet("F6")` o `fleet($id)`.
    Literal { ty: String, id: Box<Expr> },
}

#[derive(Debug, Clone, PartialEq)]
pub struct GroupRef {
    pub name: String,
    pub key: Expr,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FieldRef {
    pub target: Target,
    pub field: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReturnItem {
    pub expr: Expr,
    pub name: Option<String>,
}

pub type Assigns = Vec<(String, Expr)>;

#[derive(Debug, Clone, PartialEq)]
pub enum StmtKind {
    Require(Expr),
    Create {
        target: Target,
        fields: Assigns,
    },
    Get {
        target: Target,
        fields: Option<Vec<String>>,
        as_ref: bool,
    },
    Update {
        target: Target,
        fields: Assigns,
    },
    Delete(Target),
    Set {
        field: FieldRef,
        value: Expr,
    },
    Remove(FieldRef),
    Increase {
        field: FieldRef,
        by: Expr,
    },
    Decrease {
        field: FieldRef,
        by: Expr,
    },
    Link {
        source: Target,
        kind: String,
        target: Target,
        remove: bool,
    },
    Join {
        target: Target,
        group: GroupRef,
    },
    Leave {
        target: Target,
        group: GroupRef,
    },
    Move {
        target: Target,
        from: GroupRef,
        to: GroupRef,
    },
    Send {
        target: Target,
        name: String,
        fields: Assigns,
        delay_ms: i64,
    },
    Emit {
        name: String,
        fields: Assigns,
    },
    Return(Vec<ReturnItem>),
    ReturnRef {
        target: Target,
        fields: Option<Vec<String>>,
    },
}

impl StmtKind {
    pub fn produces_result(&self) -> bool {
        matches!(
            self,
            StmtKind::Get { .. } | StmtKind::Return(_) | StmtKind::ReturnRef { .. }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    And,
    Or,
}

impl BinOp {
    pub fn symbol(self) -> &'static str {
        match self {
            BinOp::Eq => "==",
            BinOp::Ne => "!=",
            BinOp::Lt => "<",
            BinOp::Le => "<=",
            BinOp::Gt => ">",
            BinOp::Ge => ">=",
            BinOp::Add => "+",
            BinOp::Sub => "-",
            BinOp::Mul => "*",
            BinOp::Div => "/",
            BinOp::And => "and",
            BinOp::Or => "or",
        }
    }

    pub fn from_symbol(s: &str) -> Option<BinOp> {
        Some(match s {
            "==" => BinOp::Eq,
            "!=" => BinOp::Ne,
            "<" => BinOp::Lt,
            "<=" => BinOp::Le,
            ">" => BinOp::Gt,
            ">=" => BinOp::Ge,
            "+" => BinOp::Add,
            "-" => BinOp::Sub,
            "*" => BinOp::Mul,
            "/" => BinOp::Div,
            "and" => BinOp::And,
            "or" => BinOp::Or,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Lit(Value),
    Param(String),
    Field(FieldRef),
    Id(Target),
    Not(Box<Expr>),
    Neg(Box<Expr>),
    Bin(BinOp, Box<Expr>, Box<Expr>),
    Is(Target, String),
    Exists(Target),
    InGroup(Target, Box<GroupRef>),
}
