//! Rappresentazione generica dei termini ricevuti dall'adattatore.
//! Il core la usa per decodificare AST strutturati e selettori senza
//! dipendere da Rustler.

#[derive(Debug, Clone, PartialEq)]
pub enum Term {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(crate::Bytes),
    Atom(String),
    List(Vec<Term>),
    Tuple(Vec<Term>),
    Map(Vec<(Term, Term)>),
}

impl Term {
    pub fn atom(name: &str) -> Term {
        Term::Atom(name.to_string())
    }

    pub fn str(s: &str) -> Term {
        Term::Str(s.to_string())
    }

    pub fn tuple(items: Vec<Term>) -> Term {
        Term::Tuple(items)
    }

    /// Nome dato come stringa o atomo.
    pub fn as_name(&self) -> Option<&str> {
        match self {
            Term::Str(s) | Term::Atom(s) => Some(s),
            _ => None,
        }
    }

    pub fn is_atom(&self, name: &str) -> bool {
        matches!(self, Term::Atom(a) if a == name)
    }

    pub fn describe(&self) -> &'static str {
        match self {
            Term::Nil => "nil",
            Term::Bool(_) => "boolean",
            Term::Int(_) => "integer",
            Term::Float(_) => "float",
            Term::Str(_) => "string",
            Term::Atom(_) => "atom",
            Term::Bytes(_) => "bytes",
            Term::List(_) => "list",
            Term::Tuple(_) => "tuple",
            Term::Map(_) => "map",
        }
    }
}
