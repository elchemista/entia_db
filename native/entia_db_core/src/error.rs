//! Errori pubblici del motore. I codici appartengono a un insieme chiuso,
//! elencato in [`CODES`], così l'adattatore può trasformarli in atomi.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Parse,
    Validate,
    Execute,
    Storage,
    Subscribe,
    Reference,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Parse => "parse",
            Phase::Validate => "validate",
            Phase::Execute => "execute",
            Phase::Storage => "storage",
            Phase::Subscribe => "subscribe",
            Phase::Reference => "reference",
        }
    }
}

/// Posizione nel testo, contata da 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Pos {
    pub line: u32,
    pub column: u32,
}

/// Tutti i codici di errore che il motore può restituire.
pub const CODES: &[&str] = &[
    "invalid_name",
    "unique_conflict",
    "mixed_persistence",
    "keyed_group",
    "owner_required",
    "cyclic_containment",
    "stale_simulation",
    "lease_expired",
    "lease_busy",
    "not_ready",
    "syntax_error",
    "out_of_range",
    "duplicate_argument",
    "invalid_ast",
    "unsupported_version",
    "limit_exceeded",
    "missing_param",
    "unknown_param",
    "invalid_param",
    "type_error",
    "not_found",
    "already_exists",
    "revision_conflict",
    "requirement_failed",
    "missing_field",
    "overflow",
    "division_by_zero",
    "not_member",
    "same_group",
    "foreign_reference",
    "foreign_plan",
    "field_not_projected",
    "invalid_selector",
    "closed",
    "storage_error",
    "storage_uncertain",
    "overloaded",
    "unsupported_format",
    "index_required",
    "unknown_event",
    // Interna: un fork cede il passo a chi scrive e poi riprende.
    "interrupted",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub code: &'static str,
    pub phase: Phase,
    pub message: String,
    pub position: Option<Pos>,
    pub path: Option<String>,
}

impl Error {
    pub fn new(code: &'static str, phase: Phase, message: impl Into<String>) -> Self {
        debug_assert!(CODES.contains(&code), "codice di errore non registrato: {code}");
        Error {
            code,
            phase,
            message: message.into(),
            position: None,
            path: None,
        }
    }

    pub fn at(mut self, pos: Pos) -> Self {
        if self.position.is_none() {
            self.position = Some(pos);
        }
        self
    }

    pub fn at_path(mut self, path: &str) -> Self {
        if self.path.is_none() && !path.is_empty() {
            self.path = Some(path.to_string());
        }
        self
    }

    pub fn with_phase(mut self, phase: Phase) -> Self {
        self.phase = phase;
        self
    }

    pub fn storage(err: impl fmt::Display) -> Self {
        Error::new("storage_error", Phase::Storage, err.to_string())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.code, self.phase.as_str(), self.message)?;
        if let Some(p) = self.position {
            write!(f, " at {}:{}", p.line, p.column)?;
        }
        if let Some(path) = &self.path {
            write!(f, " at {path}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
