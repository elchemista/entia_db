//! Core di EntiaDB: linguaggio, piani, transazioni, persistenza e
//! sottoscrizioni. Non dipende da Rustler e si prova con Cargo da solo.

pub mod ast;
pub mod binary;
mod bytes;
pub use bytes::Bytes;
pub mod compact;
pub mod db;
pub mod decode;
pub mod error;
pub mod exec;
pub mod lexer;
mod lint;
pub mod parser;
pub mod plan;
mod relation;
pub mod snapshot;
pub mod store;
pub mod subscription;
pub mod term;
pub mod value;

pub use db::{Basis, Database, Grants, GroupFlush, Options, Outcome, Output, PendingFlush, Request, Staging};
pub use error::{Error, Phase, Pos, Result};
pub use exec::{Param, Params};
pub use plan::{ParamUse, Plan};
pub use snapshot::ObjectSnapshot;
pub use subscription::{
    Change, Delivery, Event, EventMask, Message, Notification, Payload, RowChange, Selector, WatchSpec,
};
pub use term::Term;
pub use value::{Fields, Group, Identity, Key, Record, Value};
