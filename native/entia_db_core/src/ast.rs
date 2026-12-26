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
    /// Solo la persistenza può essere separata. In RAM il commit resta unico.
    pub relaxed: bool,
    pub stmts: Vec<Stmt>,
}

impl Action {
    /// La ricerca eseguita da una SHOW.
    pub(crate) fn search(select: Box<Select>) -> Self {
        Self {
            mode: Mode::Execute,
            atomic: false,
            relaxed: false,
            stmts: vec![Stmt {
                kind: StmtKind::Find { select, fields: None },
                loc: Default::default(),
            }],
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Stmt {
    pub kind: StmtKind,
    pub loc: Loc,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub enum Target {
    /// `$ship`: un parametro che contiene un'identità o un `ObjectRef`.
    Param(String),
    /// `fleet("F6")` o `fleet($id)`.
    Literal { ty: String, id: Box<Expr> },
    /// L'oggetto esaminato da una query: `gold` dentro `WHERE` o `SET`.
    Row,
}

/// I controlli delle clausole avvengono dopo il parsing. Le loro posizioni
/// non fanno parte dell'impronta usata per riprendere la pagina.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct QueryLoc {
    pub filter: Loc,
    pub limit: Loc,
    pub page: Loc,
    pub after: Loc,
}

/// `tipo [IN group g(k)] [SCAN] [WHERE filtro] [ORDER BY campo [DESC]]
/// [LIMIT n]`: gli oggetti di un tipo scelti da una condizione.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct Select {
    #[serde(skip)]
    pub loc: QueryLoc,
    pub ty: String,
    pub group: Option<GroupRef>,
    /// Ammette di visitare tutto il tipo se nessun indice serve la query.
    pub scan: bool,
    pub filter: Option<Expr>,
    /// Campo (o `id`) e verso decrescente. Senza, l'ordine è per `id`.
    pub order: Option<(String, bool)>,
    pub limit: Option<Expr>,
    /// `PAGE n [AFTER segnalibro]`: al posto di `LIMIT`.
    pub page: Option<Expr>,
    pub after: Option<Expr>,
}

impl Select {
    pub fn all(ty: String) -> Select {
        Select {
            loc: QueryLoc::default(),
            ty,
            group: None,
            scan: false,
            filter: None,
            order: None,
            limit: None,
            page: None,
            after: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct GroupRef {
    pub name: String,
    pub key: Expr,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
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
    /// `GET tipo … [FIELDS …]`: la lista degli oggetti trovati.
    Find {
        select: Box<Select>,
        fields: Option<Vec<String>>,
    },
    Update {
        target: Target,
        fields: Assigns,
    },
    /// Aggiorna i campi indicati oppure crea l'oggetto.
    Upsert {
        target: Target,
        fields: Assigns,
    },
    UpdateAll {
        select: Box<Select>,
        fields: Assigns,
    },
    Delete(Target),
    DeleteAll(Box<Select>),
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
    /// `SCHEDULE ACTION nome FOR oggetto AFTER espr unità [WITH a = espr, …]
    /// [REQUIRE espr] [KEY espr] [EXPIRES AFTER espr unità] [PRIORITY espr]`:
    /// pianifica l'azione registrata nello stesso commit dell'azione corrente.
    Schedule(Box<ScheduleStmt>),
    /// `CANCEL SCHEDULE espr`: annulla la pianificazione con quella chiave.
    CancelSchedule(Expr),
    /// `EXECUTE nome [WITH parametro = valore, …]`: l'azione registrata,
    /// dentro la stessa transazione.
    Execute {
        action: String,
        args: Vec<(String, Arg)>,
    },
    /// `FOR EACH [tipo] $x IN group g(k) DO … END`: le istruzioni per ogni
    /// membro del gruppo, in ordine di identità.
    ForEach {
        ty: Option<String>,
        var: String,
        group: GroupRef,
        body: Vec<Stmt>,
    },
}

/// Argomento di `EXECUTE`.
#[derive(Debug, Clone, PartialEq)]
pub enum Arg {
    Value(Expr),
    Object(Target),
    /// `$nome` da solo: valore od oggetto, secondo ciò che contiene.
    Param(String),
}

impl StmtKind {
    pub fn produces_result(&self) -> bool {
        matches!(
            self,
            StmtKind::Get { .. } | StmtKind::Find { .. } | StmtKind::Return(_) | StmtKind::ReturnRef { .. }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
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

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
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
    /// `SUM [tipo.]campo IN group g(k)`, `COUNT [tipo] IN group g(k)`, `MIN`,
    /// `MAX`, `AVG`: calcolato sui membri del gruppo.
    Reduce {
        op: String,
        ty: Option<String>,
        field: Option<String>,
        group: Box<GroupRef>,
    },
    /// Come `Reduce`, sugli oggetti di una query: `COUNT tipo WHERE …`,
    /// `SUM tipo.campo WHERE …`.
    Aggregate {
        op: String,
        field: Option<String>,
        select: Box<Select>,
    },
}

// ---- Regole -----------------------------------------------------------------

/// Gruppo atteso da un trigger: `group sector(*)`, `group sector(12)` oppure
/// un gruppo dinamico per nome (`damaged`).
#[derive(Debug, Clone, PartialEq)]
pub enum GroupPattern {
    Group {
        name: String,
        key: Option<crate::value::Key>,
    },
    Dynamic(String),
}

/// Evento che attiva una regola.
#[derive(Debug, Clone, PartialEq)]
pub enum Trigger {
    /// `ON EVENT "nome"`: un `EMIT` della transazione.
    Event(String),
    /// `ON tipo CREATE`.
    Create(String),
    /// `ON tipo DELETE`.
    Delete(String),
    /// `ON tipo CHANGE campo`.
    Change(String, String),
    /// `ON tipo WHEN condizione`: la condizione passa da falsa a vera.
    When(String, Expr),
    /// `ON tipo ENTER …` / `ON tipo EXIT …`.
    Enter(String, GroupPattern),
    Exit(String, GroupPattern),
    /// `ON tipo MOVE FROM group a(*) TO group b(*)`.
    Move(String, GroupPattern, GroupPattern),
    /// `ON tipo LINK relazione` / `ON tipo UNLINK relazione`, dal lato
    /// dell'oggetto che crea o rimuove l'arco.
    Link(String, String),
    Unlink(String, String),
}

impl Trigger {
    /// Tipo dell'oggetto osservato, assente per gli eventi.
    pub fn subject_type(&self) -> Option<&str> {
        match self {
            Trigger::Event(_) => None,
            Trigger::Create(t)
            | Trigger::Delete(t)
            | Trigger::Change(t, _)
            | Trigger::When(t, _)
            | Trigger::Enter(t, _)
            | Trigger::Exit(t, _)
            | Trigger::Move(t, _, _)
            | Trigger::Link(t, _)
            | Trigger::Unlink(t, _) => Some(t),
        }
    }
}

/// `DEFINE RULE nome ON trigger [AS $alias] [WHERE filtro] DO … END`.
#[derive(Debug, Clone, PartialEq)]
pub struct RuleDef {
    pub after_commit: bool,
    pub name: String,
    pub trigger: Trigger,
    pub alias: Option<String>,
    pub filter: Option<Expr>,
    pub body: Vec<Stmt>,
}

/// Scheda di un attore: chi è, con chi è in relazione, a cosa risponde.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ActorDoc {
    pub text: String,
    pub relations: Vec<Relation>,
    pub reactions: Vec<Reaction>,
}

/// `RELATION verbo ONE | MANY altro [BY campo]`. Il campo sta nell'attore con
/// `ONE`, nell'altro con `MANY`. Senza campo vale `LINK … AS verbo`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Relation {
    pub verb: String,
    pub many: bool,
    pub to: String,
    pub by: Option<String>,
}

/// `ON evento EFFECT "…" [THEN evento [TO attore], …]`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Reaction {
    pub event: String,
    pub effect: String,
    pub then: Vec<(String, Option<String>)>,
}

/// Ciò che si può chiedere con `SHOW` e `TRACE`.
#[derive(Debug, Clone, PartialEq)]
pub enum Show {
    Types,
    Events,
    Actions,
    Rules,
    Groups,
    Actors,
    Actor(String),
    /// `SHOW tipo(id)` e `SHOW ACTOR nome(id)`: la query che lo trova.
    Object(Box<Select>),
    /// `SHOW tipo WHERE …`, con le clausole di `GET`.
    /// Il testo, senza `AFTER`, serve per il comando della pagina dopo.
    Found(Box<Select>, String),
    Trace(String),
}

/// Comandi sui fork con nome, che sono database separati: li esegue chi
/// possiede le istanze.
#[derive(Debug, Clone, PartialEq)]
pub enum ForkStmt {
    /// `FORK nome [MEMORY | PERSIST]`.
    Create {
        name: String,
        persist: bool,
    },
    /// `IN FORK nome <testo EAL>`.
    Run(String, String),
    /// `IN FORK nome DO … END`: il testo di ogni passo.
    Steps(String, Vec<String>),
    Drop(String),
    /// `SHOW FORKS`.
    List,
}

#[derive(Debug, Clone, PartialEq)]
pub enum EventStmt {
    Define(String, crate::db::EventFields),
    Drop(String),
    Strict(bool),
}

/// Istruzioni di catalogo scritte in EAL.
#[derive(Debug, Clone, PartialEq)]
pub enum CatalogStmt {
    DefineAction {
        name: String,
        source: String,
        action: Action,
    },
    DefineRule(Box<RuleDef>),
    DropRule(String),
    Event(EventStmt),
    /// `DESCRIBE ACTOR nome …` o, senza scheda, `DROP DESCRIPTION nome`.
    Describe(String, Option<ActorDoc>),
    /// `DEFINE TYPE … PERSIST`, `DEFINE GROUP … PERSIST` e
    /// `DEFINE GROUP … BY campo FOR tipi`, in un solo blocco.
    Declarations {
        groups: Vec<KeyedDecl>,
        worlds: Vec<WorldDecl>,
        actors: Vec<ActorDecl>,
        aggregates: Vec<AggregateDecl>,
        spatial: Vec<SpatialDecl>,
        policies: Vec<PolicyDecl>,
    },
}

/// `DEFINE ACTOR nome [OWNS GROUP f] [STATE tipi] [MEMBERS GROUP f] [MAILBOX policy] END`: l'istanza
/// `nome(chiave)` possiede gli oggetti del gruppo a chiave `famiglia(chiave)`
/// e riceve messaggi con la policy della mailbox, del mondo oppure `DURABLE`.
#[derive(Debug, Clone, PartialEq)]
pub struct ActorDecl {
    pub name: String,
    pub family: Option<String>,
    /// `STATE tipo, …`: l'oggetto `tipo(chiave)` è lo stato dell'istanza
    /// `nome(chiave)`, che sola lo scrive.
    pub state: Vec<String>,
    /// `MEMBERS GROUP famiglia`: le parti dell'istanza, `famiglia(chiave)`.
    /// L'attore le legge; ogni parte decide da sé se entrare o uscire.
    pub members: Option<String>,
    pub mailbox: Option<crate::db::catalog::Policy>,
    pub lifetime: Option<Lifetime>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Lifetime {
    After(i64),
    Until { event: String, by: String },
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleStmt {
    pub action: String,
    pub target: Target,
    /// Ritardo: espressione e millisecondi per unità.
    pub delay: (Expr, i64),
    pub params: Assigns,
    /// Testo EAL della condizione, ricompilato all'esecuzione con `$self`
    /// e i parametri `WITH`.
    pub require: Option<String>,
    pub key: Option<Expr>,
    pub expires: Option<(Expr, i64)>,
    pub priority: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleDecl {
    pub action: String,
    pub target: crate::value::Identity,
    pub key: Option<String>,
    pub after_ms: i64,
    pub expires_ms: Option<i64>,
    pub priority: i64,
    pub require: Option<String>,
}

/// `DEFINE WORLD nome BY campo FOR tipi [SPATIAL USING x, y CELL lato] [PERSIST policy] END`.
/// Le istanze condividono la definizione e si distinguono per il valore del campo.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorldDecl {
    pub name: String,
    pub field: String,
    pub types: Vec<String>,
    pub grid: Option<Grid>,
    // La variante World originale del catalogo mantiene la codifica precedente.
    #[serde(skip)]
    pub persistence: Option<crate::db::catalog::Policy>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Grid {
    pub x: String,
    pub y: String,
    pub cell: f64,
}

/// `DEFINE SPATIAL GROUP nome FOR tipi USING x, y CELL lato`: ogni oggetto
/// sta nel gruppo `nome("cx:cy")` della cella che contiene le sue coordinate.
#[derive(Debug, Clone, PartialEq)]
pub struct SpatialDecl {
    pub name: String,
    pub types: Vec<String>,
    pub x: String,
    pub y: String,
    pub cell: f64,
}

/// `DEFINE AGGREGATE nome OP [campo] [BY campo] OVER GROUP g(chiave) | g(*)`.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateDecl {
    pub name: String,
    pub over: AggregateOver,
    /// `count`, `sum`, `min`, `max`, `avg`.
    pub op: String,
    pub field: Option<String>,
    pub by: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AggregateOver {
    Group(crate::value::Group),
    /// Ogni gruppo della famiglia: una riga per chiave.
    Family(String),
}

/// Gruppo a chiave: ogni oggetto dei tipi elencati appartiene a
/// `nome(valore di field)`, mantenuto dal motore nello stesso commit.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyedDecl {
    pub name: String,
    pub field: String,
    pub types: Vec<String>,
    /// `WITHIN tipo`: il gruppo `nome(k)` vive dentro l'oggetto `tipo(k)`. I
    /// membri ne ereditano i gruppi a chiave, e con loro il proprietario.
    pub within: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PolicyDecl {
    pub name: String,
    /// None indica un tipo, Some una famiglia di gruppi espliciti.
    pub group: Option<crate::db::catalog::GroupMode>,
    pub policy: crate::db::catalog::Policy,
    pub force: bool,
}
