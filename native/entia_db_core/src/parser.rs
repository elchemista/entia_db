//! Parser a discesa ricorsiva per il testo EAL. Produce lo stesso AST
//! accettato in forma strutturata.

use crate::ast::*;
use crate::error::{Error, Phase, Pos, Result};
use crate::lexer::{tokenize, Tok, Token};
use crate::subscription::{EventMask, Selector, WatchSpec};
use crate::value::{limits, Group, Identity, Key, Value};

/// Limiti di annidamento. I sorgenti già nel catalogo possono precedere
/// quelli attuali: si accettano fino a dove erano eseguibili, altrimenti il
/// database che li contiene non si riaprirebbe.
#[derive(Clone, Copy)]
struct Nesting {
    levels: usize,
    operators: usize,
}

const CURRENT: Nesting = Nesting {
    levels: limits::MAX_DEPTH,
    operators: limits::MAX_OPERATORS,
};
const STORED: Nesting = Nesting {
    levels: 100,
    operators: 400,
};

/// Come [`parse_action`], per un sorgente già accettato e salvato.
pub fn parse_stored_action(src: &str) -> Result<Action> {
    action(src, STORED)
}

/// Come [`parse_catalog`], per un sorgente già accettato e salvato.
pub fn parse_stored_catalog(src: &str) -> Result<CatalogStmt> {
    catalog(src, STORED)
}

/// Analizza un'azione: `[VALIDATE | SIMULATE] (ATOMIC … END | istruzione)`.
pub fn parse_action(src: &str) -> Result<Action> {
    action(src, CURRENT)
}

fn action(src: &str, nesting: Nesting) -> Result<Action> {
    let mut p = Parser::new(src, nesting)?;
    let mode = if p.eat_kw("VALIDATE") {
        Mode::Validate
    } else if p.eat_kw("SIMULATE") {
        Mode::Simulate
    } else {
        Mode::Execute
    };
    let action = if p.eat_kw("ATOMIC") {
        let relaxed = p.eat_kw("RELAXED");
        if !relaxed {
            p.eat_kw("STRONGEST");
        }
        let mut stmts = Vec::new();
        p.skip_semis();
        while !p.at_kw("END") {
            if p.peek() == &Tok::Eof {
                return Err(p.err("expected `END` to close the `ATOMIC` block"));
            }
            stmts.push(p.stmt()?);
            p.skip_semis();
        }
        p.expect_kw("END")?;
        Action {
            mode,
            atomic: true,
            relaxed,
            stmts,
        }
    } else {
        let stmt = p.stmt()?;
        Action {
            mode,
            atomic: false,
            relaxed: false,
            stmts: vec![stmt],
        }
    };
    p.skip_semis();
    p.expect_eof()?;
    Ok(action)
}

/// Analizza una sottoscrizione `WATCH`.
pub fn parse_watch(src: &str) -> Result<WatchSpec> {
    let mut p = Parser::new(src, CURRENT)?;
    p.expect_kw("WATCH")?;
    let selector = if p.at_kw("AGGREGATE") || p.at_kw("DYNAMIC") {
        let kind = if p.eat_kw("DYNAMIC") {
            crate::db::views::DYNAMIC
        } else {
            p.expect_kw("AGGREGATE")?;
            crate::db::views::TOTAL
        };
        Selector::Group {
            ty: None,
            group: crate::db::views::named(kind, &p.name("view name")?),
        }
    } else if p.eat_kw("RELATIONS") {
        let incoming = p.eat_kw("INCOMING");
        if !incoming {
            p.expect_kw("OUTGOING")?;
        }
        let kind = p.name("relation name")?;
        p.expect_kw("OF")?;
        let ty = p.name("type")?;
        p.expect(Tok::LParen)?;
        let id = Identity::new(ty, p.literal_key()?);
        p.expect(Tok::RParen)?;
        Selector::Group {
            ty: None,
            group: crate::relation::edge(&id, &kind, incoming),
        }
    } else if p.eat_kw("EVENTS") {
        match p.peek().clone() {
            Tok::Str(name) => {
                p.next();
                Selector::Events(Some(name))
            }
            _ => Selector::Events(None),
        }
    } else if p.eat_kw("IN") {
        let mut groups = vec![p.literal_group()?];
        while p.eat_kw("AND") {
            groups.push(p.literal_group()?);
        }
        if groups.len() == 1 {
            Selector::Group {
                ty: None,
                group: groups.remove(0),
            }
        } else {
            Selector::Intersection(groups)
        }
    } else if p.peek() == &Tok::Star {
        p.next();
        p.expect_kw("IN")?;
        Selector::Group {
            ty: None,
            group: p.literal_group()?,
        }
    } else {
        let ty = p.name("an object type")?;
        if p.peek() == &Tok::LParen {
            p.next();
            let key = p.literal_key()?;
            p.expect(Tok::RParen)?;
            Selector::Object(Identity::new(ty, key))
        } else if p.eat_kw("IN") {
            Selector::Group {
                ty: Some(ty),
                group: p.literal_group()?,
            }
        } else {
            Selector::Type(ty)
        }
    };
    let mut spec = WatchSpec {
        selector,
        related: Vec::new(),
        filter: None,
        fields: None,
        on: EventMask::ALL,
    };
    let mut seen_where = false;
    let mut seen_return = false;
    let mut seen_on = false;
    loop {
        let pos = p.pos();
        if p.eat_kw("WHERE") {
            if std::mem::replace(&mut seen_where, true) {
                return Err(dup("WHERE", pos));
            }
            let field = p.name("a field name")?;
            let op = match p.peek() {
                Tok::Eq => "eq",
                Tok::Ne => "ne",
                Tok::Lt => "lt",
                Tok::Le => "le",
                Tok::Gt => "gt",
                Tok::Ge => "ge",
                _ => return Err(p.err("expected a comparison operator")),
            };
            p.next();
            spec.predicate(op, field, p.literal_value()?)?;
        } else if p.eat_kw("RETURN") {
            if std::mem::replace(&mut seen_return, true) {
                return Err(dup("RETURN", pos));
            }
            spec.fields = Some(p.name_list()?);
        } else if p.eat_kw("ON") {
            if std::mem::replace(&mut seen_on, true) {
                return Err(dup("ON", pos));
            }
            let mut mask = EventMask::NONE;
            loop {
                let pos = p.pos();
                let flag = if p.eat_kw("ENTER") {
                    &mut mask.enter
                } else if p.eat_kw("CHANGE") {
                    &mut mask.change
                } else if p.eat_kw("EXIT") {
                    &mut mask.exit
                } else {
                    return Err(p.err("expected `ENTER`, `CHANGE` or `EXIT`"));
                };
                if std::mem::replace(flag, true) {
                    return Err(Error::new("duplicate_argument", Phase::Parse, "event kind listed twice").at(pos));
                }
                if p.peek() != &Tok::Comma {
                    break;
                }
                p.next();
            }
            spec.on = mask;
        } else {
            break;
        }
    }
    p.skip_semis();
    p.expect_eof()?;
    Ok(spec)
}

/// Riconosce il catalogo anche dopo commenti iniziali, senza tokenizzare
/// ogni azione due volte.
pub fn is_catalog(src: &str) -> bool {
    fn word(mut src: &str) -> (&str, &str) {
        src = src.trim_start();
        while src.starts_with("--") {
            src = src.split_once('\n').map_or("", |(_, tail)| tail.trim_start());
        }
        let end = src
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(src.len());
        src.split_at(end)
    }
    let (verb, rest) = word(src);
    let define = verb.eq_ignore_ascii_case("DEFINE");
    if !define && !verb.eq_ignore_ascii_case("DROP") {
        return false;
    }
    let (kind, _) = word(rest);
    kind.eq_ignore_ascii_case("RULE")
        || (define
            && (kind.eq_ignore_ascii_case("TYPE")
                || kind.eq_ignore_ascii_case("GROUP")
                || kind.eq_ignore_ascii_case("ACTOR")
                || kind.eq_ignore_ascii_case("AGGREGATE")
                || kind.eq_ignore_ascii_case("WORLD")
                || kind.eq_ignore_ascii_case("SPATIAL")))
}

/// Analizza le dichiarazioni di persistenza, `DEFINE RULE …` o `DROP RULE nome`.
///
/// ```text
/// DEFINE RULE nome
///   ON EVENT "nome" | ON tipo CREATE | DELETE | CHANGE campo | WHEN condizione
///                   | ON tipo ENTER | EXIT (group g(*) | group g(chiave) | gruppo_dinamico)
///                   | ON tipo MOVE FROM group g(*) TO group h(*)
///                   | ON tipo LINK relazione | UNLINK relazione
///   [AS $alias] [WHERE filtro]
/// DO
///   istruzioni
/// END
/// ```
pub fn parse_catalog(src: &str) -> Result<CatalogStmt> {
    catalog(src, CURRENT)
}

fn catalog(src: &str, nesting: Nesting) -> Result<CatalogStmt> {
    let mut p = Parser::new(src, nesting)?;
    if p.eat_kw("DROP") {
        p.expect_kw("RULE")?;
        let name = p.name("a rule name")?;
        p.skip_semis();
        p.expect_eof()?;
        return Ok(CatalogStmt::DropRule(name));
    }
    p.expect_kw("DEFINE")?;
    if ["TYPE", "GROUP", "ACTOR", "AGGREGATE", "SPATIAL", "WORLD"]
        .iter()
        .any(|kw| p.at_kw(kw))
    {
        let (mut groups, mut actors, mut aggregates, mut policies) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut spatial = Vec::new();
        let mut worlds = Vec::new();
        loop {
            if worlds.len() + groups.len() + actors.len() + aggregates.len() + spatial.len() + policies.len()
                >= limits::MAX_STATEMENTS
            {
                return Err(Error::new("limit_exceeded", Phase::Parse, "too many declarations").at(p.pos()));
            }
            if p.eat_kw("ACTOR") {
                actors.push(p.actor()?);
            } else if p.eat_kw("AGGREGATE") {
                aggregates.push(p.aggregate()?);
            } else if p.eat_kw("WORLD") {
                worlds.push(p.world()?);
            } else if p.eat_kw("SPATIAL") {
                spatial.push(p.spatial()?);
            } else {
                p.declaration(&mut groups, &mut policies)?;
            }
            p.skip_semis();
            if !p.eat_kw("DEFINE") {
                break;
            }
        }
        p.expect_eof()?;
        return Ok(CatalogStmt::Declarations {
            groups,
            actors,
            aggregates,
            spatial,
            worlds,
            policies,
        });
    }
    p.expect_kw("RULE")?;
    let name = p.name("a rule name")?;
    let mut after_commit = p.eat_kw("AFTER");
    if after_commit {
        p.expect_kw("COMMIT")?;
    }
    p.expect_kw("ON")?;
    let trigger = if p.eat_kw("EVENT") {
        match p.next() {
            Tok::Str(event) => Trigger::Event(event),
            _ => {
                p.back();
                return Err(p.err("expected an event name in double quotes"));
            }
        }
    } else {
        let ty = p.name("an object type or `EVENT`")?;
        let pos = p.pos();
        let kind = match p.next() {
            Tok::Ident(w) => w.to_ascii_uppercase(),
            _ => {
                p.back();
                return Err(p.err("expected CREATE, DELETE, CHANGE, WHEN, ENTER, EXIT, MOVE, LINK or UNLINK"));
            }
        };
        match kind.as_str() {
            "CREATE" => Trigger::Create(ty),
            "DELETE" => Trigger::Delete(ty),
            "CHANGE" => Trigger::Change(ty, p.name("a field name")?),
            "WHEN" => Trigger::When(ty, p.expr()?),
            "ENTER" => Trigger::Enter(ty, p.group_pattern(true)?),
            "EXIT" => Trigger::Exit(ty, p.group_pattern(true)?),
            "MOVE" => {
                p.expect_kw("FROM")?;
                let from = p.group_pattern(false)?;
                p.expect_kw("TO")?;
                let to = p.group_pattern(false)?;
                Trigger::Move(ty, from, to)
            }
            "LINK" => Trigger::Link(ty, p.name("a relation name")?),
            "UNLINK" => Trigger::Unlink(ty, p.name("a relation name")?),
            _ => {
                return Err(Error::new(
                    "syntax_error",
                    Phase::Parse,
                    "expected CREATE, DELETE, CHANGE, WHEN, ENTER, EXIT, MOVE, LINK or UNLINK",
                )
                .at(pos))
            }
        }
    };
    let alias = if p.eat_kw("AS") {
        match p.next() {
            Tok::Param(alias) => Some(alias),
            _ => {
                p.back();
                return Err(p.err("expected an alias such as `$arrival`"));
            }
        }
    } else {
        None
    };
    let filter = if p.eat_kw("WHERE") { Some(p.expr()?) } else { None };
    if !after_commit && p.eat_kw("AFTER") {
        p.expect_kw("COMMIT")?;
        after_commit = true;
    }
    p.expect_kw("DO")?;
    let mut body = Vec::new();
    p.skip_semis();
    while !p.at_kw("END") {
        if p.peek() == &Tok::Eof {
            return Err(p.err("expected `END` to close the rule"));
        }
        body.push(p.stmt()?);
        p.skip_semis();
    }
    p.expect_kw("END")?;
    p.skip_semis();
    p.expect_eof()?;
    Ok(CatalogStmt::DefineRule(Box::new(RuleDef {
        after_commit,
        name,
        trigger,
        alias,
        filter,
        body,
    })))
}

/// Posizione in byte di una riga e colonna (in caratteri, da 1) del testo.
fn byte_offset(src: &str, pos: Pos) -> usize {
    let (mut line, mut col) = (1, 1);
    for (i, c) in src.char_indices() {
        if line == pos.line && col == pos.column {
            return i;
        }
        if c == '\n' {
            line += 1;
            col = 1;
        } else {
            col += 1;
        }
    }
    src.len()
}

fn dup(clause: &str, pos: Pos) -> Error {
    Error::new("duplicate_argument", Phase::Parse, format!("`{clause}` given twice")).at(pos)
}

const KEYWORDS: &[&str] = &[
    "ATOMIC", "END", "VALIDATE", "SIMULATE", "REQUIRE", "CREATE", "WITH", "GET", "REF", "FIELDS", "UPDATE", "SET",
    "TO", "REMOVE", "INCREASE", "DECREASE", "BY", "DELETE", "JOIN", "LEAVE", "MOVE", "FROM", "GROUP", "EMIT", "RETURN",
    "AS", "IS", "IN", "EXISTS", "NOT", "AND", "OR", "TRUE", "FALSE", "NULL", "WATCH", "WHERE", "ON", "ENTER", "CHANGE",
    "EXIT", "EVENTS", "EVENT", "RULE", "DO", "DROP", "DEFINE", "WHEN", "LINK", "UNLINK",
];

struct Parser {
    toks: Vec<Token>,
    i: usize,
    /// Posizione prima dell'ultimo `next`, che a fine testo non avanza.
    last: usize,
    depth: usize,
    /// `FOR EACH` aperti, contati insieme alla profondità delle espressioni.
    loops: usize,
    nesting: Nesting,
    /// Operatori binari annidati nell'ultima espressione letta.
    height: usize,
    /// Testo sorgente, per conservare le condizioni `REQUIRE` di `SCHEDULE`.
    src: String,
}

impl Parser {
    fn new(src: &str, nesting: Nesting) -> Result<Self> {
        Ok(Parser {
            toks: tokenize(src)?,
            i: 0,
            last: 0,
            depth: 0,
            loops: 0,
            nesting,
            height: 0,
            src: src.to_string(),
        })
    }

    fn peek(&self) -> &Tok {
        &self.toks[self.i].tok
    }

    fn peek_at(&self, n: usize) -> &Tok {
        &self.toks[(self.i + n).min(self.toks.len() - 1)].tok
    }

    fn pos(&self) -> Pos {
        self.toks[self.i].pos
    }

    fn next(&mut self) -> Tok {
        self.last = self.i;
        let t = self.toks[self.i].tok.clone();
        if self.i < self.toks.len() - 1 {
            self.i += 1;
        }
        t
    }

    /// Annulla l'ultimo `next`, per segnalare l'errore sul token letto.
    fn back(&mut self) {
        self.i = self.last;
    }

    fn err(&self, msg: impl Into<String>) -> Error {
        let msg = msg.into();
        Error::new(
            "syntax_error",
            Phase::Parse,
            format!("{msg}, found {}", self.peek().describe()),
        )
        .at(self.pos())
    }

    fn at_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Tok::Ident(w) if w.eq_ignore_ascii_case(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.at_kw(kw) {
            self.next();
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(self.err(format!("expected `{kw}`")))
        }
    }

    fn expect(&mut self, tok: Tok) -> Result<()> {
        if *self.peek() == tok {
            self.next();
            Ok(())
        } else {
            Err(self.err(format!("expected {}", tok.describe())))
        }
    }

    fn expect_eof(&mut self) -> Result<()> {
        if *self.peek() == Tok::Eof {
            Ok(())
        } else {
            Err(self.err("expected end of input"))
        }
    }

    fn skip_semis(&mut self) {
        while *self.peek() == Tok::Semi {
            self.next();
        }
    }

    /// Nome di tipo, campo o gruppo. Accetta qualsiasi identificatore,
    /// comprese le parole chiave, perché la posizione lo rende univoco.
    fn name(&mut self, what: &str) -> Result<String> {
        match self.peek().clone() {
            Tok::Ident(w) => {
                if w.len() > limits::MAX_NAME_BYTES {
                    return Err(Error::new("limit_exceeded", Phase::Parse, "name too long").at(self.pos()));
                }
                self.next();
                Ok(w)
            }
            _ => Err(self.err(format!("expected {what}"))),
        }
    }

    /// Unità di tempo dopo una durata: millisecondi per unità.
    fn time_unit(&mut self) -> Result<i64> {
        if self.eat_kw("SECONDS") {
            Ok(1000)
        } else if self.eat_kw("MINUTES") {
            Ok(60_000)
        } else {
            self.expect_kw("MILLISECONDS")?;
            Ok(1)
        }
    }

    /// `ACTION nome FOR oggetto AFTER espr unità [WITH …] [REQUIRE espr]
    /// [KEY espr] [EXPIRES AFTER espr unità] [PRIORITY espr]`, dopo `SCHEDULE`.
    fn schedule(&mut self) -> Result<ScheduleStmt> {
        self.expect_kw("ACTION")?;
        let action = self.name("an action name")?;
        self.expect_kw("FOR")?;
        let target = self.target()?;
        self.expect_kw("AFTER")?;
        let delay = (self.expr()?, self.time_unit()?);
        let mut stmt = ScheduleStmt {
            action,
            target,
            delay,
            params: Vec::new(),
            require: None,
            key: None,
            expires: None,
            priority: None,
        };
        loop {
            if stmt.params.is_empty() && self.eat_kw("WITH") {
                stmt.params = self.assigns()?;
            } else if stmt.require.is_none() && self.eat_kw("REQUIRE") {
                // Si conserva il testo: la condizione si ricompila all'esecuzione.
                let from = byte_offset(&self.src, self.pos());
                self.expr()?;
                let to = byte_offset(&self.src, self.pos());
                stmt.require = Some(self.src[from..to].trim().to_string());
            } else if stmt.key.is_none() && self.eat_kw("KEY") {
                stmt.key = Some(self.expr()?);
            } else if stmt.expires.is_none() && self.eat_kw("EXPIRES") {
                self.expect_kw("AFTER")?;
                stmt.expires = Some((self.expr()?, self.time_unit()?));
            } else if stmt.priority.is_none() && self.eat_kw("PRIORITY") {
                stmt.priority = Some(self.expr()?);
            } else {
                break;
            }
        }
        Ok(stmt)
    }

    /// `GROUP nome FOR tipi USING x, y CELL lato`, dopo `DEFINE SPATIAL`.
    fn spatial(&mut self) -> Result<SpatialDecl> {
        self.expect_kw("GROUP")?;
        let name = self.name("a group name")?;
        self.expect_kw("FOR")?;
        let types = self.name_list()?;
        let Grid { x, y, cell } = self.grid()?;
        Ok(SpatialDecl {
            name,
            types,
            x,
            y,
            cell,
        })
    }

    fn world(&mut self) -> Result<WorldDecl> {
        let name = self.name("a world name")?;
        self.expect_kw("BY")?;
        let field = self.name("a world key field")?;
        self.expect_kw("FOR")?;
        let types = self.name_list()?;
        let grid = self.eat_kw("SPATIAL").then(|| self.grid()).transpose()?;
        let persistence = self.eat_kw("PERSIST").then(|| self.policy_value()).transpose()?;
        self.expect_kw("END")?;
        Ok(WorldDecl {
            persistence,
            name,
            field,
            types,
            grid,
        })
    }

    fn grid(&mut self) -> Result<Grid> {
        self.expect_kw("USING")?;
        let x = self.name("the x field")?;
        self.expect(Tok::Comma)?;
        let y = self.name("the y field")?;
        self.expect_kw("CELL")?;
        let cell = match self.next() {
            Tok::Int(n) => n as f64,
            Tok::Float(f) => f,
            _ => {
                self.back();
                return Err(self.err("expected a positive cell size"));
            }
        };
        if !(cell.is_finite() && cell > 0.0) {
            return Err(self.err("expected a positive cell size"));
        }
        Ok(Grid { x, y, cell })
    }

    /// `nome OP [campo] [BY campo] OVER GROUP g(chiave) | g(*)`, dopo
    /// `DEFINE AGGREGATE`. OP è COUNT, SUM, MIN, MAX o AVG.
    fn aggregate(&mut self) -> Result<AggregateDecl> {
        let name = self.name("an aggregate name")?;
        let op = self.name("COUNT, SUM, MIN, MAX or AVG")?.to_ascii_lowercase();
        if !matches!(op.as_str(), "count" | "sum" | "min" | "max" | "avg") {
            return Err(self.err("expected COUNT, SUM, MIN, MAX or AVG"));
        }
        let field = if self.at_kw("BY") || self.at_kw("OVER") {
            None
        } else {
            Some(self.name("a field name")?)
        };
        let by = if self.eat_kw("BY") {
            Some(self.name("a field name")?)
        } else {
            None
        };
        self.expect_kw("OVER")?;
        self.expect_kw("GROUP")?;
        let family = self.name("a group name")?;
        self.expect(Tok::LParen)?;
        let over = if *self.peek() == Tok::Star {
            self.next();
            AggregateOver::Family(family)
        } else {
            AggregateOver::Group(crate::value::Group::new(family.as_str(), self.literal_key()?))
        };
        self.expect(Tok::RParen)?;
        Ok(AggregateDecl {
            name,
            over,
            op,
            field,
            by,
        })
    }

    /// `nome [OWNS GROUP f] [STATE tipi] [MEMBERS GROUP f] [MAILBOX policy] END`.
    fn actor(&mut self) -> Result<ActorDecl> {
        let name = self.name("an actor name")?;
        let mut family = None;
        let mut mailbox = None;
        let mut lifetime = None;
        let mut state = Vec::new();
        let mut members = None;
        loop {
            if self.at_kw("OWNS") && family.is_none() {
                self.next();
                self.expect_kw("GROUP")?;
                family = Some(self.name("a keyed group name")?);
            } else if self.at_kw("STATE") && state.is_empty() {
                self.next();
                state.push(self.name("an object type")?);
                while *self.peek() == Tok::Comma {
                    self.next();
                    state.push(self.name("an object type")?);
                }
            } else if self.at_kw("MEMBERS") && members.is_none() {
                self.next();
                self.expect_kw("GROUP")?;
                members = Some(self.name("a keyed group name")?);
            } else if lifetime.is_none() && self.eat_kw("EPHEMERAL") {
                lifetime = Some(if self.eat_kw("UNTIL") {
                    self.expect_kw("EVENT")?;
                    let Tok::Str(event) = self.next() else {
                        self.back();
                        return Err(self.err("expected a quoted event name"));
                    };
                    crate::value::check_name_len(&event, "event")?;
                    self.expect_kw("BY")?;
                    Lifetime::Until {
                        event,
                        by: self.name("an event field matching the actor key")?,
                    }
                } else {
                    let Tok::Int(n) = *self.peek() else {
                        return Err(self.err("expected a positive lifetime or UNTIL EVENT"));
                    };
                    self.next();
                    let unit = self.time_unit()?;
                    Lifetime::After(
                        i64::try_from(n)
                            .ok()
                            .filter(|n| *n > 0)
                            .and_then(|n| n.checked_mul(unit))
                            .ok_or_else(|| self.err("invalid actor lifetime"))?,
                    )
                });
            } else if self.at_kw("MAILBOX") && mailbox.is_none() {
                self.next();
                mailbox = Some(self.policy_value()?);
            } else {
                break;
            }
        }
        if !self.eat_kw("END") {
            return Err(self.err("expected OWNS GROUP, STATE, MEMBERS GROUP, EPHEMERAL, MAILBOX or END"));
        }
        Ok(ActorDecl {
            name,
            family,
            state,
            members,
            lifetime,
            mailbox,
        })
    }

    /// `TYPE nome PERSIST …`, `GROUP nome PERSIST …` oppure
    /// `GROUP nome BY campo FOR tipo, … [PERSIST …]`.
    fn declaration(&mut self, groups: &mut Vec<KeyedDecl>, policies: &mut Vec<PolicyDecl>) -> Result<()> {
        let group = self.eat_kw("GROUP");
        if !group {
            self.expect_kw("TYPE")?;
        }
        let name = self.name("a type or group family name")?;
        if group && self.eat_kw("BY") {
            let field = self.name("a field name")?;
            self.expect_kw("FOR")?;
            let mut types = vec![self.name("an object type")?];
            while *self.peek() == Tok::Comma {
                self.next();
                types.push(self.name("an object type")?);
            }
            let within = if self.eat_kw("WITHIN") {
                Some(self.name("an object type")?)
            } else {
                None
            };
            groups.push(KeyedDecl {
                name: name.clone(),
                field,
                types,
                within,
            });
            if !self.at_kw("PERSIST") {
                return Ok(());
            }
        }
        policies.push(self.policy(name, group)?);
        Ok(())
    }

    /// `DURABLE`, `MEMORY` oppure `BUFFERED <n> MS`.
    fn policy_value(&mut self) -> Result<crate::db::catalog::Policy> {
        use crate::db::catalog::Policy;
        Ok(if self.eat_kw("DURABLE") {
            Policy::Durable
        } else if self.eat_kw("MEMORY") {
            Policy::Memory
        } else if self.eat_kw("BUFFERED") {
            let ms = match self.peek() {
                Tok::Int(n) if (1..=u32::MAX as u64).contains(n) => *n,
                _ => return Err(self.err("expected a positive 32-bit millisecond interval")),
            };
            self.next();
            self.expect_kw("MS")?;
            Policy::Buffered(ms)
        } else {
            return Err(self.err("expected DURABLE, MEMORY or BUFFERED <n> MS"));
        })
    }

    fn policy(&mut self, name: String, group: bool) -> Result<PolicyDecl> {
        use crate::db::catalog::{GroupMode, Policy};
        self.expect_kw("PERSIST")?;
        let policy = self.policy_value()?;
        let group = if !group {
            None
        } else if self.eat_kw("OVERRIDE") {
            Some(GroupMode::Override)
        } else {
            if self.eat_kw("AT") {
                self.expect_kw("LEAST")?;
            }
            Some(GroupMode::AtLeast)
        };
        let force = policy == Policy::Memory && self.eat_kw("FORCE");
        Ok(PolicyDecl {
            name,
            policy,
            group,
            force,
        })
    }

    fn name_list(&mut self) -> Result<Vec<String>> {
        let mut names = vec![self.name("a field name")?];
        while *self.peek() == Tok::Comma {
            self.next();
            names.push(self.name("a field name")?);
        }
        Ok(names)
    }

    fn enter(&mut self) -> Result<()> {
        self.depth += 1;
        self.check_nesting()
    }

    fn check_nesting(&self) -> Result<()> {
        if self.depth > limits::MAX_DEPTH || self.depth + self.loops > self.nesting.levels {
            return Err(Error::new("limit_exceeded", Phase::Parse, "action nested too deeply").at(self.pos()));
        }
        Ok(())
    }

    fn stmt(&mut self) -> Result<Stmt> {
        let pos = self.pos();
        let kw = match self.peek() {
            Tok::Ident(w) => w.to_ascii_uppercase(),
            _ => return Err(self.err("expected a statement")),
        };
        self.next();
        let kind = match kw.as_str() {
            "REQUIRE" => StmtKind::Require(self.expr()?),
            "CREATE" => {
                let target = self.target()?;
                let fields = if self.eat_kw("WITH") {
                    self.assigns()?
                } else {
                    Vec::new()
                };
                StmtKind::Create { target, fields }
            }
            "GET" => {
                let as_ref = self.eat_kw("REF");
                let target = self.target()?;
                let fields = if self.eat_kw("FIELDS") {
                    Some(self.name_list()?)
                } else {
                    None
                };
                StmtKind::Get { target, fields, as_ref }
            }
            "UPDATE" => {
                let target = self.target()?;
                self.expect_kw("SET")?;
                StmtKind::Update {
                    target,
                    fields: self.assigns()?,
                }
            }
            "DELETE" => StmtKind::Delete(self.target()?),
            "SET" => {
                let field = self.field_ref()?;
                self.expect_kw("TO")?;
                StmtKind::Set {
                    field,
                    value: self.expr()?,
                }
            }
            "REMOVE" => StmtKind::Remove(self.field_ref()?),
            "INCREASE" | "DECREASE" => {
                let field = self.field_ref()?;
                self.expect_kw("BY")?;
                let by = self.expr()?;
                if kw == "INCREASE" {
                    StmtKind::Increase { field, by }
                } else {
                    StmtKind::Decrease { field, by }
                }
            }
            "LINK" | "UNLINK" => {
                let source = self.target()?;
                let remove = kw == "UNLINK";
                self.expect_kw(if remove { "FROM" } else { "TO" })?;
                let target = self.target()?;
                self.expect_kw("AS")?;
                StmtKind::Link {
                    source,
                    target,
                    kind: self.name("relation")?,
                    remove,
                }
            }
            "JOIN" => {
                let target = self.target()?;
                self.expect_kw("TO")?;
                StmtKind::Join {
                    target,
                    group: self.group()?,
                }
            }
            "LEAVE" => {
                let target = self.target()?;
                self.expect_kw("FROM")?;
                StmtKind::Leave {
                    target,
                    group: self.group()?,
                }
            }
            "MOVE" => {
                let target = self.target()?;
                self.expect_kw("FROM")?;
                let from = self.group()?;
                self.expect_kw("TO")?;
                StmtKind::Move {
                    target,
                    from,
                    to: self.group()?,
                }
            }
            "SCHEDULE" => StmtKind::Schedule(Box::new(self.schedule()?)),
            "CANCEL" => {
                self.expect_kw("SCHEDULE")?;
                StmtKind::CancelSchedule(self.expr()?)
            }
            "FOR" => {
                self.expect_kw("EACH")?;
                self.loops += 1;
                self.check_nesting()?;
                let ty = match self.peek() {
                    Tok::Ident(_) => Some(self.name("an object type")?),
                    _ => None,
                };
                let var = match self.next() {
                    Tok::Param(name) => name,
                    _ => {
                        self.back();
                        return Err(self.err("expected a `$variable`"));
                    }
                };
                self.expect_kw("IN")?;
                let group = self.group()?;
                self.expect_kw("DO")?;
                let mut body = Vec::new();
                self.skip_semis();
                while !self.at_kw("END") {
                    if self.peek() == &Tok::Eof {
                        return Err(self.err("expected `END` to close `FOR EACH`"));
                    }
                    body.push(self.stmt()?);
                    self.skip_semis();
                }
                self.expect_kw("END")?;
                self.loops -= 1;
                StmtKind::ForEach { ty, var, group, body }
            }
            "SEND" => {
                let name = match self.next() {
                    Tok::Str(s) | Tok::Ident(s) => s,
                    _ => {
                        self.back();
                        return Err(self.err("expected a message name"));
                    }
                };
                self.expect_kw("TO")?;
                let target = self.target()?;
                let fields = if self.eat_kw("WITH") {
                    self.assigns()?
                } else {
                    Vec::new()
                };
                let delay_ms = if self.eat_kw("AFTER") {
                    let Value::Int(n) = self.literal_value()? else {
                        return Err(self.err("expected an integer delay"));
                    };
                    let unit = if self.eat_kw("SECONDS") {
                        1000
                    } else if self.eat_kw("MINUTES") {
                        60000
                    } else {
                        self.expect_kw("MILLISECONDS")?;
                        1
                    };
                    n.checked_mul(unit).ok_or_else(|| self.err("delay overflow"))?
                } else {
                    0
                };
                StmtKind::Send {
                    target,
                    name,
                    fields,
                    delay_ms,
                }
            }
            "EMIT" => {
                let name = match self.next() {
                    Tok::Str(s) | Tok::Ident(s) => s,
                    _ => {
                        self.back();
                        return Err(self.err("expected an event name"));
                    }
                };
                let fields = if self.eat_kw("WITH") {
                    self.assigns()?
                } else {
                    Vec::new()
                };
                StmtKind::Emit { name, fields }
            }
            "RETURN" => {
                if self.eat_kw("REF") {
                    let target = self.target()?;
                    let fields = if self.eat_kw("FIELDS") {
                        Some(self.name_list()?)
                    } else {
                        None
                    };
                    StmtKind::ReturnRef { target, fields }
                } else {
                    let mut items = vec![self.return_item()?];
                    while *self.peek() == Tok::Comma {
                        self.next();
                        items.push(self.return_item()?);
                    }
                    StmtKind::Return(items)
                }
            }
            _ => {
                self.back();
                return Err(self.err("expected a statement"));
            }
        };
        Ok(Stmt {
            kind,
            loc: Loc::Text(pos),
        })
    }

    fn return_item(&mut self) -> Result<ReturnItem> {
        let expr = self.expr()?;
        let name = if self.eat_kw("AS") {
            Some(self.name("a result name")?)
        } else {
            None
        };
        Ok(ReturnItem { expr, name })
    }

    fn assigns(&mut self) -> Result<Assigns> {
        let mut out = Vec::new();
        loop {
            let name = self.name("a field name")?;
            self.expect(Tok::Eq)?;
            out.push((name, self.expr()?));
            if *self.peek() != Tok::Comma {
                return Ok(out);
            }
            self.next();
        }
    }

    fn target(&mut self) -> Result<Target> {
        match self.peek().clone() {
            Tok::Param(name) => {
                self.next();
                Ok(Target::Param(name))
            }
            // `ACTOR nome(chiave)`: un'istanza di attore, destinataria di SEND.
            Tok::Ident(kw)
                if kw.eq_ignore_ascii_case("ACTOR")
                    && matches!(self.peek_at(1), Tok::Ident(_))
                    && *self.peek_at(2) == Tok::LParen =>
            {
                self.next();
                let name = self.name("an actor name")?;
                self.expect(Tok::LParen)?;
                let id = self.expr()?;
                self.expect(Tok::RParen)?;
                Ok(Target::Literal {
                    ty: format!("{}{name}", crate::db::ACTOR),
                    id: Box::new(id),
                })
            }
            Tok::Ident(ty) if *self.peek_at(1) == Tok::LParen => {
                self.next();
                self.next();
                let id = self.expr()?;
                self.expect(Tok::RParen)?;
                Ok(Target::Literal { ty, id: Box::new(id) })
            }
            _ => Err(self.err("expected an object (`$param` or `type(id)`)")),
        }
    }

    fn field_ref(&mut self) -> Result<FieldRef> {
        let target = self.target()?;
        self.expect(Tok::Dot)?;
        let field = self.name("a field name")?;
        if field == "id" {
            return Err(Error::new(
                "syntax_error",
                Phase::Parse,
                "`id` is part of the identity and cannot be modified",
            )
            .at(self.pos()));
        }
        Ok(FieldRef { target, field })
    }

    fn group(&mut self) -> Result<GroupRef> {
        self.expect_kw("GROUP")?;
        let name = self.name("a group name")?;
        self.expect(Tok::LParen)?;
        let key = self.expr()?;
        self.expect(Tok::RParen)?;
        Ok(GroupRef { name, key })
    }

    /// `group nome(*)`, `group nome(chiave)` oppure, se ammesso, il nome di un
    /// gruppo dinamico.
    fn group_pattern(&mut self, dynamic: bool) -> Result<GroupPattern> {
        if !self.at_kw("GROUP") {
            if dynamic {
                return Ok(GroupPattern::Dynamic(self.name("a group")?));
            }
            return Err(self.err("expected `group`"));
        }
        self.next();
        let name = self.name("a group name")?;
        self.expect(Tok::LParen)?;
        let key = if *self.peek() == Tok::Star {
            self.next();
            None
        } else {
            Some(self.literal_key()?)
        };
        self.expect(Tok::RParen)?;
        Ok(GroupPattern::Group { name, key })
    }

    fn literal_group(&mut self) -> Result<Group> {
        self.expect_kw("GROUP")?;
        let name = self.name("a group name")?;
        self.expect(Tok::LParen)?;
        let key = self.literal_key()?;
        self.expect(Tok::RParen)?;
        Ok(Group::new(name, key))
    }

    fn literal_key(&mut self) -> Result<Key> {
        let pos = self.pos();
        Key::from_value(&self.literal_value()?).map_err(|e| e.with_phase(Phase::Parse).at(pos))
    }

    fn literal_value(&mut self) -> Result<Value> {
        let neg = if *self.peek() == Tok::Minus {
            self.next();
            true
        } else {
            false
        };
        let pos = self.pos();
        let v = match self.next() {
            Tok::Int(i) => int_literal(i, neg, pos)?,
            Tok::Float(x) => Value::Float(if neg { -x } else { x }),
            Tok::Str(s) if !neg => Value::str(&s),
            Tok::Ident(w) if !neg && w.eq_ignore_ascii_case("TRUE") => Value::Bool(true),
            Tok::Ident(w) if !neg && w.eq_ignore_ascii_case("FALSE") => Value::Bool(false),
            Tok::Ident(w) if !neg && w.eq_ignore_ascii_case("NULL") => Value::Null,
            _ => {
                self.back();
                return Err(self.err("expected a literal value"));
            }
        };
        Ok(v)
    }

    // expr := or
    fn expr(&mut self) -> Result<Expr> {
        self.enter()?;
        // Un'espressione contenuta (chiave, parentesi) alza l'altezza di
        // quella esterna, non la sostituisce.
        let outer = std::mem::take(&mut self.height);
        let e = self.or_expr();
        self.height = self.height.max(outer);
        self.depth -= 1;
        e
    }

    /// Operando di una catena, con la sua altezza.
    fn operand(&mut self, parse: fn(&mut Self) -> Result<Expr>) -> Result<(Expr, usize)> {
        self.height = 0;
        let e = parse(self)?;
        Ok((e, self.height))
    }

    fn binary(&mut self, op: BinOp, left: (Expr, usize), right: (Expr, usize)) -> Result<(Expr, usize)> {
        let height = left.1.max(right.1) + 1;
        if height > self.nesting.operators {
            return Err(Error::new(
                "limit_exceeded",
                Phase::Parse,
                format!(
                    "an expression is limited to {} nested operators",
                    self.nesting.operators
                ),
            )
            .at(self.pos()));
        }
        self.height = height;
        Ok((Expr::Bin(op, Box::new(left.0), Box::new(right.0)), height))
    }

    /// `a AND b AND c`. Una catena lunga diventa un albero bilanciato: stesso
    /// ordine di valutazione e stesso cortocircuito, senza ricorsione profonda.
    fn logical(&mut self, kw: &str, op: BinOp, next: fn(&mut Self) -> Result<Expr>) -> Result<Expr> {
        const FLAT: usize = 32;
        let first = self.operand(next)?;
        let mut terms = vec![first];
        while self.eat_kw(kw) {
            terms.push(self.operand(next)?);
        }
        while terms.len() > FLAT {
            let mut level = Vec::with_capacity(terms.len() / 2 + 1);
            let mut pairs = terms.into_iter();
            while let Some(left) = pairs.next() {
                level.push(match pairs.next() {
                    Some(right) => self.binary(op, left, right)?,
                    None => left,
                });
            }
            terms = level;
        }
        let mut terms = terms.into_iter();
        let mut left = terms.next().expect("at least one operand");
        for right in terms {
            left = self.binary(op, left, right)?;
        }
        self.height = left.1;
        Ok(left.0)
    }

    fn or_expr(&mut self) -> Result<Expr> {
        self.logical("OR", BinOp::Or, Self::and_expr)
    }

    fn and_expr(&mut self) -> Result<Expr> {
        self.logical("AND", BinOp::And, Self::not_expr)
    }

    fn not_expr(&mut self) -> Result<Expr> {
        if self.eat_kw("NOT") {
            self.enter()?;
            let inner = self.not_expr()?;
            self.depth -= 1;
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.cmp_expr()
    }

    fn cmp_expr(&mut self) -> Result<Expr> {
        let left = self.operand(Self::add_expr)?;
        let op = match self.peek() {
            Tok::Eq => BinOp::Eq,
            Tok::Ne => BinOp::Ne,
            Tok::Lt => BinOp::Lt,
            Tok::Le => BinOp::Le,
            Tok::Gt => BinOp::Gt,
            Tok::Ge => BinOp::Ge,
            _ => return Ok(left.0),
        };
        self.next();
        let right = self.operand(Self::add_expr)?;
        if matches!(self.peek(), Tok::Eq | Tok::Ne | Tok::Lt | Tok::Le | Tok::Gt | Tok::Ge) {
            return Err(self.err("comparisons cannot be chained"));
        }
        Ok(self.binary(op, left, right)?.0)
    }

    fn add_expr(&mut self) -> Result<Expr> {
        let mut left = self.operand(Self::mul_expr)?;
        loop {
            let op = match self.peek() {
                Tok::Plus => BinOp::Add,
                Tok::Minus => BinOp::Sub,
                _ => break,
            };
            self.next();
            let right = self.operand(Self::mul_expr)?;
            left = self.binary(op, left, right)?;
        }
        self.height = left.1;
        Ok(left.0)
    }

    fn mul_expr(&mut self) -> Result<Expr> {
        let mut left = self.operand(Self::unary)?;
        loop {
            let op = match self.peek() {
                Tok::Star => BinOp::Mul,
                Tok::Slash => BinOp::Div,
                _ => break,
            };
            self.next();
            let right = self.operand(Self::unary)?;
            left = self.binary(op, left, right)?;
        }
        self.height = left.1;
        Ok(left.0)
    }

    fn unary(&mut self) -> Result<Expr> {
        if *self.peek() == Tok::Minus {
            let pos = self.pos();
            self.next();
            if let Tok::Int(i) = *self.peek() {
                self.next();
                return Ok(Expr::Lit(int_literal(i, true, pos)?));
            }
            if let Tok::Float(x) = *self.peek() {
                self.next();
                return Ok(Expr::Lit(Value::Float(-x)));
            }
            self.enter()?;
            let inner = self.unary()?;
            self.depth -= 1;
            return Ok(Expr::Neg(Box::new(inner)));
        }
        self.primary()
    }

    fn primary(&mut self) -> Result<Expr> {
        let pos = self.pos();
        match self.peek().clone() {
            Tok::Int(i) => {
                self.next();
                Ok(Expr::Lit(int_literal(i, false, pos)?))
            }
            Tok::Float(x) => {
                self.next();
                Ok(Expr::Lit(Value::Float(x)))
            }
            Tok::Str(s) => {
                self.next();
                Ok(Expr::Lit(Value::str(&s)))
            }
            Tok::LParen => {
                self.next();
                let e = self.expr()?;
                self.expect(Tok::RParen)?;
                Ok(e)
            }
            Tok::Ident(w) if w.eq_ignore_ascii_case("TRUE") => {
                self.next();
                Ok(Expr::Lit(Value::Bool(true)))
            }
            Tok::Ident(w) if w.eq_ignore_ascii_case("FALSE") => {
                self.next();
                Ok(Expr::Lit(Value::Bool(false)))
            }
            Tok::Ident(w) if w.eq_ignore_ascii_case("NULL") => {
                self.next();
                Ok(Expr::Lit(Value::Null))
            }
            Tok::Ident(w)
                if ["SUM", "COUNT", "MIN", "MAX", "AVG"].contains(&w.to_ascii_uppercase().as_str())
                    && !matches!(self.peek_at(1), Tok::LParen | Tok::Dot) =>
            {
                self.next();
                let op = w.to_ascii_lowercase();
                let (ty, field) = if self.at_kw("IN") {
                    (None, None)
                } else {
                    let first = self.name("a field or an object type")?;
                    if op == "count" {
                        (Some(first), None)
                    } else if *self.peek() == Tok::Dot {
                        self.next();
                        (Some(first), Some(self.name("a field name")?))
                    } else {
                        (None, Some(first))
                    }
                };
                if op != "count" && field.is_none() {
                    return Err(self.err(format!("{} needs a field", op.to_ascii_uppercase())));
                }
                self.expect_kw("IN")?;
                Ok(Expr::Reduce {
                    op,
                    ty,
                    field,
                    group: Box::new(self.group()?),
                })
            }
            Tok::Ident(w) if w.eq_ignore_ascii_case("EXISTS") => {
                self.next();
                Ok(Expr::Exists(self.target()?))
            }
            Tok::Param(_) | Tok::Ident(_) => {
                if let Tok::Ident(w) = self.peek() {
                    let upper = w.to_ascii_uppercase();
                    if KEYWORDS.contains(&upper.as_str()) && *self.peek_at(1) != Tok::LParen {
                        return Err(self.err("expected an expression"));
                    }
                }
                let target = self.target()?;
                self.target_suffix(target)
            }
            _ => Err(self.err("expected an expression")),
        }
    }

    fn target_suffix(&mut self, target: Target) -> Result<Expr> {
        if *self.peek() == Tok::Dot {
            self.next();
            let field = self.name("a field name")?;
            return Ok(if field == "id" {
                Expr::Id(target)
            } else {
                Expr::Field(FieldRef { target, field })
            });
        }
        if self.eat_kw("IS") {
            return Ok(Expr::Is(target, self.name("an object type")?));
        }
        if self.at_kw("IN") && matches!(self.peek_at(1), Tok::Ident(w) if w.eq_ignore_ascii_case("GROUP")) {
            self.next();
            return Ok(Expr::InGroup(target, Box::new(self.group()?)));
        }
        match target {
            Target::Param(name) => Ok(Expr::Param(name)),
            Target::Literal { .. } => {
                Err(self.err("an object cannot be used as a value; use `.field`, `.id`, `IS` or `IN group`"))
            }
        }
    }
}

fn int_literal(i: u64, neg: bool, pos: Pos) -> Result<Value> {
    let out_of_range = || Error::new("out_of_range", Phase::Parse, "integer literal out of range").at(pos);
    if neg {
        if i == (i64::MAX as u64) + 1 {
            Ok(Value::Int(i64::MIN))
        } else {
            i64::try_from(i).map(|v| Value::Int(-v)).map_err(|_| out_of_range())
        }
    } else {
        i64::try_from(i).map(Value::Int).map_err(|_| out_of_range())
    }
}
