//! Validazione dell'AST e piani preparati.

use std::collections::{BTreeMap, BTreeSet};

use crate::ast::*;
use crate::error::{Error, Phase, Result};
use crate::value::{check_name_len, check_value, limits};

/// Uso di un parametro nell'azione.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamUse {
    /// Valore scalare: `$cost`.
    Value,
    /// Oggetto: identità `{:object, tipo, id}` o `ObjectRef`.
    Object,
    /// Passato così com'è a un'altra azione con `EXECUTE`.
    Any,
}

impl ParamUse {
    pub fn name(self) -> &'static str {
        match self {
            ParamUse::Value => "value",
            ParamUse::Object => "object",
            ParamUse::Any => "any",
        }
    }
}

/// Piano verificato e riutilizzabile, legato all'istanza che lo ha preparato.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    pub(crate) instance: u64,
    pub action: Action,
    pub params: BTreeMap<String, ParamUse>,
}

impl Plan {
    pub(crate) fn check_instance(&self, instance: u64) -> Result<()> {
        if self.instance != instance {
            return Err(Error::new(
                "foreign_plan",
                Phase::Validate,
                "the plan was prepared by another instance",
            ));
        }
        Ok(())
    }

    pub(crate) fn takes_cursor(&self, name: &str) -> bool {
        self.action.stmts.iter().any(|stmt| {
            matches!(&stmt.kind, StmtKind::Find { select, .. } if matches!(&select.after, Some(Expr::Param(p)) if p == name))
        })
    }

    pub fn instance(&self) -> u64 {
        self.instance
    }
}

/// Verifica forma, nomi, limiti e uso dei parametri. Testo e AST passano da qui.
pub fn validate(mut action: Action, instance: u64) -> Result<Plan> {
    if action.stmts.len() > limits::MAX_STATEMENTS {
        return Err(Error::new(
            "limit_exceeded",
            Phase::Validate,
            format!("an action is limited to {} statements", limits::MAX_STATEMENTS),
        ));
    }
    let mut v = Validator {
        params: BTreeMap::new(),
        locals: Vec::new(),
        row: false,
        count: 0,
    };
    let mut results = 0;
    let mut emits = 0;
    for stmt in &mut action.stmts {
        let loc = stmt.loc.clone();
        v.stmt(&mut stmt.kind).map_err(|e| loc.attach(e))?;
        if stmt.kind.produces_result() {
            results += 1;
            if results > 1 {
                return Err(loc.attach(Error::new(
                    "duplicate_argument",
                    Phase::Validate,
                    "an action can produce only one result (GET or RETURN)",
                )));
            }
        }
        if matches!(stmt.kind, StmtKind::Emit { .. }) {
            emits += 1;
            if emits > limits::MAX_EVENTS {
                return Err(loc.attach(Error::new(
                    "limit_exceeded",
                    Phase::Validate,
                    "too many EMIT statements",
                )));
            }
        }
    }
    Ok(Plan {
        instance,
        action,
        params: v.params,
    })
}

struct Validator {
    params: BTreeMap<String, ParamUse>,
    /// Variabili di `FOR EACH` visibili: non sono parametri dell'azione.
    locals: Vec<String>,
    /// Dentro una query: `Target::Row` è legato all'oggetto esaminato.
    row: bool,
    /// Istruzioni annidate contate contro il limite dell'azione.
    count: usize,
}

fn unique_names<'a>(names: impl Iterator<Item = &'a String>, what: &str) -> Result<()> {
    let mut seen = BTreeSet::new();
    for n in names {
        check_name_len(n, what)?;
        if !seen.insert(n.as_str()) {
            return Err(Error::new(
                "duplicate_argument",
                Phase::Validate,
                format!("{what} `{n}` given twice"),
            ));
        }
    }
    Ok(())
}

impl Validator {
    fn param(&mut self, name: &str, usage: ParamUse) -> Result<()> {
        check_name_len(name, "parameter name")?;
        if self.locals.iter().any(|l| l == name) {
            return if usage != ParamUse::Value {
                Ok(())
            } else {
                Err(Error::new(
                    "invalid_param",
                    Phase::Validate,
                    format!("`${name}` is an object: read a field with `${name}.field`"),
                ))
            };
        }
        match self.params.get(name) {
            Some(_) if usage == ParamUse::Any => Ok(()),
            Some(prev) if *prev != usage && *prev != ParamUse::Any => Err(Error::new(
                "invalid_param",
                Phase::Validate,
                format!("parameter `${name}` is used both as an object and as a value"),
            )),
            _ => {
                self.params.insert(name.to_string(), usage);
                Ok(())
            }
        }
    }

    fn stmt(&mut self, kind: &mut StmtKind) -> Result<()> {
        match kind {
            StmtKind::Require(e) => self.expr(e),
            StmtKind::Find { select, fields } => {
                self.select(select)?;
                match fields {
                    Some(f) => unique_names(f.iter(), "field"),
                    None => Ok(()),
                }
            }
            StmtKind::UpdateAll { select, fields } => {
                self.whole(select)?;
                self.row = true;
                let checked = self.assigns(fields, "field", false);
                self.row = false;
                checked?;
                fields.iter().try_for_each(|(_, e)| crate::lint::assignment(e))
            }
            StmtKind::DeleteAll(select) => self.whole(select),
            StmtKind::Create { target, fields }
            | StmtKind::Update { target, fields }
            | StmtKind::Upsert { target, fields } => {
                self.target(target)?;
                self.assigns(fields, "field", false)
            }
            StmtKind::Get { target, fields, .. } | StmtKind::ReturnRef { target, fields } => {
                self.target(target)?;
                if let Some(f) = fields {
                    unique_names(f.iter(), "field")?;
                }
                Ok(())
            }
            StmtKind::Delete(target) => self.target(target),
            StmtKind::Set { field, value: e }
            | StmtKind::Increase { field, by: e }
            | StmtKind::Decrease { field, by: e } => {
                self.field(field)?;
                self.expr(e)
            }
            StmtKind::Remove(field) => self.field(field),
            StmtKind::Link {
                source, target, kind, ..
            } => {
                self.target(source)?;
                self.target(target)?;
                check_name_len(kind, "relation")
            }
            StmtKind::Join { target, group } | StmtKind::Leave { target, group } => {
                self.target(target)?;
                self.group(group)
            }
            StmtKind::Move { target, from, to } => {
                self.target(target)?;
                self.group(from)?;
                self.group(to)
            }
            StmtKind::Send {
                target,
                name,
                fields,
                delay_ms,
            } => {
                if *delay_ms < 0 {
                    return Err(Error::new("invalid_param", Phase::Validate, "negative delay"));
                }
                self.target(target)?;
                check_name_len(name, "message name")?;
                self.assigns(fields, "message field", false)
            }
            StmtKind::Schedule(sch) => {
                check_name_len(&sch.action, "action name")?;
                self.target(&sch.target)?;
                self.expr(&sch.delay.0)?;
                self.assigns(&sch.params, "schedule parameter", false)?;
                if sch.params.iter().any(|(n, _)| n == "self") {
                    return Err(Error::new(
                        "invalid_param",
                        Phase::Validate,
                        "`self` is the scheduled object and cannot be a parameter",
                    ));
                }
                if let Some(src) = &sch.require {
                    crate::parser::parse_stored_action(&format!("REQUIRE {src}"))?;
                }
                for e in [&sch.key, &sch.priority].into_iter().flatten() {
                    self.expr(e)?;
                }
                if let Some((e, _)) = &sch.expires {
                    self.expr(e)?;
                }
                Ok(())
            }
            StmtKind::CancelSchedule(key) => self.expr(key),
            StmtKind::Execute { action, args } => {
                check_name_len(action, "action name")?;
                unique_names(args.iter().map(|(n, _)| n), "parameter")?;
                args.iter().try_for_each(|(_, arg)| match arg {
                    Arg::Value(e) => self.expr(e),
                    Arg::Object(t) => self.target(t),
                    Arg::Param(p) => self.param(p, ParamUse::Any),
                })
            }
            StmtKind::ForEach { ty, var, group, body } => {
                if let Some(ty) = ty {
                    check_name_len(ty, "type name")?;
                }
                check_name_len(var, "variable name")?;
                if var == "self" || self.locals.contains(var) {
                    return Err(Error::new(
                        "invalid_param",
                        Phase::Validate,
                        format!("`${var}` is already bound"),
                    ));
                }
                self.group(group)?;
                self.locals.push(var.clone());
                for stmt in body.iter_mut() {
                    self.count += 1;
                    if self.count > limits::MAX_STATEMENTS {
                        return Err(Error::new("limit_exceeded", Phase::Validate, "too many statements"));
                    }
                    if stmt.kind.produces_result() {
                        return Err(stmt.loc.attach(Error::new(
                            "invalid_ast",
                            Phase::Validate,
                            "GET and RETURN cannot appear inside FOR EACH",
                        )));
                    }
                    let loc = stmt.loc.clone();
                    self.stmt(&mut stmt.kind).map_err(|e| loc.attach(e))?;
                }
                self.locals.pop();
                Ok(())
            }
            StmtKind::Emit { name, fields } => {
                check_name_len(name, "event name")?;
                self.assigns(fields, "event field", true)
            }
            StmtKind::Return(items) => {
                for item in items.iter() {
                    self.expr(&item.expr)?;
                }
                if items.len() > 1 || items[0].name.is_some() {
                    for item in items.iter_mut() {
                        if item.name.is_none() {
                            item.name = Some(default_name(&item.expr).ok_or_else(|| {
                                Error::new(
                                    "syntax_error",
                                    Phase::Validate,
                                    "a computed RETURN value needs a name: use `AS name`",
                                )
                            })?);
                        }
                    }
                    unique_names(items.iter().filter_map(|i| i.name.as_ref()), "result name")?;
                }
                Ok(())
            }
        }
    }

    fn assigns(&mut self, fields: &Assigns, what: &str, allow_id: bool) -> Result<()> {
        unique_names(fields.iter().map(|(n, _)| n), what)?;
        if fields.len() > limits::MAX_FIELDS_PER_OBJECT {
            return Err(Error::new("limit_exceeded", Phase::Validate, "too many fields"));
        }
        for (n, e) in fields {
            // Gli eventi sono payload senza identità propria.
            if !allow_id && n == "id" {
                return Err(Error::new(
                    "invalid_ast",
                    Phase::Validate,
                    "`id` is part of the identity and cannot be used as a field",
                ));
            }
            self.expr(e)?;
        }
        Ok(())
    }

    /// Una query di cui servono tutti gli oggetti, non una pagina.
    fn whole(&mut self, select: &Select) -> Result<()> {
        if select.page.is_some() {
            return Err(Error::new(
                "invalid_ast",
                Phase::Validate,
                "PAGE is only for GET and SHOW",
            ));
        }
        self.select(select)
    }

    fn select(&mut self, select: &Select) -> Result<()> {
        if self.row {
            return Err(Error::new(
                "invalid_ast",
                Phase::Validate,
                "a query cannot contain another query",
            ));
        }
        check_name_len(&select.ty, "type name")?;
        if let Some(group) = &select.group {
            self.group(group)?;
        }
        if let Some((field, _)) = &select.order {
            check_name_len(field, "field name")?;
        }
        let loc = &select.loc;
        if select.page.is_some() && select.limit.is_some() {
            return Err(loc.limit.attach(Error::new(
                "invalid_ast",
                Phase::Validate,
                "PAGE already limits the rows: remove LIMIT",
            )));
        }
        if let Some(after) = &select.after {
            if select.page.is_none() {
                return Err(loc.after.attach(Error::new(
                    "invalid_ast",
                    Phase::Validate,
                    "AFTER continues a query with PAGE",
                )));
            }
            self.expr(after).map_err(|e| loc.after.attach(e))?;
            crate::lint::after(after).map_err(|e| loc.after.attach(e))?;
        }
        if let Some(page) = &select.page {
            self.expr(page).map_err(|e| loc.page.attach(e))?;
            crate::lint::page(page).map_err(|e| loc.page.attach(e))?;
        }
        if let Some(limit) = &select.limit {
            self.expr(limit).map_err(|e| loc.limit.attach(e))?;
            crate::lint::limit(limit).map_err(|e| loc.limit.attach(e))?;
        }
        if let Some(filter) = &select.filter {
            self.row = true;
            let checked = self.expr(filter);
            self.row = false;
            checked.map_err(|e| loc.filter.attach(e))?;
            crate::lint::filter(filter).map_err(|e| loc.filter.attach(e))?;
        }
        Ok(())
    }

    fn target(&mut self, target: &Target) -> Result<()> {
        match target {
            Target::Row if self.row => Ok(()),
            Target::Row => Err(Error::new(
                "invalid_ast",
                Phase::Validate,
                "a field without an object is valid only inside a query",
            )),
            Target::Param(p) => self.param(p, ParamUse::Object),
            Target::Literal { ty, id } => {
                // `ACTOR nome(chiave)` arriva con il prefisso interno degli attori.
                match ty.strip_prefix(crate::db::ACTOR) {
                    Some(actor) => check_name_len(actor, "actor name")?,
                    None => check_name_len(ty, "type name")?,
                }
                self.expr(id)
            }
        }
    }

    fn field(&mut self, field: &FieldRef) -> Result<()> {
        check_name_len(&field.field, "field name")?;
        self.target(&field.target)
    }

    fn group(&mut self, group: &GroupRef) -> Result<()> {
        check_name_len(&group.name, "group name")?;
        self.expr(&group.key)
    }

    fn expr(&mut self, e: &Expr) -> Result<()> {
        match e {
            Expr::Lit(v) => check_value(v),
            Expr::Param(p) => self.param(p, ParamUse::Value),
            Expr::Field(f) => self.field(f),
            Expr::Id(t) | Expr::Exists(t) => self.target(t),
            Expr::Not(a) | Expr::Neg(a) => self.expr(a),
            Expr::Bin(_, a, b) => {
                self.expr(a)?;
                self.expr(b)
            }
            Expr::Is(t, ty) => {
                check_name_len(ty, "type name")?;
                self.target(t)
            }
            Expr::InGroup(t, g) => {
                self.target(t)?;
                self.group(g)
            }
            Expr::Aggregate { field, select, .. } => {
                if select.order.is_some() || select.limit.is_some() {
                    return Err(Error::new(
                        "invalid_ast",
                        Phase::Validate,
                        "reductions do not accept ORDER BY or LIMIT",
                    ));
                }
                if let Some(field) = field {
                    check_name_len(field, "field name")?;
                }
                self.whole(select)
            }
            Expr::Reduce { ty, field, group, .. } => {
                for name in ty.iter().chain(field) {
                    check_name_len(name, "name")?;
                }
                self.group(group)
            }
        }
    }
}

fn default_name(e: &Expr) -> Option<String> {
    match e {
        Expr::Field(f) => Some(f.field.clone()),
        Expr::Id(_) => Some("id".to_string()),
        Expr::Param(p) => Some(p.clone()),
        _ => None,
    }
}
