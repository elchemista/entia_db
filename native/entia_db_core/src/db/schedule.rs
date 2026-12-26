//! Azioni pianificate: il motore esegue un'azione registrata a una scadenza,
//! senza processi in attesa. La voce si rimuove nello stesso commit degli
//! effetti, quindi l'azione non viene mai eseguita due volte; la stessa chiave
//! sostituisce la pianificazione precedente.
use super::*;
use crate::ast::ScheduleDecl;
use catalog::Scheduled;

impl Database {
    /// Voce di catalogo per una pianificazione. Senza chiave: una sola
    /// pianificazione per azione e oggetto.
    pub(super) fn schedule_edit(&self, decl: ScheduleDecl, params: Params) -> Result<(Slot, Definition)> {
        if !self.actions.contains_key(&decl.action) {
            return Err(fail("not_found", format!("action `{}` is not registered", decl.action)));
        }
        if decl.after_ms < 0 || decl.expires_ms.is_some_and(|e| e < decl.after_ms) {
            return Err(fail("invalid_param", "invalid schedule delay or expiry"));
        }
        if let Some(src) = &decl.require {
            parser::parse_stored_action(&format!("REQUIRE {src}"))?;
        }
        let key = decl.key.unwrap_or_else(|| format!("{}:{}", decl.action, decl.target));
        check_name_len(&key, "schedule key")?;
        let now = actors::now();
        let due = now
            .checked_add(decl.after_ms)
            .ok_or_else(|| fail("overflow", "schedule delay"))?;
        Ok((
            Slot::Scheduled(key),
            Definition::Scheduled(Box::new(Scheduled {
                action: decl.action,
                target: decl.target,
                params,
                due,
                expires: decl.expires_ms.map(|e| now.saturating_add(e)),
                priority: decl.priority,
                require: decl.require,
                attempts: 0,
                error: None,
            })),
        ))
    }

    /// Il bersaglio ha una lease attiva: non è un errore dell'azione. Si
    /// riprova fra poco, senza consumare tentativi e senza scrivere su disco.
    fn postpone_schedule(&mut self, key: &str) {
        if let Some(s) = self.schedules.get_mut(key) {
            self.ready_schedules
                .remove(&(s.due, s.priority.saturating_neg(), key.to_string()));
            s.due = actors::now() + after_commit::LEASED_RETRY_MS;
            self.ready_schedules
                .insert((s.due, s.priority.saturating_neg(), key.to_string()));
        }
    }

    pub(super) fn install_schedule(&mut self, key: String, s: Box<Scheduled>) {
        self.uninstall_schedule(&key);
        if s.attempts < after_commit::MAX_ATTEMPTS {
            self.ready_schedules
                .insert((s.due, s.priority.saturating_neg(), key.clone()));
        }
        if self.ephemeral(&s.target).is_some() {
            self.ephemeral_schedules
                .entry(s.target.clone())
                .or_default()
                .insert(key.clone());
        }
        self.schedules.insert(key, s);
    }

    pub(super) fn uninstall_schedule(&mut self, key: &str) {
        if let Some(old) = self.schedules.remove(key) {
            self.ready_schedules
                .remove(&(old.due, old.priority.saturating_neg(), key.to_string()));
            if let Some(keys) = self.ephemeral_schedules.get_mut(&old.target) {
                keys.remove(key);
                if keys.is_empty() {
                    self.ephemeral_schedules.remove(&old.target);
                }
            }
        }
    }

    pub(super) fn next_schedule(&self) -> Option<i64> {
        self.ready_schedules.first().map(|(due, _, _)| *due)
    }

    /// Pianificazioni in attesa o fallite, per la diagnostica.
    pub fn schedules(&self) -> Vec<(String, Scheduled)> {
        self.schedules.iter().map(|(k, s)| (k.clone(), (**s).clone())).collect()
    }

    /// Esegue la prossima pianificazione dovuta, se c'è.
    pub(super) fn run_due_schedule(&mut self) -> Result<Option<Outcome>> {
        let Some((due, _, key)) = self.ready_schedules.first().cloned() else {
            return Ok(None);
        };
        if due > actors::now() {
            return Ok(None);
        }
        let mut s = self.schedules[&key].clone();
        let slot = Slot::Scheduled(key.clone());
        let drop_it = |db: &mut Database| {
            let edits = Edits::from([(slot.clone(), None)]);
            db.commit(vec![], vec![], edits, Output::None, CommitKind::Strongest)
        };
        if s.expires.is_some_and(|t| t < actors::now()) {
            return drop_it(self).map(Some);
        }
        let plan = match self.scheduled_plan(&s) {
            Ok(plan) => plan,
            Err(e) => {
                s.attempts = after_commit::MAX_ATTEMPTS;
                s.error = Some(e.to_string());
                let edits = Edits::from([(slot, Some(Definition::Scheduled(s)))]);
                return self
                    .commit(vec![], vec![], edits, Output::None, CommitKind::Strongest)
                    .map(Some);
            }
        };
        let mut params = s.params.clone();
        params.insert("self".into(), Param::Object(s.target.clone()));
        match self.run_with(&plan, params, &Grants::default(), Edits::from([(slot.clone(), None)])) {
            Ok(out) => Ok(Some(out)),
            Err(e) if e.phase == Phase::Storage => Err(e),
            Err(e) if e.code == "lease_busy" => {
                self.postpone_schedule(&key);
                Ok(None)
            }
            // La condizione non vale più: si scarta senza effetti.
            Err(e) if e.code == "requirement_failed" && s.require.is_some() => drop_it(self).map(Some),
            Err(e) => {
                s.attempts += 1;
                s.due = actors::now() + 100 * (1i64 << s.attempts);
                s.error = Some(e.to_string());
                let edits = Edits::from([(slot, Some(Definition::Scheduled(s)))]);
                self.commit(vec![], vec![], edits, Output::None, CommitKind::Strongest)
                    .map(Some)
            }
        }
    }

    /// L'azione registrata con la condizione `REQUIRE` in testa.
    fn scheduled_plan(&self, s: &Scheduled) -> Result<Plan> {
        let registered = self.registered(&s.action)?;
        let mut stmts = Vec::new();
        if let Some(src) = &s.require {
            stmts.extend(parser::parse_stored_action(&format!("REQUIRE {src}"))?.stmts);
        }
        stmts.extend(registered.action.stmts.iter().cloned());
        self.prepare(crate::ast::Action {
            mode: crate::ast::Mode::Execute,
            atomic: true,
            relaxed: registered.action.relaxed,
            stmts,
        })
    }
}

impl<'a> View<'a> {
    /// Modifiche al catalogo per le pianificazioni di un'azione. `true` se ne
    /// aggiunge almeno una.
    pub(super) fn schedule_edits(&self, planned: Vec<crate::exec::Planned>, edits: &mut Edits) -> Result<bool> {
        use crate::exec::Planned;
        let mut added = false;
        for plan in planned {
            match plan {
                Planned::Set(decl, params) => {
                    let (slot, def) = self.schedule_edit(*decl, params)?;
                    edits.insert(slot, Some(def));
                    added = true;
                }
                Planned::Cancel(key) => {
                    let slot = Slot::Scheduled(key.clone());
                    let exists = self
                        .overlay
                        .and_then(|o| o.catalog.get(&slot))
                        .map_or_else(|| self.schedules.contains_key(&key), Option::is_some);
                    if exists {
                        edits.insert(slot, None);
                    } else {
                        edits.remove(&slot);
                    }
                }
            }
        }
        Ok(added)
    }
}
