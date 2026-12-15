//! Attori: `DEFINE ACTOR nome [OWNS GROUP famiglia] [MAILBOX policy] END`.
//!
//! La famiglia è un gruppo a chiave (`DEFINE GROUP famiglia BY campo FOR
//! tipi`). Ogni oggetto di quei tipi appartiene all'istanza di attore
//! `nome(<valore del campo>)`, l'unica che può scriverlo mentre ne detiene il
//! lease. Un oggetto senza una chiave valida viene rifiutato. Spostarlo da
//! un proprietario all'altro richiede i lease attivi di entrambi. La mailbox
//! dell'istanza riceve messaggi salvati con la propria policy.
use super::*;
use crate::ast::ActorDecl;
use crate::value::{check_name_len, Key};
use catalog::{Definition, Slot};

/// Prefisso del tipo delle identità di attore: `{:actor, nome, chiave}`.
pub const ACTOR: &str = "\0actor\0";

/// Identità dell'istanza `nome(chiave)`, usata per lease e mailbox.
pub fn actor_identity(name: &str, key: Key) -> Identity {
    Identity::new(format!("{ACTOR}{name}"), key)
}

pub(super) fn actor_name(id: &Identity) -> Option<&str> {
    id.ty.as_str().strip_prefix(ACTOR)
}

/// Nome leggibile nei messaggi d'errore.
pub(super) fn describe(id: &Identity) -> String {
    match actor_name(id) {
        Some(name) => format!("actor {name}({})", id.id),
        None => id.to_string(),
    }
}

/// Ogni tipo ha al più un proprietario di scrittura: un solo attore, e una
/// sola via (`OWNS GROUP` oppure `STATE`).
impl views::Views {
    pub(super) fn check_single_owner(&self) -> Result<()> {
        let mut owners = BTreeMap::new();
        let types: BTreeSet<_> = self.keyed.values().flat_map(|(_, types)| types.iter()).collect();
        for (actor, def) in &self.actors {
            let owned = types
                .iter()
                .copied()
                .filter(|ty| def.family.as_ref().is_some_and(|family| self.in_family(ty, family)));
            for ty in owned.chain(&def.state) {
                if let Some(other) = owners.insert(ty, actor) {
                    return Err(fail(
                        "already_exists",
                        format!("type `{ty}` would have two write owners (`{other}` and `{actor}`)"),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Istanze di attori proprietarie del record, una per attore che ne copre
    /// il tipo. Fallisce se il tipo è posseduto e manca una chiave valida.
    pub(super) fn owners(&self, id: &Identity, r: &Record) -> Result<Vec<Identity>> {
        let mut out = Vec::new();
        for (actor, def) in &self.actors {
            // Lo stato proprio: `tipo(chiave)` appartiene a `attore(chiave)`.
            if def.state.iter().any(|t| t == id.ty.as_str()) {
                out.push(actor_identity(actor, id.id.clone()));
            }
            let Some(family) = &def.family else { continue };
            if !self.in_family(id.ty.as_str(), family) {
                continue;
            }
            // Il gruppo della famiglia, proprio o ereditato dal contenitore.
            match r.groups.iter().find(|g| g.name == family.as_str()) {
                Some(g) => out.push(actor_identity(actor, g.key.clone())),
                None => {
                    return Err(fail(
                        "owner_required",
                        format!("{id} belongs to no `{family}` group: it needs an {actor} owner"),
                    ))
                }
            }
        }
        Ok(out)
    }
}

impl Database {
    /// Il proprietario dell'oggetto, se un attore lo possiede.
    pub fn owner_of(&self, id: &Identity) -> Result<Option<Identity>> {
        let r = self.existing(id)?;
        Ok(self.views.owners(id, r)?.into_iter().next())
    }

    /// Ogni modifica rispetta il lease dell'oggetto e quelli dei proprietari
    /// prima e dopo: un trasferimento richiede entrambi.
    pub(super) fn guard_change(&self, ch: &Change, grants: &Grants) -> Result<()> {
        if !self.overlay().is_some_and(|o| o.released.contains(&ch.identity)) {
            self.actors.guard(&ch.identity, grants.token(&ch.identity))?;
        }
        if !self
            .views
            .actors
            .values()
            .any(|d| d.family.is_some() || !d.state.is_empty())
        {
            return Ok(());
        }
        let mut owners = BTreeSet::new();
        if let Some(before) = &ch.before {
            // Un oggetto precedente all'attore può non avere ancora la chiave.
            owners.extend(self.views.owners(&ch.identity, before).unwrap_or_default());
        }
        if let Some(after) = &ch.after {
            owners.extend(self.views.owners(&ch.identity, after)?);
        }
        for owner in &owners {
            self.actors.guard(owner, grants.token(owner))?;
        }
        Ok(())
    }

    /// Rifiuta nomi ripetuti, famiglie senza gruppo a chiave e famiglie già
    /// possedute da un altro attore. `groups` sono i gruppi a chiave dichiarati
    /// nello stesso blocco.
    pub(super) fn stage_actors(&self, decls: &[ActorDecl], next: &mut views::Views, edits: &mut Edits) -> Result<()> {
        let mut names = BTreeSet::new();
        for d in decls {
            check_name_len(&d.name, "actor")?;
            if d.name.is_empty() || d.name.contains('\0') {
                return Err(fail("invalid_param", "invalid actor name"));
            }
            if !names.insert(d.name.as_str()) {
                return Err(fail("duplicate_argument", format!("actor `{}` declared twice", d.name)));
            }
            if !d.mailbox.valid() {
                return Err(fail("invalid_param", "invalid mailbox policy"));
            }
            for family in d.members.iter().chain(&d.family) {
                if !next.keyed.contains_key(family) {
                    return Err(fail(
                        "invalid_param",
                        format!(
                            "actor `{}` uses `{family}`, which is not a keyed group (DEFINE GROUP … BY)",
                            d.name
                        ),
                    ));
                }
            }
            for ty in &d.state {
                check_name_len(ty, "type")?;
                let taken = self
                    .views
                    .actors
                    .iter()
                    .map(|(actor, def)| (actor, &def.state))
                    .chain(decls.iter().map(|o| (&o.name, &o.state)))
                    .any(|(actor, state)| state.contains(ty) && *actor != d.name);
                if taken {
                    return Err(fail(
                        "already_exists",
                        format!("type `{ty}` is already the state of another actor"),
                    ));
                }
            }
            let Some(family) = &d.family else { continue };
            let taken = self
                .views
                .actors
                .iter()
                .map(|(actor, def)| (actor, &def.family))
                .chain(decls.iter().map(|o| (&o.name, &o.family)))
                .any(|(actor, owned)| owned.as_ref() == Some(family) && *actor != d.name);
            if taken {
                return Err(fail(
                    "already_exists",
                    format!("group `{family}` is already owned by another actor"),
                ));
            }
        }
        for d in decls {
            let def = views::ActorDef {
                family: d.family.clone(),
                state: d.state.clone(),
                members: d.members.clone(),
                mailbox: d.mailbox,
            };
            if self.views.actors.get(&d.name) == Some(&def) {
                continue;
            }
            if self.views.actors.contains_key(&d.name)
                && self
                    .actors
                    .leases
                    .keys()
                    .any(|id| actor_name(id) == Some(d.name.as_str()))
            {
                return Err(fail("lease_busy", format!("actor `{}` has active leases", d.name)));
            }
            next.actors.insert(d.name.clone(), def.clone());
            edits.insert(
                Slot::Actor(d.name.clone()),
                Some(Definition::Actor {
                    family: def.family,
                    state: def.state,
                    members: def.members,
                    mailbox: def.mailbox,
                }),
            );
        }
        next.check_single_owner()
    }

    /// Lease su un oggetto o su un'istanza di attore, riservando sul disco un
    /// nuovo blocco di epoche quando serve.
    /// `renew` rinnova un lease esistente con il suo token, mantenendone l'epoca.
    pub fn claim(&mut self, id: Identity, ms: u64, renew: Option<&str>) -> Result<String> {
        self.claim_in(id, ms, renew, 0)
    }

    /// Come `claim`, assegnando la lease a una partizione del runtime.
    pub fn claim_in(&mut self, id: Identity, ms: u64, renew: Option<&str>, partition: u32) -> Result<String> {
        self.check_storage()?;
        if renew.is_none()
            && (self.claim_waits(&id) || self.persistence.grouping() && self.actors.epoch >= self.actors.epoch_reserved)
        {
            return Err(fail("lease_busy", "pending batch owns this identity"));
        }
        match actor_name(&id) {
            Some(name) if !self.views.actors.contains_key(name) => {
                return Err(fail("not_found", format!("actor `{name}` is not defined")));
            }
            Some(_) => {}
            None => {
                self.existing(&id)?;
            }
        }
        if let Some(token) = self.actors.claim(id.clone(), ms, renew, partition)? {
            return Ok(token);
        }
        // Il limite va su disco senza una nuova revisione: una lease non è un
        // commit. Un blocco basta per molte lease.
        const BLOCK: u64 = 1 << 16;
        let reserved = self
            .actors
            .epoch_reserved
            .checked_add(BLOCK)
            .ok_or_else(|| fail("overflow", "lease epochs exhausted"))?;
        self.reserve_epochs(reserved)?;
        self.actors
            .claim(id, ms, renew, partition)?
            .ok_or_else(|| fail("storage_error", "lease epoch not reserved"))
    }
}

impl Database {
    /// Policy della mailbox per un destinatario attore, `None` per un oggetto.
    pub(super) fn mailbox_policy(&self, id: &Identity) -> Option<catalog::Policy> {
        actor_name(id).map(|name| {
            self.views
                .actors
                .get(name)
                .map_or(catalog::Policy::Durable, |d| d.mailbox)
        })
    }

    /// Un destinatario attore deve essere dichiarato.
    pub(super) fn check_recipient(&self, id: &Identity) -> Result<()> {
        match actor_name(id) {
            Some(name) if !self.views.actors.contains_key(name) => {
                Err(fail("not_found", format!("actor `{name}` is not defined")))
            }
            _ => Ok(()),
        }
    }
}

impl Database {
    /// Rimuove un messaggio confermato e, se ricorrente, accoda il prossimo.
    pub(super) fn ack_edits(&self, id: &Identity, seq: u64, grants: &Grants, edits: &mut Edits) -> Result<()> {
        let token = grants
            .token(id)
            .ok_or_else(|| fail("lease_expired", format!("ack needs the lease of {}", describe(id))))?;
        self.actors.authorize(id, token)?;
        let slot = Slot::Message(id.clone(), seq);
        let message = match edits
            .get(&slot)
            .or_else(|| self.overlay().and_then(|o| o.catalog.get(&slot)))
        {
            Some(value) => value.as_ref(),
            None => self
                .actors
                .queues
                .get(id)
                .and_then(|q| q.iter().find(|((_, n), _)| *n == seq))
                .map(|(_, v)| v),
        };
        let Some(Definition::Message {
            name, payload, every, ..
        }) = message
        else {
            return Err(fail(
                "not_found",
                format!("message {seq} of {} is not pending", describe(id)),
            ));
        };
        if let Some(ms) = every {
            let due = actors::now()
                .checked_add(*ms)
                .ok_or_else(|| fail("overflow", "repeat delay"))?;
            let next = edits
                .keys()
                .filter_map(|s| match s {
                    Slot::Message(_, n) => Some(*n),
                    _ => None,
                })
                .fold(self.message_sequence(), u64::max)
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "message sequence"))?;
            edits.insert(
                Slot::Message(id.clone(), next),
                Some(Definition::Message {
                    name: name.clone(),
                    payload: payload.clone(),
                    due,
                    every: Some(*ms),
                }),
            );
        }
        edits.insert(slot, None);
        Ok(())
    }
}

impl Database {
    /// Le parti di un'istanza di attore: i membri del gruppo `MEMBERS`.
    pub fn actor_members(&self, actor: &Identity) -> Result<Vec<Identity>> {
        let name = actor_name(actor).ok_or_else(|| fail("invalid_param", "expected an actor"))?;
        let def = self
            .views
            .actors
            .get(name)
            .ok_or_else(|| fail("not_found", format!("actor `{name}` is not defined")))?;
        let family = def
            .members
            .as_ref()
            .ok_or_else(|| fail("invalid_param", format!("actor `{name}` declares no MEMBERS")))?;
        Ok(self.members(&Group::new(family.as_str(), actor.id.clone())))
    }
}
