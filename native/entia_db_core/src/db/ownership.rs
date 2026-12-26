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

pub(super) struct Owner {
    ty: crate::compact::Name,
    family: Option<String>,
}

impl views::Views {
    /// Compila l'unico proprietario per tipo al cambio del catalogo. Include
    /// i tipi che ereditano il gruppo attraverso una catena WITHIN.
    pub(super) fn compile_owners(&mut self) -> Result<()> {
        let mut owners = HashMap::new();
        let types: BTreeSet<_> = self.keyed.values().flat_map(|(_, types)| types.iter()).collect();
        for (actor, def) in &self.actors {
            let actor_type = crate::compact::Name::intern(&format!("{ACTOR}{actor}"));
            let groups = def.family.iter().flat_map(|family| {
                types
                    .iter()
                    .copied()
                    .filter(|ty| self.in_family(ty, family))
                    .map(|ty| (ty, Some(family.clone())))
            });
            for (ty, family) in groups.chain(def.state.iter().map(|ty| (ty, None))) {
                let owner = Owner {
                    ty: actor_type.clone(),
                    family,
                };
                if let Some(other) = owners.insert(ty.clone(), owner) {
                    let other = other.ty.as_str().trim_start_matches(ACTOR);
                    return Err(fail(
                        "already_exists",
                        format!("type `{ty}` would have two write owners (`{other}` and `{actor}`)"),
                    ));
                }
            }
        }
        self.hierarchy.owners = owners;
        Ok(())
    }

    pub(super) fn owner(&self, id: &Identity, r: &Record) -> Result<Option<Identity>> {
        let Some(owner) = self.hierarchy.owners.get(id.ty.as_str()) else {
            return Ok(None);
        };
        let key = if let Some(family) = &owner.family {
            let group = r.groups.iter().find(|g| g.name == family.as_str()).ok_or_else(|| {
                let actor = owner.ty.as_str().trim_start_matches(ACTOR);
                fail(
                    "owner_required",
                    format!("{id} belongs to no `{family}` group: it needs an {actor} owner"),
                )
            })?;
            &group.key
        } else {
            &id.id
        };
        Ok(Some(Identity::new(&owner.ty, key.clone())))
    }
}

impl Database {
    /// Il proprietario dell'oggetto, se un attore lo possiede.
    pub fn owner_of(&self, id: &Identity) -> Result<Option<Identity>> {
        self.views.owner(id, self.existing(id)?)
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
            if d.mailbox.is_some_and(|p| !p.valid()) {
                return Err(fail("invalid_param", "invalid mailbox policy"));
            }
            for family in d
                .members
                .iter()
                .filter(|name| !next.worlds.contains(name))
                .chain(&d.family)
            {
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
                lifetime: d.lifetime.clone(),
            };
            if self.views.actors.get(&d.name) == Some(&def) {
                continue;
            }
            if d.lifetime.is_some() {
                if d.state.len() != 1 || d.family.is_some() || d.mailbox.is_some_and(|p| p != catalog::Policy::Durable)
                {
                    return Err(fail(
                        "invalid_param",
                        "EPHEMERAL needs one STATE, durable mail and no OWNS GROUP",
                    ));
                }
                if self.views.types.get(&d.state[0]).is_some_and(|ids| !ids.is_empty()) {
                    return Err(fail("already_exists", "declare EPHEMERAL before creating instances"));
                }
            }
            if self
                .views
                .actors
                .get(&d.name)
                .is_some_and(|old| old.lifetime.is_some() || d.lifetime.is_some())
            {
                return Err(fail("already_exists", "cannot change an ephemeral actor definition"));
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
                Some(match (def.mailbox, def.lifetime) {
                    (None, lifetime) => Definition::InheritActor {
                        family: def.family,
                        state: def.state,
                        members: def.members,
                        lifetime,
                    },
                    (_, Some(Lifetime::Until { event, by })) => Definition::EventActor {
                        state: def.state[0].clone(),
                        members: def.members,
                        event,
                        by,
                    },
                    (_, Some(Lifetime::After(lifetime_ms))) => Definition::Ephemeral {
                        state: def.state[0].clone(),
                        members: def.members,
                        lifetime_ms,
                    },
                    (Some(mailbox), None) => Definition::Actor {
                        family: def.family,
                        state: def.state,
                        members: def.members,
                        mailbox,
                    },
                }),
            );
        }
        next.compile_owners()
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
        if actor_name(&id).is_some() {
            self.view().check_recipient(&id, &Edits::new(), &BTreeMap::new())?;
        } else {
            self.existing(&id)?;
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
            use catalog::Policy;
            let Some(d) = self.views.actors.get(name) else {
                return Policy::Durable;
            };
            if let Some(policy) = d.mailbox {
                return policy;
            }
            let policies = &self.persistence.policies;
            let world = d
                .members
                .as_deref()
                .and_then(|n| self.views.worlds.get(n))
                .and_then(|w| w.persistence);
            d.state
                .iter()
                .map(|ty| {
                    let Some(default) = policies.worlds.get(ty).copied().or(world) else {
                        return Policy::Durable;
                    };
                    match policies.types.get(ty).copied().unwrap_or(default) {
                        Policy::Memory => Policy::Durable,
                        p => p,
                    }
                })
                .reduce(Policy::strongest)
                .or(world)
                .unwrap_or(Policy::Durable)
        })
    }

    /// Un indirizzo con STATE singolo può fungere da bersaglio di $self e timer.
    pub(super) fn state_target(&self, id: Identity) -> Result<Identity> {
        let Some(name) = actor_name(&id) else { return Ok(id) };
        Ok(Identity::new(self.state_type(name)?, id.id))
    }

    /// Risolve il tipo STATE sotto lo stesso lock di lettura del record.
    pub fn state_type(&self, name: &str) -> Result<&str> {
        let def = self
            .views
            .actors
            .get(name)
            .ok_or_else(|| fail("not_found", "unknown actor"))?;
        let [ty] = def.state.as_slice() else {
            return Err(fail("invalid_param", "expected an actor with exactly one STATE"));
        };
        Ok(ty)
    }

    pub(super) fn ephemeral(&self, state: &Identity) -> Option<(Identity, &Lifetime)> {
        let family = self.actors.ephemeral_by_type.get(state.ty.as_str())?;
        let lifetime = self.views.actors.get(family)?.lifetime.as_ref()?;
        Some((actor_identity(family, state.id.clone()), lifetime))
    }
}

impl Database {}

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

impl<'a> View<'a> {
    /// Un trasferimento richiede sia il vecchio lease che quello nuovo.
    pub(super) fn guard_change(&self, ch: &Change, grants: &Tokens<'_>) -> Result<()> {
        if !self.overlay.is_some_and(|o| o.released.contains(&ch.identity)) {
            self.actors.guard(&ch.identity, grants.token(&ch.identity))?;
        }
        if self.views.hierarchy.owners.is_empty() {
            return Ok(());
        }
        // Un record precedente alla definizione può non avere ancora la chiave.
        let old = ch
            .before
            .as_ref()
            .and_then(|r| self.views.owner(&ch.identity, r).ok().flatten());
        let new = match &ch.after {
            Some(r) => self.views.owner(&ch.identity, r)?,
            None => None,
        };
        for owner in old.iter().chain(new.iter().filter(|_| old != new)) {
            self.actors.guard(owner, grants.token(owner))?;
        }
        Ok(())
    }

    /// Anche una creazione e il primo invio nello stesso commit sono validi.
    pub(super) fn check_recipient(
        &self,
        id: &Identity,
        edits: &Edits,
        instances: &BTreeMap<Identity, bool>,
    ) -> Result<()> {
        let Some(name) = actor_name(id) else { return Ok(()) };
        let def = self
            .views
            .actors
            .get(name)
            .ok_or_else(|| fail("not_found", format!("actor `{name}` is not defined")))?;
        if let Some(lifetime) = &def.lifetime {
            let state = Identity::new(def.state[0].as_str(), id.id.clone());
            let slot = Slot::Expires(state.clone());
            let active = match lifetime {
                Lifetime::Until { .. } => instances
                    .get(&state)
                    .copied()
                    .unwrap_or_else(|| self.working_object(&state).is_some() && self.actors.unexpired(&state)),
                Lifetime::After(_) => match edits
                    .get(&slot)
                    .or_else(|| self.overlay.and_then(|o| o.catalog.get(&slot)))
                {
                    Some(Some(Definition::Expires(at))) => *at > actors::now(),
                    Some(Some(Definition::UntilEvent(_))) => true,
                    Some(_) => false,
                    None => self.actors.expires.contains_key(&state) && self.actors.unexpired(&state),
                },
            };
            if !active {
                return Err(fail("not_found", "missing or expired actor"));
            }
        }
        Ok(())
    }

    /// Rimuove un messaggio confermato e, se ricorrente, accoda il prossimo.
    pub(super) fn ack_edits(&self, id: &Identity, seq: u64, grants: &Tokens<'_>, edits: &mut Edits) -> Result<()> {
        let token = grants
            .token(id)
            .ok_or_else(|| fail("lease_expired", format!("ack needs the lease of {}", describe(id))))?;
        self.actors.authorize(id, token)?;
        let slot = Slot::Message(id.clone(), seq);
        let message = match edits
            .get(&slot)
            .or_else(|| self.overlay.and_then(|o| o.catalog.get(&slot)))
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
