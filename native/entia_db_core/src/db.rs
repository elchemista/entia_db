//! Istanza del database: stato confermato, commit, storico in RAM e sottoscrizioni.
//!
//! Esiste un solo punto di commit per istanza: i metodi che modificano lo
//! stato richiedono `&mut self` e l'adattatore li serializza con un lock.
//! Le notifiche di un commit sono restituite al chiamante nello stesso
//! passaggio, così possono essere consegnate in ordine di revisione.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rayon::prelude::*;

use crate::ast::{Action, Mode};
use crate::decode;
use crate::error::{Error, Phase, Result};
use crate::exec::{Param, Params, PendingOutput, Tx};
use crate::parser;
use crate::plan::{self, ParamUse, Plan};
use crate::snapshot::{project, ObjectSnapshot};
use crate::store::{RedbStorage, Storage};
use crate::subscription::*;
use crate::term::Term;
use crate::value::{check_name_len, check_value, Group, Identity, Record, Value};

mod actors;
mod ownership;
pub use ownership::{actor_identity, ACTOR};
mod cache;
pub use cache::{CacheCursor, CachePage};
pub use persistence::PendingFlush;
mod after_commit;
mod metrics;
mod migration;
pub use metrics::Metrics;
mod behavior;
mod watchers;
use watchers::Watchers;
pub mod catalog;
mod command;
mod persistence;
use persistence::CommitKind;
mod rules;
pub use rules::{MAX_CASCADE, MAX_FIRINGS, MAX_RULE_STATEMENTS};
pub(crate) mod views;
use catalog::{Definition, Edits, Slot};
pub use command::Reply;

/// Lavoro minimo (modifiche × gruppi di sottoscrizioni) oltre il quale i
/// delta si calcolano in parallelo. Sotto questa soglia il costo di
/// coordinamento supera il guadagno.
pub const PARALLEL_MIN_WORK: usize = 64;

/// Candidati oltre i quali uno snapshot si proietta in parallelo.
pub const PARALLEL_MIN_ROWS: usize = 2048;

fn fail(code: &'static str, message: impl Into<String>) -> Error {
    Error::new(code, Phase::Execute, message)
}

static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
static NEXT_SUBSCRIPTION: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
pub struct Options {
    /// Capacità dell'anello in RAM, in commit. Zero disattiva lo storico.
    pub log_retention: u64,
    /// None eredita la configurazione sul disco (disattivata per i nuovi file).
    pub persistent_history: Option<bool>,
    /// Ogni namespace ha un file, un catalogo e uno spazio di revisioni proprio.
    pub namespace: Option<String>,
    /// Intervallo minimo, in millisecondi, fra due campionamenti in background
    /// dei campi temporali osservati. Le operazioni esplicite campionano
    /// sempre l'istante esatto: questo limite riguarda solo i commit prodotti
    /// dal timer, che raggruppano tutti i campi dovuti.
    pub temporal_interval: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            log_retention: 256,
            persistent_history: None,
            namespace: None,
            temporal_interval: 100,
        }
    }
}

/// Risultato di un'azione, consegnato solo dopo il commit.
#[derive(Debug, Clone, PartialEq)]
pub enum Output {
    None,
    Value(Value),
    Map(Vec<(String, Value)>),
    Ref(Arc<ObjectSnapshot>),
    /// Risposta di `VALIDATE`: parametri richiesti e loro uso.
    Validation {
        params: Vec<(String, ParamUse)>,
    },
    /// Risposta di `SIMULATE`: risultato e differenze previste, senza commit.
    Simulation {
        result: Box<Output>,
        changes: Vec<Change>,
        events: Vec<Event>,
        /// Regole che l'azione attiverebbe, in ordine di esecuzione.
        fired: Vec<crate::exec::Fired>,
    },
}

/// Azione eseguita su una vista coerente, in attesa del commit.
#[derive(Debug)]
pub struct PendingCommit {
    params: Params,
    epoch: u64,
    reads: Vec<(Identity, Option<u64>)>,
    /// Membri dei gruppi letti (`FOR EACH`, riduzioni): un ingresso o
    /// un'uscita concorrente rende la proposta superata.
    group_reads: Vec<(Group, Vec<Identity>)>,
    changes: Vec<Change>,
    deleted: BTreeSet<Identity>,
    mail: Vec<(Identity, String, crate::value::Fields, i64)>,
    jobs: Vec<catalog::Job>,
    events: Vec<Event>,
    output: PendingOutput,
}

/// Lease presentati da un comando: l'autorità del chiamante su oggetti o
/// istanze di attori (`{:actor, nome, chiave}`). Un commit che tocca qualcosa
/// sotto lease attivo deve presentarne il token. Più lease servono per le
/// operazioni che attraversano due proprietari, come un trasferimento.
#[derive(Debug, Clone, Default)]
pub struct Grants(pub Vec<(Identity, String)>);

impl Grants {
    pub fn one(id: Identity, token: impl Into<String>) -> Self {
        Grants(vec![(id, token.into())])
    }

    pub fn token(&self, id: &Identity) -> Option<&str> {
        self.0.iter().find(|(g, _)| g == id).map(|(_, t)| t.as_str())
    }

    fn authorize(&self, actors: &actors::Actors) -> Result<()> {
        self.0.iter().try_for_each(|(id, token)| actors.authorize(id, token))
    }
}

/// Operazione di [`Database::write`].
#[derive(Debug, Clone)]
pub enum WriteOp {
    /// L'oggetto deve avere questa versione (`None`: non deve esistere).
    Expect(Identity, Option<u64>),
    /// Crea l'oggetto o ne sostituisce tutti i campi. Gruppi e relazioni restano.
    Put(Identity, crate::value::Fields),
    /// Aggiorna alcuni campi di un oggetto esistente.
    Patch(Identity, crate::value::Fields),
    /// Cancella l'oggetto se esiste.
    Delete(Identity),
    /// Accoda un messaggio per un oggetto o un'istanza di attore, consegnato
    /// dopo `delay` ms. Va su disco con il resto del commit.
    Send(Identity, String, crate::value::Fields, i64),
    /// Conferma il messaggio `seq` della mailbox: lo rimuove nello stesso commit
    /// delle altre operazioni. Richiede il lease del destinatario. Un messaggio
    /// già confermato non esiste più (`not_found`): l'effetto non si ripete.
    Ack(Identity, u64),
}

/// Effetti raccolti da una transazione, prima della proposta.
struct Effects {
    reads: Vec<(Identity, Option<u64>)>,
    group_reads: Vec<(Group, Vec<Identity>)>,
    writes: BTreeMap<Identity, Option<Record>>,
    jobs: Vec<catalog::Job>,
    deleted: BTreeSet<Identity>,
    mail: Vec<(Identity, String, crate::value::Fields, i64)>,
    events: Vec<Event>,
    output: PendingOutput,
    fired: Vec<crate::exec::Fired>,
}

impl Effects {
    fn take(mut tx: Tx<'_, crate::exec::Committed<'_>>) -> Effects {
        let reads = tx.take_reads();
        let group_reads = tx.take_group_reads();
        let Tx {
            writes,
            jobs,
            deleted,
            mail,
            events,
            output,
            fired,
            ..
        } = tx;
        Effects {
            reads,
            group_reads,
            writes,
            jobs,
            deleted,
            mail,
            events,
            output,
            fired,
        }
    }
}

/// Esito di [`Database::propose`].
#[derive(Debug)]
pub enum Proposal {
    /// Nessun commit necessario: `VALIDATE`, `SIMULATE` o azione senza effetti.
    Done(Outcome),
    /// Modifiche da confermare con [`Database::finish`].
    Commit(PendingCommit),
}

#[derive(Debug)]
pub struct Outcome {
    pub output: Output,
    /// Revisione del commit, oppure revisione corrente se l'azione non ha
    /// prodotto modifiche.
    pub revision: u64,
    pub committed: bool,
    pub notifications: Vec<Notification>,
}

pub struct Database {
    instance: u64,
    db_id: u128,
    options: Options,
    storage: Box<dyn Storage>,
    objects: HashMap<Identity, Record>,
    groups: HashMap<Group, BTreeSet<Identity>>,
    revision: u64,
    // Successione contigua di commit terminante a `revision`, ricaricabile dal catalogo.
    history: VecDeque<LogEntry>,
    subs: BTreeMap<u64, Subscription>,
    views: views::Views,
    actors: actors::Actors,
    behavior: behavior::Behavior,
    reserved: u64,
    persistence: persistence::Persistence,
    actions: BTreeMap<String, Arc<Plan>>,
    services: BTreeMap<String, (u64, String)>,
    schema_versions: BTreeMap<String, u64>,
    jobs: BTreeMap<(u64, u32), Box<catalog::Job>>,
    ready_jobs: BTreeSet<(i64, (u64, u32))>,
    metrics: Metrics,
    /// Cresce a ogni modifica del catalogo (regole, indici, viste, schemi,
    /// politiche): una proposta calcolata con un catalogo diverso si riesegue.
    catalog_epoch: u64,
    by_type: HashMap<String, Watchers>,
    by_object: HashMap<Identity, Watchers>,
    by_group: HashMap<Group, Watchers>,
    event_subs: BTreeSet<u64>,
}

impl Database {
    /// Apre o crea un database redb nel percorso indicato.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Database> {
        Database::with_storage(Box::new(RedbStorage::open(options.file_path(path.as_ref())?)?), options)
    }

    pub fn with_storage(mut storage: Box<dyn Storage>, options: Options) -> Result<Database> {
        let loaded = storage.load()?;
        let mut db = Database {
            instance: NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed),
            db_id: loaded.db_id,
            options,
            storage,
            objects: HashMap::with_capacity(loaded.objects.len()),
            groups: HashMap::new(),
            // Revisioni pubblicate e perse in un arresto non si riusano.
            revision: loaded.revision.max(loaded.reserved),
            history: VecDeque::new(),
            subs: BTreeMap::new(),
            views: views::Views::default(),
            actors: actors::Actors::default(),
            behavior: behavior::Behavior::default(),
            reserved: loaded.reserved.max(loaded.revision),
            persistence: persistence::Persistence::written(loaded.revision),
            actions: BTreeMap::new(),
            services: BTreeMap::new(),
            schema_versions: BTreeMap::new(),
            jobs: BTreeMap::new(),
            ready_jobs: BTreeSet::new(),
            metrics: Metrics::default(),
            catalog_epoch: 0,
            by_type: HashMap::new(),
            by_object: HashMap::new(),
            by_group: HashMap::new(),
            event_subs: BTreeSet::new(),
        };
        for (identity, record) in loaded.objects {
            for g in &record.groups {
                db.groups.entry(g.clone()).or_default().insert(identity.clone());
            }
            db.views.index(&identity, &record, true);
            db.objects.insert(identity, record);
        }
        let mut definitions = db.storage.catalog()?;
        // Prima i gruppi, poi gli aggregati che possono dipendere dai gruppi.
        definitions.sort_by(|a, b| a.0.cmp(&b.0));
        let mut replay = BTreeMap::new();
        let mut saved_mode = false;
        for (slot, definition) in definitions {
            definition.validate_slot(&slot)?;
            if let Slot::History(rev) = &slot {
                match definition {
                    Definition::History(entry) if entry.revision == *rev && *rev > 0 && *rev <= db.revision => {
                        replay.insert(*rev, *entry);
                    }
                    _ => return Err(Error::storage("invalid replay entry")),
                }
                continue;
            }
            if slot == Slot::HistoryMode {
                saved_mode = true;
                continue;
            }
            if let (Slot::Rule(_), Definition::Rule(src)) = (&slot, &definition) {
                db.load_rule(src)?;
            } else if matches!(slot, Slot::Action(_) | Slot::Handler(..) | Slot::Reaction(..)) {
                db.install_program(db.compile_program(&slot, &definition)?);
            } else {
                db.install(slot, definition);
            }
        }
        // Le epoche riservate prima dell'arresto possono essere state usate:
        // i nuovi lease partono dopo il blocco intero.
        db.actors.epoch = db.actors.epoch_reserved;
        // Dopo un riavvio nessun cursore deve coprire dati volatili persi.
        let replay_enabled = db.options.persistent_history.unwrap_or(saved_mode);
        let flushed = saved_mode && replay_enabled && replay.contains_key(&db.revision);
        if db
            .persistence
            .policies
            .base_policies()
            .any(|p| p == catalog::Policy::Memory || (!flushed && matches!(p, catalog::Policy::Buffered(_))))
        {
            db.revision = db
                .revision
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "revision exhausted"))?;
            db.storage
                .commit_reserved(db.revision, db.revision, &[], &crate::db::catalog::Edits::new())?;
            db.reserved = db.revision;
            db.persistence.mark_written(db.revision);
        }
        db.load_replay(saved_mode, replay)?;
        Ok(db)
    }

    pub fn namespace(&self) -> Option<&str> {
        self.options.namespace.as_deref()
    }

    /// Identità dell'istanza aperta, diversa a ogni apertura.
    pub fn instance(&self) -> u64 {
        self.instance
    }

    /// Identità persistente del database.
    pub fn db_id(&self) -> u128 {
        self.db_id
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn history_capacity(&self) -> u64 {
        self.options.log_retention
    }

    pub fn history_count(&self) -> u64 {
        self.history.len() as u64
    }

    /// Prima revisione disponibile, oppure quella successiva se l'anello è vuoto.
    pub fn log_start(&self) -> u64 {
        (self.revision - self.history_count()).saturating_add(1)
    }

    pub fn object(&self, identity: &Identity) -> Option<&Record> {
        self.objects.get(identity)
    }

    /// Lettura puntuale senza prendere il mutex globale dei nomi.
    pub fn lookup_object(&self, ty: &str, key: crate::Key) -> Option<&Record> {
        self.object(&Identity::new(crate::compact::Name::temporary(ty), key))
    }

    pub fn object_count(&self) -> usize {
        self.objects.len()
    }

    /// Membri di un gruppo, in ordine di identità.
    pub fn members(&self, group: &Group) -> Vec<Identity> {
        self.groups
            .get(group)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn subscription_count(&self) -> usize {
        self.subs.len()
    }

    // ---- Preparazione -------------------------------------------------

    pub fn prepare(&self, action: Action) -> Result<Plan> {
        plan::validate(action, self.instance)
    }

    pub fn prepare_text(&self, text: &str) -> Result<Plan> {
        self.prepare(parser::parse_action(text)?)
    }

    pub fn prepare_ast(&self, term: &Term) -> Result<Plan> {
        self.prepare(decode::action(term)?)
    }

    // ---- Esecuzione ---------------------------------------------------

    /// Prepara ed esegue un'azione testuale.
    pub fn execute_text(&mut self, text: &str, params: Params) -> Result<Outcome> {
        if parser::is_catalog(text) {
            if !params.is_empty() {
                return Err(fail("invalid_param", "catalog statements take no parameters"));
            }
            return self.catalog_text(text);
        }
        let plan = self.prepare_text(text)?;
        self.execute(&plan, params)
    }

    pub fn registered(&self, name: &str) -> Result<Arc<Plan>> {
        self.actions
            .get(name)
            .cloned()
            .ok_or_else(|| fail("not_found", "unknown action"))
    }

    pub fn execute(&mut self, plan: &Plan, params: Params) -> Result<Outcome> {
        self.run(plan, params, &Grants::default())
    }

    pub fn run(&mut self, plan: &Plan, params: Params, grants: &Grants) -> Result<Outcome> {
        self.run_with(plan, params, grants, Edits::new())
    }

    fn run_with(&mut self, plan: &Plan, params: Params, grants: &Grants, edits: Edits) -> Result<Outcome> {
        match self.propose_with(plan, params, grants, &edits)? {
            Proposal::Done(outcome) => Ok(outcome),
            Proposal::Commit(pending) => self.finish_with(plan, pending, grants, edits),
        }
    }

    /// Esegue un'azione sullo stato confermato senza modificarlo.
    ///
    /// Richiede solo `&self`: più azioni possono essere proposte in parallelo
    /// sotto un lock di lettura. Il risultato è definitivo per `VALIDATE`,
    /// `SIMULATE` e per le azioni senza effetti; altrimenti va confermato con
    /// [`Database::finish`] sotto il lock di scrittura.
    pub fn propose(&self, plan: &Plan, params: Params, grants: &Grants) -> Result<Proposal> {
        self.propose_with(plan, params, grants, &Edits::new())
    }

    /// Conferma una proposta. Se gli oggetti letti o il catalogo sono cambiati
    /// dopo la proposta, riesegue l'azione sullo stato corrente: il risultato
    /// equivale sempre a un'esecuzione seriale.
    pub fn finish(&mut self, plan: &Plan, pending: PendingCommit, grants: &Grants) -> Result<Outcome> {
        self.finish_with(plan, pending, grants, Edits::new())
    }

    fn propose_with(&self, plan: &Plan, params: Params, grants: &Grants, edits: &Edits) -> Result<Proposal> {
        grants.authorize(&self.actors)?;
        if plan.instance != self.instance {
            return Err(Error::new(
                "foreign_plan",
                Phase::Validate,
                "the plan was prepared by another instance",
            ));
        }
        let mode = plan.action.mode;
        self.check_params(plan, &params, mode != Mode::Validate)?;
        if mode == Mode::Validate {
            return Ok(Proposal::Done(Outcome {
                output: Output::Validation {
                    params: plan.params.iter().map(|(k, v)| (k.clone(), *v)).collect(),
                },
                revision: self.revision,
                committed: false,
                notifications: Vec::new(),
            }));
        }
        self.check_references(&params)?;

        let state = self.committed();
        let mut tx = Tx::new(&state, &params);
        tx.run(&plan.action)?;
        self.react(&mut tx)?;
        let effects = Effects::take(tx);
        self.proposal(effects, params, mode, grants, edits)
    }

    /// Trasforma gli effetti di una transazione in una proposta di commit.
    fn proposal(
        &self,
        effects: Effects,
        params: Params,
        mode: Mode,
        grants: &Grants,
        edits: &Edits,
    ) -> Result<Proposal> {
        let Effects {
            reads,
            group_reads,
            writes,
            jobs,
            deleted,
            mail,
            events,
            output,
            fired,
        } = effects;

        let mut changes = Vec::new();
        for (identity, after) in writes {
            let before = self.objects.get(&identity);
            // Un oggetto cancellato e ricreato è un oggetto nuovo: riceve una
            // versione nuova, così i riferimenti precedenti non valgono più.
            let recreated = deleted.contains(&identity);
            let same = match (before, &after) {
                (Some(b), Some(a)) => !recreated && b.same_content(a),
                (None, None) => true,
                _ => false,
            };
            if !same {
                changes.push(Change {
                    identity,
                    before: before.cloned(),
                    after,
                });
            }
        }

        // I gruppi calcolati (a chiave, dinamici, ereditati) decidono i
        // proprietari: si assegnano prima dei controlli sui lease.
        if !changes.is_empty() {
            let rev = self
                .revision
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "revision exhausted"))?;
            self.assign_groups(&mut changes, rev)?;
        }
        if mode == Mode::Simulate {
            let mut edits = edits.clone();
            self.build_edits(&changes, &deleted, mail, &mut edits, grants)?;
            self.schedule_jobs(jobs, &mut edits)?;
            self.validate_persistence(&changes, &edits)?;
            self.views.check(&changes)?;
            self.behavior.check(&changes)?;
            let committed = !edits.is_empty() || !changes.is_empty() || !events.is_empty();
            let new_rev = self
                .revision
                .checked_add(u64::from(committed))
                .ok_or_else(|| fail("overflow", "revision exhausted"))?;
            let output = self.resolve_output(output, &changes, new_rev, true)?;
            return Ok(Proposal::Done(Outcome {
                output: Output::Simulation {
                    result: Box::new(output),
                    changes,
                    events,
                    fired,
                },
                revision: self.revision,
                committed: false,
                notifications: Vec::new(),
            }));
        }
        if changes.is_empty() && events.is_empty() && mail.is_empty() && edits.is_empty() && jobs.is_empty() {
            let output = self.resolve_output(output, &[], self.revision, false)?;
            return Ok(Proposal::Done(Outcome {
                output,
                revision: self.revision,
                committed: false,
                notifications: Vec::new(),
            }));
        }
        Ok(Proposal::Commit(PendingCommit {
            params,
            epoch: self.catalog_epoch,
            jobs,
            reads,
            group_reads,
            changes,
            deleted,
            mail,
            events,
            output,
        }))
    }

    /// Applica in un solo commit una scrittura in blocco: controlli di
    /// versione, oggetti interi o parziali e cancellazioni. Le regole, gli
    /// indici e le sottoscrizioni reagiscono come per un'azione EAL.
    ///
    /// I controlli [`WriteOp::Expect`] valgono sullo stato confermato e
    /// precedono le scritture, in qualunque ordine compaiano. Un controllo
    /// fallito restituisce `revision_conflict` e non scrive nulla.
    pub fn write(&mut self, ops: &[WriteOp]) -> Result<Outcome> {
        self.write_with(ops, false, &Grants::default())
    }

    /// Con relaxed=true una sola revisione può essere persistita in parti.
    /// `grants` sono i lease presentati dal chiamante (oggetti o attori).
    pub fn write_with(&mut self, ops: &[WriteOp], relaxed: bool, grants: &Grants) -> Result<Outcome> {
        grants.authorize(&self.actors)?;
        let mut edits = Edits::new();
        for op in ops {
            match op {
                WriteOp::Ack(id, seq) => self.ack_edits(id, *seq, grants, &mut edits)?,
                WriteOp::Send(id, ..) => self.check_recipient(id)?,
                _ => {}
            }
        }
        let params = Params::new();
        let state = self.committed();
        let mut tx = Tx::new(&state, &params);
        tx.apply_batch(ops)?;
        self.react(&mut tx)?;
        let effects = Effects::take(tx);
        match self.proposal(effects, Params::new(), Mode::Execute, grants, &edits)? {
            Proposal::Done(outcome) => Ok(outcome),
            Proposal::Commit(pending) => self.commit_pending(pending, grants, edits, relaxed),
        }
    }

    /// La proposta è stata calcolata sullo stato attuale?
    fn is_current(&self, pending: &PendingCommit) -> bool {
        pending.epoch == self.catalog_epoch
            && pending
                .reads
                .iter()
                .all(|(id, version)| self.objects.get(id).map(|r| r.version) == *version)
            && pending
                .group_reads
                .iter()
                .all(|(group, seen)| self.groups.get(group).map_or(seen.is_empty(), |m| m.iter().eq(seen)))
    }

    fn finish_with(&mut self, plan: &Plan, pending: PendingCommit, grants: &Grants, edits: Edits) -> Result<Outcome> {
        let pending = if self.is_current(&pending) {
            pending
        } else {
            self.metrics.retries += 1;
            // Conflitto: un altro commit ha cambiato ciò che l'azione ha letto.
            // Sotto il lock di scrittura la nuova esecuzione non può fallire
            // per lo stesso motivo.
            match self.propose_with(plan, pending.params, grants, &edits)? {
                Proposal::Done(outcome) => return Ok(outcome),
                Proposal::Commit(pending) => pending,
            }
        };
        self.commit_pending(pending, grants, edits, plan.action.relaxed)
    }

    /// Conferma una proposta già verificata sullo stato corrente.
    fn commit_pending(
        &mut self,
        pending: PendingCommit,
        grants: &Grants,
        mut edits: Edits,
        relaxed: bool,
    ) -> Result<Outcome> {
        let PendingCommit {
            params,
            mut changes,
            jobs,
            deleted,
            mail,
            events,
            output,
            ..
        } = pending;
        // Lease e riferimenti possono essere cambiati dopo la proposta.
        grants.authorize(&self.actors)?;
        self.check_references(&params)?;
        self.schedule_jobs(jobs, &mut edits)?;
        let has_mail = !mail.is_empty();
        if !changes.is_empty() {
            let rev = self
                .revision
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "revision exhausted"))?;
            self.assign_groups(&mut changes, rev)?;
        }
        self.build_edits(&changes, &deleted, mail, &mut edits, grants)?;
        let committed = !edits.is_empty() || !changes.is_empty() || !events.is_empty();
        let new_rev = self
            .revision
            .checked_add(u64::from(committed))
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        let output = self.resolve_output(output, &changes, new_rev, false)?;
        if !committed {
            return Ok(Outcome {
                output,
                revision: self.revision,
                committed: false,
                notifications: Vec::new(),
            });
        }
        let result = self.commit(changes, events, edits, output, CommitKind::transaction(relaxed))?;
        self.persistence.wake |= has_mail;
        for id in deleted {
            self.actors.release(&id);
        }
        Ok(result)
    }

    /// Lease, timer, messaggi da rimuovere o accodare per le modifiche.
    fn build_edits(
        &self,
        changes: &[Change],
        deleted: &BTreeSet<Identity>,
        mail: Vec<(Identity, String, crate::value::Fields, i64)>,
        edits: &mut Edits,
        grants: &Grants,
    ) -> Result<()> {
        for ch in changes {
            self.guard_change(ch, grants)?;
            if deleted.contains(&ch.identity) {
                edits.retain(|slot, def| !matches!(slot, Slot::Message(id, _) if def.is_some() && id == &ch.identity));
                self.actors.cleanup(&ch.identity, edits);
            } else {
                self.actors.overrides(ch, edits);
            }
        }
        let now = actors::now();
        let mut seq = self.actors.sequence.max(self.revision);
        for (slot, value) in edits.iter() {
            if let (Slot::Message(_, n), Some(_)) = (slot, value) {
                seq = seq.max(*n);
            }
        }
        for (id, ..) in &mail {
            self.check_recipient(id)?;
        }
        for (id, name, payload, delay) in mail {
            seq = seq
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "message sequence exhausted"))?;
            let due = now
                .checked_add(delay)
                .ok_or_else(|| fail("overflow", "delay overflow"))?;
            edits.insert(
                Slot::Message(id, seq),
                Some(Definition::Message {
                    name,
                    payload,
                    due,
                    every: None,
                }),
            );
        }
        Ok(())
    }

    pub(crate) fn committed(&self) -> crate::exec::Committed<'_> {
        crate::exec::Committed {
            objects: &self.objects,
            groups: &self.groups,
            views: &self.views,
        }
    }

    /// Gruppi calcolati (a chiave e dinamici) e versione delle modifiche, una
    /// sola volta per commit.
    fn assign_groups(&self, changes: &mut Vec<Change>, new_rev: u64) -> Result<()> {
        let keyed = self.views.has_keyed();
        for ch in changes.iter_mut() {
            if let Some(after) = &mut ch.after {
                if after.version != new_rev {
                    if keyed {
                        self.views.check_keyed(&ch.identity, ch.before.as_ref(), after)?;
                    }
                    self.views.classify(&ch.identity, ch.before.as_ref(), after);
                }
                after.version = new_rev;
            }
        }
        self.propagate_within(changes, new_rev);
        Ok(())
    }

    /// Gruppi ereditati dal contenitore: un membro di `famiglia(k)` dichiarata
    /// `WITHIN tipo` sta anche nei gruppi a chiave dell'oggetto `tipo(k)`.
    /// `pending` sono gli oggetti scritti dallo stesso commit.
    fn inherit(&self, id: &Identity, r: &mut Record, pending: &HashMap<Identity, Option<Record>>) {
        let families = self.views.inherited_families(id.ty.as_str());
        if families.is_empty() {
            return;
        }
        r.groups.retain(|g| !families.contains(g.name.as_str()));
        let containers: Vec<Identity> = r
            .groups
            .iter()
            .filter_map(|g| {
                self.views
                    .within
                    .get(g.name.as_str())
                    .map(|ty| Identity::new(ty.as_str(), g.key.clone()))
            })
            .collect();
        for container in containers {
            let parent = match pending.get(&container) {
                Some(slot) => slot.as_ref(),
                None => self.objects.get(&container),
            };
            for g in parent.into_iter().flat_map(|p| p.groups.iter()) {
                if families.contains(g.name.as_str()) {
                    r.groups.insert(g.clone());
                }
            }
        }
    }

    /// Porta i gruppi ereditati ai membri nello stesso commit: quando un
    /// contenitore cambia gruppo, i suoi membri lo seguono, su più livelli.
    fn propagate_within(&self, changes: &mut Vec<Change>, new_rev: u64) {
        if self.views.within.is_empty() {
            return;
        }
        for _ in 0..8 {
            let pending: HashMap<Identity, Option<Record>> =
                changes.iter().map(|c| (c.identity.clone(), c.after.clone())).collect();
            let mut moved = false;
            for ch in changes.iter_mut() {
                if let Some(after) = &mut ch.after {
                    let old = after.groups.clone();
                    self.inherit(&ch.identity, after, &pending);
                    moved |= after.groups != old;
                }
            }
            let pending: HashMap<Identity, Option<Record>> =
                changes.iter().map(|c| (c.identity.clone(), c.after.clone())).collect();
            let mut added = Vec::new();
            for ch in changes.iter() {
                let regrouped = ch.before.as_ref().map(|r| &r.groups) != ch.after.as_ref().map(|r| &r.groups);
                if !regrouped {
                    continue;
                }
                for (family, ty) in &self.views.within {
                    if ch.identity.ty != ty.as_str() {
                        continue;
                    }
                    let group = Group::new(family.as_str(), ch.identity.id.clone());
                    for member in self.groups.get(&group).into_iter().flatten() {
                        if pending.contains_key(member) || added.iter().any(|c: &Change| &c.identity == member) {
                            continue;
                        }
                        let current = &self.objects[member];
                        let mut after = current.clone();
                        self.inherit(member, &mut after, &pending);
                        if after.groups != current.groups {
                            after.version = new_rev;
                            added.push(Change {
                                identity: member.clone(),
                                before: Some(current.clone()),
                                after: Some(after),
                            });
                        }
                    }
                }
            }
            if added.is_empty() && !moved {
                break;
            }
            changes.extend(added);
        }
    }

    /// Ricalcola i gruppi ereditati di tutti gli oggetti, dopo una
    /// dichiarazione `WITHIN` o una ridefinizione: un solo commit.
    pub(super) fn rebalance_within(&mut self) -> Result<Outcome> {
        let mut changes = Vec::new();
        let types: Vec<String> = self.views.types.keys().cloned().collect();
        for ty in types {
            let families = self.views.inherited_families(&ty);
            for id in self.views.types.get(&ty).into_iter().flatten() {
                let current = &self.objects[id];
                if families.is_empty()
                    && !current
                        .groups
                        .iter()
                        .any(|g| self.views.keyed.contains_key(g.name.as_str()) && !self.views.in_family(&ty, &g.name))
                {
                    continue;
                }
                let mut after = current.clone();
                // Gruppi di famiglie a chiave che il tipo non ha più.
                after
                    .groups
                    .retain(|g| !self.views.keyed.contains_key(g.name.as_str()) || self.views.in_family(&ty, &g.name));
                changes.push(Change {
                    identity: id.clone(),
                    before: Some(current.clone()),
                    after: Some(after),
                });
            }
        }
        // Più passaggi per le catene di contenitori.
        for _ in 0..8 {
            let pending: HashMap<Identity, Option<Record>> =
                changes.iter().map(|c| (c.identity.clone(), c.after.clone())).collect();
            let mut moved = false;
            for ch in changes.iter_mut() {
                if let Some(after) = &mut ch.after {
                    let old = after.groups.clone();
                    self.inherit(&ch.identity, after, &pending);
                    moved |= after.groups != old;
                }
            }
            if !moved {
                break;
            }
        }
        changes.retain(|c| c.before.as_ref().map(|r| &r.groups) != c.after.as_ref().map(|r| &r.groups));
        if changes.is_empty() {
            return Ok(Outcome {
                output: Output::None,
                revision: self.revision,
                committed: false,
                notifications: Vec::new(),
            });
        }
        let new_rev = self
            .revision
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        for ch in &mut changes {
            if let Some(after) = &mut ch.after {
                after.version = new_rev;
            }
        }
        self.commit(changes, Vec::new(), Edits::new(), Output::None, CommitKind::Strongest)
    }

    fn install(&mut self, slot: Slot, definition: Definition) {
        match slot {
            Slot::Index(..) | Slot::Composite(..) | Slot::Dynamic(..) | Slot::Aggregate(..) | Slot::Keyed(..) => {
                self.install_view(slot, definition)
            }
            Slot::HistoryMode | Slot::History(_) => {}
            Slot::ViewSince(g) => {
                if let Definition::Version(v) = definition {
                    self.views.created.insert(g, v);
                }
            }
            Slot::SchemaVersion(ty) => {
                if let Definition::Version(v) = definition {
                    self.schema_versions.insert(ty, v);
                }
            }
            Slot::Service(name) => {
                if let Definition::Service(v, data) = definition {
                    self.services.insert(name, (v, data));
                }
            }
            Slot::Job(rev, i) => {
                if let Definition::Job(job) = definition {
                    if job.attempts < after_commit::MAX_ATTEMPTS {
                        self.ready_jobs.insert((job.due, (rev, i)));
                    }
                    self.jobs.insert((rev, i), job);
                }
            }
            Slot::Schema(ty) => {
                if let Definition::Schema(schema) = definition {
                    self.schema_versions.entry(ty.clone()).or_insert(1);
                    self.behavior.schemas.insert(ty, schema);
                }
            }
            // Piano preparato prima del commit.
            Slot::Action(_) | Slot::Handler(..) | Slot::Reaction(..) | Slot::Rule(_) => {}
            Slot::Policy(ty) => {
                if let Definition::Policy(policy) = definition {
                    self.persistence.policies.types.insert(ty, policy);
                }
            }
            Slot::Within(name) => {
                if let Definition::Within(ty) = definition {
                    self.views.within.insert(name, ty);
                }
            }
            Slot::Actor(name) => {
                if let Definition::Actor {
                    family,
                    state,
                    members,
                    mailbox,
                } = definition
                {
                    self.views.actors.insert(
                        name,
                        views::ActorDef {
                            family,
                            state,
                            members,
                            mailbox,
                        },
                    );
                }
            }
            Slot::LeaseEpoch => {
                if let Definition::Version(v) = definition {
                    self.actors.epoch_reserved = self.actors.epoch_reserved.max(v);
                }
            }
            Slot::GroupPolicy(name) => {
                if let Definition::GroupPolicy(policy, mode) = definition {
                    self.persistence.policies.groups.insert(name, (policy, mode));
                }
            }
            _ => self.actors.install(slot, definition),
        }
    }

    fn commit(
        &mut self,
        mut changes: Vec<Change>,
        events: Vec<Event>,
        edits: Edits,
        output: Output,
        kind: CommitKind,
    ) -> Result<Outcome> {
        let started = std::time::Instant::now();
        let new_rev = self
            .revision
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        self.assign_groups(&mut changes, new_rev)?;
        if !matches!(kind, CommitKind::Sample) {
            // migrate ha già verificato lo schema sostitutivo su tutti i record.
            if !edits.keys().any(|s| matches!(s, Slot::Schema(_))) {
                self.behavior.check(&changes)?;
            }
            self.views.check(&changes)?;
        }
        let object_count = changes.len();
        let mut entry = LogEntry {
            revision: new_rev,
            changes,
            events,
        };
        // Il replay persistente comprende anche le righe degli aggregati.
        let derived = self.persistent_history() && self.views.has_totals();
        if derived {
            self.views.reduce_changes(&mut entry);
        }
        let io = std::time::Instant::now();
        if let Err(e) = self.persist(&entry, object_count, &edits, kind) {
            if derived {
                self.views.rebuild_totals(&self.objects, &self.groups);
            }
            return Err(e);
        }
        self.metrics.persistence_us += io.elapsed().as_micros() as u64;
        if edits.keys().any(|slot| {
            !matches!(
                slot,
                Slot::Message(..) | Slot::Temporal(..) | Slot::Expires(..) | Slot::Job(..)
            )
        }) {
            self.catalog_epoch += 1;
        }
        self.revision = new_rev;
        for (slot, value) in edits {
            if let Slot::Job(rev, i) = slot {
                if let Some(old) = self.jobs.remove(&(rev, i)) {
                    self.ready_jobs.remove(&(old.due, (rev, i)));
                }
                if value.is_some() {
                    self.persistence.wake = true;
                }
            }
            if value.is_none() || !matches!(slot, Slot::Message(..)) {
                self.actors.remove(&slot);
            }
            if let (Slot::Within(name), None) = (&slot, &value) {
                self.views.within.remove(name);
            }
            if let Some(def) = value {
                self.install(slot, def);
            }
        }
        for ch in &entry.changes[..object_count] {
            if let Some(before) = &ch.before {
                self.views.index(&ch.identity, before, false);
                for g in &before.groups {
                    if let Some(set) = self.groups.get_mut(g) {
                        set.remove(&ch.identity);
                        if set.is_empty() {
                            self.groups.remove(g);
                        }
                    }
                }
            }
            match &ch.after {
                Some(after) => {
                    self.views.index(&ch.identity, after, true);
                    for g in &after.groups {
                        self.groups.entry(g.clone()).or_default().insert(ch.identity.clone());
                    }
                    self.objects.insert(ch.identity.clone(), after.clone());
                }
                None => {
                    self.objects.remove(&ch.identity);
                }
            }
        }
        if !derived {
            self.views.reduce_changes(&mut entry);
        }
        self.views
            .publish_totals(&entry.changes[object_count..], &mut self.groups);
        let notifications = self.notifications_for(&entry);
        self.metrics
            .record(started.elapsed(), object_count, notifications.len());
        // Riusa le stesse versioni immutabili delle notifiche, senza serializzarle.
        // Espelli prima di inserire per evitare una riallocazione ad anello pieno.
        if self.history_capacity() > 0 {
            if self.history_count() == self.history_capacity() {
                self.history.pop_front();
            }
            self.history.push_back(entry);
        }
        Ok(Outcome {
            output,
            revision: new_rev,
            committed: true,
            notifications,
        })
    }

    fn check_params(&self, plan: &Plan, params: &Params, require_all: bool) -> Result<()> {
        let err = |code, msg: String| Error::new(code, Phase::Validate, msg);
        for name in params.keys() {
            if !plan.params.contains_key(name) {
                return Err(err(
                    "unknown_param",
                    format!("parameter `${name}` is not used by the action"),
                ));
            }
        }
        for (name, usage) in &plan.params {
            match (usage, params.get(name)) {
                (_, None) if require_all => {
                    return Err(err("missing_param", format!("parameter `${name}` is missing")))
                }
                (_, None) => {}
                (ParamUse::Value, Some(Param::Value(v))) => check_value(v)?,
                (ParamUse::Object, Some(Param::Record(_))) => {}
                (ParamUse::Object, Some(Param::Object(identity))) => check_name_len(&identity.ty, "type name")?,
                (ParamUse::Object, Some(Param::Ref(snapshot))) => {
                    if snapshot.instance != self.instance {
                        return Err(Error::new(
                            "foreign_reference",
                            Phase::Validate,
                            format!("parameter `${name}` refers to another database instance"),
                        ));
                    }
                }
                (ParamUse::Value, Some(_)) => {
                    return Err(err(
                        "invalid_param",
                        format!("parameter `${name}` must be a scalar value"),
                    ))
                }
                (ParamUse::Object, Some(_)) => {
                    return Err(err(
                        "invalid_param",
                        format!("parameter `${name}` must be an object or a reference"),
                    ))
                }
            }
        }
        Ok(())
    }

    /// Compare-and-swap sulle versioni. Ogni `ObjectRef` passato a un'azione
    /// afferma la versione osservata: se l'oggetto è cambiato, l'azione
    /// fallisce prima di eseguire. Così un riferimento indica sempre lo stesso
    /// stato, letto direttamente o attraverso EAL. Per agire sullo stato
    /// corrente si passa l'identità.
    fn check_references(&self, params: &Params) -> Result<()> {
        let conflict = |msg: String| Error::new("revision_conflict", Phase::Execute, msg);
        let mut seen: HashMap<&Identity, u64> = HashMap::new();
        for (name, param) in params {
            let Param::Ref(snapshot) = param else { continue };
            if let Some(v) = seen.insert(&snapshot.identity, snapshot.version) {
                if v != snapshot.version {
                    return Err(conflict(format!(
                        "two references to {} carry different versions",
                        snapshot.identity
                    )));
                }
            }
            let current = self.objects.get(&snapshot.identity).map(|r| r.version);
            if current != Some(snapshot.version) {
                return Err(conflict(format!(
                    "{} changed after version {} (parameter `${name}`)",
                    snapshot.identity, snapshot.version
                )));
            }
        }
        Ok(())
    }

    fn resolve_output(
        &self,
        pending: PendingOutput,
        changes: &[Change],
        new_rev: u64,
        simulate: bool,
    ) -> Result<Output> {
        Ok(match pending {
            PendingOutput::None => Output::None,
            PendingOutput::Value(v) => Output::Value(v),
            PendingOutput::Map(m) => Output::Map(m),
            PendingOutput::Ref { identity, fields } => {
                let record = match changes.iter().find(|c| c.identity == identity) {
                    Some(ch) => ch.after.as_ref(),
                    None => self.objects.get(&identity),
                };
                let record = record.ok_or_else(|| {
                    Error::new(
                        "not_found",
                        Phase::Execute,
                        format!("object {identity} does not exist at commit"),
                    )
                })?;
                if simulate {
                    // Un riferimento simulato porterebbe una versione mai confermata.
                    Output::Map(
                        project(&record.fields, fields.as_deref())
                            .into_iter()
                            .map(|(k, v)| (k.to_string(), v))
                            .collect(),
                    )
                } else {
                    Output::Ref(Arc::new(ObjectSnapshot::new(
                        self.instance,
                        identity,
                        new_rev,
                        record,
                        fields.as_deref(),
                    )))
                }
            }
        })
    }

    fn notifications_for(&self, entry: &LogEntry) -> Vec<Notification> {
        let mut candidates = BTreeSet::new();
        for ch in &entry.changes {
            for row in ch.before.iter().chain(ch.after.iter()) {
                if let Some(w) = self.by_type.get(ch.identity.ty.as_str()) {
                    w.candidates(row, &mut candidates);
                }
                if let Some(w) = self.by_object.get(&ch.identity) {
                    w.candidates(row, &mut candidates);
                }
                for group in &row.groups {
                    if let Some(w) = self.by_group.get(group) {
                        w.candidates(row, &mut candidates);
                    }
                }
            }
        }
        if !entry.events.is_empty() {
            candidates.extend(&self.event_subs);
        }
        // Sottoscrizioni con la stessa specifica ricevono gli stessi delta:
        // proiezioni, riferimenti ed ETF compresso si calcolano una volta.
        let mut shared: HashMap<&str, usize> = HashMap::new();
        let mut groups: Vec<&Subscription> = Vec::new();
        let mut owner: Vec<(u64, usize)> = Vec::with_capacity(candidates.len());
        for id in candidates {
            let sub = &self.subs[&id];
            let index = *shared.entry(sub.share_key.as_str()).or_insert_with(|| {
                groups.push(sub);
                groups.len() - 1
            });
            owner.push((id, index));
        }
        let instance = self.instance;
        let work = entry.changes.len().max(1) * groups.len();
        let computed: Vec<Vec<RowChange>> = if groups.len() > 1 && work >= PARALLEL_MIN_WORK {
            groups.par_iter().map(|sub| sub.changes_for(instance, entry)).collect()
        } else {
            groups.iter().map(|sub| sub.changes_for(instance, entry)).collect()
        };
        owner
            .into_iter()
            .filter(|(_, index)| !computed[*index].is_empty())
            .map(|(id, index)| Notification {
                subscription: id,
                message: Message::Delta {
                    revision: entry.revision,
                    changes: computed[index].clone(),
                },
            })
            .collect()
    }

    /// Serve un passo dei timer prima della prossima operazione? Controllo
    /// economico, eseguibile sotto un lock di lettura. Il flush delle
    /// scritture buffered non c'entra: lo esegue il worker con
    /// [`Database::take_flush`], fuori dal lock, mai chi legge o scrive.
    pub fn needs_advance(&self) -> bool {
        self.actors.due(actors::now())
    }

    // ---- Sottoscrizioni ----------------------------------------------

    pub fn parse_watch(text: &str) -> Result<WatchSpec> {
        parser::parse_watch(text)
    }

    fn view_revision(&self, selector: &Selector) -> Result<u64> {
        let groups = match selector.base() {
            Selector::Group { group, .. } => std::slice::from_ref(group),
            Selector::Intersection(groups) => groups.as_slice(),
            _ => &[],
        };
        let mut created = 0;
        for g in groups {
            if g.name == views::DYNAMIC || g.name == views::TOTAL {
                let rev = self
                    .views
                    .created
                    .get(g)
                    .ok_or_else(|| fail("not_found", "unknown view"))?;
                created = created.max(*rev);
            }
        }
        Ok(created)
    }

    fn candidates(&self, spec: &WatchSpec) -> Vec<Identity> {
        if let Selector::Object(id) = spec.selector.base() {
            return vec![id.clone()];
        }
        if let Selector::Region {
            ty, x, x_field, radius, ..
        } = spec.selector.base()
        {
            if let Some(ids) = self.views.between(ty, x_field, x - radius, x + radius) {
                return ids;
            }
        }
        self.candidate_set(spec).into_iter().flatten().cloned().collect()
    }

    // Insieme ordinato, condiviso con il cursore ETS senza copiare tutte le chiavi.
    fn candidate_set(&self, spec: &WatchSpec) -> Option<&BTreeSet<Identity>> {
        let typed = match spec.selector.base() {
            Selector::Type(ty) | Selector::Region { ty, .. } | Selector::Group { ty: Some(ty), .. } => Some(ty),
            _ => None,
        };
        let mut ids = match spec.selector.base() {
            Selector::Object(_) => None,
            Selector::Group { group, .. } => self.groups.get(group),
            Selector::Intersection(groups) => groups
                .iter()
                .map(|g| self.groups.get(g))
                .min_by_key(|s| s.map_or(0, |s| s.len()))
                .flatten(),
            Selector::Type(ty) | Selector::Region { ty, .. } => self.views.types.get(ty),
            Selector::Events(_) | Selector::Where { .. } => None,
        };
        if let (Some(ty), Some((field, value))) = (typed, &spec.filter) {
            if let Some(set) = self.views.index_set(ty, field, value) {
                if set.map_or(0, |s| s.len()) < ids.map_or(0, |s| s.len()) {
                    ids = set;
                }
            }
        }
        ids
    }

    fn snapshot_rows(&self, sub: &Subscription) -> Vec<(Identity, Payload)> {
        let row = |id: Identity| {
            let record = self.objects.get(&id).or_else(|| self.views.rows.get(&id))?;
            sub.visible(&id, record).then(|| {
                let payload = sub.payload(self.instance, self.revision, &id, record);
                (id, payload)
            })
        };
        let candidates = self.candidates(&sub.spec);
        if candidates.len() >= PARALLEL_MIN_ROWS {
            candidates.into_par_iter().filter_map(row).collect()
        } else {
            candidates.into_iter().filter_map(row).collect()
        }
    }

    pub fn snapshot(&self, mut spec: WatchSpec, delivery: Delivery) -> Result<Vec<(Identity, Payload)>> {
        spec.validate()?;
        spec.normalize();
        self.view_revision(&spec.selector)?;
        Ok(self.snapshot_rows(&Subscription::new(0, spec, delivery)))
    }

    /// Registra una sottoscrizione e restituisce i primi messaggi da consegnare.
    ///
    /// Senza `since` il primo messaggio è lo snapshot alla revisione corrente.
    /// Con `since` il motore legge dall'anello i commit successivi. Se la
    /// storia necessaria non è più disponibile restituisce solo
    /// `ResyncRequired` e non registra la sottoscrizione.
    pub fn subscribe(
        &mut self,
        mut spec: WatchSpec,
        delivery: Delivery,
        since: Option<u64>,
    ) -> Result<(u64, Vec<Notification>)> {
        spec.validate()?;
        spec.normalize();
        if let Some(fields) = &spec.fields {
            for f in fields {
                check_name_len(f, "field name").map_err(|e| e.with_phase(Phase::Subscribe))?;
            }
        }
        if let Some((f, v)) = &spec.filter {
            check_name_len(f, "field name").map_err(|e| e.with_phase(Phase::Subscribe))?;
            check_value(v).map_err(|e| e.with_phase(Phase::Subscribe))?;
        }
        let created = self.view_revision(&spec.selector)?;
        let id = NEXT_SUBSCRIPTION.fetch_add(1, Ordering::Relaxed);
        let sub = Subscription::new(id, spec, delivery);
        let mut messages = Vec::new();
        match since {
            Some(cursor) => {
                let oldest_cursor = self.revision - self.history_count();
                if !(oldest_cursor.max(created)..=self.revision).contains(&cursor) {
                    return Ok((
                        id,
                        vec![Notification {
                            subscription: id,
                            message: Message::ResyncRequired,
                        }],
                    ));
                }
                let start = (cursor - oldest_cursor) as usize;
                for entry in self.history.range(start..) {
                    let changes = sub.changes_for(self.instance, entry);
                    if !changes.is_empty() {
                        messages.push(Message::Delta {
                            revision: entry.revision,
                            changes,
                        });
                    }
                }
            }
            None => {
                let rows = self.snapshot_rows(&sub);
                messages.push(Message::Snapshot {
                    revision: self.revision,
                    rows,
                });
            }
        }
        match sub.index_key() {
            IndexKey::Type(ty) => {
                self.by_type.entry(ty).or_default().insert(&sub);
            }
            IndexKey::Object(identity) => {
                self.by_object.entry(identity).or_default().insert(&sub);
            }
            IndexKey::Group(group) => {
                self.by_group.entry(group).or_default().insert(&sub);
            }
            IndexKey::Events => {
                self.event_subs.insert(id);
            }
        }
        self.subs.insert(id, sub);
        Ok((
            id,
            messages
                .into_iter()
                .map(|message| Notification {
                    subscription: id,
                    message,
                })
                .collect(),
        ))
    }

    /// Interrompe una sottoscrizione. Restituisce `false` se non esiste.
    pub fn unsubscribe(&mut self, id: u64) -> bool {
        let Some(sub) = self.subs.remove(&id) else { return false };
        match sub.index_key() {
            IndexKey::Type(ty) => remove_index(&mut self.by_type, &ty, &sub),
            IndexKey::Object(identity) => remove_index(&mut self.by_object, &identity, &sub),
            IndexKey::Group(group) => remove_index(&mut self.by_group, &group, &sub),
            IndexKey::Events => {
                self.event_subs.remove(&id);
            }
        }
        true
    }
}

fn remove_index<K: std::hash::Hash + Eq>(map: &mut HashMap<K, Watchers>, key: &K, sub: &Subscription) {
    if map.get_mut(key).is_some_and(|set| set.remove(sub)) {
        map.remove(key);
    }
}
