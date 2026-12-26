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

use crate::ast::{Action, ForkStmt, Lifetime, Mode};
use crate::decode;
use crate::error::{Error, Phase, Result};
use crate::exec::{Param, Params, PendingOutput, Tx};
use crate::parser;
use crate::plan::{self, ParamUse, Plan};
use crate::snapshot::{project, ObjectSnapshot};
use crate::store::{RedbStorage, Storage};
use crate::subscription::*;
use crate::term::Term;
use crate::value::{check_name_len, check_value, Group, Identity, Members, Record, Value};

mod actors;
mod hierarchy;
mod ownership;
mod schedule;
pub use ownership::{actor_identity, ACTOR};
mod cache;
pub use actors::{DueWork, Ready};
pub use cache::{CacheCursor, CachePage};
pub use persistence::GroupFlush;
pub use persistence::PendingFlush;
mod after_commit;
mod lazy;
pub mod members;
pub mod memory;
mod metrics;
mod migration;
pub use metrics::Metrics;
mod behavior;
mod watchers;
use watchers::Subscriptions;
mod admission;
pub mod catalog;
mod command;
pub(crate) mod overlay;
mod persistence;
use overlay::BatchOverlay;
use persistence::CommitKind;
pub mod describe;
mod rules;
pub use describe::{EventFields, Info};
mod simulate;
pub use rules::{MAX_CASCADE, MAX_FIRINGS, MAX_RULE_STATEMENTS};
pub use simulate::{run_steps, Fork, Lend, PlannedSchedule, Step};
mod view;
use view::View;
pub(crate) mod views;
pub(crate) mod world;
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
    /// Zero usa redb direttamente, altrimenti soglia del WAL in byte.
    pub wal_checkpoint_bytes: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            log_retention: 256,
            persistent_history: None,
            namespace: None,
            temporal_interval: 100,
            wal_checkpoint_bytes: 0,
        }
    }
}

/// Risultato di un'azione, consegnato solo dopo il commit.
#[derive(Debug, Clone, PartialEq)]
pub enum Output {
    None,
    Value(Value),
    Map(Vec<(String, Value)>),
    /// Oggetti trovati da una query: chiave e campi.
    Rows(Vec<(crate::Key, Arc<crate::value::Fields>)>),
    Ref(Arc<ObjectSnapshot>),
    /// Risposta di `SHOW`.
    Catalog(Vec<Vec<(&'static str, Info)>>),
    /// Risposta di `SIMULATE DO`: i passi e la differenza finale.
    Steps {
        steps: Vec<Step>,
        changes: Vec<Change>,
    },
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
        /// Messaggi che verrebbero accodati: destinatario, nome, ritardo in ms.
        mail: Vec<(Identity, String, i64)>,
        schedules: Vec<PlannedSchedule>,
        /// Sottoscrizioni che riceverebbero una notifica.
        subscriptions: usize,
        /// Stato letto dalla simulazione: `execute` con questa base procede
        /// solo se nulla è cambiato (`Database::check_basis`).
        basis: Basis,
    },
}

/// Oggetti e gruppi letti da una simulazione, con le versioni viste.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Basis {
    pub instance: u64,
    pub epoch: u64,
    pub reads: Vec<(Identity, Option<u64>)>,
    pub groups: Vec<(Group, Vec<Identity>)>,
    pub queries: Vec<members::MemberCheck>,
}

impl Basis {
    pub fn to_bytes(&self) -> Vec<u8> {
        postcard::to_stdvec(self).unwrap_or_default()
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Basis> {
        postcard::from_bytes(bytes).map_err(|_| fail("invalid_param", "invalid simulation basis"))
    }
}

/// Azione eseguita su una vista coerente, in attesa del commit.
#[derive(Debug)]
pub struct PendingCommit {
    params: Params,
    planned: Vec<crate::exec::Planned>,
    epoch: u64,
    reads: Vec<(Identity, Option<u64>)>,
    /// Membri dei gruppi letti (`FOR EACH`, riduzioni): un ingresso o
    /// un'uscita concorrente rende la proposta superata.
    group_reads: Vec<(Group, Vec<Identity>)>,
    /// Query eseguite: anche chi entra o esce dal risultato la rende superata.
    queries: Vec<members::MemberCheck>,
    changes: Vec<Change>,
    deleted: BTreeSet<Identity>,
    mail: Vec<(Identity, String, crate::value::Fields, i64)>,
    jobs: Vec<catalog::Job>,
    events: Vec<Event>,
    output: PendingOutput,
}

/// Richiesta di commit per il group commit: un'azione già proposta sullo
/// stato pubblicato oppure una scrittura in blocco.
pub enum Request {
    Action {
        plan: Arc<Plan>,
        pending: Box<PendingCommit>,
        grants: Grants,
        expected: Option<Basis>,
    },
    Write {
        ops: Vec<WriteOp>,
        relaxed: bool,
        grants: Grants,
    },
}

/// Esito della preparazione di una richiesta in un lotto.
// Valore transitorio sullo stack del leader, mai conservato nella coda.
#[allow(clippy::large_enum_variant)]
pub enum Staging {
    /// Conclusa senza revisione da pubblicare, o fallita.
    Done(Result<Outcome>),
    /// Preparata: il suo esito è il n-esimo di `end_group`.
    Staged(usize),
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

    /// Nei lotti con molti lease evita di scandire tutte le credenziali
    /// per ogni ack e per ogni record modificato. Il caso singolo non alloca.
    fn tokens(&self, requests: usize) -> Tokens<'_> {
        if self.0.len() > 16 && requests > 1 {
            Tokens::Indexed(self.0.iter().map(|(id, token)| (id, token.as_str())).collect())
        } else {
            Tokens::Direct(self)
        }
    }

    fn authorize(&self, actors: &actors::Actors) -> Result<()> {
        self.0.iter().try_for_each(|(id, token)| actors.authorize(id, token))
    }
}

enum Tokens<'a> {
    Direct(&'a Grants),
    Indexed(HashMap<&'a Identity, &'a str>),
}

impl Tokens<'_> {
    fn token(&self, id: &Identity) -> Option<&str> {
        match self {
            Self::Direct(grants) => grants.token(id),
            Self::Indexed(index) => index.get(id).copied(),
        }
    }
}

/// Operazione di [`Database::write`].
#[derive(Debug, Clone)]
pub enum WriteOp {
    /// L'oggetto deve avere questa versione (`None`: non deve esistere).
    Expect(Identity, Option<u64>),
    /// Una lettura per indice, intervallo o tipo deve dare lo stesso risultato.
    Members(Box<members::MemberCheck>),
    /// Inserisce con chiave pari alla revisione assegnata dal leader.
    Append(String, crate::value::Fields),
    /// Crea l'oggetto o ne sostituisce tutti i campi. Gruppi e relazioni restano.
    Put(Identity, crate::value::Fields),
    /// Aggiorna alcuni campi di un oggetto esistente.
    Patch(Identity, crate::value::Fields),
    /// Come `Patch`, rimuovendo anche i campi elencati.
    Revise(Identity, crate::value::Fields, Vec<String>),
    /// Cancella l'oggetto se esiste.
    Delete(Identity),
    /// Accoda un messaggio per un oggetto o un'istanza di attore, consegnato
    /// dopo `delay` ms. Va su disco con il resto del commit.
    Send(Identity, String, crate::value::Fields, i64),
    /// Emette un evento EAL nella transazione corrente.
    Emit(String, crate::value::Fields),
    /// Conferma il messaggio `seq` della mailbox: lo rimuove nello stesso commit
    /// delle altre operazioni. Richiede il lease del destinatario. Un messaggio
    /// già confermato non esiste più (`not_found`): l'effetto non si ripete.
    Ack(Identity, u64),
    /// Pianifica un'azione registrata nello stesso commit delle altre operazioni.
    Schedule(Box<crate::ast::ScheduleDecl>, Params),
    /// Annulla una pianificazione per chiave.
    CancelSchedule(String),
}

/// Effetti raccolti da una transazione, prima della proposta.
struct Effects {
    reads: Vec<(Identity, Option<u64>)>,
    group_reads: Vec<(Group, Vec<Identity>)>,
    queries: Vec<members::MemberCheck>,
    planned: Vec<crate::exec::Planned>,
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
        let queries = tx.take_queries();
        let Tx {
            writes,
            jobs,
            deleted,
            mail,
            planned,
            events,
            output,
            fired,
            ..
        } = tx;
        Effects {
            reads,
            group_reads,
            queries,
            writes,
            jobs,
            deleted,
            mail,
            planned,
            events,
            output,
            fired,
        }
    }
}

/// Esito di un'azione eseguita senza commit.
pub(crate) struct Preview {
    output: Output,
    changes: Vec<Change>,
    events: Vec<Event>,
    edits: Edits,
    deleted: BTreeSet<Identity>,
    fired: Vec<crate::exec::Fired>,
    mail: Vec<(Identity, String, i64)>,
    schedules: Vec<PlannedSchedule>,
    basis: Basis,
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
    groups: HashMap<Group, Members>,
    revision: u64,
    // Successione contigua di commit terminante a `revision`, ricaricabile dal catalogo.
    history: VecDeque<LogEntry>,
    subs: Subscriptions,
    views: views::Views,
    actors: actors::Actors,
    behavior: behavior::Behavior,
    reserved: u64,
    persistence: persistence::Persistence,
    actions: BTreeMap<String, Arc<Plan>>,
    services: BTreeMap<String, (u64, String)>,
    schema_versions: BTreeMap<String, u64>,
    migrations: BTreeMap<u64, (String, String)>,
    jobs: BTreeMap<(u64, u32), Box<catalog::Job>>,
    ready_jobs: BTreeSet<(i64, (u64, u32))>,
    /// Azioni pianificate per chiave e coda (scadenza, -priorità, chiave).
    schedules: BTreeMap<String, Box<catalog::Scheduled>>,
    ephemeral_schedules: HashMap<Identity, BTreeSet<String>>,
    ready_schedules: BTreeSet<(i64, i64, String)>,
    /// Group commit: revisioni preparate ma non ancora pubblicate, in ordine.
    staged: Vec<persistence::Staged>,
    overlay: BatchOverlay,
    forks: std::sync::Mutex<simulate::Forks>,
    /// Lease coinvolte nel lotto in scrittura (oggetti, loro owner, mailbox),
    /// calcolate alla prima `claim` che arriva durante l'fsync.
    inflight_owners: Option<std::collections::HashSet<Identity>>,
    metrics: Metrics,
    /// Byte dell'ultimo frame WAL incompleto, scartati all'apertura.
    wal_discarded: u64,
    /// Cresce a ogni modifica del catalogo (regole, indici, viste, schemi,
    /// politiche): una proposta calcolata con un catalogo diverso si riesegue.
    catalog_epoch: u64,
}

impl Database {
    /// Apre o crea un database redb nel percorso indicato.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Database> {
        Database::with_storage(
            Box::new(RedbStorage::open(options.file_path(path.as_ref())?)?.with_wal(options.wal_checkpoint_bytes)),
            options,
        )
    }

    /// Copia isolata dello stato corrente, solo in RAM: oggetti, gruppi,
    /// indici, regole, azioni e attori. Le azioni eseguite sul fork non
    /// toccano questo database e nulla va su disco. Serve a provare una
    /// sequenza di azioni (strategie, piani) e scartarla.
    pub fn fork(&self) -> Result<Database> {
        self.check_storage()?;
        let objects = self.objects.iter().map(|(id, r)| (id.clone(), r.clone())).collect();
        let catalog = self.fork_catalog()?;
        let storage = crate::store::MemoryStorage::new(self.db_id, self.revision, objects, catalog);
        Database::with_storage(
            Box::new(storage),
            Options {
                persistent_history: Some(false),
                namespace: None,
                ..self.options.clone()
            },
        )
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
            subs: Subscriptions::default(),
            views: views::Views::default(),
            actors: actors::Actors::default(),
            behavior: behavior::Behavior::default(),
            reserved: loaded.reserved.max(loaded.revision),
            persistence: persistence::Persistence::written(loaded.revision),
            actions: BTreeMap::new(),
            services: BTreeMap::new(),
            schema_versions: BTreeMap::new(),
            migrations: BTreeMap::new(),
            jobs: BTreeMap::new(),
            ready_jobs: BTreeSet::new(),
            schedules: BTreeMap::new(),
            ephemeral_schedules: HashMap::new(),
            ready_schedules: BTreeSet::new(),
            staged: Vec::new(),
            overlay: BatchOverlay::default(),
            forks: Default::default(),
            inflight_owners: None,
            metrics: Metrics::default(),
            wal_discarded: loaded.wal_discarded,
            catalog_epoch: 0,
        };
        let mut definitions = db.storage.catalog()?;
        // Prima i default, poi le righe e infine gli indici e gli aggregati.
        definitions.sort_by(|(a, _), (b, _)| {
            (!matches!(a, Slot::LazyFields(..)), a).cmp(&(!matches!(b, Slot::LazyFields(..)), b))
        });
        let split = definitions.partition_point(|(s, _)| matches!(s, Slot::LazyFields(..)));
        for (slot, definition) in definitions.drain(..split) {
            definition.validate_slot(&slot)?;
            db.install(slot, definition);
        }
        for (identity, record) in loaded.objects {
            for g in &record.groups {
                db.groups.entry(g.clone()).or_default().insert(identity.clone());
            }
            db.behavior.index_fields(&identity, None, Some(&record));
            db.views.index(&identity, None, Some(&record));
            db.objects.insert(identity, record);
        }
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
                db.install_program(db.compile_program(&slot, &definition, parser::parse_stored_action)?);
            } else {
                db.install(slot, definition);
            }
        }
        db.views.hierarchy = hierarchy::Hierarchy::build(&db.views.keyed, &db.views.within)?;
        db.views.compile_owners()?;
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

    /// Ultima revisione assegnata: pubblicata più quelle preparate nel lotto.
    pub(super) fn base_revision(&self) -> u64 {
        self.revision + self.staged.len() as u64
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

    /// Record fisico, senza valori virtuali. Per la vista corrente usare row().
    pub fn object(&self, identity: &Identity) -> Option<&Record> {
        self.objects.get(identity)
    }

    pub fn row(&self, id: &Identity) -> Option<std::borrow::Cow<'_, Record>> {
        self.object(id)
            .map(|r| r.with_defaults(self.behavior.defaults.get(id.ty.as_str())))
    }

    /// Lettura puntuale senza prendere il mutex globale dei nomi.
    pub fn lookup_object(&self, ty: &str, key: crate::Key) -> Option<std::borrow::Cow<'_, Record>> {
        self.row(&Identity::new(crate::compact::Name::temporary(ty), key))
    }

    pub fn object_count(&self) -> usize {
        self.objects.len()
    }

    /// Membri di un gruppo, in ordine di identità.
    pub fn members(&self, group: &Group) -> Vec<Identity> {
        Self::collect_ids(self.groups.get(group), None)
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
        if parser::is_show(text) {
            return Ok(self.answer(self.show(text)?));
        }
        if parser::is_simulation(text) {
            let mut fork = self.virtual_fork()?;
            let steps = parser::parse_simulation(text)?;
            let output = run_steps(&mut fork, steps, &params, &Grants::default(), &mut |work| {
                work(self);
                Ok(())
            })?;
            return Ok(self.answer(output));
        }
        if parser::is_fork(text) {
            let output = match parser::parse_fork(text)? {
                ForkStmt::Create(name) => self.create_fork(&name).map(|()| Output::None)?,
                ForkStmt::Drop(name) => self.drop_fork(&name).map(|()| Output::None)?,
                ForkStmt::Run(name, steps) => {
                    let fork = self.named_fork(&name)?;
                    let mut fork = fork.lock().unwrap_or_else(|e| e.into_inner());
                    run_steps(&mut fork, steps, &params, &Grants::default(), &mut |work| {
                        work(self);
                        Ok(())
                    })?
                }
            };
            return Ok(self.answer(output));
        }
        let plan = self.prepare_text(text)?;
        self.execute(&plan, params)
    }

    fn answer(&self, output: Output) -> Outcome {
        Outcome {
            output,
            revision: self.revision,
            committed: false,
            notifications: Vec::new(),
        }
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
        match self.view().propose_with(plan, params, grants, &edits)? {
            Proposal::Done(outcome) => Ok(outcome),
            Proposal::Commit(pending) => self.finish_with(plan, pending, grants, edits),
        }
    }

    pub fn check_basis(&self, basis: &Basis) -> Result<()> {
        self.view().check_basis(basis)
    }

    /// Esegue un'azione sullo stato confermato senza modificarlo.
    ///
    /// Richiede solo `&self`: più azioni possono essere proposte in parallelo
    /// sotto un lock di lettura. Il risultato è definitivo per `VALIDATE`,
    /// `SIMULATE` e per le azioni senza effetti; altrimenti va confermato con
    /// [`Database::finish`] sotto il lock di scrittura.
    pub fn propose(&self, plan: &Plan, params: Params, grants: &Grants) -> Result<Proposal> {
        self.view().propose_with(plan, params, grants, &Edits::new())
    }

    /// Conferma una proposta. Se gli oggetti letti o il catalogo sono cambiati
    /// dopo la proposta, riesegue l'azione sullo stato corrente: il risultato
    /// equivale sempre a un'esecuzione seriale.
    pub fn finish(&mut self, plan: &Plan, pending: PendingCommit, grants: &Grants) -> Result<Outcome> {
        self.finish_with(plan, pending, grants, Edits::new())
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
        self.check_storage()?;
        match self.prepare_write(ops, relaxed, grants)? {
            (Proposal::Done(outcome), _) => Ok(outcome),
            (Proposal::Commit(pending), edits) => self.commit_pending(pending, grants, edits, relaxed),
        }
    }

    /// Esegue le operazioni sullo stato pubblicato e propone il commit, con
    /// le modifiche al catalogo di conferme e pianificazioni.
    fn prepare_write(&mut self, ops: &[WriteOp], _relaxed: bool, grants: &Grants) -> Result<(Proposal, Edits)> {
        self.view().authorize(grants)?;
        let mut edits = Edits::new();
        let mut tokens = None;
        for op in ops {
            match op {
                WriteOp::Ack(id, seq) => {
                    let tokens = tokens.get_or_insert_with(|| grants.tokens(ops.len()));
                    self.view().ack_edits(id, *seq, tokens, &mut edits)?;
                }
                WriteOp::Schedule(decl, params) => {
                    let (slot, def) = self.schedule_edit((**decl).clone(), params.clone())?;
                    edits.insert(slot, Some(def));
                    self.persistence.wake = true;
                }
                WriteOp::Members(check) => self.view().check_members(check)?,
                WriteOp::CancelSchedule(key) => {
                    edits.insert(Slot::Scheduled(key.clone()), None);
                }
                _ => {}
            }
        }
        let params = Params::new();
        let view = self.view();
        let state = view.committed();
        let mut tx = Tx::new(&state, &params);
        tx.apply_batch(ops, self.view().working_revision())?;
        self.view().react(&mut tx)?;
        let effects = Effects::take(tx);
        let proposal = self.view().proposal(effects, Params::new(), &edits)?;
        Ok((proposal, edits))
    }

    /// Esegue `f` sulla vista privata del lotto aperto, che comprende le
    /// revisioni già preparate. Nessun lettore esterno la vede.
    fn in_batch<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        for staged in &self.staged[self.overlay.indexed..] {
            let changes = &staged.entry.changes[..staged.object_count];
            self.overlay
                .extend(changes, &staged.edits, staged.released.iter(), &self.views);
        }
        self.overlay.indexed = self.staged.len();
        self.overlay.active = true;
        let out = f(self);
        self.overlay.active = false;
        out
    }

    /// Valida la richiesta sul prefisso riuscito del lotto. Il prefisso è
    /// indicizzato solo se arriva un'altra richiesta, evitando lavoro nei
    /// lotti singoli. Nessun lettore esterno vede questa vista privata.
    pub fn stage_request(&mut self, request: Request) -> Staging {
        if !self.persistence.accepting() {
            return Staging::Done(Err(fail("invalid_param", "no open group for staging")));
        }
        let before = self.staged.len();
        let wake = self.persistence.wake;
        let result = self.in_batch(|db| db.stage_inner(request));
        match result {
            Err(e) => {
                self.persistence.wake = wake;
                Staging::Done(Err(e))
            }
            Ok(out) if self.staged.len() == before => Staging::Done(Ok(out)),
            Ok(_) => {
                self.inflight_owners = None;
                Staging::Staged(self.staged.len() - 1)
            }
        }
    }

    fn stage_inner(&mut self, request: Request) -> Result<Outcome> {
        match request {
            Request::Action {
                plan,
                pending,
                grants,
                expected,
            } => {
                if let Some(basis) = expected {
                    self.check_basis(&basis)?;
                }
                self.finish_with(&plan, *pending, &grants, Edits::new())
            }
            Request::Write { ops, relaxed, grants } => self.write_with(&ops, relaxed, &grants),
        }
    }

    /// Una nuova `claim` su `target` deve attendere la pubblicazione del lotto
    /// in corso? Sì se il lotto modifica l'oggetto, un oggetto di cui è owner
    /// o la sua mailbox: il nuovo titolare deve leggere lo stato che include
    /// le modifiche autorizzate dal titolare precedente.
    pub fn claim_waits(&mut self, target: &Identity) -> bool {
        if self.staged.is_empty() || !self.persistence.grouping() {
            return false;
        }
        self.prepare_owners();
        self.inflight_owners.as_ref().is_some_and(|set| set.contains(target))
    }

    fn prepare_owners(&mut self) {
        if self.inflight_owners.is_none() {
            let mut set = std::collections::HashSet::new();
            for staged in &self.staged {
                for ch in &staged.entry.changes[..staged.object_count] {
                    set.insert(ch.identity.clone());
                    for r in ch.before.iter().chain(ch.after.iter()) {
                        set.extend(self.views.owner(&ch.identity, r).unwrap_or_default());
                    }
                }
                for slot in staged.edits.keys() {
                    if let Slot::Message(id, _) = slot {
                        set.insert(id.clone());
                    }
                }
            }
            self.inflight_owners = Some(set);
        }
    }

    fn finish_with(&mut self, plan: &Plan, pending: PendingCommit, grants: &Grants, edits: Edits) -> Result<Outcome> {
        let pending = if self.view().is_current(&pending) {
            pending
        } else {
            self.metrics.retries += 1;
            // Conflitto: un altro commit ha cambiato ciò che l'azione ha letto.
            // Sotto il lock di scrittura la nuova esecuzione non può fallire
            // per lo stesso motivo.
            match self.view().propose_with(plan, pending.params, grants, &edits)? {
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
            planned,
            mut changes,
            jobs,
            mut deleted,
            mail,
            events,
            output,
            ..
        } = pending;
        // Lease e riferimenti possono essere cambiati dopo la proposta.
        self.view().authorize(grants)?;
        self.view().check_references(&params)?;
        // Pianificazioni nel catalogo, nello stesso commit delle modifiche.
        if self.view().schedule_edits(planned, &mut edits)? {
            self.persistence.wake = true;
        }
        self.view().schedule_jobs(jobs, &mut edits)?;
        if !changes.is_empty() {
            let rev = self
                .base_revision()
                .checked_add(1)
                .ok_or_else(|| fail("overflow", "revision exhausted"))?;
            self.view().assign_groups(&mut changes, rev)?;
        }
        self.view()
            .build_edits(&changes, &mut deleted, mail, &mut edits, grants)?;
        let committed = !edits.is_empty() || !changes.is_empty() || !events.is_empty();
        let new_rev = self
            .base_revision()
            .checked_add(u64::from(committed))
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        let output = self.view().resolve_output(output, &changes, new_rev, false)?;
        if !committed {
            return Ok(Outcome {
                output,
                revision: self.view().working_revision(),
                committed: false,
                notifications: Vec::new(),
            });
        }
        let result = self.commit_assigned(changes, events, edits, output, CommitKind::transaction(relaxed))?;
        match self.staged.last_mut() {
            // Nel lotto il lease cade solo quando la cancellazione è visibile.
            Some(staged) if self.persistence.grouping() => staged.released.extend(deleted),
            _ => {
                for id in deleted {
                    self.actors.release(&id);
                }
            }
        }
        Ok(result)
    }

    fn install(&mut self, slot: Slot, definition: Definition) {
        match slot {
            Slot::Index(..)
            | Slot::Composite(..)
            | Slot::Dynamic(..)
            | Slot::Aggregate(..)
            | Slot::Keyed(..)
            | Slot::Spatial(..) => self.install_view(slot, definition),
            Slot::World(_) => {
                let world = match definition {
                    Definition::World(world) => world,
                    Definition::WorldPolicy(mut world, p) => {
                        world.persistence = Some(p);
                        world
                    }
                    _ => unreachable!("validated world definition"),
                };
                self.views.worlds.install(world);
                self.persistence.policies.worlds = self.views.worlds.defaults();
            }
            Slot::HistoryMode | Slot::History(_) => {}
            Slot::ViewSince(g) => {
                if let Definition::Version(v) = definition {
                    self.views.created.insert(g, v);
                }
            }
            Slot::Migration(version) => {
                if let Definition::Migration { name, checksum } = definition {
                    self.migrations.insert(version, (name, checksum));
                }
            }
            Slot::LazyFields(ty, rev) => {
                if let Definition::LazyFields(fields) = definition {
                    let since = self.behavior.introduced.entry(ty.clone()).or_default();
                    for name in fields.keys() {
                        since.insert(name.to_string(), rev);
                    }
                    self.behavior.defaults.entry(ty).or_default().extend(fields);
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
            Slot::Event(name) => {
                if let Definition::Event(fields) = definition {
                    self.behavior.events.insert(name, fields);
                }
            }
            Slot::StrictEvents => self.behavior.strict_events = true,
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
            Slot::Scheduled(key) => {
                if let Definition::Scheduled(s) = definition {
                    self.install_schedule(key, s);
                }
            }
            Slot::Actor(name) => {
                let def = match definition {
                    Definition::Actor {
                        family,
                        state,
                        members,
                        mailbox,
                    } => views::ActorDef {
                        family,
                        state,
                        members,
                        mailbox: Some(mailbox),
                        lifetime: None,
                    },
                    Definition::InheritActor {
                        family,
                        state,
                        members,
                        lifetime,
                    } => views::ActorDef {
                        family,
                        state,
                        members,
                        lifetime,
                        mailbox: None,
                    },
                    Definition::Ephemeral {
                        state,
                        members,
                        lifetime_ms,
                    } => views::ActorDef {
                        family: None,
                        state: vec![state],
                        members,
                        mailbox: Some(catalog::Policy::Durable),
                        lifetime: Some(Lifetime::After(lifetime_ms)),
                    },
                    Definition::EventActor {
                        state,
                        members,
                        event,
                        by,
                    } => views::ActorDef {
                        family: None,
                        state: vec![state],
                        members,
                        mailbox: Some(catalog::Policy::Durable),
                        lifetime: Some(Lifetime::Until { event, by }),
                    },
                    _ => unreachable!("validated actor definition"),
                };
                if let Some(Lifetime::Until { event, by }) = &def.lifetime {
                    self.actors
                        .event_families
                        .entry(event.clone())
                        .or_default()
                        .push((by.clone(), def.state[0].clone()));
                }
                if def.lifetime.is_some() {
                    self.actors.ephemeral_by_type.insert(def.state[0].clone(), name.clone());
                }
                self.views.actors.insert(name, def);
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
        let new_rev = self
            .base_revision()
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        self.view().assign_groups(&mut changes, new_rev)?;
        self.commit_assigned(changes, events, edits, output, kind)
    }

    fn commit_assigned(
        &mut self,
        changes: Vec<Change>,
        events: Vec<Event>,
        edits: Edits,
        output: Output,
        kind: CommitKind,
    ) -> Result<Outcome> {
        let staged = self.stage(changes, events, edits, output, kind)?;
        if self.persistence.grouping() {
            self.staged.push(staged);
            return Ok(Outcome {
                output: Output::None,
                revision: self.base_revision(),
                committed: true,
                notifications: Vec::new(),
            });
        }
        Ok(self.publish(staged))
    }

    /// Verifiche, revisione e persistenza: nulla diventa visibile. In un lotto
    /// la scrittura su disco si accumula e la revisione resta da pubblicare.
    fn stage(
        &mut self,
        changes: Vec<Change>,
        events: Vec<Event>,
        edits: Edits,
        output: Output,
        kind: CommitKind,
    ) -> Result<persistence::Staged> {
        if self.persistence.grouping() && !self.overlay.active {
            return Err(fail("invalid_param", "use stage_request while a batch is open"));
        }
        let started = std::time::Instant::now();
        let new_rev = self
            .base_revision()
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        if !matches!(kind, CommitKind::Sample) {
            // migrate ha già verificato lo schema sostitutivo su tutti i record.
            if !edits.keys().any(|s| matches!(s, Slot::Schema(_))) {
                self.behavior.check(&changes)?;
            }
            self.views.check_overlay(&changes, self.view().overlay)?;
        }
        let object_count = changes.len();
        let mut entry = LogEntry {
            revision: new_rev,
            changes,
            events,
        };
        // Il replay persistente comprende anche le righe degli aggregati.
        let derived = self.persistent_history() && self.views.has_totals();
        let mark = self.views.savepoint();
        if derived {
            self.views.reduce_changes(&mut entry, true);
        }
        let io = std::time::Instant::now();
        if let Err(e) = self.persist(&entry, object_count, &edits, kind) {
            if derived {
                self.views.rollback(mark);
            }
            return Err(e);
        }
        self.metrics.persistence_us += io.elapsed().as_micros() as u64;
        Ok(persistence::Staged {
            entry,
            object_count,
            edits,
            output,
            derived,
            started,
            released: Vec::new(),
        })
    }

    /// Rende visibile una revisione preparata: catalogo, oggetti, gruppi,
    /// indici, aggregati, storico e notifiche.
    fn publish(&mut self, staged: persistence::Staged) -> Outcome {
        let persistence::Staged {
            mut entry,
            object_count,
            edits,
            output,
            derived,
            started,
            released,
        } = staged;
        let forks = self.forks.get_mut().unwrap_or_else(|e| e.into_inner());
        forks.record(&entry.changes[..object_count]);
        let new_rev = entry.revision;
        let publish_started = std::time::Instant::now();
        if edits.keys().any(overlay::changes_epoch) {
            self.catalog_epoch += 1;
        }
        self.revision = new_rev;
        for (slot, value) in edits {
            if matches!(slot, Slot::Expires(_)) && value.is_some() {
                self.persistence.wake = true;
            }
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
            // Un solo segnale dopo il commit. Un ack può scoprire un
            // messaggio successivo, anche se la consegna è differita.
            if let Slot::Message(id, _) = &slot {
                self.persistence.wake |= value.is_some() || self.actors.queues.contains_key(id);
            }
            if let (Slot::Within(name), None) = (&slot, &value) {
                self.views.within.remove(name);
            }
            if let (Slot::Scheduled(key), None) = (&slot, &value) {
                self.uninstall_schedule(key);
            }
            if let Some(def) = value {
                self.install(slot, def);
            }
        }
        for ch in &entry.changes[..object_count] {
            self.behavior
                .index_fields(&ch.identity, ch.before.as_ref(), ch.after.as_ref());
            self.views.index(&ch.identity, ch.before.as_ref(), ch.after.as_ref());
            if let Some(before) = &ch.before {
                for g in &before.groups {
                    if ch.after.as_ref().is_some_and(|r| r.groups.contains(g)) {
                        continue;
                    }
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
                    for g in &after.groups {
                        if ch.before.as_ref().is_some_and(|r| r.groups.contains(g)) {
                            continue;
                        }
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
            self.views.reduce_changes(&mut entry, false);
        }
        // Il lotto è tutto preparato: da qui le righe pubblicate sono la base.
        self.views.clear_staged();
        self.views
            .publish_totals(&entry.changes[object_count..], &mut self.groups);
        let targets = self.subs.route(&entry);
        self.subs.update(&targets);
        let notifications = self
            .subs
            .notifications(self.instance, &entry, &targets, &|id| self.row(id));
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
        for id in released {
            self.actors.release(&id);
        }
        self.metrics.publish_us += publish_started.elapsed().as_micros() as u64;
        Outcome {
            output,
            revision: new_rev,
            committed: true,
            notifications,
        }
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
                (ParamUse::Value | ParamUse::Any, Some(Param::Value(v))) => check_value(v)?,
                (ParamUse::Object | ParamUse::Any, Some(Param::Record(_))) => {}
                (ParamUse::Object | ParamUse::Any, Some(Param::Object(identity))) => {
                    check_name_len(&identity.ty, "type name")?
                }
                (ParamUse::Object | ParamUse::Any, Some(Param::Ref(snapshot))) => {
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
            if !spec.related_field(x_field) {
                if let Some(ids) = self.views.between(ty, x_field, x - radius, x + radius) {
                    return ids;
                }
            }
        }
        let ty = match spec.selector.base() {
            Selector::Group { ty, .. } => ty.as_deref(),
            _ => None,
        };
        Self::collect_ids(self.candidate_set(spec), ty)
    }

    /// Le identità sono già ordinate per (tipo, chiave) nella cella o nel
    /// mondo. Una lettura tipizzata visita solo il tratto di quel tipo.
    fn collect_ids(ids: Option<&Members>, ty: Option<&str>) -> Vec<Identity> {
        let Some(ids) = ids else { return Vec::new() };
        match ty {
            Some(ty) => {
                use std::ops::Bound::{Included, Unbounded};
                let first = Identity::new(crate::compact::Name::temporary(ty), crate::Key::Int(i64::MIN));
                ids.range(Included(&first), Unbounded)
                    .take_while(|id| id.ty == ty)
                    .cloned()
                    .collect()
            }
            None => ids.iter().cloned().collect(),
        }
    }

    // Insieme ordinato, condiviso con il cursore ETS senza copiare tutte le chiavi.
    fn candidate_set(&self, spec: &WatchSpec) -> Option<&Members> {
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
        if let (Some(ty), Some((field, value))) = (typed, spec.local_filter()) {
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
            let record = self
                .row(&id)
                .or_else(|| self.views.rows.get(&id).map(std::borrow::Cow::Borrowed))?;
            let record = sub.augment(record, &|id| self.row(id));
            sub.visible(&id, &record).then(|| {
                let payload = sub.payload(self.instance, self.revision, &id, &record);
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
        self.check_storage()?;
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
        let created = self
            .view_revision(&spec.selector)?
            .max(self.behavior.defaults_since(&spec));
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
                    let changes = sub.changes_for(self.instance, entry, &|id| self.row(id));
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
        self.register(sub);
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
        self.subs.remove(id)
    }
}

impl<'a> View<'a> {
    fn working_row(&self, id: &Identity) -> Option<std::borrow::Cow<'_, Record>> {
        self.working_object(id)
            .map(|r| r.with_defaults(self.behavior.defaults.get(id.ty.as_str())))
    }

    fn propose_with(&self, plan: &Plan, params: Params, grants: &Grants, edits: &Edits) -> Result<Proposal> {
        self.check_storage()?;
        self.authorize(grants)?;
        if plan.instance != self.instance {
            return Err(Error::new(
                "foreign_plan",
                Phase::Validate,
                "the plan was prepared by another instance",
            ));
        }
        if plan.action.mode == Mode::Simulate {
            let mut seen = self.preview(plan, params, grants, edits)?;
            let entry = LogEntry {
                revision: self.working_revision() + 1,
                changes: std::mem::take(&mut seen.changes),
                events: std::mem::take(&mut seen.events),
            };
            let db = self.database();
            let subscriptions = self
                .subs
                .notifications(self.instance, &entry, &self.subs.route(&entry), &|id| db.row(id))
                .len();
            return Ok(Proposal::Done(Outcome {
                output: Output::Simulation {
                    result: Box::new(seen.output),
                    changes: entry.changes,
                    events: entry.events,
                    fired: seen.fired,
                    mail: seen.mail,
                    schedules: seen.schedules,
                    subscriptions,
                    basis: seen.basis,
                },
                revision: self.working_revision(),
                committed: false,
                notifications: Vec::new(),
            }));
        }
        let mode = plan.action.mode;
        self.check_params(plan, &params, mode != Mode::Validate)?;
        if mode == Mode::Validate {
            return Ok(Proposal::Done(Outcome {
                output: Output::Validation {
                    params: plan.params.iter().map(|(k, v)| (k.clone(), *v)).collect(),
                },
                revision: self.working_revision(),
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
        self.proposal(effects, params, edits)
    }

    /// Differenze fra lo stato visto e le scritture della transazione.
    fn differences(&self, writes: BTreeMap<Identity, Option<Record>>, deleted: &BTreeSet<Identity>) -> Vec<Change> {
        let mut changes = Vec::new();
        for (identity, after) in writes {
            let before = self.working_row(&identity);
            // Un oggetto cancellato e ricreato è un oggetto nuovo: riceve una
            // versione nuova, così i riferimenti precedenti non valgono più.
            let recreated = deleted.contains(&identity);
            let same = match (before.as_deref(), &after) {
                (Some(b), Some(a)) => !recreated && b.same_content(a),
                (None, None) => true,
                _ => false,
            };
            if !same {
                changes.push(Change {
                    identity,
                    before: before.map(|r| r.into_owned()),
                    after,
                });
            }
        }
        changes
    }

    /// Esegue un'azione fino a un passo dal commit: ogni controllo e ogni
    /// effetto, senza conservare nulla.
    pub(super) fn preview(&self, plan: &Plan, params: Params, grants: &Grants, edits: &Edits) -> Result<Preview> {
        self.authorize(grants)?;
        self.check_params(plan, &params, true)?;
        self.check_references(&params)?;
        let state = self.committed();
        let mut tx = Tx::new(&state, &params);
        tx.scans = self.scans;
        tx.run(&plan.action)?;
        self.react(&mut tx)?;
        let Effects {
            reads,
            group_reads,
            queries,
            planned,
            writes,
            jobs,
            mut deleted,
            mail,
            events,
            output,
            fired,
        } = Effects::take(tx);
        let mut changes = self.differences(writes, &deleted);
        let next = self
            .working_revision()
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "revision exhausted"))?;
        if !changes.is_empty() {
            self.assign_groups(&mut changes, next)?;
        }
        let mut edits = edits.clone();
        let sent = mail
            .iter()
            .map(|(id, name, _, delay)| (id.clone(), name.clone(), *delay))
            .collect();
        let schedules = PlannedSchedule::list(&planned);
        self.schedule_edits(planned, &mut edits)?;
        self.build_edits(&changes, &mut deleted, mail, &mut edits, grants)?;
        self.schedule_jobs(jobs, &mut edits)?;
        self.validate_persistence(&changes, &edits)?;
        self.views.check_overlay(&changes, self.overlay)?;
        self.behavior.check(&changes)?;
        let output = self.resolve_output(output, &changes, next, true)?;
        Ok(Preview {
            output,
            changes,
            events,
            edits,
            deleted,
            fired,
            mail: sent,
            schedules,
            basis: Basis {
                instance: self.instance,
                epoch: self.working_epoch(),
                reads,
                groups: group_reads,
                queries,
            },
        })
    }

    /// Trasforma gli effetti di una transazione in una proposta di commit.
    /// Conserva soltanto le scritture esplicite: i figli possono essere
    /// cambiati da altre transazioni prima di finish().
    fn proposal(&self, effects: Effects, params: Params, edits: &Edits) -> Result<Proposal> {
        let Effects {
            reads,
            group_reads,
            queries,
            planned,
            writes,
            jobs,
            deleted,
            mail,
            events,
            output,
            ..
        } = effects;
        let changes = self.differences(writes, &deleted);
        if changes.is_empty()
            && events.is_empty()
            && mail.is_empty()
            && edits.is_empty()
            && jobs.is_empty()
            && planned.is_empty()
        {
            let output = self.resolve_output(output, &[], self.working_revision(), false)?;
            return Ok(Proposal::Done(Outcome {
                output,
                revision: self.working_revision(),
                committed: false,
                notifications: Vec::new(),
            }));
        }
        Ok(Proposal::Commit(PendingCommit {
            params,
            planned,
            epoch: self.working_epoch(),
            jobs,
            reads,
            group_reads,
            queries,
            changes,
            deleted,
            mail,
            events,
            output,
        }))
    }

    /// Esito di una simulazione ancora valido: stesso catalogo e stesse
    /// versioni degli oggetti e dei gruppi letti. Altrimenti `stale_simulation`.
    pub fn check_basis(&self, basis: &Basis) -> Result<()> {
        let current = basis.instance == self.instance
            && basis.epoch == self.working_epoch()
            && basis
                .reads
                .iter()
                .all(|(id, version)| self.working_object(id).map(|r| r.version) == *version)
            && basis.groups.iter().all(|(group, seen)| self.same_group(group, seen))
            && basis.queries.iter().all(|query| self.check_members(query).is_ok());
        if current {
            Ok(())
        } else {
            Err(fail("stale_simulation", "the state read by the simulation has changed"))
        }
    }

    /// La proposta è stata calcolata sullo stato attuale?
    fn is_current(&self, pending: &PendingCommit) -> bool {
        pending.epoch == self.working_epoch()
            && pending
                .reads
                .iter()
                .all(|(id, version)| self.working_object(id).map(|r| r.version) == *version)
            && pending
                .group_reads
                .iter()
                .all(|(group, seen)| self.same_group(group, seen))
            && pending.queries.iter().all(|query| self.check_members(query).is_ok())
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
            let current = self.working_object(&snapshot.identity).map(|r| r.version);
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
            PendingOutput::Rows(rows) => Output::Rows(rows),
            PendingOutput::Ref { identity, fields } => {
                let record = match changes.iter().find(|c| c.identity == identity) {
                    Some(ch) => ch.after.as_ref().map(std::borrow::Cow::Borrowed),
                    None => self.working_row(&identity),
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
                        &record,
                        fields.as_deref(),
                    )))
                }
            }
        })
    }

    /// Ritira lo stato e la mailbox insieme. Rispettare sia le sostituzioni
    /// di schedule per chiave che le revisioni precedenti del lotto.
    fn cleanup_deleted(&self, deleted: &BTreeSet<Identity>, edits: &mut Edits) {
        if deleted.is_empty() {
            return;
        }
        edits.retain(
            |slot, value| !matches!(slot, Slot::Message(owner, _) if value.is_some() && deleted.contains(owner)),
        );
        let overlay = self.overlay;
        for id in deleted {
            self.actors.cleanup(id, edits);
            if let Some(keys) = self.ephemeral_schedules.get(id) {
                for key in keys {
                    let slot = Slot::Scheduled(key.clone());
                    if !overlay.is_some_and(|o| o.catalog.contains_key(&slot)) {
                        edits.entry(slot).or_insert(None);
                    }
                }
            }
        }
        if let Some(overlay) = overlay {
            for (slot, def) in &overlay.catalog {
                let remove = match (slot, def) {
                    (Slot::Message(id, _) | Slot::Temporal(id, _) | Slot::Expires(id), _) => deleted.contains(id),
                    (_, Some(Definition::Scheduled(s))) => {
                        deleted.contains(&s.target) && self.ephemeral(&s.target).is_some()
                    }
                    _ => false,
                };
                if remove {
                    edits.entry(slot.clone()).or_insert(None);
                }
            }
        }
    }

    /// Lease, timer, messaggi da rimuovere o accodare per le modifiche.
    fn build_edits(
        &self,
        changes: &[Change],
        deleted: &mut BTreeSet<Identity>,
        mail: Vec<(Identity, String, crate::value::Fields, i64)>,
        edits: &mut Edits,
        grants: &Grants,
    ) -> Result<()> {
        let now = actors::now();
        let check_instances = !mail.is_empty() || edits.keys().any(|slot| matches!(slot, Slot::Scheduled(_)));
        let mut instances = BTreeMap::new();
        let tokens = grants.tokens(changes.len());
        for ch in changes {
            self.guard_change(ch, &tokens)?;
            let id = &ch.identity;
            let removed = deleted.contains(id);
            if !removed {
                self.actors.overrides(ch, edits);
            }
            if removed || ch.before.is_none() {
                if let Some((actor, lifetime)) = self.ephemeral(id) {
                    if removed {
                        deleted.insert(actor);
                    }
                    match lifetime {
                        Lifetime::Until { .. } if check_instances => {
                            instances.insert(id.clone(), ch.after.is_some());
                        }
                        Lifetime::After(ms) if ch.after.is_some() => {
                            let at = now.checked_add(*ms).ok_or_else(|| fail("overflow", "actor lifetime"))?;
                            edits.insert(Slot::Expires(id.clone()), Some(Definition::Expires(at)));
                        }
                        _ => {}
                    }
                }
            }
        }
        self.cleanup_deleted(deleted, edits);
        let mut seq = self.message_sequence();
        for (slot, value) in edits.iter() {
            match (slot, value) {
                (Slot::Message(_, n), Some(_)) => seq = seq.max(*n),
                (_, Some(Definition::Scheduled(s))) => {
                    if let Some((actor, _)) = self.ephemeral(&s.target) {
                        self.check_recipient(&actor, edits, &instances)?;
                    }
                }
                _ => {}
            }
        }
        for (id, ..) in &mail {
            self.check_recipient(id, edits, &instances)?;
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
            defaults: &self.behavior.defaults,
            schemas: &self.behavior.schemas,
            events: &self.behavior.events,
            strict_events: self.behavior.strict_events,
            actions: &self.actions,
            overlay: self.overlay,
            groups: &self.groups,
            views: &self.views,
            revision: self.working_revision(),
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
        self.views.hierarchy.propagate(self, changes, new_rev)
    }
}
