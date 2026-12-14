# Modifiche

## In sviluppo

- **Storico persistente.** `persistent_history: true` conserva su redb la
  finestra di commit, eventi e delta delle viste. `since` e `at/3` riprendono
  dalla finestra contigua anche al riavvio. La modalità predefinita resta RAM.
- **Schemi e indici.** `schema/2` e `migrate_schema/5` gestiscono versioni,
  rinomina, rimozione, valori predefiniti e conversione con rollback atomico.
  `index` e `lookup` accettano chiavi composte. `range/6` interroga gli indici
  ordinati con estremi inclusivi o esclusivi.
- **Regole AFTER COMMIT.** Una coda persistente conserva i binding del
  trigger e il sorgente. Il worker OTP esegue il lavoro in un commit successivo.
  `after_commit_jobs/1` espone anche i fallimenti dopo tre tentativi.
- **Prestazioni.** `metrics/1` e `diagnostics/1` riportano contatori,
  tempi, percentili e code dell'istanza.
- **Dizionari e isolamento.** `define_service/4` accetta `persist: true`.
  `open/2` e `restore/3` isolano ogni `namespace` in un proprio file.
- **Verifica e compressione.** `verify_backup/1` controlla il backup senza
  ripristinarlo. `backup/3` supporta `compression: :gzip`, riconosciuta
  automaticamente alla verifica e al ripristino.
- **Compatibilità.** Per costruire `Options` in Rust usare
  `..Options::default()` per i nuovi campi. Un file che usa le nuove
  definizioni del catalogo richiede una versione del motore che le conosca.

- **Backup e ripristino.** `EntiaDB.backup/2` rende durevoli le scritture
  buffered, fissa una revisione e copia oggetti e catalogo in un nuovo file
  redb mentre i commit proseguono. `EntiaDB.restore/2` e `restore/3`
  verificano il backup in sola lettura e aprono una copia indipendente.
  Entrambe le operazioni rifiutano destinazioni esistenti. Nel core Rust
  sono disponibili `Database::backup`, `Database::begin_backup` e
  `Database::restore`.
- **Esecuzione parallela.** Le azioni su uno stesso database si eseguono in
  parallelo sotto un `RwLock` di lettura, con controllo ottimistico:
  `Database::propose` registra gli oggetti letti con la versione, e
  `Database::finish` conferma oppure riesegue sotto il lock di scrittura se
  oggetti letti o catalogo sono cambiati. Nessun aggiornamento perso, risultato
  sempre equivalente a un'esecuzione seriale. Azioni di sola lettura,
  `VALIDATE` e `SIMULATE` non prendono mai il lock di scrittura. Con 16
  processi Elixir le letture EAL passano da circa 175.000 a 369.000 op/s; le
  scritture restano seriali al commit.
- **Listener paralleli e condivisi.** Le sottoscrizioni con la stessa
  specifica e modalità ricevono un solo payload calcolato per commit; le
  viste distinte si calcolano in parallelo con Rayon, e così le proiezioni
  degli snapshot grandi. Un commit osservato da 2.000 sottoscrizioni `:binary`
  identiche su un campo da 64 KiB passa da 5,3 s a 7 ms.
- **API Rust.** `Storage` richiede `Send + Sync`; nuovi `Database::propose`,
  `Database::finish`, `Database::needs_advance` e i tipi `Proposal` e
  `PendingCommit`.

- **Regole EAL.** `DEFINE RULE nome ON trigger [AS $alias] [WHERE filtro]
  DO … END` e `DROP RULE nome`, inviate con `EntiaDB.execute/3`. Trigger
  disponibili: `EVENT`, `CREATE`, `DELETE`, `CHANGE`, `WHEN` (fronte),
  `ENTER`/`EXIT` su gruppi e gruppi dinamici, `MOVE`, `LINK`/`UNLINK`. Le
  regole scattano nella stessa transazione e nella stessa revisione
  dell'azione, fino al punto fisso. `WHERE` filtra; un errore o un `REQUIRE`
  falso nel corpo annulla tutto. La cascata è limitata a 8 livelli. Le regole
  sono salvate nel catalogo e ricompilate alla riapertura. `SIMULATE`
  restituisce `fired`; `EntiaDB.rules/1` le elenca. Dettagli in
  `docs/reazioni.md`.
- **API Rust.** `Output::Simulation` ha il campo `fired`, `Param` la variante
  `Record` e `Database` i metodi `catalog_text` e `rules`.

- **Campi temporali senza flusso di commit.** Il timer in background campiona
  i campi temporali al più ogni `temporal_interval` millisecondi (opzione di
  `EntiaDB.open/2`, predefinita 100) e raggruppa tutti i campi dovuti in un
  commit. Con passo di 1 ms e un osservatore i commit scendono da 251 a 5 in
  500 ms, e lo storico in RAM non viene più consumato dai campionamenti. Le
  operazioni esplicite campionano ancora l'istante esatto, anche subito dopo
  una riapertura.
- **Processo dei timer a vita limitata.** `EntiaDB.Runtime` termina quando
  non ha lease né scadenze, quindi non tiene viva un'istanza abbandonata. Il
  lavoro successivo avvia un nuovo processo. Una chiamata che incontra il
  processo mentre termina viene ripetuta una volta.
- **Consegna fuori dal lock del database.** Codifica e invio delle notifiche
  avvengono dopo il rilascio del lock, con un lock di consegna che preserva
  l'ordine delle revisioni (`Session` nella NIF). Anche in caso di errore i
  messaggi già accodati partono al termine dell'operazione.
- **API Rust.** `Options` ha il campo `temporal_interval`: chi costruisce le
  opzioni esplicitamente aggiunge `..Options::default()`.

- **Memoria residente compatta.** I nomi di tipi, campi e gruppi sono
  internati (`entia_db_core::compact::Name`). Le stringhe brevi di valori e
  chiavi di gruppo, fino a 32 byte, sono condivise. I campi sono un vettore
  ordinato (`Fields`) e le appartenenze un altro (`Groups`), al posto di
  `BTreeMap` e `BTreeSet`. `Value::Str` e `Key::Str` contengono `Arc<str>`.
  Con 100.000 oggetti (5 campi, 2 gruppi) la memoria scende da 1.730 a
  732 byte per oggetto. Lo storico pieno accanto a un campo da 64 KB scende
  da 16,3 MiB a 0,19 MiB, perché le voci non copiano più il testo. Il formato
  su disco non cambia. Misura riproducibile con
  `cargo run --release -p entia_db_core --example memory`, regressione in
  `tests/memory.rs`.
- **ETF compresso.** Le proiezioni `:binary` sopra i 512 byte usano il
  formato compresso di `term_to_binary(term, [:compressed])`, decodificato in
  modo trasparente da `binary_to_term/1`. La versione compressa si usa solo se
  è più piccola.
- **ETS `:compressed`.** La cache delle sottoscrizioni e il registro dei
  servizi usano tabelle compresse: −49 % su 10.000 righe di cache.
- **Correzioni.** Gli argomenti non validi di `subscribe`, `members`,
  `group`, `aggregate`, `snapshot`, `temporal`, `send`, `when_changed`,
  `subscribe_relations`, `join` e `leave` restituiscono
  `{:error, %EntiaDB.Error{}}` invece di sollevare eccezioni. La cache ETS
  ricarica la vista invece di terminare se riceve una modifica per una riga
  assente, e non attende più lo snapshot senza limite di tempo.
- **Test.** `test/features_test.exs` copre ogni estensione: indici e
  unicità, gruppi dinamici, intersezioni, aggregati, relazioni, regioni,
  TTL, campi temporali, time travel, mailbox e lease, reazioni, azioni
  registrate, ETF, cache, backpressure e modalità di persistenza.
  `tests/compact.rs` verifica i tipi compatti contro le collezioni standard,
  byte per byte. `tests/history.rs` ora prevede la tabella `catalog`.

- **Dizionari di servizio.** `EntiaDB.define_service/3` registra le azioni
  di un servizio. Ogni azione ha testo EAL o AST, frasi con slot, parametri
  di contesto ed esempi. Dalla stessa definizione nascono il piano preparato
  e il dizionario restituito da `EntiaDB.dictionary/2`, con le chiavi di
  `SpectreKinetic.Dictionary`. `EntiaDB.Service.resolve/3` converte un
  comando testuale o una richiesta strutturata `{action_id, slot}` nella
  stessa `EntiaDB.Service.Request`. `EntiaDB.Service.execute/4` la esegue
  con il contesto del servizio. I servizi appartengono all'istanza aperta e
  non sono persistenti.

- **Storico circolare in RAM.** `EntiaDB.open/2` accetta `history: N`,
  con 256 commit per impostazione predefinita e zero per disattivare
  il replay. `log_retention` rimane un alias. `EntiaDB.info/1` espone
  `history_capacity` e `history_count`. I cursori che richiedono dati
  scaduti o persi alla chiusura ricevono `resync_required`.
- **Formato redb v2.** Alla prima apertura di un file v1, una transazione
  rimuove la tabella `log` e il metadato `log_start` mantenendo oggetti,
  appartenenze, revisione e identità. Il formato v2 richiede la nuova
  versione del motore. Effettuare una copia prima della migrazione se
  occorre conservare il vecchio registro o tornare al formato v1.
- **Backend Rust.** `Storage::commit` riceve revisione e modifiche.
  `Storage::read_log` e `Loaded::log_start` sono rimossi. I backend
  salvano unicamente lo stato finale e la revisione.

## 0.1.1

Correzioni di consistenza emerse dalla revisione della 0.1.0.

- **Ricreazione nella stessa transazione.** `DELETE` seguito da `CREATE`
  dello stesso ID nello stesso blocco produce sempre un commit e una versione
  nuova, anche con dati identici. Prima un vecchio riferimento poteva ancora
  scrivere sull'oggetto ricreato.
- **Semantica dei riferimenti in EAL.** Ogni `ObjectRef` passato a un'azione
  afferma la versione osservata, anche in sola lettura. Prima `RETURN $s.fuel`
  con un riferimento superato leggeva lo stato corrente. Ora fallisce con
  `revision_conflict`. Per lo stato corrente si passa l'identità con
  `EntiaDB.Ref.identity/1`.
- **`WATCH EVENTS`.** `WHERE`, `RETURN`/`fields` e `ON` vengono rifiutati con
  `invalid_selector`. Prima erano accettati e poi ignorati.
- **Confronti fra interi e float.** Il confronto è esatto anche oltre 2^53:
  `9007199254740993 = 9007199254740992.0` ora è falso.
- **`SIMULATE`.** `before` e `after` sono mappe con `fields`, `groups` e
  `version`. Prima le appartenenze ai gruppi andavano perse.
- **Scheduler.** `prepare` non acquisisce il lock del database. `unsubscribe`
  gira su uno scheduler dirty. Il callback di morte del sottoscrittore non
  attende un commit in corso.
- **Versione minima di Rust: 1.91.** Quella dichiarata prima, 1.82, non
  compilava le dipendenze.
- Nuovi test di regressione per ciascun punto e due test di concorrenza:
  32 processi sullo stesso riferimento, 100 aggiornamenti concorrenti con
  delta in ordine.

## 0.1.0

Prima versione: linguaggio EAL in testo, AST e piano preparato, transazioni
atomiche, persistenza redb, gruppi multipli, riferimenti immutabili e
sottoscrizioni con snapshot, delta e ripresa dal registro.
