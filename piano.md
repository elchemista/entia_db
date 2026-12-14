# Piano di sviluppo di EntiaDB

**Stato** · Prima versione implementata. Le caselle segnate sono coperte da
test Cargo o ExUnit. Le note in corsivo indicano cosa manca nelle voci aperte.

Il primo traguardo è un database embedded a nodo singolo. Elixir invia a Rust
un'azione composta, passa gli oggetti per riferimento e riceve solo il risultato
richiesto. In parallelo, un osservatore deve poter ricostruire dai delta la
stessa vista che otterrebbe rileggendo il gruppo alla medesima revisione.

Due documenti precisano i contratti da verificare in P0.

- [Entia Action Language](docs/azioni.md) descrive il linguaggio proposto,
  l'AST strutturato, i piani preparati e il caso Atlas.
- [Riferimenti e consegna dei dati](docs/riferimenti.md) descrive le sei
  operazioni native, la durata degli snapshot e le modalità di consegna.

## 1. Modello e responsabilità

| Primitiva | Contratto proposto |
| --- | --- |
| **Object** | Identità stabile data da tipo e ID all'interno di un database. Due tipi possono usare lo stesso ID. |
| **State** | Mappa di campi con la revisione dell'ultima modifica dell'oggetto. Un campo assente è distinto da un campo con valore nullo. |
| **Membership** | Coppia univoca fra oggetto e gruppo. Una flotta può appartenere a più gruppi senza duplicare lo stato. |
| **Relation** | Arco diretto e tipizzato fra due identità, interrogabile in entrambe le direzioni. Previsto in P1. |
| **Event** | Modifica osservabile prodotta da un commit. Una revisione può includere modifiche a più oggetti. |

Il **core Rust** interpreterà istruzioni tipizzate e avrà un solo punto di
commit per istanza. Controllerà identità, vincoli e revisioni,
aggiornerà i dati e calcolerà le modifiche
da pubblicare. La prima versione privilegerà un ordine di commit semplice
da verificare. Le letture useranno viste consistenti.

La **NIF Rustler** esporrà risorse opache per database, piani preparati,
snapshot di oggetti e sottoscrizioni.
Convaliderà i termini in ingresso e tradurrà gli errori in risultati Elixir.
Le operazioni con I/O o durata imprevedibile dovranno usare worker nativi
o scheduler dirty appropriati. I nomi forniti dagli utenti resteranno dati,
senza creare nuovi atomi nella BEAM.

**Elixir e OTP** gestiranno API, supervisione, monitoraggio, consegna dei
messaggi ed eventuali proiezioni ETS. Le applicazioni manterranno
l'orchestrazione e gli effetti esterni. Le trasformazioni locali dichiarate
nel linguaggio verranno eseguite dal core, testabile con Cargo da solo.

## 2. P0 · Primo rilascio

Ogni fase ha una prova di accettazione. L'ordine permette di verificare il
confine Rustler prima di costruire il motore completo.

### 0.1 · Prima prova dei riferimenti con Mix, Rustler e Cargo

- [x] Creare il progetto Mix `:entia_db` con modulo pubblico `EntiaDB` e
  modulo interno `EntiaDB.Native`. Creare le crate `entia_db_core` e
  `entia_db_nif`. Solo la seconda dipenderà da Rustler.
- [x] Definire i tipi supportati per ID, chiavi e valori, i limiti di
  dimensione e gli errori pubblici. Stabilire la matrice di versioni supportate.
  *ID e chiavi: interi a 64 bit o stringhe. Valori: `nil`, booleani, interi,
  float finiti, stringhe. Limiti in `value.rs`, codici in `error.rs`, versioni
  provate nel README. Una matrice CI su più versioni resta da allestire.*
- [x] Limitare l'interfaccia nativa a `open`, `prepare`, `execute`, `subscribe`,
  `unsubscribe` e `close`. Realizzare per prima una prova con una risorsa
  immutabile che due processi possono condividere e leggere per proiezione.
- [ ] Provare da ExUnit la chiusura, la morte di un processo, input errati
  e un binary ancora in uso dopo la chiusura. Verificare che la memoria
  nativa torni disponibile dopo il rilascio dell'ultimo riferimento.
  *Fatto tranne la misura della memoria nativa liberata.*

### 0.2 · Identità e persistenza

- [x] Valutare per primo redb con una prova di commit atomico e riapertura.
  Tenere Fjall come alternativa se emergono limiti misurabili. Scegliere
  un solo backend per P0 e documentare formato su disco e versione.
  *Scelto redb 5 dietro il trait `Storage`. Il formato è descritto in
  `store.rs`. Il confronto misurato con Fjall resta da fare.*
- [x] Implementare creazione, lettura, modifica parziale, rimozione di campi
  e cancellazione. Distinguere oggetto assente, ID duplicato e conflitto
  di revisione. Partire dalla modalità `durable`.
- [x] Riaprire il database dopo chiusura regolare e arresto improvviso.
  Verificare che le scritture confermate siano integre e che cancellare e
  ricreare lo stesso ID non renda valida una vecchia revisione.

### 0.3 · Linguaggio e piani preparati

- [x] Definire nel core un AST versionato e un insieme chiuso di istruzioni
  tipizzate. Iniziare con lettura, proiezione e aggiornamento condizionale.
  Aggiungere il testo sullo stesso percorso di validazione e pianificazione.
- [ ] Preparare una volta il piano e legare i parametri a ogni esecuzione.
  Verificare che il riuso eviti il parsing e rispetti revoche dei permessi,
  cambi di schema e limiti di costo. Rifiutare i piani di altre istanze.
  *Riuso senza parsing e rifiuto dei piani di altre istanze sono fatti.
  Permessi, schema e quindi `stale_plan` arriveranno con il catalogo.*
- [x] Confrontare testo, AST e piano su dati iniziali identici. A parità
  di input devono coincidere risultati, errori semantici ed effetti.
  Verificare errori sintattici, argomenti duplicati e valori fuori intervallo.

### 0.4 · Transazioni, revisioni e storico circolare

- [x] Eseguire un blocco `ATOMIC` con una chiamata a `execute`. Controllare
  i riferimenti in scrittura con compare-and-swap sulla versione dell'oggetto.
  Valutare `REQUIRE`, modifiche, `EMIT` e `RETURN` nell'ordine dichiarato.
  Consegnare il risultato solo dopo il commit.
- [x] Assegnare una revisione globale crescente per transazione che modifica
  lo stato o registra eventi espliciti. Salvare su redb lo stato corrente e
  la revisione nello stesso commit. Aggiornare gli indici in memoria,
  lo storico e le notifiche solo dopo il successo.
  Errori e operazioni prive di effetto lasciano invariati revisione e flussi.
- [x] Provare `VALIDATE` e `SIMULATE` senza modificare dati o notificare
  osservatori. Modificare lo stato tra anteprima ed esecuzione reale
  e verificare che il motore rivaluti le condizioni.
- [x] Conservare in un anello in RAM gli ultimi N commit per ricostruire
  ingressi, uscite, differenze ed eventi. `history` imposta la capacità
  all'apertura e accetta zero. `EntiaDB.info/1` espone `history_capacity`,
  `history_count` e `log_start`. Il primo cursore valido è `log_start - 1`.
- [x] Provare un trasferimento fra due colonie con errore sulla seconda
  scrittura. Nessun saldo deve cambiare. Con due writer che indicano la stessa
  revisione attesa, solo uno deve riuscire.

### 0.5 · Gruppi multipli e indici secondari

- [x] Mantenere sia gruppo → oggetti sia oggetto → gruppi. Rendere
  idempotenti ingresso e uscita. Eliminare tutte le appartenenze insieme
  all'oggetto. L'uscita da un gruppo lascia intatti gli altri.
- [x] Introdurre indici di uguaglianza dichiarati per tipo e campo scalare.
  Gestire creazione dell'indice sui dati esistenti, cambio di valore,
  rimozione del campo e cancellazione dell'oggetto. *Disponibili anche
  indici composti e interrogazioni per intervallo con `range`.*
- [ ] Confrontare risultati indicizzati e scansione di riferimento dopo
  sequenze casuali di commit, rollback e riaperture. Verificare che due
  gruppi contenenti la stessa identità restituiscano lo stesso stato.
  *Fatto per l'indice dei gruppi. Da estendere agli indici di uguaglianza.*

### 0.6 · Sottoscrizioni, proiezioni e recupero

- [ ] Compilare `WATCH` e i selettori strutturati nello stesso piano.
  Indicizzare per oggetto, gruppo e dipendenze del filtro. Verificare
  ingresso e uscita quando cambia un campo usato solo nel predicato.
  *Fatto tranne l'indice sulle dipendenze del filtro: oggi si valutano le
  sottoscrizioni dell'oggetto e dei gruppi toccati dal commit.*
- [ ] Consegnare `:delta`, `:reference`, `:binary` e `:materialized` mantenendo
  identiche le revisioni osservate. Verificare il replay di uno snapshot
  storico anche dopo una modifica ulteriore o la cancellazione dell'oggetto.
  *Manca solo `:binary`.*
- [x] Realizzare il protocollo descritto sotto, il replay entro la finestra
  disponibile e la cancellazione esplicita o alla morte dell'osservatore.
- [ ] Provare commit prima, durante e dopo lo snapshot, un osservatore
  lento e una disconnessione oltre la finestra dell'anello. Confrontare
  la vista ricostruita con lo stato effettivo a parità di revisione.
  *Verificati la rotazione dell'anello e il confronto su 300 commit casuali.
  Snapshot e commit sono serializzati dal lock dell'istanza. Mancano
  crediti e limiti per gli osservatori lenti.*
- [ ] Provare la cache ETS facoltativa con due gruppi che condividono F6.
  Verificare uscita da un solo gruppo, arresto del processo, duplicati e
  sostituzione della vista dopo una risincronizzazione. *Non iniziato.*

## 3. Contratto di sottoscrizione

Il selettore specifica **chi** osservare e la proiezione specifica **quali
campi** ricevere. I tag espliciti evitano ambiguità fra un oggetto e un
gruppo con lo stesso nome e ID. In P0 le forme previste sono
`{:object, tipo, id}` e `{:group, nome, chiave}`. Intersezioni, relazioni,
aggregazioni e regioni estenderanno la stessa operazione.

| Messaggio | Significato |
| --- | --- |
| `{:snapshot, subscription_id, revision, objects}` | Vista iniziale proiettata alla revisione indicata, anche se vuota. |
| `{:delta, subscription_id, revision, changes}` | Tutte le modifiche visibili di un singolo commit, in ordine crescente di revisione. |
| `{:resync_required, subscription_id}` | Il cursore ha perso continuità. Sospendere il flusso e ripartire da uno snapshot nuovo. |

**Passaggio dallo snapshot ai delta.** Nello stesso punto di sincronizzazione
dei commit, acquisire una vista alla revisione R e registrare il cursore per
le revisioni successive. Rilasciare il vincolo prima di serializzare la vista.
Inviare prima lo snapshot, poi leggere dall'anello le modifiche successive a R.
Usare un unico percorso ordinato per recupero e consegna in tempo reale.
Se l'anello supera il cursore, richiedere la risincronizzazione.

**Differenze visibili.** Confrontare lo stato prima e dopo l'intera
transazione. Un ingresso consegna identità e campi richiesti. Un'uscita
consegna l'identità. In modalità `:delta`, per chi rimane nella vista inviare
solo valori cambiati e nomi dei campi rimossi. Una modifica al solo carburante non
produce messaggi per chi segue esclusivamente la posizione. Le revisioni
visibili possono quindi avere salti legittimi.

**Osservatori lenti.** Limitare code e byte in transito. Prevedere crediti
di consegna o conferme di consumo dal destinatario per evitare di spostare
l'accumulo nella mailbox BEAM. Riservare un canale per il segnale di
risincronizzazione. Un osservatore in ritardo non deve bloccare il commit
né gli altri osservatori.

**Ripresa.** Il client conserva la revisione applicata insieme all'identità
del database, al selettore e alla proiezione. Il motore controlla che
`since` sia compreso tra `revision - history_count` e `revision` incluse.
All'apertura `history_count` è zero. Con un cursore precedente il client
riceve `resync_required` e si risottoscrive senza `since` per avere lo snapshot.

## 4. Prova di accettazione con Atlas

Preparare F6 nel settore 12, nell'impero A e nella missione 5, con 500 unità
di carburante. Salvare un riferimento alla flotta con il campo carburante.
Aprire quattro sottoscrizioni e attendere gli snapshot. Eseguire
[l'azione preparata di trasferimento](docs/azioni.md) con quel riferimento
e costo 50. Una sola chiamata deve restituire 450 e la revisione del commit.

| Osservatore | Risultato atteso al commit |
| --- | --- |
| Settore 12 | Una sola uscita di F6 |
| Settore 13 | Un solo ingresso di F6 con carburante già a 450 |
| Impero A, solo carburante | Un solo aggiornamento di F6 con il valore 450 |
| F6, solo salute | Nessun messaggio |

I tre delta e l'evento `fleet_departed` condividono la revisione del commit.
La missione 5 continua a contenere F6. Il riferimento iniziale deve restituire
ancora 500, mentre una lettura corrente restituisce 450. Ripetere la scrittura
con il vecchio riferimento deve produrre un conflitto senza alcun effetto.
Con un riferimento aggiornato ma settore di origine errato, verificare il
rollback anche del decremento. Prima della chiusura, il replay dal cursore
precedente al viaggio restituisce un solo trasferimento. Dopo il riavvio lo
stesso cursore richiede una risincronizzazione e lo snapshot mostra F6
nel settore 13 con 450 unità di carburante.

## 5. Persistenza per tipo

| Modalità | Garanzia proposta | Introduzione |
| --- | --- | --- |
| `durable` | Conferma dopo commit durevole dello stato corrente e della revisione. Storico in RAM. | P0 |
| `memory` | Stato e modifiche rimangono in RAM e scompaiono al riavvio. | P1 |
| `buffered` | Conferma in memoria e scrittura raggruppata a intervallo configurabile. Un arresto può perdere gli ultimi commit confermati. | P1 |

Prima di abilitare più modalità, definire il comportamento di batch misti,
indici e cursori dopo il riavvio. La proposta iniziale è rifiutare i batch
con modalità diverse e invalidare i cursori che dipendono da dati persi.
Verificare anche che redb non conservi dati volatili.

## 6. Estensioni successive

| Priorità | Funzionalità | Prova di accettazione |
| --- | --- | --- |
| P1 | Catalogo persistente, `DEFINE ACTION`, `EXECUTE` | Riaprire e richiamare un'azione per nome. Verificare visibilità per chiamante e invalidazione dei piani superati. |
| P1 | [Dizionario di servizio per l'attore](docs/azioni.md#dizionari-di-servizio) | Restituire in una chiamata il dizionario completo per il contesto, inclusi gli esempi. Verificare che un comando Atlas e la corrispondente richiesta strutturata GIP selezionino la stessa azione. *Implementato nel livello Elixir e coperto da `test/service_test.exs`. La persistenza si attiva con `persist: true`. Il filtro per permessi resta applicativo.* |
| P1 | Relazioni tipizzate, indici diretti e inversi, selettore per relazione | Collegare una flotta al comandante, osservare l'arco entrante e verificare la pulizia alla cancellazione. |
| P1 | Intersezioni e gruppi dinamici indicizzati per tipo e campi dei predicati | Una flotta entra sotto 30 punti salute ed esce quando torna a 30. Un cambio di carburante non rivaluta quel predicato. |
| P1 | Aggregazioni incrementali per gruppo e chiave con `sum`, `count`, `min`, `max` e `avg` | Confrontare con il ricalcolo completo dopo ingressi, uscite, valori duplicati e rimozione dell'ultimo minimo. |
| P1 | Mailbox persistenti, acquisizione con lease e token crescente | Riconsegnare un messaggio non confermato dopo un arresto. Rifiutare il vecchio titolare e rendere atomici conferma e aggiornamento di stato. |
| P1 | `DEFINE OBJECT`, `SEND`, `ON MESSAGE` e reazioni `WHEN` | Verificare consegne indipendenti a un gruppo, rollback delle regole sincrone e arresto di una catena ciclica dopo il commit. *Regole sincrone in EAL implementate: [Regole EAL](docs/reazioni.md). Disponibile anche `AFTER COMMIT` con coda persistente. Restano `START`/`STOP` temporali.* |
| P2 | Campi temporali, TTL e messaggi programmati con `AFTER`, `AT`, `EVERY` | Con orologio simulato, produrre 1.240 risorse da 1.000 in 120 secondi al ritmo di 2 al secondo. Pianificare i passaggi di soglia e recuperare le scadenze dopo un riavvio. |
| P2 | Estensione spaziale e selettore per regione | Verificare ingresso, movimento interno e uscita, compresi i punti sul confine. |
| P2 | Server remoto | Riprodurre il contratto locale di snapshot, delta e recupero dopo disconnessione. |
| P3 | Replica distribuita | Definire prima le garanzie di consistenza, poi verificare arresti, partizioni e riallineamento dei cursori. |

### Funzioni implementate dopo P0

- [x] Storico persistente facoltativo e replay dopo riavvio, verificati
  anche dopo interruzioni forzate in `native/entia_db_core/tests/durable.rs`.
- [x] Migrazioni atomiche degli schemi con controllo della versione.
- [x] Namespace con file e cataloghi indipendenti.
- [x] Verifica dei backup in sola lettura e compressione gzip.
- [x] Contatori di esecuzione, percentili dei commit e diagnostica delle code.

Gli esempi sono nel [README](README.md) e le verifiche di integrazione in
[PersistentFeaturesTest](test/persistent_features_test.exs).

## 7. Verifiche## 7. Verifiche prima del rilascio P0

- [x] Eseguire i test del core Rust, i test di integrazione ExUnit e le
  prove di riavvio su un database temporaneo. Automatizzare format e lint.
  *`mix check`.*
- [ ] Misurare latenza dei commit e dei delta ai percentili 50, 95 e 99,
  byte per notifica, memoria per osservatore e tempi di riapertura.
- [ ] Variare separatamente numero di oggetti, gruppi per oggetto,
  osservatori interessati e osservatori estranei alla modifica. Contare
  quanti selettori vengono valutati e misurare la reattività della BEAM
  durante snapshot e scritture su disco.
- [ ] Registrare hardware, versioni, dataset e modalità di persistenza
  insieme ai risultati. Stabilire obiettivi prestazionali dopo la prima
  misurazione riproducibile.

### Matrice dei benchmark

| Prova | Varianti da confrontare | Misura specifica |
| --- | --- | --- |
| Un milione di letture | ETS, mappa via NIF, `ObjectRef` e binary | Misurare separatamente creazione del riferimento, lettura effettiva dei campi e costo di sincronizzazione ETS. |
| Oggetti da 128 B a 64 KB | Un campo, più campi in blocco, accessi differiti ripetuti e oggetto intero | Byte copiati, allocazioni, chiamate NIF e memoria trattenuta dopo la lettura. |
| Azione su dieci oggetti | Testo, AST e piano preparato con ID oppure riferimenti già disponibili | Separare costo iniziale di preparazione, costo per riuso e tempo di esecuzione. Includere il costo per ottenere i riferimenti nel caso senza riuso. |
| Scritture concorrenti | Lettura e riscrittura di mappe con controllo di versione, operatori nativi e batch atomici | Operazioni confermate al secondo, conflitti, tentativi e latenza p99 a parità di aggiornamenti logici. |
| 1.000 osservatori | `:reference`, `:delta`, `:binary` e `:materialized` con processi veloci e lenti | Ritardo fino al consumo, memoria BEAM e nativa, code, byte trattenuti e risincronizzazioni. |
| Persistenza durevole | Commit singoli e più transazioni confermate con una sincronizzazione comune | Latenza di conferma e integrità dopo arresto improvviso a parità di garanzie. |

Per ogni prova verificare il risultato finale e misurare utilizzo degli
scheduler e latenza p99 di un processo BEAM indipendente. Separare le prove
a freddo da quelle a regime. Nessuna variante è ancora stata misurata.
