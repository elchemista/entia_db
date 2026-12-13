# Piano di sviluppo di EntiaDB

**Stato** · Proposta da approvare. Nessuna fase di implementazione è iniziata.

Il primo traguardo è un database embedded a nodo singolo, utilizzabile da
Elixir tramite Rustler. Un processo deve poter osservare un gruppo, ricevere
uno snapshot coerente e mantenerlo aggiornato anche durante scritture concorrenti.
La prova decisiva è ricostruire la stessa vista che si otterrebbe rileggendo
il database alla medesima revisione.

## 1. Modello e responsabilità

| Primitiva | Contratto proposto |
| --- | --- |
| **Object** | Identità stabile data da tipo e ID all'interno di un database. Due tipi possono usare lo stesso ID. |
| **State** | Mappa di campi con la revisione dell'ultima modifica dell'oggetto. Un campo assente è distinto da un campo con valore nullo. |
| **Membership** | Coppia univoca fra oggetto e gruppo. Una flotta può appartenere a più gruppi senza duplicare lo stato. |
| **Relation** | Arco diretto e tipizzato fra due identità, interrogabile in entrambe le direzioni. Previsto in P1. |
| **Event** | Modifica osservabile prodotta da un commit. Una revisione può includere modifiche a più oggetti. |

Il **core Rust** avrà un solo punto di commit per istanza. Controllerà
identità, vincoli e revisioni, aggiornerà i dati e calcolerà le modifiche
da pubblicare. La prima versione privilegerà un ordine di commit semplice
da verificare. Le letture useranno viste consistenti.

La **NIF Rustler** esporrà risorse opache per database e sottoscrizioni.
Convaliderà i termini in ingresso e tradurrà gli errori in risultati Elixir.
Le operazioni con I/O o durata imprevedibile dovranno usare worker nativi
o scheduler dirty appropriati. I nomi forniti dagli utenti resteranno dati,
senza creare nuovi atomi nella BEAM.

**Elixir e OTP** gestiranno API, supervisione, monitoraggio dei processi e
consegna dei messaggi. Le regole di Atlas e i comportamenti degli attori
resteranno nelle applicazioni. Il core dovrà essere testabile con Cargo da solo.

## 2. P0 · Primo rilascio

Ogni fase ha una prova di accettazione. L'ordine permette di verificare il
confine Rustler prima di costruire il motore completo.

### 0.1 · Collegare Mix, Rustler e Cargo

- [ ] Creare il progetto Mix `:entia_db` con modulo pubblico `EntiaDB` e
  modulo interno `EntiaDB.Native`. Creare le crate `entia_db_core` e
  `entia_db_nif`. Solo la seconda dipenderà da Rustler.
- [ ] Definire i tipi supportati per ID, chiavi e valori, i limiti di
  dimensione e gli errori pubblici. Stabilire la matrice di versioni supportate.
- [ ] Provare da ExUnit apertura, uso e chiusura di una risorsa, doppia
  chiusura, input errati e rilascio alla morte del processo proprietario.
  Verificare che un errore lasci la VM utilizzabile.

### 0.2 · Identità e persistenza

- [ ] Valutare per primo redb con una prova di commit atomico e riapertura.
  Tenere Fjall come alternativa se emergono limiti misurabili. Scegliere
  un solo backend per P0 e documentare formato su disco e versione.
- [ ] Implementare creazione, lettura, modifica parziale, rimozione di campi
  e cancellazione. Distinguere oggetto assente, ID duplicato e conflitto
  di revisione. Partire dalla modalità `durable`.
- [ ] Riaprire il database dopo chiusura regolare e arresto improvviso.
  Verificare che le scritture confermate siano integre e che cancellare e
  ricreare lo stesso ID non renda valida una vecchia revisione.

### 0.3 · Transazioni, revisioni e registro delle modifiche

- [ ] Accettare da Elixir un batch di operazioni dichiarative. Validare
  le precondizioni, incluso il compare-and-swap sulla revisione dell'oggetto,
  senza eseguire callback Elixir mentre si detiene il controllo del commit.
- [ ] Assegnare una revisione globale crescente per transazione che modifica
  lo stato. Salvare dati, indici, revisione e registro nello stesso commit.
  Pubblicare solo dopo il successo. Errori e operazioni prive di effetto
  lasciano invariati revisione e flussi.
- [ ] Conservare nel registro le informazioni necessarie per ricostruire
  ingressi, uscite e differenze fra campi. Definire un limite di conservazione
  e rendere identificabile il primo cursore ancora valido.
- [ ] Provare un trasferimento fra due colonie con errore sulla seconda
  scrittura. Nessun saldo deve cambiare. Con due writer che indicano la stessa
  revisione attesa, solo uno deve riuscire.

### 0.4 · Gruppi multipli e indici secondari

- [ ] Mantenere sia gruppo → oggetti sia oggetto → gruppi. Rendere
  idempotenti ingresso e uscita. Eliminare tutte le appartenenze insieme
  all'oggetto. L'uscita da un gruppo lascia intatti gli altri.
- [ ] Introdurre indici di uguaglianza dichiarati per tipo e campo scalare.
  Gestire creazione dell'indice sui dati esistenti, cambio di valore,
  rimozione del campo e cancellazione dell'oggetto.
- [ ] Confrontare risultati indicizzati e scansione di riferimento dopo
  sequenze casuali di commit, rollback e riaperture. Verificare che due
  gruppi contenenti la stessa identità restituiscano lo stesso stato.

### 0.5 · Sottoscrizioni, proiezioni e recupero

- [ ] Esporre una sola operazione `subscribe`. Iniziare con selettori
  espliciti per oggetto e gruppo, con elenco facoltativo di campi.
  Indicizzare le sottoscrizioni per chiave di oggetto e di gruppo.
- [ ] Realizzare il protocollo descritto sotto, il replay entro la finestra
  disponibile e la cancellazione esplicita o alla morte dell'osservatore.
- [ ] Provare commit prima, durante e dopo lo snapshot, un osservatore
  lento e una disconnessione oltre la finestra del registro. Confrontare
  la vista ricostruita con lo stato effettivo a parità di revisione.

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
Inviare prima lo snapshot, poi leggere dal registro le modifiche successive a R.
Usare un unico percorso ordinato per recupero e consegna in tempo reale.
Se il registro supera il cursore, richiedere la risincronizzazione.

**Differenze visibili.** Confrontare lo stato prima e dopo l'intera
transazione. Un ingresso consegna identità e campi richiesti. Un'uscita
consegna l'identità. Per chi rimane nella vista, inviare solo valori
cambiati e nomi dei campi rimossi. Una modifica al solo carburante non
produce messaggi per chi segue esclusivamente la posizione. Le revisioni
visibili possono quindi avere salti legittimi.

**Osservatori lenti.** Limitare code e byte in transito. Prevedere crediti
di consegna o conferme di consumo dal destinatario per evitare di spostare
l'accumulo nella mailbox BEAM. Riservare un canale per il segnale di
risincronizzazione. Un osservatore in ritardo non deve bloccare il commit
né gli altri osservatori.

**Ripresa.** Associare il cursore all'istanza del database, al selettore,
alla proiezione e all'ultima revisione applicata dal consumatore. Riprendere
dalla revisione successiva solo se il contesto coincide e la storia necessaria
è ancora disponibile. In caso contrario richiedere un nuovo snapshot.

## 4. Prova di accettazione con Atlas

Preparare F6 nel settore 12, nell'impero A e nella missione 5, con 500 unità
di carburante. Aprire quattro sottoscrizioni e attendere gli snapshot.
In una transazione trasferire F6 al settore 13 e portare il carburante a 450.

| Osservatore | Risultato atteso al commit |
| --- | --- |
| Settore 12 | Una sola uscita di F6 |
| Settore 13 | Un solo ingresso di F6 con carburante già a 450 |
| Impero A, solo carburante | Un solo aggiornamento di F6 con il valore 450 |
| F6, solo salute | Nessun messaggio |

I tre delta devono riportare la stessa revisione. La missione 5 deve
continuare a contenere F6. Ripetere con una precondizione errata e
verificare che stato, indici, registro e sottoscrizioni restino invariati.
Ripetere infine il caso riuscito con riavvio e recupero dal cursore precedente.

## 5. Persistenza per tipo

| Modalità | Garanzia proposta | Introduzione |
| --- | --- | --- |
| `durable` | Conferma dopo commit durevole di dati e registro. | P0 |
| `memory` | Stato e modifiche rimangono in RAM e scompaiono al riavvio. | P1 |
| `buffered` | Conferma in memoria e scrittura raggruppata a intervallo configurabile. Un arresto può perdere gli ultimi commit confermati. | P1 |

Prima di abilitare più modalità, definire il comportamento di batch misti,
indici e cursori dopo il riavvio. La proposta iniziale è rifiutare i batch
con modalità diverse e invalidare i cursori che dipendono da dati persi.
Verificare anche che il registro persistente non conservi dati volatili.

## 6. Estensioni successive

| Priorità | Funzionalità | Prova di accettazione |
| --- | --- | --- |
| P1 | Relazioni tipizzate, indici diretti e inversi, selettore per relazione | Collegare una flotta al comandante, osservare l'arco entrante e verificare la pulizia alla cancellazione. |
| P1 | Intersezioni e gruppi dinamici indicizzati per tipo e campi dei predicati | Una flotta entra sotto 30 punti salute ed esce quando torna a 30. Un cambio di carburante non rivaluta quel predicato. |
| P1 | Aggregazioni incrementali per gruppo e chiave con `sum`, `count`, `min`, `max` e `avg` | Confrontare con il ricalcolo completo dopo ingressi, uscite, valori duplicati e rimozione dell'ultimo minimo. |
| P1 | Mailbox persistenti, acquisizione con lease e token crescente | Riconsegnare un messaggio non confermato dopo un arresto. Rifiutare il vecchio titolare e rendere atomici conferma e aggiornamento di stato. |
| P2 | Campi temporali, TTL e messaggi programmati | Con orologio simulato, produrre 1.240 risorse da 1.000 in 120 secondi al ritmo di 2 al secondo. Pianificare e ricalcolare i passaggi di soglia senza scritture periodiche. |
| P2 | Estensione spaziale e selettore per regione | Verificare ingresso, movimento interno e uscita, compresi i punti sul confine. |
| P2 | Server remoto | Riprodurre il contratto locale di snapshot, delta e recupero dopo disconnessione. |
| P3 | Replica distribuita | Definire prima le garanzie di consistenza, poi verificare arresti, partizioni e riallineamento dei cursori. |

Restano da prioritizzare namespace, indici univoci, letture storiche,
gruppi virtuali basati su relazioni e viste materializzate generiche.
La durata del registro per il replay e quella di un eventuale archivio
storico saranno decisioni separate.

## 7. Verifiche prima del rilascio P0

- [ ] Eseguire i test del core Rust, i test di integrazione ExUnit e le
  prove di riavvio su un database temporaneo. Automatizzare format e lint.
- [ ] Misurare latenza dei commit e dei delta ai percentili 50, 95 e 99,
  byte per notifica, memoria per osservatore e tempi di riapertura.
- [ ] Variare separatamente numero di oggetti, gruppi per oggetto,
  osservatori interessati e osservatori estranei alla modifica. Contare
  quanti selettori vengono valutati e misurare la reattività della BEAM
  durante snapshot e scritture su disco.
- [ ] Registrare hardware, versioni, dataset e modalità di persistenza
  insieme ai risultati. Stabilire obiettivi prestazionali dopo la prima
  misurazione riproducibile.
