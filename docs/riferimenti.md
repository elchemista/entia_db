# Riferimenti e consegna dei dati

**Proposta per il confine Rustler.** Rust conserva lo stato autorevole.
Elixir sceglie se ricevere un valore, una proiezione, un riferimento o un
binary. Per aggiornare dieci oggetti si può inviare un'unica azione con
dieci identità e i parametri. Il numero di oggetti letti dal motore resta
distinto dal numero di termini trasferiti alla BEAM.

## Sei operazioni native

| Operazione proposta | Compito |
| --- | --- |
| `open(path, options)` | Apre un'istanza e restituisce una risorsa database. |
| `prepare(db, action)` | Accetta testo o AST e restituisce un piano riutilizzabile nell'istanza. |
| `execute(target, action, params)` | Sul database esegue testo, AST, piano preparato o azione registrata. Su uno snapshot legge i campi inclusi. Su una sottoscrizione gestisce i crediti. |
| `subscribe(db, selector, options)` | Accetta `WATCH` o un selettore equivalente. Restituisce una risorsa di sottoscrizione e avvia il flusso. |
| `unsubscribe(subscription)` | Interrompe le consegne e rilascia il cursore. |
| `close(db)` | Chiude l'istanza, termina le sottoscrizioni e invalida i piani locali. |

Gli helper Elixir per lettura singola, proiezione, materializzazione e batch
costruiscono richieste per `execute`. Le conferme di consumo passano come
operazioni di controllo su una sottoscrizione tramite lo stesso ingresso.
Le API pubbliche possono avere argomenti opzionali senza moltiplicare le NIF.
Il [linguaggio](azioni.md) e l'esecutore appartengono al core Rust. Solo
l'adattatore conosce le risorse Rustler e i termini BEAM.

## Due modi di indicare F6

| Parametro | Lettura | Modifica |
| --- | --- | --- |
| Identità logica `fleet("F6")` | Legge la versione corrente nella transazione. | Applica l'azione alla versione corrente, con eventuali precondizioni esplicite. |
| `ObjectRef` restituito alla revisione R | Legge uno snapshot immutabile della proiezione richiesta. | Usa l'identità come destinazione e controlla automaticamente la versione attesa dell'oggetto. |

Se Atlas conosce già l'ID e vuole consumare carburante in base al saldo
corrente, può passarlo direttamente all'azione. Acquisire prima uno snapshot
solo per ripassarlo a Rust aggiungerebbe una lettura. Il riferimento serve
quando si vuole riusare una vista già ricevuta o agire sulla versione osservata.

Un riferimento contiene l'identità dell'istanza aperta, tipo, ID, revisione
della vista, versione dell'oggetto e accesso ai dati immutabili consentiti.
La revisione della vista ordina i commit. La versione dell'oggetto cambia
con le modifiche allo stato o alle sue appartenenze. Un commit su un'altra
flotta può far avanzare la prima lasciando invariata la seconda.

**Esempio.** Alla revisione 42, F6 ha 450 unità di carburante. Il processo
conserva il riferimento. Alla 43 un'altra azione porta F6 a 400. La lettura
del riferimento continua a restituire 450. Una nuova lettura per identità
restituisce 400. Una scrittura basata sul riferimento 42 fallisce con
`revision_conflict`. Anche cancellazione e ricreazione dello stesso ID
devono invalidare le vecchie precondizioni.

Nella transazione il motore verifica l'istanza e le versioni rispetto allo
stato iniziale prima di scrivere. Più istruzioni sulla stessa flotta vedono
le modifiche precedenti del blocco. Due versioni incompatibili dello stesso
oggetto nella stessa richiesta causano un conflitto. L'uso di un riferimento
come parametro non conferisce permessi di scrittura.

## Durata e costo della memoria

- **Risorse locali.** L'adattatore rappresenta database, piano, sottoscrizione
  e snapshot con risorse opache. [Rustler `ResourceArc`](https://docs.rs/rustler/latest/rustler/struct.ResourceArc.html)
  permette di condividere l'allocazione nativa tramite conteggio dei riferimenti.
  Il rilascio dell'ultima copia BEAM dipende dal garbage collector. Chiudere
  esplicitamente database e flussi e monitorare la morte del sottoscrittore.
- **Snapshot autonomi.** Conservare blocchi immutabili con durata indipendente
  dalla transazione di lettura. Evitare di trattenere lock, pagine mutabili o
  l'intero database. Dopo `close` restano leggibili solo i dati già consegnati.
  Riaprire lo stesso percorso crea una nuova istanza. Respingere piani e
  riferimenti della vecchia istanza come parametri delle nuove azioni.
- **Binary.** Usare [`ResourceArc::make_binary`](https://docs.rs/rustler/latest/rustler/struct.ResourceArc.html#method.make_binary)
  su byte stabili posseduti dalla risorsa per l'intera durata del binary.
  [Erlang/OTP lega il binary alla risorsa](https://www.erlang.org/doc/apps/erts/erl_nif.html#enif_make_resource_binary).
  Il passaggio può evitare una copia del buffer già pronto. Lettura da disco,
  decompressione, proiezione e costruzione del buffer possono ancora costare copie.
- **Limiti.** Contabilizzare separatamente byte in coda e byte nativi ancora
  vivi dopo la consegna. Una conferma di consumo non libera un binary che il
  client conserva. Al limite sospendere le nuove consegne, segnalare la perdita
  di continuità se necessaria e rifiutare nuove allocazioni oltre quota.
  Nessun riferimento già consegnato può cambiare contenuto per liberare memoria.
- **Persistenza e rete.** Usare identità, versioni e dati portabili per log,
  scheduler e client remoti. I riferimenti nativi sono locali alla VM.

Per un solo campo, l'accesso differito decodifica il valore richiesto. Per più
campi, una proiezione in blocco evita una chiamata per proprietà. Materializzare
una vista restituisce solo i campi autorizzati inclusi nello snapshot.
Un campo escluso produce `field_not_projected`, distinto da assente e nullo.
Una proiezione molto piccola può essere copiata in un blocco compatto per evitare
che un singolo campo mantenga vivo un oggetto da 64 KB.

Per il formato binario valutare un'intestazione con versione, schema e lunghezza,
campi fissi e offset controllati per quelli variabili. Confrontare con FlatBuffers
e Cap'n Proto prima di stabilizzare il formato. Il formato di consegna può evolvere
indipendentemente da quello su disco.

## Sottoscrizioni

Il protocollo conserva gli stessi messaggi `snapshot`, `delta` e
`resync_required` in tutte le modalità. La scelta di `delivery` riguarda
il contenuto delle righe, lasciando invariati identità, revisione e tipo
di evento. L'uscita riporta solo l'identità.

| Modalità | Snapshot iniziale e ingresso | Modifica visibile |
| --- | --- | --- |
| `:delta`, predefinita | Campi richiesti | Soli valori cambiati e nomi dei campi rimossi |
| `:reference` | `ObjectRef` alla vista | Nuovo `ObjectRef` immutabile alla revisione dell'evento |
| `:binary` | Proiezione binaria | Proiezione binaria aggiornata alla revisione dell'evento |
| `:materialized` | Mappa Elixir della proiezione | Mappa aggiornata di tutti i campi richiesti |

Il replay deve poter ricostruire la proiezione alla revisione originale anche
per `:reference` e `:binary`. Se manca la versione necessaria, il motore
richiede un nuovo snapshot. Ricostruire dal valore attuale falserebbe l'evento.

**Cache ETS facoltativa.** Un processo OTP mantiene una proiezione per
database, selettore e insieme di campi con `:delta` e tutti gli eventi attivi.
Applica in ordine i batch completi, ignora i duplicati e pubblica il nuovo
cursore solo dopo aver applicato l'intera revisione. Per letture coerenti
usare una generazione stabile o rileggere se è in corso un aggiornamento.
All'uscita rimuovere la riga dalla sola vista interessata. Dopo
`resync_required` marcare la vista come obsoleta e sostituirla solo quando
il nuovo snapshot è completo. Le scritture passano sempre dal core Rust.

[Torna al piano](../piano.md)
