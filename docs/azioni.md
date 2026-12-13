# Entia Action Language

**Prima versione** · Entia Action Language (EAL) è il nome provvisorio del
linguaggio di EntiaDB. Il contratto minimo P0 è implementato in
[`entia_db_core`](../native/entia_db_core/src/). La sezione
[Sintassi P0](#sintassi-p0) riporta la forma accettata oggi. Le parti marcate
P1 e P2 restano proposte.

## Spostare una flotta con una chiamata

Atlas prepara una volta questa azione parametrica. A ogni viaggio invia i
riferimenti al piano e a F6, i due settori e il consumo.

```text
ATOMIC
    REQUIRE $ship IS fleet
    REQUIRE $cost > 0
    REQUIRE $ship.fuel >= $cost
    DECREASE $ship.fuel BY $cost
    SET $ship.status TO "moving"
    MOVE $ship FROM group sector($from) TO group sector($to)
    EMIT "fleet_departed" WITH fleet = $ship.id, destination = $to
    RETURN $ship.fuel
END
```

Con 500 unità, costo 50 e trasferimento dal settore 12 al 13, Elixir riceve
il valore 450 e la revisione del commit. Il motore controlla che F6 appartenga
al settore di partenza e che la destinazione sia diversa. Se `MOVE` fallisce
dopo il decremento, scarta anche il nuovo carburante, lo stato e ogni evento.
La [semantica del riferimento](riferimenti.md) protegge dalle scritture basate
su una versione superata.

Un secondo processo può osservare solo le flotte in movimento.

```text
WATCH fleet IN group sector(13)
    WHERE status = "moving"
    RETURN id, health
    ON ENTER, CHANGE, EXIT
```

F6 entra con ID e salute. Un cambio di carburante resta invisibile.
Quando lo stato torna a `"idle"`, F6 esce dalla vista anche se appartiene
ancora al settore 13. Il piano osserva quindi anche `status`, campo usato dal
filtro e assente dal risultato. `WATCH` apre una sottoscrizione separata dal
blocco di scrittura.

## Tre ingressi, un solo esecutore

| Ingresso | Lavoro del motore |
| --- | --- |
| Testo UTF-8 | Il lexer e il parser producono un albero sintattico (AST) con posizioni per la diagnostica. |
| AST strutturato | L'SDK invia nodi e parametri tipizzati con una versione di formato. Il motore controlla struttura, limiti e operatori ammessi. |
| Azione preparata | Il client ripassa un riferimento locale al piano già verificato e i nuovi parametri. Il motore controlla validità del piano, tipi e permessi correnti. |

Testo e AST confluiscono nello stesso validatore. Il catalogo risolve tipi,
campi, indici e azioni. Il pianificatore sceglie gli accessi e produce una
sequenza di istruzioni Rust tipizzate, la rappresentazione intermedia interna.
Solo il motore può costruire queste istruzioni. Il client può fornire un AST,
senza poter saltare controlli inviando istruzioni interne.

`prepare` conserva il piano nell'istanza aperta. Ogni esecuzione lega i
parametri separatamente dal testo, ricontrolla le autorizzazioni e valuta le
precondizioni sui dati correnti. Un cambio incompatibile dello schema, degli
indici usati o della definizione restituisce `stale_plan`. Un piano preparato
non incorpora i permessi di chi lo ha creato.

## Capacità del linguaggio

I sette verbi descrivono le capacità del motore. Ogni verbo raggruppa
istruzioni concrete che possono condividere lo stesso piano.

| Capacità | Istruzioni previste |
| --- | --- |
| `EXIST` · Identità | `CREATE`, `GET`, `DELETE` |
| `CHANGE` · Stato | `UPDATE`, `SET`, `INCREASE`, `DECREASE`, `REMOVE` |
| `BELONG` · Appartenenze | `JOIN`, `LEAVE`, `MOVE` |
| `RELATE` · Relazioni | `LINK`, `UNLINK`, `GET … RELATED TO` |
| `OBSERVE` · Osservazione | `WATCH` su oggetti, gruppi e successivamente relazioni, aggregati e regioni |
| `REACT` · Reazioni | `DEFINE RULE … ON … DO … END`, `ON MESSAGE`, `EMIT`. Vedi [Regole EAL](reazioni.md). |
| `SEND` · Comunicazione | `SEND` a un oggetto o ai membri di un gruppo |

## Contratto minimo P0

| Operazioni | Semantica |
| --- | --- |
| `CREATE`, `GET`, `UPDATE`, `DELETE` | Identità per tipo e ID. `RETURN` limita il risultato. Una lettura può chiedere un riferimento alla proiezione. |
| `SET`, `REMOVE`, `INCREASE`, `DECREASE` | Modifiche puntuali. Campi numerici mancanti, tipi errati e overflow annullano l'azione. |
| `JOIN`, `LEAVE`, `MOVE` | Appartenenze multiple. `JOIN` e `LEAVE` sono idempotenti. `MOVE` verifica l'origine. |
| `ATOMIC`, `REQUIRE`, `EMIT`, `RETURN` | Le istruzioni vedono le scritture precedenti del blocco. Un errore scarta l'intero blocco. Il risultato è consegnato solo dopo il successo. |
| `WATCH`, `WHERE`, `RETURN`, `ON` | Selezione per identità o gruppo, filtro di uguaglianza su un campo, proiezione e tipi di evento. |
| `VALIDATE`, `SIMULATE` | Verifica del piano e anteprima senza commit. |

Le parole chiave ignorano maiuscole e minuscole. I nomi di tipi e campi
distinguono le maiuscole. Le stringhe usano doppi apici e preservano spazi
e punteggiatura. `$nome` indica un parametro. `sector(12)` dopo `group`
identifica la coppia nome e chiave. Il parser deve consumare tutto l'input e
rifiutare argomenti duplicati, operatori ignoti e istruzioni incomplete.
Un errore identifica la fase, il codice e la posizione nel testo o il percorso
del nodo AST. La prima versione usa un parser a discesa ricorsiva scritto a
mano, senza dipendenze. Il confronto con `chumsky` e `winnow` sugli stessi
casi resta da fare.

Per P0 l'esecuzione ammette blocchi finiti con limiti su byte, profondità,
istruzioni, oggetti toccati, eventi e dimensione del risultato. Le azioni
possono usare solo dati interni. Chiamate di rete, codice arbitrario, cicli,
ricorsione e callback applicative sono esclusi dal commit.

## Sintassi P0

Un'azione è un blocco `ATOMIC … END` oppure una singola istruzione, anch'essa
atomica. `VALIDATE` o `SIMULATE` all'inizio cambiano la modalità.
Il `;` fra le istruzioni è facoltativo e `--` apre un commento.

| Istruzione | Forma |
| --- | --- |
| Identità | `CREATE fleet("F6") WITH fuel = 500, status = "idle"` · `DELETE $ship` |
| Lettura | `GET fleet("F6")` · `GET fleet("F6") FIELDS fuel, health` · `GET REF $ship FIELDS fuel` |
| Stato | `UPDATE $ship SET fuel = 1, status = "idle"` · `SET $ship.status TO "moving"` · `REMOVE $ship.note` · `INCREASE $ship.fuel BY 10` · `DECREASE $ship.fuel BY $cost` |
| Appartenenze | `JOIN $ship TO group sector(12)` · `LEAVE $ship FROM group sector(12)` · `MOVE $ship FROM group sector($from) TO group sector($to)` |
| Controllo | `REQUIRE espressione` · `EMIT "nome" WITH campo = espressione` |
| Risultato | `RETURN $ship.fuel` · `RETURN $ship.fuel, $ship.id, $cost * 2 AS double` · `RETURN REF $ship FIELDS fuel` |

Un oggetto si indica con un parametro (`$ship`, che contiene un'identità o un
`ObjectRef`) o con un'identità letterale `tipo(id)`. L'ID è un intero o una
stringa. `$ship.id` restituisce l'ID ed è riservato: `id` non può essere un
campo. Le espressioni ammettono letterali (`null`, `true`, `false`, interi a
64 bit, float, stringhe), parametri, campi, `+ - * /`, confronti
`= != < <= > >=`, `AND`, `OR`, `NOT`, `$x IS tipo`, `EXISTS tipo(id)` e
`$x IN group nome(chiave)`. La divisione fra interi tronca. Un confronto
d'ordine fra tipi diversi produce `type_error`.

Un'azione produce al più un risultato, con `GET` o `RETURN`. Un singolo
`RETURN` senza nome restituisce il valore. Più valori, o un valore con
`AS`, restituiscono una mappa. `RETURN REF` e `GET REF` restituiscono un
`ObjectRef` con lo stato e la versione al commit. In `SIMULATE` restituiscono
la mappa dei campi, perché una versione mai confermata non deve diventare un
riferimento valido.

```text
WATCH fleet("F6") RETURN health ON CHANGE
WATCH fleet IN group sector(13) WHERE status = "moving" RETURN id, health
WATCH IN group empire("A") RETURN fuel
WATCH EVENTS "fleet_departed"
```

`WATCH` accetta solo letterali. `WHERE` confronta un campo con un valore.
`RETURN` sceglie i campi consegnati, mentre `id` fa sempre parte della riga.
`ON` limita i tipi di evento.

L'AST strutturato usa tuple con nomi in stringa o atomo, dentro la busta
`{:eal, 1, azione}`. La grammatica completa è in
[`decode.rs`](../native/entia_db_core/src/decode.rs).

```elixir
{:atomic, [
  {:require, {:>=, {:field, {:param, "ship"}, "fuel"}, {:param, "cost"}}},
  {:decrease, {:field, {:param, "ship"}, "fuel"}, {:param, "cost"}},
  {:move, {:param, "ship"}, {:group, "sector", {:param, "from"}}, {:group, "sector", {:param, "to"}}},
  {:return, [{:field, {:param, "ship"}, "fuel"}]}
]}
```

**Limiti P0.** 64 KB di testo, 256 istruzioni, profondità 32, nomi fino a
255 byte, stringhe fino a 1 MB, 1.024 campi per oggetto, 4.096 oggetti
modificati e 256 eventi per azione.

## Esecuzione e strumenti per gli agenti

| Richiesta | Risultato e garanzie |
| --- | --- |
| `VALIDATE` | Controlla forma, nomi, tipi, parametri, limiti e permessi verificabili senza eseguire le modifiche. Segnala le precondizioni ancora da valutare. |
| `SIMULATE` | Usa lo stesso esecutore su una vista isolata alla revisione R. Restituisce differenze consentite, oggetti coinvolti ed eventi previsti. Lascia intatti dati, storico in RAM, revisioni, mailbox e flussi. |
| `EXECUTE` | Rivaluta permessi, versioni e precondizioni nella transazione reale. Una simulazione precedente non prenota risorse. |
| Dizionario dell'attore | Il servizio fornisce in una chiamata le azioni disponibili, le parole chiave, i parametri e gli esempi. |

Una prova di concorrenza simula un trasferimento di 500 risorse, poi spende
parte del saldo da un'altra transazione. L'esecuzione effettiva deve fallire
se il saldo residuo è insufficiente. Nessun evento simulato deve raggiungere
un osservatore.

## Azioni registrate e comportamento

**P1 · Catalogo persistente.** `DEFINE ACTION` assegna nome, versione e
firma a una definizione. Per `transfer_resources` la firma richiede origine,
destinazione e quantità intera positiva. Conservare la definizione portabile
e ricostruire il piano alla riapertura. `EXECUTE` accetta nome e parametri.
La sostituzione di un'azione deve invalidare i piani della versione precedente.

**P1 · Messaggi e reazioni.** `DEFINE OBJECT` descrive campi e indici.
`SEND` accoda un messaggio durevole. Un gestore dichiarativo `ON MESSAGE`
o un processo OTP titolare del lease elabora il singolo messaggio con
aggiornamento e conferma atomici. Per un gruppo, fissare i destinatari a una
revisione e tracciare separatamente la consegna a ciascuno. Un errore su
una flotta non annulla il lavoro già confermato dalle altre.

Le regole sincrone usano il budget e il rollback della transazione.
Le reazioni `WHEN` successive al commit che devono sopravvivere al riavvio
richiederanno una coda durevole dedicata, separata dall'anello di replay, con
identificatore causale, deduplicazione, limite di profondità e numero massimo
di azioni derivate. Verificare che due regole che si riattivano a vicenda
si arrestino entro il limite.

**P2 · Tempo.** `AFTER`, `AT` ed `EVERY` registrano scadenze persistenti,
identità dell'azione e versione. Verificare il recupero dopo riavvio,
deduplicare per occorrenza e definire una politica per le ricorrenze perse.

## Integrazione con Kinetic

Il confronto con `spectre_kinetic` alla revisione `632b76b` riguarda
`SpectreKinetic.Parser` e i test di parsing. Riprendiamo il verbo iniziale,
gli argomenti nominati e il controllo delle chiavi duplicate. Kinetic può
interpretare anche argomenti liberi e preparare proposte applicative.
EntiaDB richiede identificatori esatti e una grammatica chiusa per ogni
scrittura. Un adattatore esterno potrà convertire una proposta approvata
in nome di azione e parametri. Spectre, Kinetic, GAM e GIP restano opzionali.

## Dizionari di servizio

**Implementato per Atlas e GIP.** Il servizio conosce le azioni disponibili per
l'attore. Una sola funzione restituisce il dizionario completo di quel
contesto, esempi inclusi. L'attore può anche riceverlo direttamente alla
creazione e riutilizzarlo fino al prossimo cambio di catalogo o di permessi.
L'API è descritta in [Definizione e uso](#definizione-e-uso).

Con Kinetic l'adattatore può costruire il dizionario con
`SpectreKinetic.dictionary/1` oppure passare una struttura già pronta a
`SpectreKinetic.render_al_prompt/2`. Per una flotta selezionata, Atlas
potrebbe restituire questo valore.

```elixir
%SpectreKinetic.Dictionary{
  action_ids: ["atlas.move_fleet"],
  keywords: ["SEND", "FLEET", "TO"],
  slots: ["id"],
  examples: ["SEND FLEET TO 13", "SEND FLEET TO 42"]
}
```

Il dizionario e il piano di esecuzione derivano dalla stessa definizione
del servizio. L'attore riceve gli esempi. Il servizio conserva la regola
di associazione, la flotta selezionata e il piano preparato.

| Servizio | Frase | Azione | Valori forniti dal servizio |
| --- | --- | --- | --- |
| Atlas | `SEND FLEET TO {id}` | `atlas.move_fleet` | Riferimento alla flotta selezionata e settore di partenza |
| Atlas | `INVIA FLOTTA AL SETTORE {id}` | `atlas.move_fleet` | Stesso contesto |
| Inventario | `PUT {id}` | `inventory.put` | Inventario attivo e quantità autorizzata |

Con `SEND FLEET TO 13`, il dizionario Atlas riconosce la frase intera e
converte `id` in un intero. Il servizio verifica i permessi sulla flotta
selezionata e associa il parametro `to` al valore 13. Il comando usa
un piano preparato con le API già disponibili. Questo esempio sposta una
flotta esistente dal settore 12 al 13.

```elixir
{:ok, move} =
  EntiaDB.prepare(db, """
  ATOMIC
      REQUIRE $ship IS fleet
      MOVE $ship FROM group sector($from) TO group sector($to)
  END
  """)

{:ok, ship} = EntiaDB.get(db, EntiaDB.object("fleet", "F6"), ref: true)
{:ok, nil, revision} = EntiaDB.execute(db, move, ship: ship, from: 12, to: 13)
```

Il servizio riutilizza `move` per più comandi durante la stessa apertura.
Il testo dell'utente fornisce solo i parametri dichiarati. Rifiutare
frasi ambigue, valori fuori tipo, testo in eccesso e contesto mancante.
Un servizio potrebbe chiamare `put` la propria operazione. In EAL oggi
lo spostamento tra gruppi è `MOVE`.

GIP può usare direttamente l'identificatore e i parametri della stessa azione.
La frase e la chiamata strutturata producono la stessa richiesta.
Autorizzazione ed esecuzione restano separate dal riconoscimento del testo.
Il dizionario risiede nell'adattatore del servizio e le operazioni esterne
restano fuori dalla transazione Rust.

### Definizione e uso

`EntiaDB.define_service/3` riceve le azioni del servizio. Ogni azione
dichiara il testo EAL o l'AST, le frasi con gli slot `{nome}`, il parametro e
il tipo di ogni slot, i parametri forniti dal servizio ed esempi. EntiaDB
prepara il piano e confronta i parametri richiesti con slot e contesto.
Verifica anche che ogni esempio selezioni la propria azione. Una definizione
che non supera i controlli non viene registrata.

```elixir
{:ok, 1} =
  EntiaDB.define_service(db, :atlas, [
    %{
      id: "atlas.move_fleet",
      action: """
      ATOMIC
          REQUIRE $ship IS fleet
          MOVE $ship FROM group sector($from) TO group sector($to)
      END
      """,
      phrases: ["SEND FLEET TO {id}", "INVIA FLOTTA AL SETTORE {id}"],
      slots: %{id: {:to, :integer}},
      context: [:ship, :from],
      examples: ["SEND FLEET TO 13"]
    }
  ])

{:ok, dictionary} = EntiaDB.dictionary(db, :atlas)
# %{action_ids: ["atlas.move_fleet"],
#   keywords: ["SEND", "FLEET", "TO", "INVIA", "FLOTTA", "AL", "SETTORE"],
#   slots: ["id"], examples: ["SEND FLEET TO 13"]}

{:ok, request} = EntiaDB.Service.resolve(db, :atlas, "SEND FLEET TO 13")
{:ok, ^request} = EntiaDB.Service.resolve(db, :atlas, {"atlas.move_fleet", %{id: 13}})
{:ok, nil, revision} = EntiaDB.Service.execute(db, :atlas, request, ship: ship, from: 12)
```

Il dizionario ha le stesse chiavi di `SpectreKinetic.Dictionary`. Parole
chiave e slot seguono l'ordine di comparsa nelle frasi.
`struct!(SpectreKinetic.Dictionary, dictionary)` produce la struttura
attesa da `SpectreKinetic.render_al_prompt/2`. EntiaDB non dipende da
Kinetic.

| Regola | Comportamento |
| --- | --- |
| Parole chiave | Confrontate senza distinguere maiuscole e minuscole. Un valore fra doppi apici non vale come parola chiave. |
| Slot | `:integer` a 64 bit, `:float` e `:string`. Le stringhe con spazi si scrivono fra doppi apici. |
| Frasi | Ogni frase contiene tutti gli slot dichiarati e almeno una parola chiave. Due frasi con le stesse parole e gli stessi tipi di slot nelle stesse posizioni vengono rifiutate. |
| Rifiuti | `:unknown_command` senza corrispondenza o con testo in eccesso, `:ambiguous_command` per più azioni, `:invalid_slot` per un valore fuori tipo, `:missing_context` per il contesto mancante. |
| Versioni | Ogni ridefinizione incrementa la versione. Una richiesta risolta con una versione precedente riceve `:stale_request`. |

I servizi vivono nel livello Elixir, in una tabella ETS per istanza aperta,
e scompaiono con `EntiaDB.close/1`. Il motore Rust vede solo piani preparati
e parametri: le sei operazioni native restano invariate. La persistenza
delle definizioni arriverà con il catalogo P1 e `DEFINE ACTION`. Lo stesso
vale per il filtro del dizionario in base ai permessi dell'attore.

[Torna al piano](../piano.md)
