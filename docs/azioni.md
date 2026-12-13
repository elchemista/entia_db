# Entia Action Language

**Proposta** · Entia Action Language (EAL) è il nome provvisorio del linguaggio
di EntiaDB. Gli esempi definiscono il comportamento da verificare. Il parser
e il motore sono ancora da implementare.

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
| `REACT` · Reazioni | `WHEN`, `ON MESSAGE`, `EMIT` |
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
del nodo AST. Confrontare `chumsky` e `winnow` sugli stessi casi prima di
scegliere il parser.

Per P0 l'esecuzione ammette blocchi finiti con limiti su byte, profondità,
istruzioni, oggetti toccati, eventi e dimensione del risultato. Le azioni
possono usare solo dati interni. Chiamate di rete, codice arbitrario, cicli,
ricorsione e callback applicative sono esclusi dal commit.

## Esecuzione e strumenti per gli agenti

| Richiesta | Risultato e garanzie |
| --- | --- |
| `VALIDATE` | Controlla forma, nomi, tipi, parametri, limiti e permessi verificabili senza eseguire le modifiche. Segnala le precondizioni ancora da valutare. |
| `SIMULATE` | Usa lo stesso esecutore su una vista isolata alla revisione R. Restituisce differenze consentite, oggetti coinvolti ed eventi previsti. Lascia intatti dati, registro, revisioni, mailbox e flussi. |
| `EXECUTE` | Rivaluta permessi, versioni e precondizioni nella transazione reale. Una simulazione precedente non prenota risorse. |
| `DESCRIBE`, `LIST`, `EXPLAIN` | In P1 il catalogo espone schemi, parametri, appartenenze, operazioni disponibili e indici scelti, limitati alla visibilità del chiamante. |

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
Le reazioni `WHEN` successive al commit consumano eventi persistiti con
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

[Torna al piano](../piano.md)
