# Regole EAL

**Implementato (R1)** · Una regola descrive in EAL «quando succede X, esegui
Y». Il database propaga da solo riserve, trasferimenti e stati derivati,
per impostazione predefinita nella stessa transazione dell'azione che li provoca. Elixir non interviene.
Le regole non dipendono dal dominio: qui un ordine riserva la merce e una
scorta sotto soglia segnala il riordino.

```text
DEFINE RULE reserve_stock
  ON order CREATE
  DO
    REQUIRE item($self.sku).stock >= $self.quantity
    DECREASE item($self.sku).stock BY $self.quantity
    SET $self.status TO "reserved"
END

DEFINE RULE flag_restock
  ON item WHEN $self.stock < $self.reorder_at
  DO
    SET $self.restock TO true
    EMIT "restock_needed" WITH sku = $self.id, stock = $self.stock
END
```

L'applicazione crea solo l'ordine. Riserva, stato dell'ordine, segnale di
riordino ed evento producono **una sola revisione**: gli osservatori ricevono
i delta insieme e `SIMULATE` mostra in anticipo l'effetto completo. Se la
scorta non basta, il `REQUIRE` della regola annulla anche la creazione
dell'ordine.

Lo stesso schema vale per altri domini: un veicolo che consuma batteria
quando cambia hub (`ON vehicle MOVE FROM group hub(*) TO group hub(*)`), un
dispositivo che segnala un allarme quando la temperatura supera una soglia
(`ON sensor WHEN $self.temperature > 80`), un'attività che si chiude quando
l'ultima sottoattività è completata (`ON EVENT "subtask_done"`).

## Definizione

| Istruzione | Effetto |
| --- | --- |
| `DEFINE RULE nome ON … [AS $alias] [WHERE filtro] DO … END` | Verifica e installa la regola. Ridefinire lo stesso nome la sostituisce. |
| `DROP RULE nome` | Rimuove la regola. |
| `EntiaDB.rules(db)` | Elenca le regole installate. |

Le istruzioni si inviano con `EntiaDB.execute/3` come testo, senza parametri.
La definizione è salvata nel catalogo, nello stesso commit, e ricompilata
alla riapertura.

## Trigger e binding

| Trigger | Quando scatta | Binding |
| --- | --- | --- |
| `ON EVENT "nome"` | un `EMIT` della transazione | `$event` (payload, record) |
| `ON tipo CREATE` | l'oggetto viene creato | `$self` |
| `ON tipo DELETE` | l'oggetto viene cancellato | `$self` (solo identità), `$old` |
| `ON tipo CHANGE campo` | il valore del campo cambia | `$self`, `$old`, `$new` |
| `ON tipo WHEN condizione` | la condizione **diventa** vera | `$self` |
| `ON tipo ENTER group g(*)` · `EXIT` | ingresso o uscita da un gruppo | `$self`, `$group` (`name`, `key`) |
| `ON tipo ENTER nome` · `EXIT` | ingresso o uscita da un gruppo dinamico | `$self`, `$group` |
| `ON tipo MOVE FROM group g(*) TO group h(*)` | uscita ed entrata nella stessa transazione | `$self`, `$jump` (`from`, `to`) |
| `ON tipo LINK relazione` · `UNLINK` | l'oggetto crea o rimuove un arco | `$self`, `$other` (oggetto) |

`g(*)` accetta qualsiasi chiave, `g(12)` solo quella indicata. `AS $nome`
rinomina il binding fra parentesi: `$event`, `$group`, `$jump` o `$other`.

I record (`$event`, `$old`, `$new`, `$group`, `$jump`) sono in sola lettura e
si leggono con `$nome.campo`. Possono comparire nelle espressioni e nelle
identità, come in `item($self.sku)` o `warehouse($e.site)`. Una regola non vede i parametri
dell'azione che l'ha attivata.

Una condizione `WHEN` viene valutata anche sullo stato precedente
dell'oggetto, quindi può leggere solo campi di `$self` e letterali. Un campo
assente la rende falsa.

## Semantica

1. L'azione esegue il proprio corpo.
2. Il motore confronta lo stato della transazione con quello visto al
   passaggio precedente: oggetti creati e cancellati, campi cambiati, gruppi
   (compresi i dinamici), archi, eventi nuovi.
3. Le regole corrispondenti scattano in ordine deterministico: per
   identità, poi per nome della regola; gli eventi in ordine di emissione.
   Ogni regola scatta al più una volta per istanza del trigger nella stessa
   transazione.
4. Gli effetti delle regole producono un nuovo delta, fino al punto fisso.
5. Segue il commit, con persistenza, indici, aggregati e notifiche.

`WHERE` **filtra**: se è falsa la regola non scatta e l'azione prosegue. Un
errore nel corpo, compreso un `REQUIRE` falso, **annulla l'intera
transazione**. Il messaggio d'errore indica la regola e l'oggetto o l'evento
che l'ha attivata.

| Limite | Valore | Errore |
| --- | --- | --- |
| Profondità di cascata | 8 livelli | `limit_exceeded`, con le regole ancora attive |
| Attivazioni per transazione | 1.024 | `limit_exceeded` |
| Istruzioni di regola per transazione | 8.192 | `limit_exceeded` |

`SIMULATE` restituisce anche `fired`, l'elenco delle regole che scatterebbero:

```elixir
{:ok, %{fired: [%{rule: "reserve_stock", object: {:object, "order", 1001}, depth: 1},
                %{rule: "flag_restock", object: {:object, "item", "SKU-1"}, depth: 2}]}, _} =
  EntiaDB.execute(db, ~s|SIMULATE CREATE order(1001) WITH sku = "SKU-1", quantity = 8|)
```

## Regole asincrone

```text
DEFINE RULE audit ON item CHANGE stock
  WHERE $new.stock < $old.stock
  AFTER COMMIT DO
    EMIT "reduced" WITH sku = $self.id, previous = $old.stock, current = $new.stock
END
```

Il filtro viene valutato nella transazione di origine. Questa salva nel
catalogo il sorgente e i parametri del lavoro, identificato dalla coppia
`{revisione, progressivo}`. Il corpo usa i record del trigger salvati e
legge gli oggetti per identità al momento dell'esecuzione. Una modifica o
rimozione della regola non modifica i lavori già accodati. `SIMULATE`
riporta le attivazioni senza accodarle.

Il processo OTP riprende la coda alla riapertura. Ogni esecuzione riuscita
conferma insieme effetti e rimozione del lavoro. Un errore del corpo
lascia intatto il commit originale. Dopo 200 e 400 ms avvengono i due
tentativi successivi. `EntiaDB.after_commit_jobs/1` mostra i lavori in
attesa e quelli falliti definitivamente. Un errore di persistenza lascia
il lavoro in coda. La cascata asincrona ha al massimo 8 livelli e un budget
di 1.024 attivazioni per origine, ripartito fra i lavori figli. Le scritture
che includono la coda richiedono la politica `:durable`.

## Limiti attuali e passi successivi

- Le regole scattano sulle azioni EAL e sui gestori di messaggi. Non scattano
  sui commit interni del timer: campionamento dei campi temporali, scadenze
  TTL e comandi di catalogo.
- Le reazioni registrate con `EntiaDB.when_changed/3` restano attive e si
  alternano alle regole fino al punto fisso. Convertirle in regole EAL è il
  passo successivo.
- Solo testo: la forma AST strutturata di `DEFINE RULE` non esiste ancora.
- **R2.** `START $self.battery RATE -2 PER SECOND MIN 0` e `STOP $self.battery` nel
  corpo delle regole, per collegare i campi temporali a ingressi e uscite.

[Torna al README](../README.md)
