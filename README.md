# EntiaDB

**EntiaDB** è un progetto di database reattivo a oggetti per Elixir.
Il motore sarà scritto in Rust e verrà caricato nella BEAM tramite NIF Rustler.

**Stato del progetto** · Pianificazione. Il repository contiene la struttura
iniziale e il [piano di sviluppo](piano.md). L'implementazione è in attesa di
approvazione. I progetti Mix e Cargo verranno creati nella prima fase.

## Un oggetto, più gruppi

In Atlas, la flotta F6 può appartenere al settore 12, all'impero A e alla
missione 5. Tutti e tre i gruppi fanno riferimento alla stessa flotta.
Quando F6 cambia settore e consuma carburante in una sola transazione,
chi osserva il vecchio settore vede l'uscita, chi osserva quello nuovo
vede l'ingresso e chi segue il carburante vede il nuovo valore.
Tutti gli eventi condividono la stessa revisione.

Questo scenario guiderà la verifica della prima versione.

## Struttura prevista

| Percorso | Responsabilità |
| --- | --- |
| [`native/entia_db_core/`](native/entia_db_core/) | Motore Rust indipendente dalla BEAM, persistenza, transazioni, indici e flussi di modifiche |
| [`native/entia_db_nif/`](native/entia_db_nif/) | Adattatore Rustler, conversione dei dati e gestione delle risorse native |
| [`lib/entia_db/`](lib/entia_db/) | API pubblica Elixir `EntiaDB`, supervisione OTP e consegna degli eventi ai processi |
| [`test/`](test/) | Test ExUnit del contratto pubblico e dell'integrazione con la NIF |

Il [piano](piano.md) definisce l'ordine di lavoro, il protocollo di sottoscrizione
e le prove da superare prima di estendere il motore.
