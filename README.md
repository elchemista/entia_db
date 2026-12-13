# EntiaDB

**EntiaDB** è un progetto di database reattivo a oggetti per Elixir.
L'applicazione descrive un'azione e sceglie cosa osservare. Il motore Rust
esegue l'intera transazione sui dati e restituisce alla BEAM solo il risultato
richiesto attraverso Rustler.

**Stato del progetto** · Pianificazione. Il repository contiene la struttura
iniziale e il [piano di sviluppo](piano.md). L'implementazione è in attesa di
approvazione. I progetti Mix e Cargo verranno creati nella prima fase.

## Un'azione, più osservatori

In Atlas, la flotta F6 può appartenere al settore 12, all'impero A e alla
missione 5. Tutti e tre i gruppi fanno riferimento alla stessa flotta.
Quando F6 cambia settore e consuma carburante in una sola transazione,
chi osserva il vecchio settore vede l'uscita, chi osserva quello nuovo
vede l'ingresso e chi segue il carburante vede il nuovo valore.
Tutti gli eventi condividono la stessa revisione.

L'applicazione può preparare una volta l'azione di trasferimento e poi passare
il riferimento alla flotta, il settore di destinazione e il consumo. Se nel
frattempo la flotta è cambiata, il motore segnala il conflitto prima di
applicare l'azione. Chi osserva F6 può conservare lo snapshot ricevuto e
leggerne i campi anche dopo un altro spostamento.

## Progetto

- [Piano e prove di accettazione](piano.md) · Priorità, consistenza, recupero e benchmark previsti.
- [Entia Action Language](docs/azioni.md) · Testo, AST e azioni preparate sullo stesso motore Rust.
- [Riferimenti e consegna dei dati](docs/riferimenti.md) · API Rustler, snapshot immutabili, proiezioni, binary e cache ETS.

## Struttura prevista

| Percorso | Responsabilità |
| --- | --- |
| [`native/entia_db_core/`](native/entia_db_core/) | Linguaggio, piani di esecuzione, transazioni, persistenza, indici e sottoscrizioni in Rust |
| [`native/entia_db_nif/`](native/entia_db_nif/) | Adattatore Rustler, conversione dei dati e gestione delle risorse native |
| [`lib/entia_db/`](lib/entia_db/) | API pubblica Elixir `EntiaDB`, supervisione OTP e consegna degli eventi ai processi |
| [`test/`](test/) | Test ExUnit del contratto pubblico e dell'integrazione con la NIF |
