# Da fare: EntiaDB, EntiaWorld, Atlas

Aggiornato il 2026-12-22. Riprendere da **Prossimi passi**.
Numeri: 500 comandanti, 4 scheduler (`+S 4:4`), persistenza durevole, 1 minuto di gioco.

## Regole decise

- `Empire` è un attore OTP sempre vivo, anche con il giocatore offline. Tiene dati e valori già
  calcolati, usa EntiaDB come archivio. Non si ricalcola ciò che non è cambiato.
- In RAM sta solo la parte di universo dove c'è qualcuno o succede qualcosa.
- Ibernazione di `Empire` dopo 10 minuti senza lavoro, non prima.
- La logica generica va nelle librerie, con nomi generici. Una funzione entra quando Atlas la usa
  e cancella il codice che sostituisce.
- L'interfaccia di Atlas resta com'è. Nessuna compatibilità con i mondi salvati.
- Due imperi non si bloccano mai insieme: si scambiano messaggi.

## Dove siamo (niente è ancora in un commit)

| Repository | Branch | Contenuto |
|---|---|---|
| entia_db | `cache-notify` | avvisi della cache, `mark/2`, mappe binarie, caricamento più rapido, cache di redb limitata, `memory/1` |
| entia_world | `families` | `Families` con zone che dormono, `CellView`, `Spatial` in ETS, `Holdings`, pulizia e riposo degli attori |
| atlas | `entia-universe` | universo riscritto, `Empire` con `Holdings`, iscrizioni |

Ordine di pubblicazione: entia_db, entia_world, atlas (aggiornando i `mix.lock`).

Fatto in Atlas: niente lease, giornale e versioni di settore; una modifica ricalcola solo il suo
sistema; iscrizioni senza conflitti; bonus sommati una volta per impero.
Perso: lo storico delle modifiche ai corpi (i comandi admin finiscono solo nel log).

| Misura | Inizio | Ora (2 corse) | Obiettivo |
|---|---|---|---|
| Vista mappa p50 / p99 | 209 ms / 3,5 s | 14 / 83-177 ms | p99 < 0,3 s, raggiunto |
| Ritardo eventi p50 / p99 | 7,1 / 46 s | 65 ms / 3,1-3,8 s | p99 < 2 s |
| Iscrizioni | 11/s, 86 fallite | circa 146/s, 0 fallite | |
| Memoria di picco | 3,3 GB | 1,8 GB | < 2 GB, raggiunto |

Galassia vuota da 4.000 sistemi (42.310 corpi), senza giocatori: da 793 a circa 540 MB in tutto.
Atlas 188; EntiaDB +157 (era 230); vista dell'universo +190, di cui solo 26 MB in ETS (erano 116).
Il resto è memoria usata per costruirla e non restituita al sistema.

## Prossimi passi

### 1. entia_db

- [x] Limite alla cache di redb (8 MB): commit e checkpoint invariati, backup da 0,40 a 0,51 s.
- [x] `DB.memory/1`: oggetti, byte dei campi e byte di gruppi e indici, per tipo.
- [ ] Valori uguali condivisi: un corpo occupa 3,4 KB, di cui 2,3 KB di campi per 1,2 KB di dati.
      Aspetto grafico, mondo e settore sono copie identiche ripetute per ogni corpo.
- [ ] Appartenenze più leggere: 1 KB a corpo. Un `BTreeSet` con un solo elemento riserva un nodo da
      circa 450 byte. (L'ipotesi che fossero la voce maggiore era sbagliata: sono il 30%.)
- [ ] Oggetti freddi: compattare in un blocco ciò che non si usa da un po', riaprirlo alla prima
      lettura. Chiavi e indici restano pronti. Solo se i numeri dopo gli altri punti lo chiedono.

### 2. entia_world

- [x] **Zone che dormono** (`Families`): in RAM restano posizione, raggio e appartenenza; i corpi si
      caricano quando qualcuno li legge e si scaricano dopo un minuto. Atlas tiene sempre le sorgenti
      di campi (stelle, buchi neri, nebulose), non i loro sistemi.
- [ ] Costruzione della vista a blocchi: oggi legge tutto insieme (2,2 s, circa 160 MB non restituiti).
- [ ] Attesa: il primo lettore di un sistema addormentato passa dal processo della vista. Misurare
      con molti giocatori sparsi.
- [ ] **Scadenze**: durevoli, eseguite una volta, annullabili e spostabili.
      In Atlas sostituiscono `ScheduledEvent`, `EventQueue` e gran parte di `Recovery`.
- [ ] **Accordi tra attori**: impegno, conferma, consegna, restituzione se scade il tempo.
- [ ] **Quantità nel tempo**: valore, ritmo, massimo; si sa in anticipo quando finisce o si riempie.
- [ ] **Bonus**: ogni fonte li dichiara, l'attore tiene il totale (oggi `Research.Effects`).
- [ ] **Viaggi e incontri**: ingressi e uscite da un'area calcolati in anticipo (oggi `FleetIndex`).
- [ ] Da ricontrollare: `test/record_test.exs:77` (aggiornamenti concorrenti) fallito una volta, poi
      verde in 16 suite sotto carico. Ora l'asserzione mostra l'errore.

### 3. Atlas

- [ ] `Empire`: a ogni modifica rilegge ancora tutto (`reload` -> `Snapshot.load`). Aggiornare solo
      il pezzo cambiato usando ciò che restituisce `Holdings.apply_changes/3`.
- [ ] Le letture dal database sono il costo maggiore (42% della CPU all'ultimo profilo): usare i record tenuti da
      `Empire` anche nelle transazioni, con la loro revisione, e per le navi (`preload(:ships)`).
- [ ] Ogni impero è iscritto al canale comune della copertura sonde: verificare se un avviso li
      sveglia tutti; se sì, avvisare solo gli interessati.
- [ ] Missioni `repair`, `assist`, `tow`, `refuel`: falliscono quasi sempre in simulazione. Capire se
      è un bug o se ai bot mancano le scorte (`assistance_supplies_missing`).
- [ ] Test ballerino: `game_interactions_test.exs` "research opens a floating dossier" (circa 1 su 3).
- [ ] 86 test rossi, tutti rossi anche prima. Molti chiamano funzioni già tolte: `Registry.index`,
      `finish_expedition`, `Events.next_attempt`, `EventQueue.actor`, `PatrolWatch.handle_event/1`.
      Altri inseriscono viaggi e politiche in uno stato non più valido.
- [ ] 15 test JavaScript rossi (anche prima), 1 ciclo di compilazione, 122 segnalazioni Dialyzer
      (erano 185), stile Credo dei file toccati.
- [ ] Documenti da aggiornare: `docs/development/*`, `docs/kernel.md` citano giornale, settori con
      versione e `:universe_objects`.
- [ ] Poi, come da piano: miniere e basi, commercio, battaglie, spionaggio.

## Idee scartate o rimandate

- Ciclo periodico di garbage collection: non serve. Si pulisce dopo un lavoro che lascia più di 2 MB;
  senza, 500 imperi salivano da 3 MB a 1,27 GB in 90 secondi.
- Cache globale dei bonus: tolta, li tiene `Empire`.
- Corpi mai toccati generati dal seme invece che salvati: grande risparmio, ma troppe parti di Atlas
  leggono i corpi dal database. Riparlarne dopo gli oggetti freddi.

## Come misurare

    # in atlas; una sola misura per volta, con la macchina libera
    MIX_ENV=test ERL_FLAGS="+S 4:4" mix run --no-start scripts/load/simulation.exs \
      --players 500 --minutes 1 --sample 5 --think 15 --persistence durable

Una corsa varia molto: farne almeno tre. Ogni corsa lascia circa 220 MB in `/tmp/atlas-load-*`.
