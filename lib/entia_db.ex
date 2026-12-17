defmodule EntiaDB do
  @moduledoc """
  Database reattivo a oggetti, indipendente dal dominio: oggetti con identità,
  campi, appartenenze a più gruppi e relazioni. L'applicazione descrive
  un'azione e sceglie cosa osservare; il motore Rust esegue l'intera
  transazione e restituisce solo il risultato richiesto.

      {:ok, db} = EntiaDB.open("data/logistics.redb")

      {:ok, dispatch} =
        EntiaDB.prepare(db, \"\"\"
        ATOMIC
            REQUIRE $vehicle IS vehicle
            REQUIRE $vehicle.battery >= $cost
            DECREASE $vehicle.battery BY $cost
            MOVE $vehicle FROM group hub($from) TO group hub($to)
            RETURN $vehicle.battery
        END
        \"\"\")

      {:ok, 450, revision} =
        EntiaDB.execute(db, dispatch, %{
          vehicle: EntiaDB.object("vehicle", "V6"),
          cost: 50,
          from: 12,
          to: 13
        })

  Le azioni si possono inviare come testo EAL, come AST strutturato
  (vedi `execute/3`) o come piano preparato con `prepare/2`.
  """

  alias EntiaDB.{Error, Native, Subscription}

  @type db :: reference()
  @type plan :: reference()
  @type key :: integer() | String.t()
  @type identity :: {:object, String.t(), key()}
  @type actor :: {:actor, atom() | String.t(), key()}
  @type action :: String.t() | atom() | tuple() | plan()
  @type result :: term()
  @type revision :: non_neg_integer()

  @ast_version 1

  @doc """
  Apre o crea un database nel percorso indicato.

  Opzioni:

    * `:namespace` — isola dati e catalogo in un file dedicato sotto PATH.namespaces.
    * `:caches` — viste ETS opzionali con nome, per esempio
      `[universe: [selector: {:type, :sector}, async: true, compressed: true]]`.
      Si recuperano con `EntiaDB.Cache.fetch/2`. Vedi `cache/3`.
    * `:persistent_history` — salva la finestra di replay, ereditata alle
      aperture successive. Disattivata sui nuovi file, `false` rimuove lo storico salvato.
    * `:wal` — `true` sincronizza un registro append-only con checkpoint su
      redb a 4 MiB. Un intero positivo imposta la soglia in byte. Il valore
      predefinito `false` scrive direttamente in redb. La riapertura recupera
      sempre il WAL attivo. Conservare il file `.wal` accanto al database.
      I commit `DURABLE` attendono la sincronizzazione del registro.
      `DEFINE WORLD ... PERSIST BUFFERED 50 MS END` pubblica in RAM prima
      del flush. Un arresto può perdere le modifiche ancora in attesa.
    * `:persistence` — modalità per tipo, ad esempio `[session: :memory, sensor: {:buffered, 100}]`
    * `:history` — numero massimo di commit conservati nell'anello in RAM
      dell'istanza (predefinito 256). Con `0` rimangono attive le notifiche
      in diretta. `:log_retention` è un alias per compatibilità.
    * `:commit` configura i limiti di ammissione per istanza. Valori
      predefiniti `[max_batch_size: 128, max_batch_bytes: 8_388_608,
      max_queue_size: 8192, max_queue_bytes: 67_108_864]`. Una richiesta
      troppo grande o senza posto in coda fallisce con `:overloaded`.
    * `:delivery` configura la consegna asincrona. Valori predefiniti
      `[workers: 4, max_queue_bytes: 67_108_864, max_lane_batch: 256,
      max_lane_bytes: 4_194_304]`. Con budget esaurito le sottoscrizioni
      interessate ricevono `{:resync_required, id}`. I byte sono stimati
      prima della compressione e comprendono gli invii in corso.
    * `:temporal_interval` — intervallo minimo in millisecondi fra due
      campionamenti in background dei campi temporali osservati (predefinito
      100). Le operazioni esplicite leggono sempre il valore all'istante esatto.
    * `:max_pending` — finestra predefinita, in messaggi, delle sottoscrizioni
      senza `:max_pending` proprio.
    * `:max_pending_bytes` — finestra predefinita in byte (stima codificata)
      delle sottoscrizioni con `:max_pending`; senza, 64 MiB.

  La riapertura ricarica lo storico persistente contiguo, se attivo.
  Una politica `:memory` invalida i cursori al riavvio. Per garantire la
  continuità del replay usare un namespace separato per i dati volatili.
  La prima apertura di un file v1 lo aggiorna al formato v2 e
  rimuove il vecchio registro di replay su disco.
  """
  @spec open(Path.t(), keyword()) :: {:ok, db()} | {:error, Error.t()}
  def open(path, opts \\ []) do
    {policies, opts} = pop_option(opts, :persistence)
    {caches, opts} = pop_option(opts, :caches)
    {runtime, opts} = pop_option(opts, :runtime)

    with {:ok, runtime} <- checked(fn -> Keyword.validate!(runtime, [:workers, :batch_size]) end),
         {:ok, db} <- path |> to_string() |> Native.open(opts) |> wrap(),
         :ok <- configure_runtime(db, runtime) do
      config = if policies == [], do: :ok, else: command(db, {:policies, policies})

      case config do
        success when success == :ok or elem(success, 0) == :ok ->
          start_instance(db, caches)

        error ->
          Native.close(db)
          error
      end
    end
  end

  @doc """
  Copia isolata dello stato corrente, solo in RAM: oggetti, gruppi, indici,
  regole, azioni e attori, alla revisione attuale. Le azioni sul fork non
  toccano `db` e nulla va su disco. Si usa come un database qualsiasi e si
  scarta con `close/1`: per provare una sequenza di azioni e confrontare i
  risultati di più strategie prima di eseguirne una sul database reale.

      {:ok, trial} = EntiaDB.fork(db)
      {:ok, _, _} = EntiaDB.execute(trial, :attack, ship: ship)
      {:ok, outcome} = EntiaDB.get(trial, target)
      :ok = EntiaDB.close(trial)
  """
  @spec fork(db()) :: {:ok, db()} | {:error, Error.t()}
  def fork(db) do
    with {:ok, forked} <- db |> Native.fork() |> wrap() do
      EntiaDB.Runtime.configure(forked, EntiaDB.Runtime.options(db))
      start_instance(forked)
    end
  end

  defp configure_runtime(db, runtime) do
    runtime = Keyword.merge([workers: System.schedulers_online(), batch_size: 256], runtime)
    EntiaDB.Runtime.configure(db, runtime)
  rescue
    e in ArgumentError ->
      Native.close(db)
      {:error, %Error{code: :invalid_param, phase: :validate, message: Exception.message(e)}}
  end

  @doc """
  Attende i backup in corso, chiude l'istanza, termina le sottoscrizioni
  e invalida i piani.
  I riferimenti già consegnati restano leggibili.
  """
  @spec close(db()) :: :ok | {:error, Error.t()}
  def close(db) do
    EntiaDB.Service.forget(db)

    case Native.close(db) do
      :ok -> EntiaDB.Runtime.close(db)
      error -> wrap(error)
    end
  end

  @doc """
  Salva il database aperto in un nuovo file redb e restituisce
  `{:ok, revisione}`. Le scritture possono proseguire durante la copia.

  Include il catalogo e le scritture `:buffered` ancora in attesa, che vengono
  rese durevoli anche nell'originale. Con `compression: :gzip` comprime il file.
  Include lo storico persistente, i servizi durevoli e la coda AFTER COMMIT.
  Esclude gli oggetti `:memory`, lo storico solo in RAM,
  le sottoscrizioni e i lease.
  Se il file esiste, restituisce l'errore `:already_exists`.
  """
  @spec backup(db(), Path.t(), keyword()) :: {:ok, revision()} | {:error, Error.t()}
  def backup(db, path, opts \\ []) do
    with {:ok, opts} <- checked(fn -> Keyword.validate!(opts, compression: :none) end) do
      case opts[:compression] do
        mode when mode in [:none, :gzip, true, false] ->
          db |> Native.execute(:backup, {path, mode in [:gzip, true]}) |> wrap()

        _ ->
          {:error,
           %Error{
             code: :invalid_param,
             phase: :validate,
             message: "expected :none or :gzip compression"
           }}
      end
    end
  end

  @doc "Verifica checksum, formato, oggetti e catalogo, senza aprire un database scrivibile. Riconosce gzip."
  @spec verify_backup(Path.t()) :: {:ok, map()} | {:error, Error.t()}
  def verify_backup(path), do: Native.execute(path, :verify_backup, nil) |> wrap()

  @doc """
  Verifica il backup, ne crea una copia in un percorso nuovo e la apre.
  Restituisce `{:ok, db}` come `open/2`. Il backup resta invariato e una
  destinazione esistente produce l'errore `:already_exists`.

  Riconosce automaticamente gzip. Conserva `db_id`, politiche di persistenza e
  scadenze. Accetta `:namespace`, `:history` (o `:log_retention`),
  `:persistent_history`, `:wal` e `:temporal_interval`, come `open/2`.

      {:ok, revision} = EntiaDB.backup(db, "backups/logistics.redb")
      {:ok, restored} = EntiaDB.restore("backups/logistics.redb", "data/restored.redb")
  """
  @spec restore(Path.t(), Path.t(), keyword() | map()) :: {:ok, db()} | {:error, Error.t()}
  def restore(backup_path, path, opts \\ []) do
    with {:ok, db} <- Native.open({:restore, backup_path, path}, opts) |> wrap() do
      start_instance(db)
    end
  end

  defp pop_option(opts, key) when is_map(opts), do: Map.pop(opts, key, [])
  defp pop_option(opts, key), do: Keyword.pop(opts, key, [])

  defp start_instance(db, caches \\ []) do
    with :ok <- EntiaDB.Service.reload(db),
         :ok <- EntiaDB.Cache.configure(db, caches) do
      EntiaDB.Runtime.wake(db)
      {:ok, db}
    else
      error ->
        close(db)
        error
    end
  end

  @doc """
  Restituisce identità, revisione, numero di oggetti e sottoscrizioni.
  `history_capacity` e `history_count` indicano capacità e occupazione in commit.
  `log_start` è la prima revisione disponibile, oppure `revision + 1` ad anello
  vuoto. Il più vecchio cursore valido per `since` è `log_start - 1`.
  """
  @spec info(db()) :: {:ok, map()} | {:error, Error.t()}
  def info(db), do: db |> Native.execute(:info, nil) |> wrap()

  @doc "Contatori di esecuzione e commit dall'apertura. Tempi cumulativi e percentili approssimati in microsecondi."
  @spec metrics(db()) :: {:ok, map()} | {:error, Error.t()}
  def metrics(db), do: Native.execute(db, :metrics, nil) |> wrap()

  @doc "Riepilogo dello stato corrente, delle prestazioni e delle regole asincrone in attesa o fallite."
  @spec diagnostics(db()) :: {:ok, map()} | {:error, Error.t()}
  def diagnostics(db) do
    with {:ok, info} <- info(db),
         {:ok, metrics} <- metrics(db),
         {:ok, jobs} <- after_commit_jobs(db) do
      {:ok, %{info: info, metrics: metrics, jobs: jobs}}
    end
  end

  @doc "Lavori AFTER COMMIT con identificatore, revisione di origine ed eventuale ultimo errore."
  @spec after_commit_jobs(db()) :: {:ok, [map()]} | {:error, Error.t()}
  def after_commit_jobs(db) do
    with {:ok, jobs} <- read(db, {:jobs}) do
      {:ok,
       Enum.map(jobs, fn {id, origin, name, attempts, error, failed} ->
         %{id: id, origin: origin, rule: name, attempts: attempts, error: error, failed: failed}
       end)}
    end
  end

  @doc """
  Valore binario opaco per un campo o parametro, fino a 1 MiB. Le letture
  restituiscono direttamente il binary. Usare di nuovo `bytes/1` per scriverlo.
  """
  @spec bytes(binary()) :: {:bytes, binary()}
  def bytes(data) when is_binary(data), do: {:bytes, data}

  @doc "Serializza un termine in ETF per un campo opaco. Il core conserva solo i byte."
  @spec etf(term()) :: {:bytes, binary()}
  def etf(value), do: bytes(:erlang.term_to_binary(value))

  @doc "Riferimento locale a un processo, pronto per un campo binario o un messaggio."
  @spec pid(pid()) :: {:bytes, binary()}
  def pid(process), do: bytes(encode_pid(process))

  @doc """
  Codifica un PID locale per la sessione corrente dell'applicazione EntiaDB.
  Usare `pid/1` per salvarlo. L'indirizzo stabile rimane l'identità dell'attore.
  """
  @spec encode_pid(pid()) :: binary()
  def encode_pid(process) when is_pid(process) and node(process) == node() do
    data = :erlang.term_to_binary(process)
    <<"EP", 1, pid_tag(data)::binary, data::binary>>
  end

  @doc """
  Decodifica solo riferimenti locali integri con processo ancora vivo.
  Un riavvio dell'applicazione invalida i riferimenti precedenti.
  Un PID può terminare anche subito dopo la verifica.
  """
  @spec decode_pid(term()) :: {:ok, pid()} | {:error, :stale_pid | :invalid_pid}
  def decode_pid({:bytes, data}) when is_binary(data), do: decode_pid(data)

  def decode_pid(<<"EP", 1, tag::binary-size(16), 131, 88, rest::binary>>)
      when byte_size(rest) <= 2048 do
    data = <<131, 88, rest::binary>>

    # Prima di decodificare ETF, verifica che sia stato prodotto qui da encode_pid/1.
    with true <- :crypto.hash_equals(tag, pid_tag(data)),
         process when is_pid(process) and node(process) == node() <-
           :erlang.binary_to_term(data, [:safe]),
         true <- Process.alive?(process) do
      {:ok, process}
    else
      _ -> {:error, :stale_pid}
    end
  end

  def decode_pid(_), do: {:error, :invalid_pid}

  defp pid_tag(data) do
    key = :persistent_term.get({__MODULE__, :pid_key})
    :crypto.macN(:hmac, :sha256, key, data, 16)
  end

  @doc "Costruisce un'identità da passare come parametro."
  @spec object(String.t() | atom(), key()) :: identity()
  def object(type, id), do: {:object, to_string(type), id}

  @doc """
  Verifica un'azione una volta e restituisce un piano riutilizzabile
  nella stessa istanza.
  """
  @spec prepare(db(), String.t() | tuple()) :: {:ok, plan()} | {:error, Error.t()}
  def prepare(db, action), do: db |> Native.prepare(normalize(action)) |> wrap()

  @doc """
  Esegue un'azione in modo atomico e restituisce `{:ok, result, revision}`.

  `action` può essere:

    * testo EAL, per esempio `"SET $ship.status TO \\"idle\\""`;
    * un AST strutturato, per esempio
      `{:atomic, [{:decrease, {:field, {:param, "item"}, "stock"}, {:param, "quantity"}}]}`
      (la busta `{:eal, 1, ...}` viene aggiunta se assente);
    * un piano restituito da `prepare/2`.

  `params` è una mappa o una keyword list. I valori sono scalari (`nil`,
  booleani, numeri, stringhe), identità costruite con `object/2` oppure
  riferimenti `EntiaDB.Ref`.

  `revision` è la revisione del commit, o quella corrente se l'azione non
  ha modificato nulla. Con `VALIDATE` e `SIMULATE` non avviene alcun commit.

  `ATOMIC` equivale a `ATOMIC STRONGEST`. La policy più durevole si applica
  a tutte le modifiche persistenti; gli oggetti `MEMORY` restano sempre e
  solo in RAM. Con `ATOMIC RELAXED`
  ogni oggetto mantiene la propria policy e dopo un arresto può rimanere
  solo una parte delle modifiche su disco.

  Puoi dichiarare più policy in una chiamata separata. Il catalogo le
  conserva alla riapertura. Vedi anche `persistence/4`.

      EntiaDB.execute(db, "DEFINE TYPE fleet PERSIST DURABLE
                          DEFINE GROUP fleet PERSIST BUFFERED 50 MS OVERRIDE")
  """
  @spec execute(db(), action(), map() | keyword()) ::
          {:ok, result(), revision()} | {:error, Error.t()}
  def execute(db, action, params \\ %{}) do
    case action do
      <<"DEFINE ACTION ", rest::binary>> when params == %{} or params == [] ->
        case String.split(rest, ~r/\s+AS\s+/i, parts: 2) do
          [name, source] ->
            define_action(db, String.trim(name), source)

          _ ->
            {:error,
             %Error{
               code: :syntax_error,
               phase: :parse,
               message: "expected DEFINE ACTION name AS action"
             }}
        end

      _ ->
        run_action(db, action, params)
    end
  end

  @doc """
  Come `execute/3`, solo se lo stato letto da una simulazione è ancora quello:
  `expect: basis` con la base restituita da `explain/3` o da `SIMULATE`.
  Altrimenti `{:error, %Error{code: :stale_simulation}}` e nulla cambia.
  """
  @spec execute(db() | authority(), action(), map() | keyword(), keyword()) ::
          {:ok, result(), revision()} | {:error, Error.t()}
  def execute(db, action, params, opts) do
    case Keyword.fetch(opts, :expect) do
      {:ok, basis} when is_binary(basis) ->
        run_action(db, action, params, basis)

      {:ok, _} ->
        {:error, %Error{code: :invalid_param, message: "expect needs a simulation basis"}}

      :error ->
        execute(db, action, params)
    end
  end

  @doc """
  Spiega le conseguenze di un'azione senza eseguirla, in ordine causale:
  le modifiche (campi cambiati, gruppi in cui un oggetto entra o da cui esce),
  le regole attivate con la loro profondità, gli eventi, i messaggi accodati e
  quante sottoscrizioni riceverebbero una notifica. `basis` permette di
  eseguire poi l'azione solo se lo stato letto non è cambiato:
  `execute(db, action, params, expect: basis)`.

  `action` è un testo EAL o il nome di un'azione registrata.
  """
  @spec explain(db() | authority(), String.t() | atom(), map() | keyword()) ::
          {:ok, map()} | {:error, Error.t()}
  def explain(db, action, params \\ %{}) do
    simulated =
      case action do
        name when is_atom(name) -> {:registered, name, :simulate}
        <<"SIMULATE ", _::binary>> = text -> text
        text when is_binary(text) -> "SIMULATE " <> text
      end

    with {:ok, simulation, revision} <- run_action(db, simulated, params) do
      {:ok, explanation(simulation, revision)}
    end
  end

  defp explanation(sim, revision) do
    objects =
      Enum.map(sim.changes, fn %{object: object, before: before} = change ->
        next = change[:after]
        old = (before && before.groups) || []
        new = (next && next.groups) || []
        before_fields = (before && before.fields) || %{}
        after_fields = (next && next.fields) || %{}

        changed =
          for key <- Enum.uniq(Map.keys(before_fields) ++ Map.keys(after_fields)),
              before_fields[key] != after_fields[key],
              into: %{},
              do: {key, {before_fields[key], after_fields[key]}}

        %{
          object: object,
          action:
            cond do
              before == nil -> :create
              next == nil -> :delete
              true -> :update
            end,
          fields: changed,
          entered: new -- old,
          exited: old -- new
        }
      end)

    %{
      result: sim.result,
      revision: revision,
      changes: objects,
      rules: sim.fired,
      events: sim.events,
      mail: Enum.map(sim.mail, fn {to, name, delay} -> %{to: to, name: name, after: delay} end),
      subscriptions: sim.subscriptions,
      basis: sim.basis
    }
  end

  defp run_action(db, action, params, basis \\ nil) do
    {db, action} =
      case authority(db) do
        {database, []} -> {database, normalize(action)}
        {database, grants} -> {database, {:granted, grants, normalize(action)}}
      end

    # La base resta la busta più esterna.
    action = if basis, do: {:expecting, basis, action}, else: action

    case Native.execute(db, action, params) do
      {:ok, result, revision, :wake} ->
        EntiaDB.Runtime.wake(db)
        {:ok, result, revision}

      {:ok, result, revision} ->
        {:ok, result, revision}

      other ->
        wrap(other)
    end
  end

  @doc """
  Legge un oggetto o l'unico `STATE` di un attore.
  Con `ref: true` restituisce un `EntiaDB.Ref`, altrimenti
  la mappa dei campi. fields: limita la proiezione. delivery: :binary restituisce ETF.
  """
  @spec get(db(), identity() | actor(), keyword()) ::
          {:ok, map() | reference() | binary()} | {:error, Error.t()}
  def get(db, target, opts \\ [])

  def get(db, {:actor, name, key} = actor, []) when is_atom(name) or is_binary(name) do
    case Native.try_read(db, :actor, to_string(name), key) do
      :retry -> get_actor(db, actor, [])
      result -> result
    end
  end

  def get(db, {:actor, _, _} = actor, opts), do: get_actor(db, actor, opts)

  def get(db, {:object, type, id}, opts) do
    if opts[:delivery] == :binary do
      with {:ok, rows, _} <-
             snapshot(db, object(type, id), Keyword.take(opts, [:delivery, :fields])) do
        case rows do
          [{_, data}] ->
            {:ok, data}

          [] ->
            {:error, %Error{code: :not_found, phase: :execute, message: "object does not exist"}}
        end
      end
    else
      get_object(db, type, id, opts)
    end
  end

  defp get_actor(db, actor, opts) do
    with {:ok, [object]} <- read(db, {:state_target, actor}), do: get(db, object, opts)
  end

  defp get_object(db, type, id, []) do
    case Native.try_read(db, :get, to_string(type), id) do
      :retry -> execute_get(db, type, id, [])
      result -> result
    end
  end

  defp get_object(db, type, id, opts), do: execute_get(db, type, id, opts)

  defp execute_get(db, type, id, opts) do
    get_opts =
      %{ref: Keyword.get(opts, :ref, opts[:delivery] == :reference)}
      |> then(fn o ->
        case Keyword.fetch(opts, :fields) do
          {:ok, fields} -> Map.put(o, :fields, Enum.map(fields, &to_string/1))
          :error -> o
        end
      end)

    case execute(db, {:get, {:object, to_string(type), {:lit, id}}, get_opts}) do
      {:ok, result, _revision} -> {:ok, result}
      error -> error
    end
  end

  @doc """
  Apre una sottoscrizione e consegna i messaggi al processo chiamante.

  `selector` è un testo `WATCH` oppure un selettore strutturato:
  `{:object, tipo, id}`, `{:group, nome, chiave}`,
  `{:group, nome, chiave, tipo}` o `{:events, nome | nil}`.

  Opzioni:

    * `:fields` — campi da consegnare (solo selettore strutturato);
    * :where — {campo, valore} oppure {operatore, campo, valore} con eq, ne, lt, le, gt o ge
    * `:related` — segue le relazioni, ad esempio
      `[leader: {:commander, :outgoing, [:name]}]`. Usa `"leader.name"`
      in `:fields` e `:where`. Con `:incoming` segue il verso opposto.
    * `:on` — sottoinsieme di `[:enter, :change, :exit]` (solo strutturato);
    * :delivery — :delta (predefinito), :reference, :binary (ETF) o :materialized
    * :max_pending — finestra di messaggi inclusi gli snapshot, confermati con demand/2
    * `:max_pending_bytes` — finestra in byte degli stessi messaggi (richiede
      `:max_pending`, predefinita 64 MiB o quella di `open/2`, `:infinity` la
      disattiva). Oltre una delle due finestre arriva `{:resync_required, id}`.
    * `:cache` — `:ets` oppure `{:ets, [compressed: true, batch_size: 256, async: false]}`
      mantiene la proiezione in ETS. Vedi `cache/3` ed `EntiaDB.Cache`.
    * `:since` — invia i delta successivi alla revisione indicata, poi
      continua in diretta. Se mancano revisioni nell'anello o il cursore
      è nel futuro arriva `{:resync_required, id}`. In tal caso la
      sottoscrizione è inattiva e si riparte senza `since`.

  La sottoscrizione termina con `unsubscribe/1`, `close/1` o alla morte del
  processo sottoscrittore.
  """
  @spec subscribe(db(), String.t() | tuple() | EntiaDB.World.t(), keyword()) ::
          {:ok, Subscription.t()} | {:error, Error.t()}
  def subscribe(db, selector, opts \\ []) do
    with {:ok, {cache, opts}} <- checked(fn -> subscription_options(opts) end) do
      subscribe_with_cache(db, selector, cache, opts)
    end
  end

  defp subscription_options(opts) do
    opts
    |> Enum.map(fn
      {:fields, fields} -> {:fields, Enum.map(fields, &to_string/1)}
      {:where, {field, value}} -> {:where, {to_string(field), value}}
      other -> other
    end)
    |> Keyword.pop(:cache)
  end

  defp subscribe_with_cache(db, selector, cache, opts) do
    case cache do
      :ets ->
        EntiaDB.Cache.start(db, selector, opts)

      {:ets, config} when is_list(config) ->
        EntiaDB.Cache.start(db, selector, opts, config)

      disabled when disabled in [nil, false] ->
        subscribe_direct(db, selector, opts)

      _ ->
        {:error,
         %Error{
           code: :invalid_param,
           phase: :subscribe,
           message: "expected cache: :ets or cache: {:ets, options}"
         }}
    end
  end

  @doc """
  Mantiene una proiezione ETS aggiornata dai commit, con caricamento a pagine.

  Equivale a `subscribe/3` con `cache: :ets`. Accetta `:fields`, `:where`,
  `:max_pending` e le opzioni di `EntiaDB.Cache`. Con `async: true` restituisce
  subito il riferimento e `EntiaDB.Cache.sync/2` attende la vista completa.

      {:ok, sector} = EntiaDB.cache(db, {:sector, 12}, fields: [:health],
        compressed: true, batch_size: 128, async: true)
      {:ok, _revision} = EntiaDB.Cache.sync(sector)
      EntiaDB.Cache.get(sector, :fleet, "F1")
      EntiaDB.unsubscribe(sector)
  """
  @spec cache(db(), String.t() | tuple() | atom() | EntiaDB.World.t(), keyword()) ::
          {:ok, Subscription.t()} | {:error, Error.t()}
  def cache(db, selector, opts \\ []),
    do: subscribe(db, selector, Keyword.put(opts, :cache, :ets))

  @doc false
  def subscribe_cache(db, selector, opts), do: subscribe_direct(db, selector, {:cache, opts})

  @doc """
  Registra una callback per il processo che gestisce una vista ETS.
  Accetta un database aperto o una funzione che restituisce `{pid, db}`
  (oppure `nil` durante il riavvio). Vedi `EntiaDB.Watch.handle/3`.
  """
  @spec watch(EntiaDB.Watch.source(), identity(), [atom() | String.t()], EntiaDB.Watch.callback()) ::
          EntiaDB.Watch.t()
  defdelegate watch(source, object, fields, callback), to: EntiaDB.Watch, as: :open

  defp subscribe_direct(db, target, opts) do
    with {:ok, selector} <- checked_selector(target) do
      case Native.subscribe(db, selector, opts) do
        {:ok, {id, resource}} ->
          EntiaDB.Runtime.wake(db)
          {:ok, %Subscription{id: id, resource: resource}}

        other ->
          wrap(other)
      end
    end
  end

  @doc """
  Definisce un servizio per gli attori, per esempio `:navigation`.

  Ogni azione unisce il testo EAL, le frasi riconosciute, gli slot, i
  parametri forniti dal servizio e gli esempi. La stessa definizione produce
  il dizionario dell'attore e il piano preparato. Restituisce la versione del
  servizio, che cresce a ogni ridefinizione. Vedi `EntiaDB.Service`.
  """
  @spec define_service(db(), atom() | String.t(), [map() | keyword()]) ::
          {:ok, pos_integer()} | {:error, Error.t()}
  defdelegate define_service(db, name, actions), to: EntiaDB.Service, as: :define

  @doc "Con `persist: true` salva sorgente, dizionario e versione nel catalogo."
  defdelegate define_service(db, name, actions, opts), to: EntiaDB.Service, as: :define

  @doc """
  Restituisce in una sola chiamata il dizionario completo di un servizio:

      %{
        action_ids: ["navigation.move", "navigation.charge"],
        keywords: ["SEND", "VEHICLE", "TO", "HUB", "CHARGE", "WITH"],
        slots: ["id", "amount"],
        examples: ["SEND VEHICLE TO HUB 13", "CHARGE VEHICLE WITH 500"]
      }

  Il dizionario resta valido fino alla prossima ridefinizione del servizio.
  """
  @spec dictionary(db(), atom() | String.t()) ::
          {:ok, EntiaDB.Service.dictionary()} | {:error, Error.t()}
  defdelegate dictionary(db, name), to: EntiaDB.Service

  @doc "Interrompe le consegne e rilascia il cursore."
  @spec unsubscribe(Subscription.t()) :: :ok
  def unsubscribe(%Subscription{cache: pid}) when is_pid(pid), do: EntiaDB.Cache.stop(pid)
  def unsubscribe(%Subscription{resource: resource}), do: Native.unsubscribe(resource)

  @doc """
  Crea un indice su un campo o una lista ordinata di campi. Con `unique: true`
  controlla anche i batch. Con `if_not_exists: true` riusa un indice esistente
  solo se coincidono sia i campi in ordine sia il vincolo di unicità.
  """
  def index(db, type, field, opts \\ []) do
    action = if opts[:if_not_exists], do: :ensure_index, else: :index
    command(db, {action, type, field, Keyword.get(opts, :unique, false)})
  end

  @doc "Cerca le identità indicizzate per valore."
  def lookup(db, type, field, value), do: read(db, {:lookup, type, field, value})

  @typedoc "Riga letta in blocco: chiave, versione e campi dell'oggetto."
  @type row :: {key(), non_neg_integer(), map()}

  @doc """
  Legge più oggetti con una sola chiamata e un lock di lettura.

  Restituisce una riga `{key, version, fields}` per identità, nello stesso
  ordine, oppure `nil` se l'oggetto non esiste. La versione si può passare
  a `write/2` per un commit ottimistico.
  """
  @spec fetch(db(), [identity()]) :: {:ok, [row() | nil], revision()} | {:error, Error.t()}
  def fetch(db, [{:object, type, id}] = ids) when is_binary(type) or is_atom(type) do
    case Native.try_read(db, :fetch, to_string(type), id) do
      :retry -> read_revision(db, {:fetch, ids})
      result -> result
    end
  end

  def fetch(db, identities) when is_list(identities), do: read_revision(db, {:fetch, identities})

  @doc """
  Legge in blocco le chiavi dello stesso tipo, con ordine, duplicati e
  assenze come `fetch/2`. Il tipo viene decodificato una sola volta.
  """
  @spec fetch(db(), atom() | String.t(), [key()]) ::
          {:ok, [row() | nil], revision()} | {:error, Error.t()}
  def fetch(db, type, [id]) when is_binary(type) or is_atom(type),
    do: fetch(db, [object(type, id)])

  def fetch(db, type, ids) when is_list(ids), do: read_revision(db, {:fetch, type, ids})

  @doc "Legge gli oggetti trovati da un indice, come `lookup/4` seguito da `fetch/2`."
  @spec find(db(), String.t() | atom(), atom() | String.t() | list(), term()) ::
          {:ok, [row()], revision()} | {:error, Error.t()}
  def find(db, type, field, value), do: read_revision(db, {:find, type, field, value})

  @doc """
  Legge più chiavi di uno stesso indice sotto un unico lock. Le righe seguono
  l'ordine delle chiavi richieste e ogni chiave viene letta una sola volta.
  """
  @spec find_many(db(), String.t() | atom(), atom() | String.t() | list(), list()) ::
          {:ok, [row()], revision()} | {:error, Error.t()}
  def find_many(db, type, fields, values) when is_list(values),
    do: read_revision(db, {:find_many, type, fields, values})

  @doc "Legge tutti gli oggetti di un tipo."
  @spec scan(db(), String.t() | atom()) :: {:ok, [row()], revision()} | {:error, Error.t()}
  def scan(db, type), do: read_revision(db, {:scan, type})

  @doc "Legge al massimo limit oggetti in ordine di chiave, senza materializzare il resto."
  @spec scan(db(), String.t() | atom(), non_neg_integer()) ::
          {:ok, [row()], revision()} | {:error, Error.t()}
  def scan(db, type, limit) when is_integer(limit) and limit >= 0,
    do: read_revision(db, {:scan, type, limit})

  @doc """
  Applica operazioni su più oggetti in un unico commit e restituisce la revisione.
  Per `:expect`, `:put`, `:patch` e `:delete` un attore con un solo `STATE`
  indirizza quel record. `:send` e `:ack` operano sulla sua mailbox.

    * `{:expect, identity, version}` richiede la versione letta (`nil`: l'oggetto
      non deve esistere). I controlli valgono sullo stato confermato e
      precedono le scritture.
    * `{:put, identity, fields}` crea l'oggetto o ne sostituisce i campi;
    * `{:append, type, fields}` crea una riga con chiave intera pari alla
      revisione del commit. È consentito un solo append per tipo e commit.
    * `{:patch, identity, fields}` aggiorna alcuni campi;
    * `{:delete, identity}` cancella l'oggetto, se esiste.
    * `{:emit, name, fields}` emette un evento EAL e ne applica le regole e le scadenze.

  Un controllo fallito restituisce `:revision_conflict` senza scrivere nulla.
  Indici unici, regole e sottoscrizioni si comportano come per `execute/3`.
  Di norma l'intero commit usa la policy più forte; gli oggetti `:memory`
  non vanno mai su disco. Con `atomic: false` (EAL `ATOMIC RELAXED`) ogni oggetto usa la
  propria policy. In RAM il commit è unico. Un arresto improvviso può lasciare
  su disco solo una parte delle modifiche.
  """
  @spec write(db() | authority(), [tuple()]) :: {:ok, revision()} | {:error, Error.t()}
  def write(db, ops) when is_list(ops), do: write(db, ops, [])

  @spec write(db() | authority(), [tuple()], keyword()) :: {:ok, revision()} | {:error, Error.t()}
  def write(db, ops, opts) when is_list(ops) do
    {db, grants} = authority(db)
    # Confermare un messaggio presenta anche la lease con cui è arrivato.
    acked = for {:ack, %EntiaDB.Message{lease: lease}} <- ops, do: {lease.object, lease.token}
    grants = Enum.uniq(grants ++ acked)

    with {:ok, config} <- checked(fn -> Keyword.validate!(opts, atomic: true) end),
         {:ok, ops} <- checked(fn -> Enum.map(ops, &write_op/1) end),
         {:ok, revision, _} <- command(db, {:write, ops, config[:atomic], grants}) do
      {:ok, revision}
    end
  end

  # Messaggi nel commit: `{:send, destinatario, nome, payload[, after: ms | at: ms]}`
  # e `{:ack, %EntiaDB.Message{}}`.
  defp write_op({:send, target, name, payload}), do: write_op({:send, target, name, payload, []})

  defp write_op({:send, target, name, payload, opts}) do
    opts = Keyword.validate!(opts, [:after, :at])

    delay =
      case opts do
        [after: ms] when is_integer(ms) and ms >= 0 -> ms
        [at: at] when is_integer(at) -> max(at - System.system_time(:millisecond), 0)
        [] -> 0
        _ -> raise ArgumentError, "use one of after: or at:"
      end

    {:send, target, name, Map.new(payload), delay}
  end

  defp write_op({:ack, %EntiaDB.Message{lease: lease, id: id}}), do: {:ack, lease.object, id}

  defp write_op({:schedule, action, target, opts}) do
    opts =
      Keyword.validate!(opts, [
        :after,
        :at,
        :key,
        :expires_after,
        :priority,
        :require,
        params: %{}
      ])

    delay =
      case {opts[:after], opts[:at]} do
        {ms, nil} when is_integer(ms) and ms >= 0 -> ms
        {nil, at} when is_integer(at) -> max(at - System.system_time(:millisecond), 0)
        {nil, nil} -> 0
        _ -> raise ArgumentError, "use one of after: or at:"
      end

    {:schedule, action, target, Map.new(opts[:params]), delay, opts[:key], opts[:expires_after],
     opts[:priority], opts[:require]}
  end

  defp write_op({:emit, name, fields}), do: {:emit, name, Map.new(fields)}
  defp write_op(op), do: op

  @typedoc "Una lease o più lease dello stesso database: l'autorità di chi scrive."
  @type authority :: EntiaDB.Lease.t() | [EntiaDB.Lease.t(), ...]

  # Database e lease presentate: `{db, [{identità, token}]}`.
  defp authority(%EntiaDB.Lease{db: db} = lease), do: {db, [{lease.object, lease.token}]}

  defp authority([%EntiaDB.Lease{db: db} | _] = leases),
    do: {db, Enum.map(leases, &{&1.object, &1.token})}

  defp authority(db), do: {db, []}

  @doc """
  L'istanza di attore che possiede l'oggetto, `{:actor, nome, chiave}`, oppure
  `nil` se nessun attore ne possiede il tipo (`DEFINE ACTOR … OWNS GROUP`).
  """
  @spec owner(db(), identity()) :: {:ok, {:actor, String.t(), term()} | nil} | {:error, Error.t()}
  def owner(db, object) do
    with {:ok, owners} <- read(db, {:owner, object}), do: {:ok, List.first(owners)}
  end

  defp read_revision(db, cmd) do
    case Native.execute(db, :read, cmd) do
      {:ok, rows, revision} -> {:ok, rows, revision}
      other -> wrap(other)
    end
  end

  @doc """
  Interrogazione indicizzata ordinata per chiave, estremi inclusi.
  Accetta un campo o una lista ordinata e valori di pari arità.
  Con `include_min: false` o `include_max: false` esclude un estremo.
  """
  def range(db, type, fields, lower, upper, opts \\ []) do
    with {:ok, opts} <-
           checked(fn -> Keyword.validate!(opts, include_min: true, include_max: true) end) do
      read(db, {:range, type, fields, lower, upper, opts[:include_min], opts[:include_max]})
    end
  end

  @doc "Definisce un gruppo dinamico, per esempio type: :vehicle, where: {:lt, :condition, 30}."
  def group(db, name, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             {op, field, value} =
               case Keyword.fetch!(opts, :where) do
                 {field, v} -> {:eq, field, v}
                 {_op, _field, _value} = predicate -> predicate
               end

             {:dynamic, name, Keyword.fetch!(opts, :type), op, field, value}
           end) do
      command(db, cmd)
    end
  end

  @doc """
  Apre un selettore per un'istanza di `DEFINE WORLD`. Legge il catalogo una
  volta, senza caricare i membri. Dopo una ridefinizione riaprire il selettore
  per usare la nuova griglia.

      {:ok, world} = EntiaDB.world(db, :universe, 7)
      {:ok, ids} = EntiaDB.members(db, world)
      {:ok, sub} = EntiaDB.subscribe(db, EntiaDB.World.cell(world, 10, -5))
  """
  @spec world(db(), atom() | String.t(), key()) :: {:ok, EntiaDB.World.t()} | {:error, Error.t()}
  def world(db, name, key) do
    with {:ok, grid} <- read(db, {:world, {:group, name, key}}) do
      {:ok,
       %EntiaDB.World{
         name: to_string(name),
         key: key,
         by: grid["by"],
         x: grid["x"],
         y: grid["y"],
         cell_size: grid["cell"]
       }}
    end
  end

  @doc "Identità di un gruppo, in ordine di tipo e chiave."
  def members(db, group) do
    with {:ok, selector} <- checked_selector(group),
         do: read(db, {:members, selector})
  end

  def join(db, target, group), do: membership(db, :join, target, group)
  def leave(db, target, group), do: membership(db, :leave, target, group)

  defp membership(db, op, target, group) do
    with {:ok, {name, key}} <-
           checked(fn ->
             {:group, name, key} = selector(group)
             {name, key}
           end) do
      execute(db, {op, {:param, "obj"}, {:group, name, {:lit, key}}}, %{obj: target})
    end
  end

  @doc "Crea un arco tipizzato e il suo indice inverso."
  def link(db, source, kind, target), do: relation(db, :link, source, kind, target)
  def unlink(db, source, kind, target), do: relation(db, :unlink, source, kind, target)

  defp relation(db, op, source, kind, target) do
    execute(db, {op, {:param, "src"}, kind, {:param, "dst"}}, %{src: source, dst: target})
  end

  def related(db, source, kind), do: members(db, {:relation, source, kind, :outgoing})
  def incoming(db, target, kind), do: members(db, {:relation, target, kind, :incoming})

  @doc "Osserva gli oggetti collegati con incoming: :owned_by o outgoing: :owns."
  def subscribe_relations(db, target, opts) do
    with {:ok, {kind, direction, opts}} <-
           checked(fn ->
             direction = if Keyword.has_key?(opts, :incoming), do: :incoming, else: :outgoing
             {kind, opts} = Keyword.pop!(opts, direction)
             {kind, direction, opts}
           end) do
      subscribe(db, {:relation, target, kind, direction}, opts)
    end
  end

  @doc "Registra un aggregato con group:, una fra sum/count/min/max/avg e group_by: opzionale."
  def aggregate(db, name, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             [{op, field}] = Keyword.take(opts, [:sum, :count, :min, :max, :avg])

             # `{famiglia, :*}`: un aggregato per ogni gruppo famiglia(chiave).
             over =
               case Keyword.fetch!(opts, :group) do
                 {family, :*} -> {:family, family}
                 group -> selector(group)
               end

             {:aggregate, name, over, op, field, opts[:group_by]}
           end) do
      command(db, cmd)
    end
  end

  @doc """
  Restituisce il valore corrente o una mappa chiave-valore per group_by.
  Per un aggregato su una famiglia (`group: {:union, :*}`) restituisce una
  mappa per chiave del gruppo; `aggregate_value/3` legge un solo gruppo.
  """
  def aggregate_value(db, name) do
    with {:ok, rows, _} <- snapshot(db, {:aggregate, name}) do
      case rows do
        [{{:aggregate, _}, %{"value" => v}}] ->
          {:ok, v}

        _ ->
          {:ok,
           Enum.reduce(rows, %{}, fn {_, row}, acc ->
             case row do
               %{"group" => g, "key" => k, "value" => v} ->
                 Map.update(acc, g, %{k => v}, &Map.put(&1, k, v))

               %{"group" => g, "value" => v} ->
                 Map.put(acc, g, v)

               %{"key" => k, "value" => v} ->
                 Map.put(acc, k, v)
             end
           end)}
      end
    end
  end

  @doc "Il valore di un aggregato su una famiglia per un solo gruppo, `nil` se vuoto."
  def aggregate_value(db, name, group_key) do
    with {:ok, values} <- aggregate_value(db, name), do: {:ok, Map.get(values, group_key)}
  end

  @doc """
  Pianifica l'azione registrata `action` su `target` (`$self`): il motore la
  esegue alla scadenza, senza processi in attesa. Opzioni: `after:` o `at:`
  (ms), `key:` (la stessa chiave sostituisce la pianificazione; predefinita
  azione e oggetto), `expires_after:` (ms dall'ora: oltre si scarta),
  `priority:` (a parità di scadenza prima la più alta), `require:` (condizione
  EAL verificata nella stessa transazione: se è falsa la pianificazione si
  scarta senza effetti) e `params:`. La voce si rimuove nello stesso commit
  degli effetti, quindi l'azione non si esegue mai due volte. Si può pianificare
  anche dentro `write/3` con `{:schedule, action, target, opts}`.

      EntiaDB.schedule(db, :complete_journey, ship, after: 30_000,
        require: ~s|ship(42).status = "travelling"|, key: "journey:42")
  """
  @spec schedule(db(), atom() | String.t(), identity(), keyword()) ::
          {:ok, revision()} | {:error, Error.t()}
  def schedule(db, action, target, opts \\ []),
    do: write(db, [{:schedule, action, target, opts}])

  @doc """
  Chiave della cella di un gruppo spaziale (`DEFINE SPATIAL GROUP … CELL size`)
  che contiene il punto, come la calcola il motore: `"cx:cy"`.

      {:ok, ships} = EntiaDB.members(db, {:nearby, EntiaDB.spatial_cell(120, -30, 100)})
  """
  @spec spatial_cell(number(), number(), number()) :: String.t()
  def spatial_cell(x, y, size) when is_number(x) and is_number(y) and size > 0,
    do: "#{floor(x / size)}:#{floor(y / size)}"

  @doc """
  Le celle che un cerchio di centro `{x, y}` e raggio `radius` può toccare:
  per osservare la prossimità si sottoscrivono i loro gruppi e si filtra per
  distanza.
  """
  @spec spatial_cells(number(), number(), number(), number()) :: [String.t()]
  def spatial_cells(x, y, radius, size) when radius >= 0 and size > 0 do
    for cx <- floor((x - radius) / size)..floor((x + radius) / size)//1,
        cy <- floor((y - radius) / size)..floor((y + radius) / size)//1,
        do: "#{cx}:#{cy}"
  end

  @doc "Annulla la pianificazione con questa chiave."
  @spec cancel_schedule(db(), String.t()) :: {:ok, revision()} | {:error, Error.t()}
  def cancel_schedule(db, key), do: write(db, [{:cancel_schedule, key}])

  @doc "Le parti di un'istanza di attore: i membri del suo gruppo `MEMBERS`."
  def actor_members(db, {:actor, _, _} = actor), do: read(db, {:actor_members, actor})

  @doc "Legge una proiezione consistente e la revisione con cui proseguire usando since:."
  def snapshot(db, target, opts \\ []) do
    with {:ok, cmd} <-
           checked(fn ->
             {delivery, opts} = Keyword.pop(opts, :delivery, :materialized)
             {:snapshot, selector(target), Map.new(opts), delivery}
           end) do
      read_revision(db, cmd)
    end
  end

  @doc "Legge lo stato alla revisione indicata, entro la finestra dello storico disponibile."
  def at(db, target, revision), do: read(db, {:at, target, revision})

  @doc "Area circolare inclusiva. Per default vengono utilizzati i campi x e y."
  def subscribe_region(db, opts) do
    {region, opts} = Keyword.split(opts, [:type, :center, :radius, :coordinates])
    subscribe(db, {:region, region}, opts)
  end

  @doc "Campo lineare a passi interi. start_at è un istante Unix in millisecondi."
  def temporal(db, target, field, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             ms =
               case Keyword.get(opts, :unit, :second) do
                 :millisecond -> 1
                 :second -> 1000
                 :minute -> 60_000
                 :hour -> 3_600_000
                 n when is_integer(n) -> n
               end

             {:temporal, target, field, Keyword.fetch!(opts, :initial),
              Keyword.fetch!(opts, :rate), ms, opts[:min], opts[:max], opts[:start_at]}
           end) do
      timer(db, cmd)
    end
  end

  @doc """
  Scrive un campo opzionale e ne programma la rimozione nello stesso commit.
  Accetta una durata in millisecondi oppure `until: {:event, nome, campo, chiave}`.
  Senza la chiave esplicita il confronto usa l'identità del bersaglio.
  Cambiare il valore annulla la scadenza.
  """
  def temporary(db, target, field, value, lifetime),
    do: timer(db, {:temporary, target, field, value, deadline(lifetime)})

  @doc """
  Rimuove l'oggetto alla scadenza in millisecondi o al verificarsi di un evento
  come in `temporary/5`. `nil` annulla la scadenza individuale, salvo per
  un attore con durata temporale obbligatoria.
  """
  def ttl(db, target, lifetime), do: timer(db, {:ttl, target, deadline(lifetime)})

  defp deadline(until: event) when is_tuple(event), do: event
  defp deadline(value), do: value

  @doc """
  Emette un evento EAL nella stessa transazione delle regole e scadenze attivate.
  Per includere altre modifiche usare `{:emit, nome, campi}` in `write/2`.
  """
  def emit(db, name, fields \\ %{}), do: write(db, [{:emit, name, fields}])

  defp timer(db, cmd) do
    {db, grants} = authority(db)
    timed(db, Tuple.insert_at(cmd, tuple_size(cmd), grants))
  end

  @doc """
  Accoda un comando a un oggetto oppure ai membri attuali di un selettore.
  La consegna è indipendente per destinatario. Per un selettore restituisce
  il numero di destinatari. after: ed every: sono durate in millisecondi,
  at: è un istante Unix in ms. La ricorrenza parte dalla conferma precedente.
  Per terminarla confermare con repeat: false.
  """
  def send(db, target, name, payload \\ %{}, opts \\ [])

  # Un attore non è un oggetto: il messaggio passa da write/3, con la policy
  # della sua mailbox.
  def send(db, {:actor, _, _} = target, name, payload, opts) do
    with {:ok, revision} <- write(db, [{:send, target, name, payload, opts}]) do
      {:ok, nil, revision}
    end
  end

  def send(db, target, name, payload, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             due =
               case Keyword.fetch(opts, :after) do
                 {:ok, ms} when is_integer(ms) -> System.system_time(:millisecond) + ms
                 :error -> opts[:at]
               end

             filter = opts |> Keyword.take([:where]) |> Map.new()
             {:send, selector(target), name, Map.new(payload), due, opts[:every], filter}
           end) do
      timed(db, cmd)
    end
  end

  @doc """
  Avvisa quando una mailbox di attore senza lease ha messaggi dovuti.
  Un lavoratore per famiglia invoca `activate.({:actor, family, key})`. La
  callback deve avviare o svegliare il proprietario e tornare rapidamente.
  Gli avvisi possono ripetersi fino alla claim. Solo la lease consegna i messaggi.

  La registrazione è locale al database aperto. Registrarla di nuovo dopo
  la riapertura recupera anche il lavoro scaduto mentre il DB era chiuso.
  """
  @spec on_ready(db(), atom() | String.t(), (tuple() -> term())) ::
          {:ok, pid()} | {:error, term()}
  def on_ready(db, family, activate)
      when (is_atom(family) or is_binary(family)) and is_function(activate, 1) do
    DynamicSupervisor.start_child(
      EntiaDB.Workers,
      {EntiaDB.Runtime.Ready, {db, family, activate}}
    )
  end

  @doc "Interrompe gli avvisi di una famiglia senza modificare le mailbox."
  def off_ready(db, family) do
    if pid = EntiaDB.Runtime.lookup(db, {:ready, to_string(family)}), do: GenServer.stop(pid)
    :ok
  end

  @doc "PID della lease attiva, oppure nil. La ricerca non avvia il runtime."
  @spec lease_owner(db(), tuple()) :: pid() | nil
  def lease_owner(db, target), do: EntiaDB.Runtime.lease_owner(db, target)

  @doc false
  def valid_lease?(%EntiaDB.Lease{} = lease),
    do: match?({:ok, _}, read(lease.db, {:check_lease, lease.object, lease.token}))

  @doc "Acquisisce una lease e consegna al processo un comando per volta. Durata predefinita 30 s."
  def claim(db, target, pid \\ self(), opts \\ []) do
    {owner, options} = if is_list(pid), do: {self(), pid}, else: {pid, opts}
    EntiaDB.Runtime.claim(db, target, owner, Keyword.get(options, :ttl, 30_000))
  end

  def renew(%EntiaDB.Lease{} = lease, ms \\ 30_000), do: EntiaDB.Runtime.renew(lease, ms)
  def release(%EntiaDB.Lease{} = lease), do: EntiaDB.Runtime.release(lease)

  @doc "Dichiara i campi obbligatori e il tipo di ciascuno. I campi aggiuntivi restano liberi."
  def define_object(db, type, fields), do: command(db, {:schema, type, Map.new(fields)})

  @doc "Restituisce la versione e i campi obbligatori dello schema di un tipo."
  @spec schema(db(), atom() | String.t()) :: {:ok, map()} | {:error, Error.t()}
  def schema(db, type) do
    with {:ok, {version, fields}} <- read(db, {:schema, type}) do
      {:ok, %{version: version, fields: fields}}
    end
  end

  @doc """
  Migra in un solo commit lo schema e tutti gli oggetti di un tipo.
  La versione attesa vale 0 per un tipo senza schema. Applica `:drop` e
  `:rename` ai campi originali e `:defaults` ai soli campi mancanti.
  `:convert` elenca i campi da convertire al tipo dichiarato nel nuovo schema.
  Restituisce `{:ok, nuova_versione, revisione}`.
  """
  @spec migrate_schema(db(), atom() | String.t(), non_neg_integer(), map() | keyword(), keyword()) ::
          {:ok, pos_integer(), revision()} | {:error, Error.t()}
  def migrate_schema(db, type, version, fields, opts \\ []) do
    with {:ok, cmd} <-
           checked(fn ->
             opts = Keyword.validate!(opts, rename: [], defaults: [], drop: [], convert: [])

             {:migrate, type, version, fields, opts[:rename], Map.new(opts[:defaults]),
              opts[:drop], opts[:convert]}
           end) do
      command(db, cmd)
    end
  end

  @doc "Registra una reazione sincrona su una variazione del campo. Il piano riceve $self."
  def when_changed(db, name, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             {op, field, rhs} = Keyword.fetch!(opts, :where)

             {:reaction, Keyword.fetch!(opts, :type), name, op, field, rhs,
              Keyword.fetch!(opts, :do)}
           end) do
      command(db, cmd)
    end
  end

  @doc """
  Associa un piano EAL al tipo o a `{:actor, famiglia}` e al comando.
  Per un attore `$self` indica l'unico `STATE` e `$actor_key` la chiave del destinatario.
  Gli altri parametri provengono dal messaggio.
  """
  def on_message(db, type, name, eal), do: command(db, {:handler, type, name, eal})

  @doc "Esegue il gestore registrato e conferma il messaggio nello stesso commit."
  def handle(%EntiaDB.Message{lease: lease, id: id}, opts \\ []) do
    command(
      lease.db,
      {:ack, lease.object, lease.token, id, nil, Keyword.get(opts, :repeat, true)}
    )
  end

  @doc "Applica la patch e rimuove il messaggio in un unico commit durevole."
  def ack(%EntiaDB.Message{lease: lease, id: id}, opts \\ []) do
    update = Map.new(Keyword.get(opts, :update, %{}))

    command(
      lease.db,
      {:ack, lease.object, lease.token, id, update, Keyword.get(opts, :repeat, true)}
    )
  end

  @doc "Conferma i messaggi elaborati su una sottoscrizione con max_pending."
  def demand(%Subscription{resource: resource}, count \\ 1),
    do: Native.execute(resource, :demand, count) |> wrap()

  @doc false
  def command(db, cmd) do
    case Native.execute(db, :command, cmd) do
      {:ok, result, revision, :wake} ->
        EntiaDB.Runtime.wake(db)
        {:ok, result, revision}

      {:ok, _, _} = ok ->
        ok

      other ->
        wrap(other)
    end
  end

  defp read(db, cmd) do
    with {:ok, result, _} <- read_revision(db, cmd), do: {:ok, result}
  end

  defp timed(db, cmd) do
    with {:ok, _, _} = ok <- command(db, cmd) do
      EntiaDB.Runtime.wake(db)
      ok
    end
  end

  defp selector(%EntiaDB.World{name: name, key: key}), do: {:group, name, key}
  defp selector({:intersection, groups}), do: {:intersection, Enum.map(groups, &selector/1)}
  defp selector({:relation, target, kind}), do: {:relation, target, kind, :outgoing}

  defp selector({:region, opts}) do
    {x, y} = Keyword.fetch!(opts, :center)
    {xf, yf} = Keyword.get(opts, :coordinates, {:x, :y})
    {:region, Keyword.fetch!(opts, :type), x, y, Keyword.fetch!(opts, :radius), xf, yf}
  end

  defp selector({tag, _} = sel) when tag in [:events, :aggregate, :dynamic, :group, :type],
    do: sel

  defp selector({name, key}), do: {:group, name, key}
  defp selector(name) when is_atom(name), do: {:dynamic, name}
  defp selector(other), do: other

  @type policy :: :memory | :durable | {:buffered, pos_integer()}

  @doc "Policy effettiva di un oggetto, prima di eventuali promozioni del singolo commit."
  @spec persistence(db(), identity()) :: {:ok, policy()} | {:error, Error.t()}
  def persistence(db, {:object, _, _} = object), do: read(db, {:persistence, object})

  @doc """
  Equivalente a `DEFINE TYPE ... PERSIST` o `DEFINE GROUP ... PERSIST` in EAL.
  Per i gruppi espliciti `mode: :at_least` impone un minimo e `mode: :override`
  sostituisce la policy del tipo. A parità di modalità prevale la policy più
  durevole. Il passaggio di oggetti esistenti a `:memory` richiede `force: true`.

      EntiaDB.persistence(db, :fleet, :durable)
      EntiaDB.persistence(db, {:group, :fleet}, {:buffered, 50}, mode: :override)
  """
  @spec persistence(
          db(),
          atom() | String.t() | {:group, atom() | String.t()},
          policy(),
          keyword()
        ) ::
          {:ok, :ok, revision()} | {:error, Error.t()}
  def persistence(db, target, policy, opts \\ []) do
    mode = if match?({:group, _}, target), do: :at_least

    with {:ok, config} <- checked(fn -> Keyword.validate!(opts, mode: mode, force: false) end) do
      command(db, {:persistence, target, policy, config[:mode], config[:force]})
    end
  end

  @doc "Rende durevoli le scritture buffered ed esegue il checkpoint del WAL su redb."
  def flush(db), do: command(db, {:flush})

  @doc "Valida una definizione EAL e ne conserva il sorgente. Il piano si ricostruisce alla riapertura."
  def define_action(db, name, eal), do: command(db, {:define, name, eal})

  def actions(db), do: read(db, {:actions})

  @doc """
  Nomi delle regole installate con `DEFINE RULE`.

  Le regole si definiscono in EAL con `execute/3` e scattano nella stessa
  transazione dell'azione che le attiva:

      EntiaDB.execute(db, \"\"\"
      DEFINE RULE reserve_stock
        ON order CREATE
        DO
          REQUIRE item($self.sku).stock >= $self.quantity
          DECREASE item($self.sku).stock BY $self.quantity
          EMIT "stock_reserved" WITH sku = $self.sku, quantity = $self.quantity
      END
      \"\"\")

  `DROP RULE nome` le rimuove. Vedi `docs/rules.md`.
  """
  @spec rules(db()) :: {:ok, [String.t()]} | {:error, Error.t()}
  def rules(db), do: read(db, {:rules})

  defp normalize(<<"EXECUTE ", name::binary>>), do: {:registered, String.trim(name), :execute}

  defp normalize(<<"SIMULATE EXECUTE ", name::binary>>),
    do: {:registered, String.trim(name), :simulate}

  defp normalize(<<"VALIDATE EXECUTE ", name::binary>>),
    do: {:registered, String.trim(name), :validate}

  defp normalize(action) when is_atom(action), do: {:registered, action, :execute}
  defp normalize(action) when is_binary(action) or is_reference(action), do: action
  defp normalize({:eal, _version, _body} = ast), do: ast
  defp normalize(ast) when is_tuple(ast), do: {:eal, @ast_version, ast}
  defp normalize(other), do: other

  # Errori di forma negli argomenti dell'API: restituiti come errore, non
  # sollevati. Racchiude solo la preparazione degli argomenti, mai la NIF.
  defp checked(fun, code \\ :invalid_param, message \\ nil) do
    {:ok, fun.()}
  rescue
    e in [
      ArgumentError,
      KeyError,
      MatchError,
      FunctionClauseError,
      CaseClauseError,
      Protocol.UndefinedError
    ] ->
      phase = if code == :invalid_selector, do: :subscribe, else: :validate
      {:error, %Error{code: code, phase: phase, message: message || Exception.message(e)}}
  end

  defp checked_selector(target) do
    checked(fn -> selector(target) end, :invalid_selector, "invalid selector #{inspect(target)}")
  end

  defp wrap({:ok, value}), do: {:ok, value}
  defp wrap({:error, details}) when is_tuple(details), do: {:error, Error.from_native(details)}
end
