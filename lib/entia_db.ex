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
  @type action :: String.t() | atom() | tuple() | plan()
  @type result :: term()
  @type revision :: non_neg_integer()

  @ast_version 1

  @doc """
  Apre o crea un database nel percorso indicato.

  Opzioni:

    * `:namespace` — isola dati e catalogo in un file dedicato sotto PATH.namespaces.
    * `:persistent_history` — salva la finestra di replay, ereditata alle
      aperture successive. Disattivata sui nuovi file, `false` rimuove lo storico salvato.
    * :persistence — modalità per tipo, ad esempio [session: :memory, sensor: {:buffered, 100}]
    * `:history` — numero massimo di commit conservati nell'anello in RAM
      dell'istanza (predefinito 256). Con `0` rimangono attive le notifiche
      in diretta. `:log_retention` è un alias per compatibilità.
    * `:temporal_interval` — intervallo minimo in millisecondi fra due
      campionamenti in background dei campi temporali osservati (predefinito
      100). Le operazioni esplicite leggono sempre il valore all'istante esatto.

  La riapertura ricarica lo storico persistente contiguo, se attivo.
  Una politica `:memory` invalida i cursori al riavvio. Per garantire la
  continuità del replay usare un namespace separato per i dati volatili.
  La prima apertura di un file v1 lo aggiorna al formato v2 e
  rimuove il vecchio registro di replay su disco.
  """
  @spec open(Path.t(), keyword()) :: {:ok, db()} | {:error, Error.t()}
  def open(path, opts \\ []) do
    {policies, opts} =
      if is_map(opts),
        do: Map.pop(opts, :persistence, []),
        else: Keyword.pop(opts, :persistence, [])

    with {:ok, db} <- path |> to_string() |> Native.open(opts) |> wrap() do
      config = if policies == [], do: :ok, else: command(db, {:policies, policies})

      case config do
        success when success == :ok or elem(success, 0) == :ok ->
          start_instance(db)

        error ->
          Native.close(db)
          error
      end
    end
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
  Esclude oggetti `:memory`, storico solo in RAM, sottoscrizioni e lease.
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
  `:persistent_history` e `:temporal_interval`, come `open/2`.

      {:ok, revision} = EntiaDB.backup(db, "backups/logistics.redb")
      {:ok, restored} = EntiaDB.restore("backups/logistics.redb", "data/restored.redb")
  """
  @spec restore(Path.t(), Path.t(), keyword() | map()) :: {:ok, db()} | {:error, Error.t()}
  def restore(backup_path, path, opts \\ []) do
    with {:ok, db} <- Native.open({:restore, backup_path, path}, opts) |> wrap() do
      start_instance(db)
    end
  end

  defp start_instance(db) do
    case EntiaDB.Service.reload(db) do
      :ok ->
        EntiaDB.Runtime.wake(db)
        {:ok, db}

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

  defp run_action(db, action, params) do
    {db, action} =
      case db do
        %EntiaDB.Lease{db: database, object: obj, token: token} ->
          {database, {:leased, obj, token, normalize(action)}}

        _ ->
          {db, normalize(action)}
      end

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
  Legge un oggetto. Con `ref: true` restituisce un `EntiaDB.Ref`, altrimenti
  la mappa dei campi. fields: limita la proiezione. delivery: :binary restituisce ETF.
  """
  @spec get(db(), identity(), keyword()) ::
          {:ok, map() | reference() | binary()} | {:error, Error.t()}
  def get(db, {:object, type, id}, opts \\ []) do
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

  defp get_object(db, type, id, opts) do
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
    * `:on` — sottoinsieme di `[:enter, :change, :exit]` (solo strutturato);
    * :delivery — :delta (predefinito), :reference, :binary (ETF) o :materialized
    * :max_pending — finestra di messaggi inclusi gli snapshot, confermati con demand/2
    * :cache — :ets mantiene la proiezione per EntiaDB.Cache.get/2
    * `:since` — invia i delta successivi alla revisione indicata, poi
      continua in diretta. Se mancano revisioni nell'anello o il cursore
      è nel futuro arriva `{:resync_required, id}`. In tal caso la
      sottoscrizione è inattiva e si riparte senza `since`.

  La sottoscrizione termina con `unsubscribe/1`, `close/1` o alla morte del
  processo sottoscrittore.
  """
  @spec subscribe(db(), String.t() | tuple(), keyword()) ::
          {:ok, Subscription.t()} | {:error, Error.t()}
  def subscribe(db, selector, opts \\ []) do
    opts =
      Enum.map(opts, fn
        {:fields, fields} -> {:fields, Enum.map(fields, &to_string/1)}
        {:where, {field, value}} -> {:where, {to_string(field), value}}
        other -> other
      end)

    case Keyword.pop(opts, :cache) do
      {:ets, opts} ->
        EntiaDB.Cache.start(db, selector, opts)

      {nil, opts} ->
        subscribe_direct(db, selector, opts)

      _ ->
        {:error, %Error{code: :invalid_param, phase: :subscribe, message: "expected cache: :ets"}}
    end
  end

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

  @doc "Crea un indice su un campo o una lista ordinata di campi. Con `unique: true` controlla anche i batch."
  def index(db, type, field, opts \\ []),
    do: command(db, {:index, type, field, Keyword.get(opts, :unique, false)})

  @doc "Cerca le identità indicizzate per valore."
  def lookup(db, type, field, value), do: read(db, {:lookup, type, field, value})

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

             {:aggregate, name, selector(Keyword.fetch!(opts, :group)), op, field,
              opts[:group_by]}
           end) do
      command(db, cmd)
    end
  end

  @doc "Restituisce il valore corrente o una mappa chiave-valore per group_by."
  def aggregate_value(db, name) do
    with {:ok, rows, _} <- snapshot(db, {:aggregate, name}) do
      case rows do
        [{{:aggregate, _}, %{"value" => v}}] -> {:ok, v}
        _ -> {:ok, Map.new(rows, fn {_, %{"key" => k, "value" => v}} -> {k, v} end)}
      end
    end
  end

  @doc "Legge una proiezione consistente e la revisione con cui proseguire usando since:."
  def snapshot(db, target, opts \\ []) do
    with {:ok, cmd} <-
           checked(fn ->
             {delivery, opts} = Keyword.pop(opts, :delivery, :materialized)
             {:snapshot, selector(target), Map.new(opts), delivery}
           end) do
      command(db, cmd)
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
      timed(db, cmd)
    end
  end

  @doc "Imposta la durata in millisecondi. nil annulla la scadenza."
  def ttl(db, target, ms), do: timed(db, {:ttl, target, ms})

  @doc """
  Accoda un comando a un oggetto oppure ai membri attuali di un selettore.
  La consegna è indipendente per destinatario. Per un selettore restituisce
  il numero di destinatari. after: ed every: sono durate in millisecondi,
  at: è un istante Unix in ms. La ricorrenza parte dalla conferma precedente.
  Per terminarla confermare con repeat: false.
  """
  def send(db, target, name, payload \\ %{}, opts \\ []) do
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

  @doc "Associa un piano EAL al tipo e al comando. I parametri sono $self e i campi del messaggio."
  def on_message(db, type, name, eal), do: command(db, {:handler, type, name, eal})

  @doc "Esegue il gestore registrato e conferma il messaggio nello stesso commit."
  def handle(%EntiaDB.Message{lease: lease, id: id}, opts \\ []) do
    with {:ok, _, _} = result <-
           command(
             lease.db,
             {:ack, lease.object, lease.token, id, nil, Keyword.get(opts, :repeat, true)}
           ) do
      EntiaDB.Runtime.acked(lease, id)
      result
    end
  end

  @doc "Applica la patch e rimuove il messaggio in un unico commit durevole."
  def ack(%EntiaDB.Message{lease: lease, id: id}, opts \\ []) do
    with {:ok, _, _} = result <-
           command(
             lease.db,
             {:ack, lease.object, lease.token, id, Map.new(Keyword.get(opts, :update, %{})),
              Keyword.get(opts, :repeat, true)}
           ) do
      EntiaDB.Runtime.acked(lease, id)
      result
    end
  end

  @doc "Conferma i messaggi elaborati su una sottoscrizione con max_pending."
  def demand(%Subscription{resource: resource}, count \\ 1),
    do: Native.execute(resource, :demand, count) |> wrap()

  @doc false
  def command(db, cmd) do
    case Native.execute(db, :command, cmd) do
      {:ok, _, _} = ok -> ok
      other -> wrap(other)
    end
  end

  defp read(db, cmd) do
    with {:ok, result, _} <- command(db, cmd), do: {:ok, result}
  end

  defp timed(db, cmd) do
    with {:ok, _, _} = ok <- command(db, cmd) do
      EntiaDB.Runtime.wake(db)
      ok
    end
  end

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

  @doc "Configura :memory, :durable o {:buffered, millisecondi} prima del primo oggetto del tipo."
  def persistence(db, type, mode), do: command(db, {:policies, [{type, mode}]})

  @doc "Rende durevoli le scritture buffered ancora in attesa."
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

  `DROP RULE nome` le rimuove. Vedi `docs/reazioni.md`.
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
