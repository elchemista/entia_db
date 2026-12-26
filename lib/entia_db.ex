defmodule EntiaDB do
  @moduledoc """
  Reactive, domain-independent object database: objects with an identity,
  fields, membership in several groups, and relations. The application describes
  an action and chooses what to observe. The Rust engine runs the whole
  transaction and returns only the requested result.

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

  Send actions as EAL text, as a structured AST (see `execute/3`) or as a plan
  prepared with `prepare/2`.
  """

  alias EntiaDB.{Error, Native, Subscription}
  require Logger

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
  Opens or creates a database at the given path.

  Options:

    * `:namespace` isolates data and catalog in their own file under PATH.namespaces.
    * `:caches` starts optional named ETS views, for example
      `[universe: [selector: {:type, :sector}, async: true, compressed: true]]`.
      Look them up with `EntiaDB.Cache.fetch/2`. See `cache/3`.
    * `:persistent_history` stores the replay window. Later opens inherit it.
      It is off for new files, and `false` removes a stored history.
    * `:wal` set to `true` syncs an append-only log, checkpointed to redb at
      4 MiB. A positive integer sets the threshold in bytes. The default,
      `false`, writes to redb directly. Reopening always recovers an active
      log. Keep the `.wal` file next to the database. `DURABLE` commits wait
      for the log to sync. `DEFINE WORLD ... PERSIST BUFFERED 50 MS END`
      publishes in RAM before the flush, so a crash can lose pending changes.
    * `:persistence` sets the policy per type, for example
      `[session: :memory, sensor: {:buffered, 100}]`.
    * `:history` is the number of commits kept in RAM for replay (default
      256). With `0`, live notifications still work. `:log_retention` is an
      alias kept for compatibility.
    * `:commit` sets the admission limits of the instance. Defaults:
      `[max_batch_size: 128, max_batch_bytes: 8_388_608,
      max_queue_size: 8192, max_queue_bytes: 67_108_864]`. A request that is
      too large or finds the queue full fails with `:overloaded`.
    * `:delivery` configures asynchronous delivery. Defaults:
      `[workers: 4, max_queue_bytes: 67_108_864, max_lane_batch: 256,
      max_lane_bytes: 4_194_304]`. When the budget runs out, the affected
      subscriptions receive `{:resync_required, id}`. Bytes are estimated
      before compression and include messages being sent.
    * `:temporal_interval` is the minimum time in milliseconds between two
      background samples of observed temporal fields (default 100). Explicit
      operations always read the exact current value.
    * `:max_pending` is the default window, in messages, of subscriptions
      without their own `:max_pending`.
    * `:max_pending_bytes` is the default window in estimated encoded bytes of
      subscriptions with `:max_pending`. Without it the limit is 64 MiB.
    * `:runtime` sets `[workers: n, batch_size: n]` for message delivery.

  Reopening loads the contiguous stored history, if enabled. A `:memory`
  policy invalidates cursors at restart. To guarantee continuous replay, put
  volatile data in a separate namespace. The first open of a v1 file upgrades
  it to v2 and removes the old replay log from disk.
  """
  @spec open(Path.t(), keyword() | map()) :: {:ok, db()} | {:error, Error.t()}
  def open(path, opts \\ []) do
    path = absolute_path(path)
    {policies, opts} = pop_option(opts, :persistence)
    {caches, opts} = pop_option(opts, :caches)
    {runtime, opts} = pop_option(opts, :runtime)

    with {:ok, runtime} <- checked(fn -> Keyword.validate!(runtime, [:workers, :batch_size]) end),
         {:ok, db} <- Native.open(path, opts) |> wrap(),
         :ok <- configure_runtime(db, runtime) do
      warn_discarded(db, path)
      config = if policies == [], do: :ok, else: command(db, {:policies, policies})

      case config do
        success when success == :ok or elem(success, 0) == :ok ->
          start_file(db, path, opts, caches)

        error ->
          close(db)
          error
      end
    end
  end

  @doc """
  Isolated copy of the current state, in RAM only: objects, groups, indexes,
  rules, actions and actors at the current revision. It is a separate database
  with its own processes: neither affects the other. Commits on `db` continue
  during the copy. Use it like any database and discard it with `close/1`, for
  example to compare strategies before running one for real.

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

  @doc """
  Creates a named fork and returns its database, like `FORK name` in EAL.

  The fork is a separate database owned by its own process. It starts from a
  snapshot of `db` and never sees later changes. By default it lives in RAM until
  `drop_fork/2` or until `db` is closed. With `persist: true` it is saved in
  `PATH.forks/name.redb` or in a subdirectory for the selected namespace.
  Closing a saved fork leaves it available for reopening with `get_fork/2`.
  A saved fork excludes `:memory` objects. Drop saved children before dropping
  their parent.

      {:ok, trial} = EntiaDB.fork(db, :trial, persist: true)
      {:ok, _, _} = EntiaDB.execute(db, "IN FORK trial DELETE order SCAN WHERE total < 25")
      {:ok, [%{name: "trial", mode: :persistent}]} = EntiaDB.forks(db)
      :ok = EntiaDB.drop_fork(db, :trial)
  """
  @spec fork(db(), atom() | String.t(), keyword()) :: {:ok, db()} | {:error, Error.t()}
  def fork(db, name, opts \\ []) do
    with {:ok, opts} <- checked(fn -> Keyword.validate!(opts, persist: false) end),
         do: EntiaDB.Fork.create(db, name, opts)
  end

  @doc "The database of a named fork. A saved fork is opened on first use."
  @spec get_fork(db(), atom() | String.t()) :: {:ok, db()} | {:error, Error.t()}
  defdelegate get_fork(db, name), to: EntiaDB.Fork, as: :get

  @doc """
  Named forks, open or saved: `name`, `mode` (`:memory` or `:persistent`),
  `open`, and for open ones `objects` and `revision`.
  """
  @spec forks(db()) :: {:ok, [map()]} | {:error, Error.t()}
  defdelegate forks(db), to: EntiaDB.Fork, as: :list

  @doc "Closes a named fork and deletes its file, if it has one."
  @spec drop_fork(db(), atom() | String.t()) :: :ok | {:error, Error.t()}
  defdelegate drop_fork(db, name), to: EntiaDB.Fork, as: :drop

  defp warn_discarded(db, path) do
    with {:ok, %{wal_discarded_bytes: bytes}} when bytes > 0 <- metrics(db) do
      Logger.warning(
        "EntiaDB #{path}: discarded an incomplete final WAL frame (#{bytes} bytes). " <>
          "Expected after a power loss, otherwise check the disk"
      )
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
  Waits for running backups, closes the instance, ends its subscriptions and
  invalidates its plans. References already delivered stay readable.
  """
  @spec close(db()) :: :ok | {:error, Error.t()}
  def close(db) do
    case EntiaDB.Runtime.lookup(db, :fork_owner) do
      pid when is_pid(pid) and pid != self() -> EntiaDB.Fork.close(pid)
      _ -> close_instance(db)
    end
  end

  defp close_instance(db) do
    with :ok <- EntiaDB.Fork.close_all(db) do
      EntiaDB.Service.forget(db)

      case Native.close(db) do
        :ok -> EntiaDB.Runtime.close(db)
        error -> wrap(error)
      end
    end
  end

  @doc """
  Saves the open database to a new redb file and returns `{:ok, revision}`.
  Writes can continue during the copy.

  Includes the catalog, the persistent history, durable services, the AFTER
  COMMIT queue and pending `:buffered` writes, which also become durable in the
  original. Excludes `:memory` objects, history held only in RAM, subscriptions
  and leases. `compression: :gzip` compresses the file. An existing file returns
  `:already_exists`.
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

  @doc """
  Checks checksums, format, objects and catalog without opening a writable database. Detects gzip.
  """
  @spec verify_backup(Path.t()) :: {:ok, map()} | {:error, Error.t()}
  def verify_backup(path), do: Native.execute(path, :verify_backup, nil) |> wrap()

  @doc """
  Verifies a backup, copies it to a new path and opens the copy.

  Returns `{:ok, db}` like `open/2`. The backup is not modified, and an existing
  destination returns `:already_exists`. Gzip is detected. The copy keeps
  `db_id`, persistence policies and deadlines. Accepts `:namespace`, `:history`
  (or `:log_retention`), `:persistent_history`, `:wal` and `:temporal_interval`
  as in `open/2`.

      {:ok, revision} = EntiaDB.backup(db, "backups/logistics.redb")
      {:ok, restored} = EntiaDB.restore("backups/logistics.redb", "data/restored.redb")
  """
  @spec restore(Path.t(), Path.t(), keyword() | map()) :: {:ok, db()} | {:error, Error.t()}
  def restore(backup_path, path, opts \\ []) do
    path = absolute_path(path)

    with {:ok, db} <- Native.open({:restore, backup_path, path}, opts) |> wrap() do
      start_file(db, path, opts, [])
    end
  end

  # Resolve relative names once, before the NIF opens the file.
  defp absolute_path(path) do
    case to_string(path) do
      "" -> ""
      path -> Path.absname(path)
    end
  end

  defp start_file(db, path, opts, caches) do
    case Native.execute(db, :namespace, nil) |> wrap() do
      {:ok, namespace} ->
        EntiaDB.Runtime.remember(db, path, namespace, opts)
        start_instance(db, caches)

      error ->
        close(db)
        error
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
  Returns the identity, revision, object count and subscription count.
  `history_capacity` and `history_count` are the size and use of the history in
  commits. `log_start` is the first available revision, or `revision + 1` when
  the history is empty. The oldest valid cursor for `since` is `log_start - 1`.
  """
  @spec info(db()) :: {:ok, map()} | {:error, Error.t()}
  def info(db), do: db |> Native.execute(:info, nil) |> wrap()

  @doc """
  Execution and commit counters since open. Cumulative times and approximate percentiles in microseconds.
  """
  @spec metrics(db()) :: {:ok, map()} | {:error, Error.t()}
  def metrics(db), do: Native.execute(db, :metrics, nil) |> wrap()

  @doc """
  Where the resident memory goes, by object type: `:objects`, and estimated bytes
  of `:fields` (keys and values) and `:memberships` (groups, indexes, type lists).
  It walks every object under the read lock: a diagnostic, not a gauge to poll.
  """
  @spec memory(db()) ::
          {:ok, %{String.t() => %{objects: integer(), fields: integer(), memberships: integer()}}}
          | {:error, Error.t()}
  def memory(db), do: Native.execute(db, :memory, nil) |> wrap()

  @doc "Summary of the current state, performance and asynchronous rules waiting or failed."
  @spec diagnostics(db()) :: {:ok, map()} | {:error, Error.t()}
  def diagnostics(db) do
    with {:ok, info} <- info(db),
         {:ok, metrics} <- metrics(db),
         {:ok, jobs} <- after_commit_jobs(db) do
      {:ok, %{info: info, metrics: metrics, jobs: jobs}}
    end
  end

  @doc "AFTER COMMIT jobs with their identifier, source revision and last error, if any."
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
  Opaque binary value for a field or parameter, up to 1 MiB. Reads return the
  plain binary. Wrap it with `bytes/1` again to write it back.
  """
  @spec bytes(binary()) :: {:bytes, binary()}
  def bytes(data) when is_binary(data), do: {:bytes, data}

  @doc """
  Serializes a term as ETF for an opaque field. The engine stores only the bytes.

  Terms over 4 KiB are compressed, in memory as on disk. `:erlang.binary_to_term/1`
  reads both forms.
  """
  @spec etf(term()) :: {:bytes, binary()}
  def etf(value) do
    data = :erlang.term_to_binary(value)

    # The fastest level: a field is written often and stays in memory.
    if byte_size(data) > 4096,
      do: bytes(:erlang.term_to_binary(value, compressed: 1)),
      else: bytes(data)
  end

  @doc "Local reference to a process, ready for a binary field or a message."
  @spec pid(pid()) :: {:bytes, binary()}
  def pid(process), do: bytes(encode_pid(process))

  @doc """
  Encodes a local PID for the current run of the EntiaDB application. Use
  `pid/1` to store it. The stable address remains the actor identity.
  """
  @spec encode_pid(pid()) :: binary()
  def encode_pid(process) when is_pid(process) and node(process) == node() do
    data = :erlang.term_to_binary(process)
    <<"EP", 1, pid_tag(data)::binary, data::binary>>
  end

  @doc """
  Decodes only intact local references to a live process. Restarting the
  application invalidates earlier references. A PID can still exit right after
  the check.
  """
  @spec decode_pid(term()) :: {:ok, pid()} | {:error, :stale_pid | :invalid_pid}
  def decode_pid({:bytes, data}) when is_binary(data), do: decode_pid(data)

  def decode_pid(<<"EP", 1, tag::binary-size(16), 131, 88, rest::binary>>)
      when byte_size(rest) <= 2048 do
    data = <<131, 88, rest::binary>>

    # Before decoding ETF, check that encode_pid/1 produced it here.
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

  @doc "Builds an identity to pass as a parameter."
  @spec object(String.t() | atom(), key()) :: identity()
  def object(type, id), do: {:object, to_string(type), id}

  @doc """
  Checks the syntax of one complete EAL input without opening a database.
  Includes `WATCH`, catalog commands, queries and multi-step blocks.
  Reports the first error with a one-based line and column when available.

      :ok = EntiaDB.check_syntax("GET task WHERE state = $state PAGE 20")

  Use `validate/1` for the additional checks made when preparing an action.
  """
  @spec check_syntax(String.t()) :: :ok | {:error, Error.t()}
  def check_syntax(source), do: check_eal(source, false)

  @doc """
  Checks EAL text or a structured action AST without running it. Includes
  syntax, parameter usage, query constraints and rule bindings. The check
  cannot resolve registered names, inspect indexes or bind parameter values.

      :ok = EntiaDB.validate("ATOMIC SET $task.done TO true RETURN $task.id END")
      {:error, %EntiaDB.Error{phase: :validate}} = EntiaDB.validate("GET task PAGE 0")

  Use `prepare/2` when you also need a reusable plan on an open database.
  """
  @spec validate(String.t() | tuple()) :: :ok | {:error, Error.t()}
  def validate(source) when is_tuple(source), do: check_eal(normalize(source), true)
  def validate(source), do: check_eal(source, true)

  defp check_eal(source, validate) do
    case Native.check_eal(source, validate) do
      :ok -> :ok
      {:error, details} -> {:error, Error.from_native(details)}
    end
  end

  @doc "Checks an action once and returns a plan reusable on the same instance."
  @spec prepare(db(), String.t() | tuple()) :: {:ok, plan()} | {:error, Error.t()}
  def prepare(db, action), do: db |> Native.prepare(normalize(action)) |> wrap()

  @doc """
  Returns `{:ok, %{rows: rows, next: next}}` for one page of a `GET` query.
  Pass `next` as `:after` to continue. It is `nil` on the last page.

  Pass a single executable `GET` without `LIMIT`, `PAGE` or `AFTER`. The default
  `:size` is 50. An ordered index can resume directly at the saved position.
  Further filters may require examining many candidates to fill a page.
  Any process can use `next` for the same query, even after a restart.

      {:ok, page} = EntiaDB.page(db, "GET task WHERE state = $s ORDER BY priority", %{s: "open"})
      {:ok, page} = EntiaDB.page(db, query, %{s: "open"}, size: 50, after: page.next)
  """
  @spec page(db(), String.t(), map() | keyword(), keyword()) ::
          {:ok, %{rows: [map()], next: String.t() | nil}} | {:error, Error.t()}
  defdelegate page(db, query, params \\ %{}, opts \\ []), to: EntiaDB.Page

  @doc """
  Lazy stream of the rows of a `GET` query. Reads one page at a time.
  A `SCAN` without an ordered index may sort all matches for every page.

  `query` is as in `page/4`. Options: `:size` of a page (default 500) and `:after`
  to resume. Raises `EntiaDB.Error` if a page fails. The stream reads the current
  state page by page. For a list that does not change, stream a `fork/3`.

      db
      |> EntiaDB.stream("GET task WHERE state = $s ORDER BY priority", s: "open")
      |> Stream.map(& &1["title"])
      |> Enum.take(1_000)
  """
  @spec stream(db(), String.t(), map() | keyword(), keyword()) :: Enumerable.t()
  defdelegate stream(db, query, params \\ %{}, opts \\ []), to: EntiaDB.Page

  @doc """
  Runs an action atomically and returns `{:ok, result, revision}`.

  `action` can be:

    * EAL text, for example `"SET $ship.status TO \\"idle\\""`;
    * a structured AST, for example
      `{:atomic, [{:decrease, {:field, {:param, "item"}, "stock"}, {:param, "quantity"}}]}`
      (the `{:eal, 1, ...}` envelope is added when missing);
    * a plan returned by `prepare/2`.

  `params` is a map or keyword list. Values are scalars (`nil`, booleans,
  numbers, strings), identities built with `object/2` or `EntiaDB.Ref`
  references.

  `revision` is the revision of the commit, or the current one if the action
  changed nothing. `VALIDATE` and `SIMULATE` never commit. `SIMULATE DO ... END`
  tries several steps in memory and returns the result and changes of each.

  `ATOMIC` means `ATOMIC STRONGEST`: the most durable policy applies to every
  persistent change, while `MEMORY` objects stay in RAM. With `ATOMIC RELAXED`
  each object keeps its own policy, and a crash can leave only part of the
  changes on disk.

  Policies can be declared in a separate call. The catalog keeps them across
  reopens. See also `persistence/4`.

      EntiaDB.execute(db, "DEFINE TYPE fleet PERSIST DURABLE
                          DEFINE GROUP fleet PERSIST BUFFERED 50 MS OVERRIDE")
  """
  @spec execute(db(), action(), map() | keyword()) ::
          {:ok, result(), revision()} | {:error, Error.t()}
  def execute(db, action, params \\ %{}) do
    run_action(db, action, params)
  end

  @doc """
  Like `execute/3`, only if the state read by a simulation is unchanged. Pass
  `expect: basis` with the basis returned by `explain/3` or `SIMULATE`.
  Otherwise returns `{:error, %Error{code: :stale_simulation}}` and changes
  nothing.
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
  Explains the consequences of an action without running it, in causal order:
  the changes (fields, groups entered and left), the rules fired with their
  depth, events, queued messages and the number of subscriptions that would be
  notified. Pass `basis` to run the action only if the state it read is
  unchanged: `execute(db, action, params, expect: basis)`.

  For several steps pass `"DO ... END"`. Every step sees the previous ones and
  the map also has `steps`. There is no `basis`.

  `action` is EAL text or the name of a registered action.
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
      {:ok, EntiaDB.Explanation.build(simulation, revision)}
    end
  end

  defp run_action(db, action, params, basis \\ nil) do
    {db, action} =
      case authority(db) do
        {database, []} -> {database, normalize(action)}
        {database, grants} -> {database, {:granted, grants, normalize(action)}}
      end

    # The basis stays the outermost envelope.
    action = if basis, do: {:expecting, basis, action}, else: action

    case Native.execute(db, action, params) do
      {:ok, result, revision, :wake} ->
        EntiaDB.Runtime.wake(db)
        {:ok, result, revision}

      {:ok, result, revision} ->
        {:ok, result, revision}

      {:fork, command} ->
        EntiaDB.Fork.command(db, command, params)

      other ->
        wrap(other)
    end
  end

  @doc """
  Reads an object or the single `STATE` of an actor. Returns the map of fields,
  or an `EntiaDB.Ref` with `ref: true`. `fields:` limits the projection.
  `delivery: :binary` returns ETF.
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
      binary_object(db, object(type, id), Keyword.take(opts, [:delivery, :fields]))
    else
      get_object(db, type, id, opts)
    end
  end

  defp binary_object(db, target, opts) do
    case snapshot(db, target, opts) do
      {:ok, [{_, data}], _} ->
        {:ok, data}

      {:ok, [], _} ->
        {:error, %Error{code: :not_found, phase: :execute, message: "object does not exist"}}

      error ->
        error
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
  Opens a subscription that delivers messages to the calling process.

  `selector` is a `WATCH` text or a structured selector: `{:object, type, id}`,
  `{:group, name, key}`, `{:group, name, key, type}` or `{:events, name | nil}`.

  Options:

    * `:fields` lists the fields to deliver (structured selectors only).
    * `:where` is `{field, value}` or `{operator, field, value}` with eq, ne,
      lt, le, gt or ge.
    * `:related` follows relations, for example
      `[leader: {:commander, :outgoing, [:name]}]`. Use `"leader.name"` in
      `:fields` and `:where`. `:incoming` follows the opposite direction.
    * `:on` is a subset of `[:enter, :change, :exit]` (structured only).
    * `:delivery` is `:delta` (default), `:reference`, `:binary` (ETF) or
      `:materialized`.
    * `:max_pending` is a window of messages, snapshots included, confirmed
      with `demand/2`.
    * `:max_pending_bytes` is a window in bytes over the same messages. It
      requires `:max_pending`. The default is 64 MiB or the value given to
      `open/2`, and `:infinity` disables it. Exceeding either window delivers
      `{:resync_required, id}`.
    * `:cache` set to `:ets` or
      `{:ets, [compressed: true, batch_size: 256, async: false]}` keeps the
      projection in ETS. See `cache/3` and `EntiaDB.Cache`.
    * `:since` sends the deltas after the given revision, then continues live.
      If revisions are missing from the history or the cursor is in the
      future, `{:resync_required, id}` arrives. The subscription is then
      inactive: start again without `since`.

  It ends with `unsubscribe/1`, `close/1` or the death of the subscriber.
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
  Keeps an ETS projection updated by commits, loaded page by page.

  Same as `subscribe/3` with `cache: :ets`. Accepts `:fields`, `:where`,
  `:max_pending` and the `EntiaDB.Cache` options. With `async: true` it returns
  the reference at once, and `EntiaDB.Cache.sync/2` waits for the full view.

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
  Registers a callback for the process that owns an ETS view. Accepts an open
  database or a function returning `{pid, db}` (or `nil` during a restart). See
  `EntiaDB.Watch.handle/3`.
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
  Defines a service for actors, for example `:navigation`.

  Each action combines its EAL text, recognized phrases, slots, parameters
  supplied by the service and examples. One definition produces both the actor's
  dictionary and the prepared plan. Returns the service version, which grows with
  every redefinition. See `EntiaDB.Service`.
  """
  @spec define_service(db(), atom() | String.t(), [map() | keyword()]) ::
          {:ok, pos_integer()} | {:error, Error.t()}
  defdelegate define_service(db, name, actions), to: EntiaDB.Service, as: :define

  @doc "With `persist: true`, stores source, dictionary and version in the catalog."
  defdelegate define_service(db, name, actions, opts), to: EntiaDB.Service, as: :define

  @doc """
  Returns the complete dictionary of a service in one call:

      %{
        action_ids: ["navigation.move", "navigation.charge"],
        keywords: ["SEND", "VEHICLE", "TO", "HUB", "CHARGE", "WITH"],
        slots: ["id", "amount"],
        examples: ["SEND VEHICLE TO HUB 13", "CHARGE VEHICLE WITH 500"]
      }

  It stays valid until the service is redefined.
  """
  @spec dictionary(db(), atom() | String.t()) ::
          {:ok, EntiaDB.Service.dictionary()} | {:error, Error.t()}
  defdelegate dictionary(db, name), to: EntiaDB.Service

  @doc """
  Ask a subscription to confirm where it is. The subscribed process receives
  `{:cache_sync, id, revision, tag}` after the changes of every earlier commit,
  also of commits that did not concern it. Returns an error if the subscription
  overflowed: `{:resync_required, id}` is then already in the mailbox.
  """
  @spec mark(Subscription.t(), term()) :: :ok | {:error, Error.t()}
  def mark(%Subscription{resource: resource}, tag),
    do:
      with(
        {:error, details} <- Native.execute(resource, :cache_sync, tag),
        do: wrap({:error, details})
      )

  @doc "Stops deliveries and releases the cursor."
  @spec unsubscribe(Subscription.t()) :: :ok
  def unsubscribe(%Subscription{cache: pid}) when is_pid(pid), do: EntiaDB.Cache.stop(pid)
  def unsubscribe(%Subscription{resource: resource}), do: Native.unsubscribe(resource)

  @doc """
  Creates an index on a field or an ordered list of fields. `unique: true` also
  checks batches. `if_not_exists: true` reuses an existing index only if both the
  ordered fields and the uniqueness match.
  """
  def index(db, type, field, opts \\ []) do
    action = if opts[:if_not_exists], do: :ensure_index, else: :index
    command(db, {action, type, field, Keyword.get(opts, :unique, false)})
  end

  @doc "Finds the identities indexed under a value."
  def lookup(db, type, field, value), do: read(db, {:lookup, type, field, value})

  @typedoc "Row of a bulk read: key, version and fields of the object."
  @type row :: {key(), non_neg_integer(), map()}

  @doc """
  Reads several objects with one call and one read lock.

  Returns a `{key, version, fields}` row per identity, in the same order, or
  `nil` for a missing object. Pass the version to `write/2` for an optimistic
  commit.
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
  Reads keys of one type in bulk, with the same order, duplicates and missing
  rows as `fetch/2`. The type is decoded once.
  """
  @spec fetch(db(), atom() | String.t(), [key()]) ::
          {:ok, [row() | nil], revision()} | {:error, Error.t()}
  def fetch(db, type, [id]) when is_binary(type) or is_atom(type),
    do: fetch(db, [object(type, id)])

  def fetch(db, type, ids) when is_list(ids), do: read_revision(db, {:fetch, type, ids})

  @doc "Reads the objects found by an index, like `lookup/4` followed by `fetch/2`."
  @spec find(db(), String.t() | atom(), atom() | String.t() | list(), term()) ::
          {:ok, [row()], revision()} | {:error, Error.t()}
  def find(db, type, field, value), do: read_revision(db, {:find, type, field, value})

  @doc """
  Reads several keys of one index under a single lock. Rows follow the order of
  the requested keys, and each key is read once.
  """
  @spec find_many(db(), String.t() | atom(), atom() | String.t() | list(), list()) ::
          {:ok, [row()], revision()} | {:error, Error.t()}
  def find_many(db, type, fields, values) when is_list(values),
    do: read_revision(db, {:find_many, type, fields, values})

  @doc "Reads every object of a type."
  @spec scan(db(), String.t() | atom()) :: {:ok, [row()], revision()} | {:error, Error.t()}
  def scan(db, type), do: read_revision(db, {:scan, type})

  @doc "Reads at most `limit` objects in key order, without materializing the rest."
  @spec scan(db(), String.t() | atom(), non_neg_integer()) ::
          {:ok, [row()], revision()} | {:error, Error.t()}
  def scan(db, type, limit) when is_integer(limit) and limit >= 0,
    do: read_revision(db, {:scan, type, limit})

  @doc """
  Applies operations on several objects in one commit and returns its revision.
  For `:expect`, `:put`, `:patch` and `:delete`, an actor with a single `STATE`
  addresses that record. `:send` and `:ack` act on its mailbox.

    * `{:expect, identity, version}` requires the version that was read (`nil`:
      the object must not exist). Checks apply to the committed state and run
      before the writes.
    * `{:put, identity, fields}` creates the object or replaces its fields.
      Omitted lazy fields keep their values on replacement and receive their
      catalog defaults on creation. See `EntiaDB.Migrator`.
    * `{:append, type, fields}` creates a row whose integer key is the revision
      of the commit. One append per type and commit is allowed.
    * `{:patch, identity, fields}` updates some fields.
      `{:patch, identity, fields, remove: [name]}` also removes others.
    * `{:delete, identity}` deletes the object, if it exists.
    * `{:emit, name, fields}` emits an EAL event and applies its rules and
      expirations.
    * `{:send, target, name, payload, opts}` queues a message, with `after:` or
      `at:` in milliseconds. `{:ack, message}` confirms one.
    * `{:schedule, action, target, opts}` and `{:cancel_schedule, key}` manage
      scheduled actions. See `schedule/4`.

  A failed check returns `:revision_conflict` and writes nothing. Unique indexes,
  rules and subscriptions behave as in `execute/3`. The whole commit normally
  uses the strongest policy, and `:memory` objects never reach the disk. With
  `atomic: false` (EAL `ATOMIC RELAXED`) each object uses its own policy: the
  commit is one in RAM, but a crash can leave only part of it on disk.
  """
  @spec write(db() | authority(), [tuple()]) :: {:ok, revision()} | {:error, Error.t()}
  def write(db, ops) when is_list(ops), do: write(db, ops, [])

  @spec write(db() | authority(), [tuple()], keyword()) :: {:ok, revision()} | {:error, Error.t()}
  def write(db, ops, opts) when is_list(ops) do
    {db, grants} = authority(db)
    # Acknowledging a message also presents the lease it arrived with.
    acked = for {:ack, %EntiaDB.Message{lease: lease}} <- ops, do: {lease.object, lease.token}
    grants = Enum.uniq(grants ++ acked)

    with {:ok, config} <- checked(fn -> Keyword.validate!(opts, atomic: true) end),
         {:ok, ops} <- checked(fn -> Enum.map(ops, &EntiaDB.Operation.encode/1) end),
         {:ok, revision, _} <- command(db, {:write, ops, config[:atomic], grants}) do
      {:ok, revision}
    end
  end

  @typedoc "One or more leases of the same database: the authority of the writer."
  @type authority :: EntiaDB.Lease.t() | [EntiaDB.Lease.t(), ...]

  # Database and presented leases: `{db, [{identity, token}]}`.
  defp authority(%EntiaDB.Lease{db: db} = lease), do: {db, [{lease.object, lease.token}]}

  defp authority([%EntiaDB.Lease{db: db} | _] = leases),
    do: {db, Enum.map(leases, &{&1.object, &1.token})}

  defp authority(db), do: {db, []}

  @doc """
  The actor instance that owns the object, `{:actor, name, key}`, or `nil` if no
  actor owns its type (`DEFINE ACTOR ... OWNS GROUP`).
  """
  @spec owner(db(), identity()) :: {:ok, {:actor, String.t(), term()} | nil} | {:error, Error.t()}
  def owner(db, object) do
    with {:ok, owners} <- read(db, {:owner, object}), do: {:ok, List.first(owners)}
  end

  # Confirms read checks at one revision, without a commit.
  @doc false
  def check(db, checks) do
    with {:ok, _} <- read(db, {:check, checks}), do: :ok
  end

  defp read_revision(db, cmd) do
    case Native.execute(db, :read, cmd) do
      {:ok, rows, revision} -> {:ok, rows, revision}
      other -> wrap(other)
    end
  end

  @doc """
  Indexed query ordered by key, bounds included. Accepts a field or an ordered
  list, with values of the same arity. `include_min: false` or
  `include_max: false` excludes a bound. `order: :desc` starts from the upper
  bound, and `limit:` returns only the first entries without reading the rest.
  """
  def range(db, type, fields, lower, upper, opts \\ []) do
    with {:ok, ids, _} <- range_revision(db, type, fields, lower, upper, opts), do: {:ok, ids}
  end

  @doc false
  def range_revision(db, type, fields, lower, upper, opts) do
    with {:ok, {min, max, limit, desc}} <- checked(fn -> range_options(opts) end) do
      read_revision(db, {:range, type, fields, lower, upper, min, max, limit, desc})
    end
  end

  defp range_options(opts) do
    opts = Keyword.validate!(opts, include_min: true, include_max: true, limit: nil, order: :asc)
    if opts[:order] not in [:asc, :desc], do: raise(ArgumentError, "order must be :asc or :desc")
    {opts[:include_min], opts[:include_max], opts[:limit], opts[:order] == :desc}
  end

  defp predicate({field, value}), do: {:eq, field, value}
  defp predicate({_, _, _} = predicate), do: predicate

  @doc "Defines a dynamic group, for example `type: :vehicle, where: {:lt, :condition, 30}`."
  def group(db, name, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             {op, field, value} = predicate(Keyword.fetch!(opts, :where))
             {:dynamic, name, Keyword.fetch!(opts, :type), op, field, value}
           end) do
      command(db, cmd)
    end
  end

  @doc """
  Opens a selector for one instance of a `DEFINE WORLD`. Reads the catalog once,
  without loading members. After a redefinition, open it again to use the new
  grid.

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

  @doc "Identities in a group, ordered by type and key."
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

  @doc "Creates a typed edge and its inverse index."
  def link(db, source, kind, target), do: relation(db, :link, source, kind, target)
  def unlink(db, source, kind, target), do: relation(db, :unlink, source, kind, target)

  defp relation(db, op, source, kind, target) do
    execute(db, {op, {:param, "src"}, kind, {:param, "dst"}}, %{src: source, dst: target})
  end

  def related(db, source, kind), do: members(db, {:relation, source, kind, :outgoing})
  def incoming(db, target, kind), do: members(db, {:relation, target, kind, :incoming})

  @doc "Observes linked objects with `incoming: :owned_by` or `outgoing: :owns`."
  def subscribe_relations(db, target, opts) do
    with {:ok, {kind, direction, opts}} <- checked(fn -> relation_options(opts) end) do
      subscribe(db, {:relation, target, kind, direction}, opts)
    end
  end

  defp relation_options(opts) do
    direction = if Keyword.has_key?(opts, :incoming), do: :incoming, else: :outgoing
    {kind, opts} = Keyword.pop!(opts, direction)
    {kind, direction, opts}
  end

  @doc """
  Registers an aggregate with `group:`, one of sum, count, min, max or avg, and an optional `group_by:`.
  """
  def aggregate(db, name, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             [{op, field}] = Keyword.take(opts, [:sum, :count, :min, :max, :avg])

             over = aggregate_selector(Keyword.fetch!(opts, :group))
             {:aggregate, name, over, op, field, opts[:group_by]}
           end) do
      command(db, cmd)
    end
  end

  # One aggregate per group family(key).
  defp aggregate_selector({family, :*}), do: {:family, family}
  defp aggregate_selector(group), do: selector(group)

  @doc """
  Returns the current value, or a map of values by key with `group_by`. For an
  aggregate over a family (`group: {:union, :*}`) returns a map by group key.
  `aggregate_value/3` reads a single group.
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

  @doc "Value of a family aggregate for one group, `nil` if empty."
  def aggregate_value(db, name, group_key) do
    with {:ok, values} <- aggregate_value(db, name), do: {:ok, Map.get(values, group_key)}
  end

  @doc """
  Schedules the registered `action` on `target` (`$self`). The engine runs it at
  the deadline, with no process waiting. While another process holds a lease on
  the target, the action waits for its release.

  Options: `after:` or `at:` (ms); `key:`, where the same key replaces the
  schedule (default: action and object); `expires_after:` (ms from now, then it
  is dropped); `priority:` (highest first at the same deadline); `require:`, an
  EAL condition checked in the same transaction, which drops the schedule when
  false; and `params:`. The entry is removed in the same commit as the effects,
  so the action never runs twice. Also available in `write/3` as
  `{:schedule, action, target, opts}`.

      EntiaDB.schedule(db, :complete_journey, ship, after: 30_000,
        require: ~s|ship(42).status = "travelling"|, key: "journey:42")
  """
  @spec schedule(db(), atom() | String.t(), identity(), keyword()) ::
          {:ok, revision()} | {:error, Error.t()}
  def schedule(db, action, target, opts \\ []),
    do: write(db, [{:schedule, action, target, opts}])

  @doc """
  Key of the spatial group cell (`DEFINE SPATIAL GROUP ... CELL size`) that
  contains the point, as the engine computes it: `"cx:cy"`.

      {:ok, ships} = EntiaDB.members(db, {:nearby, EntiaDB.spatial_cell(120, -30, 100)})
  """
  @spec spatial_cell(number(), number(), number()) :: String.t()
  def spatial_cell(x, y, size) when is_number(x) and is_number(y) and size > 0,
    do: "#{floor(x / size)}:#{floor(y / size)}"

  @doc """
  Cells that a circle centered at `{x, y}` can touch. To observe proximity,
  subscribe to their groups and filter by distance.
  """
  @spec spatial_cells(number(), number(), number(), number()) :: [String.t()]
  def spatial_cells(x, y, radius, size) when radius >= 0 and size > 0 do
    for cx <- floor((x - radius) / size)..floor((x + radius) / size)//1,
        cy <- floor((y - radius) / size)..floor((y + radius) / size)//1,
        do: "#{cx}:#{cy}"
  end

  @doc "Cancels the schedule with this key."
  @spec cancel_schedule(db(), String.t()) :: {:ok, revision()} | {:error, Error.t()}
  def cancel_schedule(db, key), do: write(db, [{:cancel_schedule, key}])

  @doc "Parts of an actor instance: the members of its `MEMBERS` group."
  def actor_members(db, {:actor, _, _} = actor), do: read(db, {:actor_members, actor})

  @doc "Reads a consistent projection and the revision to continue from with `since:`."
  def snapshot(db, target, opts \\ []) do
    with {:ok, cmd} <-
           checked(fn ->
             {delivery, opts} = Keyword.pop(opts, :delivery, :materialized)
             {:snapshot, selector(target), Map.new(opts), delivery}
           end) do
      read_revision(db, cmd)
    end
  end

  @doc "Reads the state at a revision, within the available history."
  def at(db, target, revision), do: read(db, {:at, target, revision})

  @doc "Circular area, border included. Uses the fields x and y by default."
  def subscribe_region(db, opts) do
    {region, opts} = Keyword.split(opts, [:type, :center, :radius, :coordinates])
    subscribe(db, {:region, region}, opts)
  end

  @doc "Linear field with integer steps. `start_at` is a Unix time in milliseconds."
  def temporal(db, target, field, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             ms = unit_ms(Keyword.get(opts, :unit, :second))

             {:temporal, target, field, Keyword.fetch!(opts, :initial),
              Keyword.fetch!(opts, :rate), ms, opts[:min], opts[:max], opts[:start_at]}
           end) do
      timer(db, cmd)
    end
  end

  defp unit_ms(:millisecond), do: 1
  defp unit_ms(:second), do: 1000
  defp unit_ms(:minute), do: 60_000
  defp unit_ms(:hour), do: 3_600_000
  defp unit_ms(n) when is_integer(n), do: n

  @doc """
  Writes an optional field and schedules its removal in the same commit. Accepts
  a duration in milliseconds or `until: {:event, name, field, key}`. Without an
  explicit key, the target identity is compared. Changing the value cancels the
  expiration.
  """
  def temporary(db, target, field, value, lifetime),
    do: timer(db, {:temporary, target, field, value, deadline(lifetime)})

  @doc """
  Removes the object after a duration in milliseconds or on an event, as in
  `temporary/5`. `nil` cancels the expiration, except for an actor with a
  mandatory lifetime.
  """
  def ttl(db, target, lifetime), do: timer(db, {:ttl, target, deadline(lifetime)})

  defp deadline(until: event) when is_tuple(event), do: event
  defp deadline(value), do: value

  @doc """
  Emits an EAL event in the same transaction as the rules and expirations it
  triggers. To include other changes, use `{:emit, name, fields}` in `write/2`.
  """
  def emit(db, name, fields \\ %{}), do: write(db, [{:emit, name, fields}])

  defp timer(db, cmd) do
    {db, grants} = authority(db)
    timed(db, Tuple.insert_at(cmd, tuple_size(cmd), grants))
  end

  @doc """
  Queues a command for an object or the current members of a selector. Each
  recipient is delivered independently. For a selector, returns the number of
  recipients. `after:` and `every:` are durations in milliseconds, `at:` is a
  Unix time in ms. Recurrence starts from the previous acknowledgement. To stop
  it, acknowledge with `repeat: false`.
  """
  def send(db, target, name, payload \\ %{}, opts \\ [])

  # An actor is not an object: the message goes through write/3, with the
  # policy of its mailbox.
  def send(db, {:actor, _, _} = target, name, payload, opts) do
    with {:ok, revision} <- write(db, [{:send, target, name, payload, opts}]) do
      {:ok, nil, revision}
    end
  end

  def send(db, target, name, payload, opts) do
    with {:ok, cmd} <-
           checked(fn ->
             due = delivery_time(opts)
             filter = opts |> Keyword.take([:where]) |> Map.new()
             {:send, selector(target), name, Map.new(payload), due, opts[:every], filter}
           end) do
      timed(db, cmd)
    end
  end

  defp delivery_time(opts) do
    case Keyword.fetch(opts, :after) do
      {:ok, ms} when is_integer(ms) -> System.system_time(:millisecond) + ms
      :error -> opts[:at]
    end
  end

  @doc """
  Notifies when the mailbox of an actor without a lease has due messages. One
  worker per family calls `activate.({:actor, family, key})`. The callback should
  start or wake the owner and return quickly. Notices can repeat until the claim.
  Only the lease delivers messages.

  The registration is local to the open database. Registering again after a
  reopen also recovers work that came due while the database was closed.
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

  @doc "Stops the notices of a family without changing its mailboxes."
  def off_ready(db, family) do
    if pid = EntiaDB.Runtime.lookup(db, {:ready, to_string(family)}), do: GenServer.stop(pid)
    :ok
  end

  @doc "PID of the active lease, or nil. The lookup does not start the runtime."
  @spec lease_owner(db(), tuple()) :: pid() | nil
  def lease_owner(db, target), do: EntiaDB.Runtime.lease_owner(db, target)

  @doc false
  def valid_lease?(%EntiaDB.Lease{} = lease),
    do: match?({:ok, _}, read(lease.db, {:check_lease, lease.object, lease.token}))

  @doc """
  Acquires a lease and delivers one command at a time to the process. Lasts 30 s by default.
  """
  def claim(db, target, pid \\ self(), opts \\ []) do
    {owner, options} = if is_list(pid), do: {self(), pid}, else: {pid, opts}
    EntiaDB.Runtime.claim(db, target, owner, Keyword.get(options, :ttl, 30_000))
  end

  def renew(%EntiaDB.Lease{} = lease, ms \\ 30_000), do: EntiaDB.Runtime.renew(lease, ms)
  def release(%EntiaDB.Lease{} = lease), do: EntiaDB.Runtime.release(lease)

  @doc "Declares the required fields and the type of each. Other fields remain free."
  def define_object(db, type, fields), do: command(db, {:schema, type, Map.new(fields)})

  @doc """
  Returns the version and required fields of a type's schema.
  For types with lazy fields, `:defaults` holds the values supplied on omission.
  A nil default marks a nullable field. See `EntiaDB.Migrator`.
  """
  @spec schema(db(), atom() | String.t()) :: {:ok, map()} | {:error, Error.t()}
  def schema(db, type) do
    with {:ok, {version, fields, defaults}} <- read(db, {:schema, type}) do
      schema = %{version: version, fields: fields}
      {:ok, if(defaults == %{}, do: schema, else: Map.put(schema, :defaults, defaults))}
    end
  end

  @doc "Applied catalog migrations as ordered {version, name, checksum} tuples."
  @spec migrations(db()) :: {:ok, [{pos_integer(), String.t(), String.t()}]} | {:error, Error.t()}
  def migrations(db), do: read(db, {:migrations})

  @doc """
  Migrates the schema and every object of a type in one commit. The expected
  version is 0 for a type without a schema. `:drop` and `:rename` apply to the
  original fields, `:defaults` only to missing ones. `:convert` lists the fields
  to convert to the type declared in the new schema. Returns
  `{:ok, new_version, revision}`.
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

  @doc "Registers a synchronous reaction to a field change. The plan receives $self."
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
  Binds an EAL plan to a type, or `{:actor, family}`, and a command. For an actor,
  `$self` is its single `STATE` and `$actor_key` the recipient's key. The other
  parameters come from the message.
  """
  def on_message(db, type, name, eal), do: command(db, {:handler, type, name, eal})

  @doc "Runs the registered handler and acknowledges the message in the same commit."
  def handle(%EntiaDB.Message{lease: lease, id: id}, opts \\ []) do
    command(
      lease.db,
      {:ack, lease.object, lease.token, id, nil, Keyword.get(opts, :repeat, true)}
    )
  end

  @doc "Applies the patch and removes the message in one durable commit."
  def ack(%EntiaDB.Message{lease: lease, id: id}, opts \\ []) do
    update = Map.new(Keyword.get(opts, :update, %{}))

    command(
      lease.db,
      {:ack, lease.object, lease.token, id, update, Keyword.get(opts, :repeat, true)}
    )
  end

  @doc "Confirms processed messages on a subscription with `max_pending`."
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

  @doc "Effective policy of an object, before any promotion by a single commit."
  @spec persistence(db(), identity()) :: {:ok, policy()} | {:error, Error.t()}
  def persistence(db, {:object, _, _} = object), do: read(db, {:persistence, object})

  @doc """
  Same as `DEFINE TYPE ... PERSIST` or `DEFINE GROUP ... PERSIST` in EAL. For
  explicit groups, `mode: :at_least` sets a minimum and `mode: :override`
  replaces the policy of the type. Within one mode the most durable policy wins.
  Moving existing objects to `:memory` requires `force: true`.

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

  @doc "Makes buffered writes durable and checkpoints the WAL to redb."
  def flush(db), do: command(db, {:flush})

  @doc "Validates an EAL definition and stores its source. The plan is rebuilt on reopen."
  def define_action(db, name, eal), do: command(db, {:define, name, eal})

  def actions(db), do: read(db, {:actions})

  @doc """
  Names of the rules installed with `DEFINE RULE`.

  Rules are defined in EAL with `execute/3` and fire in the same transaction as
  the action that triggers them:

      EntiaDB.execute(db, \"\"\"
      DEFINE RULE reserve_stock
        ON order CREATE
        DO
          REQUIRE item($self.sku).stock >= $self.quantity
          DECREASE item($self.sku).stock BY $self.quantity
          EMIT "stock_reserved" WITH sku = $self.sku, quantity = $self.quantity
      END
      \"\"\")

  `DROP RULE name` removes them. See `docs/rules.md`.
  """
  @spec rules(db()) :: {:ok, [String.t()]} | {:error, Error.t()}
  def rules(db), do: read(db, {:rules})

  defp normalize(action) when is_binary(action), do: action
  defp normalize(action) when is_atom(action), do: {:registered, action, :execute}
  defp normalize(action) when is_reference(action), do: action
  defp normalize({:registered, name, :simulate} = call) when is_atom(name), do: call
  defp normalize({:eal, _version, _body} = ast), do: ast
  defp normalize(ast) when is_tuple(ast), do: {:eal, @ast_version, ast}
  defp normalize(other), do: other

  # Malformed API arguments are returned as errors, not raised. This wraps
  # only the preparation of arguments, never the NIF.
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
