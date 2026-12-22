defmodule EntiaDB.Transaction do
  @moduledoc """
  One optimistic commit for record changes, actor transitions and mail.
  The transaction belongs to the calling process. Nested calls on the same
  database join it. A conflict retries the entire outer function, so defer
  external effects with after_commit/1. Use rollback/1 to abort explicitly.

  Native operations are staged with stage/1. Only the record API overlays
  pending records on reads. Raw EntiaDB reads always see committed state.

  ## Isolation

  Transactions that use the record API are serializable. The commit checks
  that no record read has changed, and that each index read, range or scan
  would still return the same records. A record inserted, moved or deleted by
  someone else is a `:revision_conflict`. A range counts only as far as the
  stream was consumed, rounded up to a page. Without writes, a transaction
  that read more than once checks that its reads agree at one revision.

  Set `:retries` on transactions that can conflict. Wrap a read that need not
  hold at commit in observe/1. Raw EntiaDB reads are never checked.

  ## After the commit

  Callbacks run once the data is stored, so they cannot fail the
  transaction. An exception in one is logged and the others still run.
  """
  alias EntiaDB.Ecto, as: Records
  alias EntiaDB.{Error, Lease, Message}
  require Logger
  @compile {:no_warn_undefined, EntiaDB.Ecto}
  @held {__MODULE__, :claims}
  @observing {__MODULE__, :observing}
  @conflicts [:lease_busy, :lease_expired, :revision_conflict, :unique_conflict]

  @doc "Run a transaction. Retries default to zero. A returned value is committed as is."
  @spec run(EntiaDB.db(), (-> value), keyword()) :: {:ok, value} | {:error, term()}
        when value: var
  def run(db, fun, opts \\ []) do
    case current() do
      nil ->
        opts =
          Keyword.validate!(opts,
            retries: 0,
            on_event: nil,
            context: nil,
            return: :value,
            projections: []
          )

        retries = Keyword.fetch!(opts, :retries)
        unless is_integer(retries) and retries >= 0, do: raise(ArgumentError, "invalid retries")
        attempt(db, fun, opts, 0)

      %{db: ^db} ->
        value = fun.()
        if opts[:return] == :revision, do: {:ok, :staged}, else: {:ok, value}

      _ ->
        raise ArgumentError, "cannot join a transaction on another database"
    end
  end

  @doc "The database used by this process, or nil outside a transaction."
  @spec database() :: EntiaDB.db() | nil
  def database, do: if(tx = current(), do: tx.db)

  @doc "Opaque application context supplied by the outer transaction."
  @spec context() :: term()
  def context, do: if(tx = current(), do: tx.context)

  @doc "Abort the outer transaction or the nearest savepoint."
  @spec rollback(term()) :: no_return()
  def rollback(%Error{code: code} = error) when code in @conflicts,
    do: throw({__MODULE__, :refused, error})

  def rollback(reason), do: throw({__MODULE__, :rollback, reason})

  @doc "Undo pending writes and effects on rejection. Reads and claims remain valid."
  @spec savepoint((-> value)) :: {:ok, value} | {:error, term()} when value: var
  def savepoint(fun) do
    snapshot = active!()

    try do
      {:ok, fun.()}
    catch
      :throw, {__MODULE__, :rollback, reason} ->
        restore(snapshot)
        {:error, reason}

      kind, reason ->
        restore(snapshot)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  defp restore(snapshot) do
    # Whatever was read may have shaped the decision to roll back.
    put(Map.merge(snapshot, Map.take(active!(), [:seen, :indexes, :queries, :loads])))
  end

  @doc "Claim actors in a stable order. Release all claims before callbacks or a retry."
  @spec claim([EntiaDB.actor()]) :: :ok
  def claim(targets) do
    db = active!().db

    targets
    |> Enum.uniq()
    |> Enum.sort()
    |> Enum.reject(&Map.has_key?(Process.get(@held, %{}), &1))
    |> Enum.each(fn target ->
      case EntiaDB.claim(db, target) do
        {:ok, lease} -> Process.put(@held, Map.put(Process.get(@held, %{}), target, lease))
        {:error, error} -> throw({__MODULE__, :refused, error})
      end
    end)
  end

  @doc "Authorize this commit with a caller-owned lease. Its lifetime remains with the caller."
  @spec authorize(Lease.t()) :: :ok
  def authorize(%Lease{db: db} = lease) do
    tx = active!()
    if tx.db != db, do: raise(ArgumentError, "lease from another database")
    put(%{tx | grants: MapSet.put(tx.grants, lease)})
  end

  @doc """
  Require that a record does not exist, before staging it as new. Aborts with
  `:already_exists` if this transaction has read or staged it. Otherwise the
  commit checks the key.
  """
  @spec absent({module(), term()}) :: :ok
  def absent({module, id} = ref) do
    tx = active!()

    case {tx.writes[module][id], first(module, id)} do
      {:deleted, _} ->
        :ok

      {nil, nil} ->
        put(%{tx | absent: MapSet.put(tx.absent, ref)})

      {nil, {_, nil}} ->
        :ok

      _ ->
        message = "#{inspect(module)} #{inspect(id)} already exists"
        rollback(%Error{code: :already_exists, phase: :execute, message: message})
    end
  end

  @doc "Append a native write operation, such as a revision check, delivery or acknowledgement."
  @spec stage(tuple()) :: :ok
  def stage(op) when is_tuple(op) do
    tx = active!()

    case op do
      {:ack, %Message{lease: %{db: db}}} when db != tx.db ->
        raise ArgumentError, "message from another database"

      _ ->
        put(%{tx | ops: [op | tx.ops]})
    end
  end

  @doc "Reserve an identity for a single transition using its committed revision."
  @spec reserve(EntiaDB.identity()) :: :ok | {:error, :duplicate_transition}
  def reserve(identity) do
    tx = active!()

    if MapSet.member?(tx.reserved, identity),
      do: {:error, :duplicate_transition},
      else: put(%{tx | reserved: MapSet.put(tx.reserved, identity)})
  end

  @doc "Schedule work before checks are assembled. flush/0 can be called early."
  @spec defer((-> term())) :: :ok
  def defer(fun) do
    tx = active!()
    put(%{tx | deferred: [fun | tx.deferred]})
  end

  @doc "Materialize deferred work in submission order."
  @spec flush() :: :ok
  def flush do
    case current() do
      %{deferred: [_ | _] = work} = tx ->
        put(%{tx | deferred: []})
        Enum.each(Enum.reverse(work), fn f -> f.() end)
        flush()

      _ ->
        :ok
    end
  end

  @doc "Run once after success. A one-argument callback receives the commit revision, or nil for reads."
  @spec after_commit((-> term()) | (EntiaDB.revision() | nil -> term())) :: :ok
  def after_commit(fun) when is_function(fun, 0), do: after_commit(fn _ -> fun.() end)

  def after_commit(fun) when is_function(fun, 1) do
    case current() do
      nil ->
        fun.(nil)
        :ok

      tx ->
        put(%{tx | callbacks: [fun | tx.callbacks]})
    end
  end

  @doc "Collect related notifications and deliver each batch once in submission order."
  @spec after_commit(([term()] -> term()), term()) :: :ok
  def after_commit(deliver, item) do
    case current() do
      nil ->
        deliver.([item])
        :ok

      tx ->
        batches = Map.update(tx.batches, deliver, [item], &[item | &1])
        put(%{tx | batches: batches})
    end
  end

  @doc "Cache a committed index result. Overlay pending changes after each call."
  @spec memo(term(), (-> value)) :: value when value: var
  def memo(key, read) do
    key = {validating?(), key}

    case current() do
      nil ->
        read.()

      %{indexes: %{^key => value}} ->
        value

      _ ->
        result = read.()
        tx = active!()
        put(%{tx | indexes: Map.put(tx.indexes, key, result)})
        result
    end
  end

  @doc false
  # Note a load and the database revision it saw, or nil if unknown. Loads at
  # one revision agree with each other: only others have to be compared.
  def loaded(revision) do
    update_checked(fn
      %{loads: :none} = tx -> %{tx | loads: {:at, revision}}
      %{loads: {:at, ^revision}} = tx when revision != nil -> tx
      tx -> %{tx | loads: :mixed}
    end)
  end

  @doc false
  # Remember how to check a query. The first result for a reference stands:
  # returns its revision, or nil if this read is not validated.
  def track(ref, revision, check) when is_function(check, 0) do
    update_checked(fn tx ->
      %{tx | queries: Map.put_new(tx.queries, ref, {revision, check})}
    end)

    case current() do
      %{queries: %{^ref => {first, _}}} -> if !Process.get(@observing), do: first
      _ -> nil
    end
  end

  @doc false
  # Extend the part of a query consumed so far.
  def advance(ref, check) when is_function(check, 0) do
    update_checked(fn tx -> %{tx | queries: Map.put(tx.queries, ref, {nil, check})} end)
  end

  @doc false
  # Whether reads made now are checked by a commit.
  def validating?, do: current() != nil and !Process.get(@observing)

  @doc false
  # remember/4 for the `{id, version, row}` results of a query, in one step.
  # Returns the first `{version, row}` read for each.
  def remember_all(module, rows, since) do
    case current() do
      nil ->
        Enum.map(rows, fn {_, version, row} -> {version, row} end)

      tx ->
        observing = Process.get(@observing)
        cache = if observing, do: :observed, else: :seen
        fallback = if observing, do: tx.seen, else: %{}

        {firsts, reads} =
          Enum.map_reduce(rows, tx[cache], &remember_row(&1, &2, module, since, fallback))

        put(Map.put(tx, cache, reads))
        firsts
    end
  end

  defp remember_row({id, version, row}, reads, module, since, fallback) do
    ref = {module, id}

    case {fallback, reads} do
      {%{^ref => {version, row, _}}, _} ->
        {{version, row}, reads}

      {_, %{^ref => {version, row, _}}} ->
        # A later query can see a newer version. Keep the original proof.
        {{version, row}, reads}

      _ ->
        {{version, row}, Map.put(reads, ref, {version, row, since != nil and version <= since})}
    end
  end

  # Observed reads, and those outside a transaction, are never validated.
  defp update_checked(change) do
    case current() do
      nil -> :ok
      tx -> if Process.get(@observing), do: :ok, else: put(change.(tx))
    end
  end

  @doc "Exclude observational reads from validation unless a record is written."
  @spec observe((-> value)) :: value when value: var
  def observe(fun) do
    if current() && !Process.get(@observing) do
      Process.put(@observing, true)

      try do
        fun.()
      after
        Process.delete(@observing)
      end
    else
      fun.()
    end
  end

  @doc "Remember the first record and version for a typed key, including missing records."
  @spec remember(module(), term(), EntiaDB.revision() | nil, struct() | nil) :: struct() | nil
  def remember(module, id, revision, row) do
    remember(module, id, revision, row, nil)
  end

  @doc false
  # A range covers only rows first fetched for that range. A missing row
  # or a row changed since the key lookup needs its own revision check.
  def remember(module, id, revision, row, since) do
    ref = {module, id}

    case current() do
      nil ->
        row

      %{seen: %{^ref => {_, first, _}}} ->
        first

      tx ->
        cache = if Process.get(@observing), do: :observed, else: :seen

        covered =
          cache == :seen and is_integer(since) and is_integer(revision) and revision <= since

        reads = Map.put_new(tx[cache], ref, {revision, row, covered})
        put(Map.put(tx, cache, reads))
        elem(Map.fetch!(reads, ref), 1)
    end
  end

  @doc "Committed records already read in this attempt, as `{revision, record}` by typed key."
  @spec reads() :: map()
  def reads do
    case current() do
      nil ->
        %{}

      tx ->
        reads = if Process.get(@observing), do: Map.merge(tx.observed, tx.seen), else: tx.seen
        Map.new(reads, fn {ref, {revision, row, _}} -> {ref, {revision, row}} end)
    end
  end

  @doc false
  # One entry of reads/0, without building the map.
  def first(module, id) do
    ref = {module, id}

    entry =
      case current() do
        nil -> nil
        %{seen: %{^ref => entry}} -> entry
        tx -> if Process.get(@observing), do: tx.observed[ref]
      end

    if entry, do: {elem(entry, 0), elem(entry, 1)}
  end

  @doc "Pending records by primary key, with :deleted marking removals."
  @spec pending(module()) :: map()
  def pending(module), do: if(tx = current(), do: Map.get(tx.writes, module, %{}), else: %{})

  @doc "Stage an Ecto record or deletion. Repeated writes produce one patch against the first read."
  @spec store({module(), term()}, struct() | :deleted) :: :ok
  def store({module, id} = ref, value) do
    tx = active!()

    unless value == :deleted or (is_struct(value, module) and Records.key(value) == id),
      do: raise(ArgumentError, "record identity changed")

    seen =
      case tx.observed do
        %{^ref => read} -> Map.put_new(tx.seen, ref, read)
        _ -> tx.seen
      end

    rows = Map.get(tx.writes, module, %{})
    order = if Map.has_key?(rows, id), do: tx.order, else: [ref | tx.order]
    writes = Map.put(tx.writes, module, Map.put(rows, id, value))
    put(%{tx | seen: seen, writes: writes, order: order})
  end

  defp current, do: Process.get(__MODULE__)
  defp active!, do: current() || raise(ArgumentError, "transaction required")

  defp put(tx) do
    Process.put(__MODULE__, tx)
    :ok
  end

  defp attempt(db, fun, opts, n) do
    put(%{
      db: db,
      context: opts[:context],
      seen: %{},
      observed: %{},
      indexes: %{},
      queries: %{},
      loads: :none,
      writes: %{},
      order: [],
      ops: [],
      absent: MapSet.new(),
      grants: MapSet.new(),
      reserved: MapSet.new(),
      deferred: [],
      callbacks: [],
      batches: %{}
    })

    case execute(fun, opts) do
      {:committed, tx, value, revision, metadata} ->
        announce(tx, revision, metadata, opts)
        {:ok, if(opts[:return] == :revision, do: revision, else: value)}

      {:refused, %Error{code: code} = error} when code in @conflicts ->
        notify(opts, :conflict, error)

        if n < opts[:retries] do
          backoff(code, n)
          attempt(db, fun, opts, n + 1)
        else
          {:error, error}
        end

      {:refused, error} ->
        {:error, error}

      error ->
        error
    end
  end

  defp execute(fun, opts) do
    value = fun.()
    flush()
    project(opts[:projections])
    commit(active!(), value)
  catch
    :throw, {__MODULE__, :rollback, reason} -> {:error, reason}
    :throw, {__MODULE__, :refused, error} -> {:refused, error}
  after
    Process.delete(__MODULE__)
    Enum.each(Process.delete(@held) || %{}, fn {_, lease} -> EntiaDB.release(lease) end)
  end

  # A projection sees the final records once, after deferred writes. Give
  # it both ends of a moved relationship, even for an unconditional delete.
  defp project(projections) do
    for projection <- projections,
        {schemas, callback} <- [
          if(is_function(projection, 0), do: projection.(), else: projection)
        ] do
      changes = Enum.flat_map(schemas, &changes/1)
      if changes != [], do: callback.(changes)
    end
  end

  defp changes(schema) do
    rows = pending(schema)
    tx = active!()
    missing = for {id, _} <- rows, not Map.has_key?(tx.seen, {schema, id}), do: id

    if missing != [] do
      {:ok, previous} = Records.fetch(tx.db, schema, missing)

      Enum.zip_with(missing, previous, fn id, entry ->
        {before, revision} = entry || {nil, nil}
        remember(schema, id, revision, before)
      end)
    end

    seen = active!().seen

    for {id, next} <- rows do
      {_, original, _} = Map.fetch!(seen, {schema, id})
      {schema, id, original, if(next != :deleted, do: next)}
    end
  end

  # The data is already stored: raising here would report a failure for a
  # commit that happened, and a caller that retries would apply it twice.
  defp announce(tx, revision, metadata, opts) do
    if metadata, do: guarded(fn -> notify(opts, :commit, metadata) end)
    Enum.each(Enum.reverse(tx.callbacks), fn fun -> guarded(fn -> fun.(revision) end) end)

    Enum.each(tx.batches, fn {deliver, reversed} ->
      guarded(fn -> deliver.(Enum.reverse(reversed)) end)
    end)
  end

  defp guarded(fun) do
    fun.()
  catch
    kind, reason ->
      Logger.error(
        "EntiaDB after_commit callback failed, the transaction is committed: " <>
          Exception.format(kind, reason, __STACKTRACE__)
      )
  end

  defp backoff(code, n) do
    base = if code == :lease_busy, do: 5, else: 2
    delay = min(160, base * Integer.pow(2, min(n, 7)))
    Process.sleep(delay + :rand.uniform(delay))
  end

  defp notify(opts, event, meta) do
    if callback = opts[:on_event], do: callback.(event, meta)
  end

  defp commit(%{order: [], ops: []} = tx, value) do
    case if(match?({:at, _}, tx.loads), do: [], else: checks(tx)) do
      [] -> {:committed, tx, value, nil, nil}
      checks -> with :ok <- check(tx.db, checks), do: {:committed, tx, value, nil, nil}
    end
  end

  defp commit(tx, value) do
    leases = Map.values(Process.get(@held, %{})) ++ MapSet.to_list(tx.grants)
    ops = writes(tx) ++ Enum.reverse(tx.ops)

    case EntiaDB.write(if(leases == [], do: tx.db, else: leases), checks(tx) ++ ops) do
      {:ok, rev} ->
        metadata = %{
          revision: rev,
          count: length(ops),
          types: Map.keys(tx.writes),
          actors: Enum.map(leases, & &1.object),
          acknowledgements: Enum.count(tx.ops, &match?({:ack, _}, &1))
        }

        {:committed, tx, value, rev, metadata}

      {:error, error} ->
        {:refused, error}
    end
  end

  defp check(db, checks) do
    with {:error, error} <- EntiaDB.check(db, checks), do: {:refused, error}
  end

  defp checks(tx) do
    # A projection can read the original row after an insert was staged.
    # Its revision cannot replace the insert's absence requirement.
    read = for {ref, {revision, _, false}} <- tx.seen, do: Records.expect(ref, revision)

    new =
      for ref <- tx.absent,
          not match?({nil, _, false}, tx.seen[ref]),
          do: Records.expect(ref, nil)

    read ++ new ++ for({_, {_, check}} <- tx.queries, do: check.())
  end

  defp writes(tx) do
    for {module, id} = ref <- Enum.reverse(tx.order) do
      case {Map.fetch!(tx.writes[module], id), tx.seen[ref]} do
        {:deleted, _} -> Records.delete_op(ref)
        {row, {_, original, _}} -> Records.change_op(row, original)
        {row, nil} -> Records.put_op(row)
      end
    end
  end
end
