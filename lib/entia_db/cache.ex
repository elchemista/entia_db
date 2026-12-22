defmodule EntiaDB.Cache do
  @moduledoc """
  Local ETS view fed by a subscription. Writes always go through the database.
  Direct reads can follow a commit with a delay.

  `EntiaDB.cache/3` and `EntiaDB.subscribe/3` with `cache: :ets` accept:

    * `:name` is an optional name, unique within one instance. See `fetch/2`.
    * `:compressed` enables ETS compression (default `true`).
    * `:batch_size` is the maximum number of candidates per page (default 256).
    * `:async` returns the view at once, even if partial (default `false`).
    * `:notify` tells the opening process about every change once it is
      readable (default `false`). See "Following a view".
    * `:max_pending` is the window of pending deltas (default 1024).

  During the first load, `get/2` sees the rows already available, so `:error`
  can mean a row not loaded yet. Use `sync/2` to wait for the full view. After an
  overflow the previous generation stays readable until the new one is published.

  ## Following a view

  With `notify: true` the process that opened the view receives:

    * `{:cache_changed, pid, revision, identities}` after a commit is applied.
    * `{:cache_reloaded, pid, revision}` after an overflow. Any row may differ.

  `pid` is the `cache` field of the returned reference. Messages carry only
  identities: read the rows with `get_many/2`. A process that builds its own
  projection needs no second subscription, and after `sync/2` returns the
  messages of every earlier commit are already in its mailbox.
  Changes received during the initial load are reported in order once the
  view is ready. A reload notice supersedes changes lost to overflow.

  The reference can be shared with other processes. The view ends with the
  process that opened it, with `EntiaDB.unsubscribe/1` or when the database
  closes.
  """
  use GenServer, restart: :temporary
  alias EntiaDB.{Error, Native, Subscription}

  @defaults [compressed: true, batch_size: 256, async: false, name: nil, notify: false]

  @doc "Finds a shared view by name, even while it is loading."
  @spec fetch(EntiaDB.db(), term()) :: {:ok, Subscription.t()} | :error
  def fetch(db, name) do
    case Registry.lookup(EntiaDB.Processes, {:cache, db, {:named, name}}) do
      # Registry drops a stopped cache asynchronously: right after close/1
      # the entry can still be there for a dead process.
      [{pid, %Subscription{} = view}] -> if Process.alive?(pid), do: {:ok, view}, else: :error
      _ -> :error
    end
  end

  defp registry_key(db, nil, pid), do: {:cache, db, pid}
  defp registry_key(db, name, _), do: {:cache, db, {:named, name}}

  @doc false
  def configure(db, caches) do
    if Keyword.keyword?(caches) do
      Enum.reduce_while(caches, :ok, fn entry, :ok -> start_named(db, entry) end)
    else
      invalid(:invalid_param, "caches must be a keyword list")
    end
  end

  defp start_named(db, {name, opts}) do
    if name != nil and Keyword.keyword?(opts) and Keyword.has_key?(opts, :selector) do
      {selector, opts} = Keyword.pop(opts, :selector)

      case EntiaDB.cache(db, selector, Keyword.put(opts, :name, name)) do
        {:ok, _} -> {:cont, :ok}
        error -> {:halt, error}
      end
    else
      {:halt, invalid(:invalid_param, "expected a named cache with a selector")}
    end
  end

  @doc "Reads a row directly from ETS."
  @spec get(Subscription.t(), tuple()) :: {:ok, map()} | :error
  def get(%Subscription{table: table}, id) do
    gen = :ets.lookup_element(table, :view, 2)

    case lookup(table, gen, id) do
      nil ->
        # La generazione precedente potrebbe essere stata rimossa fra le due letture.
        case :ets.lookup_element(table, :view, 2) do
          ^gen -> :error
          next -> result(lookup(table, next, id))
        end

      row ->
        {:ok, row}
    end
  rescue
    ArgumentError -> :error
  end

  def get(sub, type, id), do: get(sub, EntiaDB.object(type, id))

  defp lookup(table, gen, id) do
    case :ets.lookup(table, {gen, id}) do
      [{_, row}] -> row
      [] -> nil
    end
  end

  defp result(nil), do: :error
  defp result(row), do: {:ok, row}

  @doc """
  Reads several identities at one revision, in order, with `nil` for missing
  ones. Asks the owner only if a commit coincides with the read.
  """
  @spec get_many(Subscription.t(), [tuple()]) ::
          {:ok, [map() | nil], non_neg_integer()} | {:error, :loading | :closed}
  def get_many(%Subscription{table: table, cache: pid}, ids) when is_list(ids) do
    with [{:view, gen, :ready, rev, _, _}] = before <- :ets.lookup(table, :view),
         rows = Enum.map(ids, &lookup(table, gen, &1)),
         ^before <- :ets.lookup(table, :view) do
      {:ok, rows, rev}
    else
      _ -> call(pid, {:get_many, ids}, :infinity)
    end
  rescue
    ArgumentError -> {:error, :closed}
  end

  @doc """
  Lazily enumerates the `{identity, fields}` pairs of the visible generation.
  Each ETS read returns at most `batch_size` rows. The data can change during the
  enumeration. For a view at a single revision, use `get_many/2` or
  `EntiaDB.snapshot/3`.
  """
  @spec stream(Subscription.t(), pos_integer()) :: Enumerable.t()
  def stream(%Subscription{table: table}, batch_size \\ 256)
      when is_integer(batch_size) and batch_size > 0 do
    Stream.resource(
      fn -> begin_stream(table) end,
      fn
        :"$end_of_table" -> {:halt, :done}
        {:first, spec} -> select_page(fn -> :ets.select(table, spec, batch_size) end)
        cont -> select_page(fn -> :ets.select(cont) end)
      end,
      fn _ -> release(table) end
    )
  end

  defp begin_stream(table) do
    gen = :ets.lookup_element(table, :view, 2)
    :ets.safe_fixtable(table, true)
    {:first, [{{{gen, :"$1"}, :"$2"}, [], [{{:"$1", :"$2"}}]}]}
  rescue
    ArgumentError -> :"$end_of_table"
  end

  defp release(table) do
    :ets.safe_fixtable(table, false)
  rescue
    ArgumentError -> :ok
  end

  defp select_page(select) do
    case select.() do
      :"$end_of_table" -> {:halt, :done}
      page -> page
    end
  rescue
    # La vista può essere chiusa da un altro processo tra due pagine.
    ArgumentError -> {:halt, :done}
  end

  @doc "Last published revision, or `nil` during the first load or after closing."
  def revision(%Subscription{table: table}) do
    :ets.lookup_element(table, :view, 4)
  rescue
    ArgumentError -> nil
  end

  @doc "State of the view and progress of the current load."
  def status(%Subscription{table: table}) do
    [{:view, _, phase, rev, pages, reloads}] = :ets.lookup(table, :view)

    %{
      state: if(phase == :updating, do: :ready, else: phase),
      revision: rev,
      pages: pages,
      reloads: reloads,
      compressed: :ets.info(table, :compressed)
    }
  rescue
    ArgumentError -> %{state: :closed}
  end

  @doc """
  Waits for the load and for commits made before the request, even if they
  concern other views. Returns the revision reached by the cache.
  """
  @spec sync(Subscription.t(), timeout()) ::
          {:ok, non_neg_integer()} | {:error, :timeout | :closed}
  def sync(%Subscription{cache: pid}, timeout \\ 5_000), do: call(pid, :sync, timeout)

  defp call(pid, request, timeout) do
    GenServer.call(pid, request, timeout)
  catch
    :exit, {:timeout, _} -> {:error, :timeout}
    :exit, _ -> {:error, :closed}
  end

  @doc false
  def start(db, target, opts, config \\ []) do
    {local, opts} = Keyword.split(opts, Keyword.keys(@defaults))

    with {:ok, config} <- validate(local ++ config, opts),
         args = {db, target, Keyword.put_new(opts, :max_pending, 1024), config, self()},
         {:ok, pid} <- DynamicSupervisor.start_child(EntiaDB.CacheWorkers, {__MODULE__, args}),
         {:ok, sub} <- registered_view(db, config[:name], pid) do
      ready_view(sub, config[:async])
    end
  end

  defp ready_view(sub, true), do: {:ok, sub}

  defp ready_view(sub, false) do
    with {:ok, _} <- sync(sub, :infinity), do: {:ok, sub}
  end

  # init/1 pubblica il riferimento prima di leggere la prima pagina.
  defp registered_view(db, name, pid) do
    case Registry.lookup(EntiaDB.Processes, registry_key(db, name, pid)) do
      [{^pid, %Subscription{} = sub}] -> {:ok, sub}
      _ -> invalid(:closed, "cache closed during initialization")
    end
  end

  defp validate(config, opts) do
    cond do
      opts[:since] || opts[:on] || Keyword.get(opts, :delivery, :delta) != :delta ->
        invalid(:invalid_selector, "cache requires a complete delta stream")

      not Keyword.keyword?(config) ->
        invalid(:invalid_param, "expected ETS cache options")

      true ->
        with {:ok, config} <- Keyword.validate(config, @defaults),
             true <- Enum.all?([:async, :compressed, :notify], &is_boolean(config[&1])),
             n when is_integer(n) and n in 1..0xFFFF_FFFF <- config[:batch_size] do
          {:ok, config}
        else
          _ ->
            invalid(
              :invalid_param,
              "expected boolean async, compressed and notify, and positive batch_size"
            )
        end
    end
  end

  defp invalid(code, message),
    do: {:error, %Error{code: code, phase: :subscribe, message: message}}

  def start_link(args), do: GenServer.start_link(__MODULE__, args)

  def stop(pid) do
    DynamicSupervisor.terminate_child(EntiaDB.CacheWorkers, pid)
    :ok
  end

  @impl true
  def init({db, target, opts, config, owner}) do
    Process.flag(:trap_exit, true)
    Process.monitor(owner)
    key = registry_key(db, config[:name], self())

    with {:ok, _} <- Registry.register(EntiaDB.Processes, key, nil),
         {:ok, sub} <- EntiaDB.subscribe_cache(db, target, opts) do
      flags = [:set, :protected, read_concurrency: true]

      table =
        :ets.new(__MODULE__, if(config[:compressed], do: [:compressed | flags], else: flags))

      s = %{
        db: db,
        target: target,
        opts: opts,
        table: table,
        batch_size: config[:batch_size],
        notify: if(config[:notify], do: owner),
        notices: [],
        sub: sub,
        visible: sub.id,
        rev: nil,
        pages: 0,
        reloads: 0,
        page: nil,
        waiters: []
      }

      publish(s, :loading)
      Registry.update_value(EntiaDB.Processes, key, fn _ -> handle(s) end)
      {:ok, s, {:continue, :next}}
    else
      {:error, {:already_registered, _}} ->
        {:error, reason} = invalid(:already_exists, "cache name already in use")
        {:stop, reason}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  defp publish(s, phase) do
    :ets.insert(s.table, {:view, s.visible, phase, s.rev, s.pages, s.reloads})
  end

  defp handle(s), do: %{s.sub | cache: self(), table: s.table}

  @impl true
  def handle_call(:sync, from, %{page: nil} = s) do
    case Native.execute(s.sub.resource, :cache_sync, from) do
      :ok -> {:noreply, s}
      # Overflow già deciso nel core. Attendere resync_required in ordine
      # permette di rispondere anche ai sync precedenti ancora in coda.
      {:error, {:closed, _, _, _, _}} -> {:noreply, %{s | waiters: [from | s.waiters]}}
      {:error, reason} -> {:stop, Error.from_native(reason), s}
    end
  end

  def handle_call(:sync, from, s), do: {:noreply, %{s | waiters: [from | s.waiters]}}

  def handle_call({:get_many, _}, _, %{rev: nil} = s), do: {:reply, {:error, :loading}, s}

  def handle_call({:get_many, ids}, _, s) do
    rows = Enum.map(ids, &lookup(s.table, s.visible, &1))
    {:reply, {:ok, rows, s.rev}, s}
  end

  # Una sola pagina in volo. Il marcatore inviato dal motore la colloca
  # nella sequenza dei delta senza copiare le righe nella mailbox.
  @impl true
  def handle_continue(:next, s) do
    case Native.execute(s.sub.resource, :cache_page, s.batch_size) do
      {:ok, page} -> {:noreply, %{s | page: page}}
      {:error, {:closed, _, _, _, _}} -> {:noreply, %{s | page: :waiting_for_resync}}
      {:error, reason} -> {:stop, Error.from_native(reason), s}
    end
  end

  @impl true
  def handle_info({:cache_page, id}, %{sub: %{id: id}, page: {rev, rows, done}} = s) do
    :ets.insert(s.table, rows)
    s = %{s | pages: s.pages + 1, page: nil}

    if done do
      previous = s.visible
      s = %{s | visible: id, rev: rev}
      publish(s, :ready)
      notify_ready(s)
      if previous != id, do: discard(s.table, previous)
      Enum.each(s.waiters, &GenServer.reply(&1, {:ok, rev}))
      {:noreply, %{s | waiters: [], notices: []}}
    else
      publish(s, if(s.rev, do: :reloading, else: :loading))
      {:noreply, s, {:continue, :next}}
    end
  end

  def handle_info({:cache_sync, id, rev, from}, %{sub: %{id: id}} = s) do
    s = %{s | rev: rev}
    publish(s, :ready)
    GenServer.reply(from, {:ok, rev})
    {:noreply, s}
  end

  def handle_info({:delta, id, rev, changes}, %{sub: %{id: id}} = s) do
    loading = s.page != nil
    unless loading, do: publish(s, :updating)

    consistent =
      Enum.all?(changes, fn
        {:enter, k, row} ->
          :ets.insert(s.table, {{id, k}, row})

        {:change, k, patch, removed} ->
          case lookup(s.table, id, k) do
            # Una riga ancora da visitare sarà letta alla revisione della pagina.
            nil -> loading
            row -> :ets.insert(s.table, {{id, k}, row |> Map.drop(removed) |> Map.merge(patch)})
          end

        {:exit, k} ->
          :ets.delete(s.table, {id, k})
      end)

    if consistent do
      {:noreply, applied(s, rev, changes)}
    else
      EntiaDB.unsubscribe(s.sub)
      reload(%{s | rev: nil})
    end
  end

  def handle_info({:resync_required, id}, %{sub: %{id: id}} = s), do: reload(s)
  def handle_info({:DOWN, _, :process, _, _}, s), do: {:stop, :normal, s}
  def handle_info(_, s), do: {:noreply, s}

  defp applied(%{page: nil} = s, rev, changes) do
    s = %{s | rev: rev}
    publish(s, :ready)
    if s.notify, do: send(s.notify, notice(rev, changes))
    EntiaDB.demand(s.sub)
    s
  end

  # Keep the identities within the subscription's pending window until
  # the last page is visible. An overflow switches to a full reload notice.
  defp applied(%{reloads: 0, notify: pid} = s, rev, changes) when is_pid(pid),
    do: %{s | notices: [notice(rev, changes) | s.notices]}

  defp applied(s, _, _) do
    EntiaDB.demand(s.sub)
    s
  end

  defp notice(rev, changes), do: {:cache_changed, self(), rev, Enum.map(changes, &elem(&1, 1))}

  defp notify_ready(%{notices: [_ | _] = notices} = s) do
    Enum.each(Enum.reverse(notices), &send(s.notify, &1))
    EntiaDB.demand(s.sub, length(notices))
  end

  defp notify_ready(%{reloads: 0}), do: :ok
  defp notify_ready(s), do: notify(s, {:cache_reloaded, self(), s.rev})

  defp notify(%{notify: nil}, _), do: :ok
  defp notify(%{notify: owner}, message), do: send(owner, message)

  defp discard(table, gen), do: :ets.select_delete(table, [{{{gen, :_}, :_}, [], [true]}])

  defp reload(s) do
    case EntiaDB.subscribe_cache(s.db, s.target, s.opts) do
      {:ok, sub} ->
        if s.page || is_nil(s.rev), do: discard(s.table, s.sub.id)
        visible = if s.rev, do: s.visible, else: sub.id

        s = %{
          s
          | sub: sub,
            visible: visible,
            pages: 0,
            page: nil,
            notices: [],
            reloads: s.reloads + 1
        }

        publish(s, if(s.rev, do: :reloading, else: :loading))
        {:noreply, s, {:continue, :next}}

      {:error, _} ->
        {:stop, :normal, s}
    end
  end

  @impl true
  def terminate(_, s), do: EntiaDB.unsubscribe(s.sub)
end
