defmodule EntiaDB.Cache do
  @moduledoc """
  Vista ETS locale alimentata da una sottoscrizione. Le scritture passano
  sempre dal database. Le letture dirette possono seguire un commit con ritardo.

  `EntiaDB.cache/3` e `EntiaDB.subscribe/3` con `cache: :ets` accettano:

    * `:name` — nome facoltativo, univoco nella singola istanza. Vedi `fetch/2`.
    * `:compressed` — attiva la compressione ETS (predefinito `true`).
    * `:batch_size` — massimo di candidati per pagina (predefinito 256).
    * `:async` — restituisce subito la vista, anche parziale (predefinito `false`).
    * `:max_pending` — finestra dei delta in attesa (predefinito 1024).

  Durante il primo caricamento `get/2` vede le righe già disponibili. Un
  risultato `:error` può quindi indicare una riga ancora da caricare. Usare
  `sync/2` per attendere la vista completa. Dopo un overflow la generazione
  precedente resta leggibile fino alla pubblicazione della nuova.

  Il riferimento si può condividere con altri processi. La vista termina
  con il processo che l'ha aperta, con `EntiaDB.unsubscribe/1` o alla
  chiusura del database.
  """
  use GenServer, restart: :temporary
  alias EntiaDB.{Error, Native, Subscription}

  @defaults [compressed: true, batch_size: 256, async: false, name: nil]

  @doc "Recupera una vista condivisa per nome, anche se sta ancora caricando."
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

  @doc "Legge una riga direttamente da ETS."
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
  Legge più identità alla stessa revisione, in ordine, con `nil` per le
  assenti. Delega al proprietario solo se un commit coincide con la lettura.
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
  Enumera pigramente le coppie `{identità, campi}` della generazione visibile.
  Ogni lettura ETS restituisce al massimo `batch_size` righe. Durante
  l'enumerazione i dati possono cambiare. Per una vista a un'unica revisione
  usare `get_many/2` o `EntiaDB.snapshot/3`.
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

  @doc "Ultima revisione pubblicata, oppure `nil` durante il primo caricamento o dopo la chiusura."
  def revision(%Subscription{table: table}) do
    :ets.lookup_element(table, :view, 4)
  rescue
    ArgumentError -> nil
  end

  @doc "Stato della vista e avanzamento del caricamento corrente."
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
  Attende il caricamento e i commit precedenti alla richiesta, anche se
  riguardano altre viste. Restituisce la revisione raggiunta dalla cache.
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
             true <- is_boolean(config[:async]) and is_boolean(config[:compressed]),
             n when is_integer(n) and n in 1..0xFFFF_FFFF <- config[:batch_size] do
          {:ok, config}
        else
          _ ->
            invalid(
              :invalid_param,
              "expected boolean async and compressed, and positive batch_size"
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
      if previous != id, do: discard(s.table, previous)
      Enum.each(s.waiters, &GenServer.reply(&1, {:ok, rev}))
      {:noreply, %{s | waiters: []}}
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
      s = if loading, do: s, else: %{s | rev: rev}
      unless loading, do: publish(s, :ready)
      EntiaDB.demand(s.sub)
      {:noreply, s}
    else
      EntiaDB.unsubscribe(s.sub)
      reload(%{s | rev: nil})
    end
  end

  def handle_info({:resync_required, id}, %{sub: %{id: id}} = s), do: reload(s)
  def handle_info({:DOWN, _, :process, _, _}, s), do: {:stop, :normal, s}
  def handle_info(_, s), do: {:noreply, s}

  defp discard(table, gen), do: :ets.select_delete(table, [{{{gen, :_}, :_}, [], [true]}])

  defp reload(s) do
    case EntiaDB.subscribe_cache(s.db, s.target, s.opts) do
      {:ok, sub} ->
        if s.page || is_nil(s.rev), do: discard(s.table, s.sub.id)
        visible = if s.rev, do: s.visible, else: sub.id
        s = %{s | sub: sub, visible: visible, pages: 0, page: nil, reloads: s.reloads + 1}
        publish(s, if(s.rev, do: :reloading, else: :loading))
        {:noreply, s, {:continue, :next}}

      {:error, _} ->
        {:stop, :normal, s}
    end
  end

  @impl true
  def terminate(_, s), do: EntiaDB.unsubscribe(s.sub)
end
