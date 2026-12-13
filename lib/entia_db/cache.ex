defmodule EntiaDB.Cache do
  @moduledoc """
  Proiezione locale di una sottoscrizione con cache: :ets.
  Il processo proprietario applica i delta e ricostruisce la vista in caso
  di overflow. Le letture sono locali e possono seguire il commit con ritardo.
  """
  use GenServer, restart: :temporary
  alias EntiaDB.Subscription

  def get(%Subscription{table: table}, id) do
    case :ets.lookup(table, id) do
      [{_, row}] -> {:ok, row}
      [] -> :error
    end
  rescue
    ArgumentError -> :error
  end

  def get(sub, type, id), do: get(sub, EntiaDB.object(type, id))
  def revision(%Subscription{table: table}), do: :ets.lookup_element(table, :revision, 2)

  @doc false
  def start(db, target, opts) do
    if opts[:since] || opts[:on] || Keyword.get(opts, :delivery, :delta) != :delta do
      {:error,
       %EntiaDB.Error{
         code: :invalid_selector,
         phase: :subscribe,
         message: "cache requires a complete delta stream"
       }}
    else
      args = {db, target, Keyword.put_new(opts, :max_pending, 1024), self()}

      case DynamicSupervisor.start_child(EntiaDB.CacheWorkers, {__MODULE__, args}) do
        {:ok, pid} -> GenServer.call(pid, :subscription, :infinity)
        {:error, error} -> {:error, error}
      end
    end
  end

  def start_link(args), do: GenServer.start_link(__MODULE__, args)

  def stop(pid) do
    DynamicSupervisor.terminate_child(EntiaDB.CacheWorkers, pid)
    :ok
  end

  @impl true
  def init({db, target, opts, owner}) do
    Process.flag(:trap_exit, true)
    Process.monitor(owner)
    Registry.register(EntiaDB.Processes, {:cache, db, self()}, nil)
    # `:compressed` riduce la memoria delle righe; le chiavi restano non compresse.
    table = :ets.new(__MODULE__, [:set, :protected, :compressed, read_concurrency: true])
    state = %{db: db, target: target, opts: opts, table: table, sub: nil}

    case load(state) do
      {:ok, state} -> {:ok, state}
      {:error, reason} -> {:stop, reason}
    end
  end

  defp load(s) do
    with {:ok, sub} <- EntiaDB.subscribe(s.db, s.target, s.opts) do
      id = sub.id

      receive do
        {:snapshot, ^id, rev, rows} ->
          :ets.delete_all_objects(s.table)
          :ets.insert(s.table, [{:revision, rev} | rows])
          EntiaDB.demand(sub)
          {:ok, %{s | sub: sub}}

        {:resync_required, ^id} ->
          {:error, :resync_required}
      after
        5_000 ->
          EntiaDB.unsubscribe(sub)
          {:error, :snapshot_timeout}
      end
    end
  end

  @impl true
  def handle_call(:subscription, _, s),
    do: {:reply, {:ok, %{s.sub | cache: self(), table: s.table}}, s}

  @impl true
  def handle_info({:delta, id, rev, changes}, %{sub: %{id: id}} = s) do
    consistent =
      Enum.all?(changes, fn
        {:enter, k, row} ->
          :ets.insert(s.table, {k, row})

        {:change, k, patch, removed} ->
          case :ets.lookup(s.table, k) do
            [{_, row}] -> :ets.insert(s.table, {k, row |> Map.drop(removed) |> Map.merge(patch)})
            # Una modifica su una riga assente indica una vista incoerente.
            [] -> false
          end

        {:exit, k} ->
          :ets.delete(s.table, k)

        _ ->
          true
      end)

    if consistent do
      :ets.insert(s.table, {:revision, rev})
      EntiaDB.demand(s.sub)
      {:noreply, s}
    else
      EntiaDB.unsubscribe(s.sub)
      reload(s)
    end
  end

  def handle_info({:resync_required, id}, %{sub: %{id: id}} = s), do: reload(s)

  def handle_info({:DOWN, _, :process, _, _}, s), do: {:stop, :normal, s}
  def handle_info(_, s), do: {:noreply, s}

  defp reload(s) do
    case load(s) do
      {:ok, state} -> {:noreply, state}
      {:error, _} -> {:stop, :normal, s}
    end
  end

  @impl true
  def terminate(_, s), do: EntiaDB.unsubscribe(s.sub)
end
