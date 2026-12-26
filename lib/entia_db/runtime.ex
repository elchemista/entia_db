defmodule EntiaDB.Runtime do
  @moduledoc false
  # Runtime degli attori e del lavoro differito di un database.
  #
  # Rust sa *quando* il lavoro è disponibile (indice delle mailbox pronte,
  # scadenze di azioni, lavori, TTL e flush). Il coordinatore decide *quando*
  # svegliarsi, con un solo timer. Le partizioni decidono *chi* consegna i
  # messaggi; l'esecutore esegue azioni e lavori; il persister porta su disco
  # le scritture buffered. Il motore transazionale garantisce come si conferma.
  #
  # Il gruppo di processi esiste solo finché c'è lavoro o una lease: senza, si
  # ferma e non tiene vivo un database abbandonato dall'applicazione.
  alias EntiaDB.Runtime.Coordinator

  @config :entia_db_runtime

  @doc false
  def config_table, do: @config

  @doc false
  def configure(db, opts) do
    opts = Keyword.validate!(opts, workers: System.schedulers_online(), batch_size: 256)

    unless is_integer(opts[:workers]) and opts[:workers] > 0 and is_integer(opts[:batch_size]) and
             opts[:batch_size] > 0,
           do: raise(ArgumentError, "runtime workers and batch_size must be positive integers")

    :ets.insert(@config, {db, opts})
    :ok
  end

  @doc false
  def options(db) do
    case :ets.lookup(@config, db) do
      [{_, opts}] -> opts
      [] -> [workers: System.schedulers_online(), batch_size: 256]
    end
  end

  # Dove è stato aperto il database: i fork persistenti stanno lì accanto.
  @doc false
  def remember(db, path, namespace, opts) do
    root = path <> ".forks"

    dir =
      if namespace,
        do: Path.join(root, "ns-" <> Base.encode16(namespace, case: :lower)),
        else: root

    given = Map.new(opts, fn {key, value} -> {to_string(key), value} end)

    inherited =
      for key <- [:wal, :history, :log_retention],
          name = Atom.to_string(key),
          Map.has_key?(given, name),
          do: {key, given[name]}

    :ets.insert(@config, {{:origin, db}, {dir, [runtime: options(db)] ++ inherited}})
  end

  @doc false
  def origin(db) do
    case :ets.lookup(@config, {:origin, db}) do
      [{_, origin}] -> origin
      [] -> nil
    end
  end

  @doc false
  def partition(db, object), do: :erlang.phash2(address(object), options(db)[:workers])

  # Rust usa lo stesso nome per la forma atom e stringa.
  def address({kind, name, key}) when is_atom(name), do: {kind, Atom.to_string(name), key}
  def address(object), do: object

  def lease_owner(db, object) do
    if pid = lookup(db, {:partition, partition(db, object)}) do
      GenServer.call(pid, {:lease_owner, address(object)})
    end
  catch
    :exit, {reason, _} when reason in [:normal, :noproc, :shutdown] -> nil
  end

  @doc false
  def lookup(db, role) do
    case Registry.lookup(EntiaDB.Processes, {db, role}) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  # Avvia il gruppo di processi se manca. Un gruppo che si sta fermando può
  # ancora tenere i nomi per un istante: si riprova.
  defp ensure(db, tries \\ 200) do
    case lookup(db, :runtime) do
      nil ->
        case DynamicSupervisor.start_child(EntiaDB.Workers, {EntiaDB.Runtime.Instance, db}) do
          {:ok, _} ->
            lookup(db, :runtime) || ensure(db, tries - 1)

          {:error, _} when tries > 0 ->
            Process.sleep(5)
            ensure(db, tries - 1)

          {:error, reason} ->
            exit({:runtime_unavailable, reason})
        end

      pid ->
        pid
    end
  end

  @doc "Signals new work. The coordinator merges close wake-ups."
  def wake(db) do
    case lookup(db, :runtime) do
      nil -> if pending?(db), do: Coordinator.wake(ensure(db))
      pid -> Coordinator.wake(pid)
    end

    :ok
  end

  defp pending?(db) do
    case EntiaDB.Native.execute(db, :due, nil) do
      {:ok, {partitions, mail, actions, flush, leases, activate}} ->
        activate != [] or partitions != [] or leases > 0 or
          Enum.any?([mail, actions, flush], &is_integer/1)

      _ ->
        false
    end
  end

  def close(db) do
    for pid <-
          Registry.select(EntiaDB.Processes, [{{{db, {:ready, :_}}, :"$1", :_}, [], [:"$1"]}]) do
      DynamicSupervisor.terminate_child(EntiaDB.Workers, pid)
    end

    if pid = lookup(db, :instance), do: DynamicSupervisor.terminate_child(EntiaDB.Workers, pid)

    for pid <-
          Registry.select(EntiaDB.Processes, [{{{:cache, db, :"$1"}, :"$2", :_}, [], [:"$2"]}]) do
      EntiaDB.Cache.stop(pid)
    end

    :ets.delete(@config, db)
    :ets.delete(@config, {:origin, db})
    :ok
  end

  def claim(db, obj, pid, ms) when is_pid(pid),
    do: call(db, partition(db, obj), {:claim, obj, pid, ms})

  def renew(lease, ms), do: call(lease.db, partition(lease.db, lease.object), {:renew, lease, ms})
  def release(lease), do: call(lease.db, partition(lease.db, lease.object), {:release, lease})

  # Il gruppo può fermarsi fra la ricerca e la chiamata: si riprova una volta.
  defp call(db, index, message, retries \\ 1) do
    ensure(db)
    pid = lookup(db, {:partition, index}) || exit({:noproc, {__MODULE__, :call, [db]}})
    GenServer.call(pid, message, :infinity)
  catch
    :exit, {reason, _} when retries > 0 and reason in [:normal, :noproc, :shutdown] ->
      call(db, index, message, retries - 1)
  end
end
