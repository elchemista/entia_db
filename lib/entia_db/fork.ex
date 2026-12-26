defmodule EntiaDB.Fork do
  @moduledoc false
  # Fork con nome. Ogni fork è un database separato, con il proprio lock e i
  # propri processi, posseduto da uno di questi processi: dopo lo snapshot non
  # condivide nulla con l'originale. Chi lo usa prende il riferimento dal
  # Registry e chiama il motore direttamente, senza passare da qui.
  use GenServer, restart: :temporary, shutdown: 30_000

  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Native, Runtime}

  @registry EntiaDB.Processes
  @name ~r/\A[A-Za-z_][A-Za-z0-9_]{0,99}\z/

  # ---- Commands --------------------------------------------------------

  @doc "Runs a command parsed by the engine from `FORK`, `IN FORK`, `DROP FORK` or `SHOW FORKS`."
  def command(db, command, params) do
    case command do
      {:create, name, persist} ->
        with {:ok, _} <- create(db, name, persist: persist), do: done(db, :ok)

      {:run, name, text} ->
        with {:ok, fork} <- get(db, name), do: DB.execute(fork, text, params)

      {:steps, name, steps} ->
        with {:ok, fork} <- get(db, name), do: run_steps(fork, steps, params)

      {:drop, name} ->
        with :ok <- drop(db, name), do: done(db, :ok)

      :list ->
        with {:ok, forks} <- list(db), do: done(db, describe(forks))
    end
  end

  defp done(db, result) do
    with {:ok, %{revision: revision}} <- DB.info(db), do: {:ok, result, revision}
  end

  # Come gli altri `SHOW`: ogni riga è un comando che apre quel fork.
  defp describe([]), do: "-- no forks"

  defp describe(forks) do
    width = forks |> Enum.map(&String.length(&1.name)) |> Enum.max()

    Enum.map_join(forks, "\n", fn fork ->
      about = if fork.open, do: "#{fork.objects} objects", else: "saved, opens on first use"
      gap = String.duplicate(" ", width - String.length(fork.name))
      "IN FORK #{fork.name} SHOW TYPES#{gap}  -- #{fork.mode}, #{about}"
    end)
  end

  # ---- Lifecycle -------------------------------------------------------

  def create(db, name, opts) do
    name = to_string(name)

    with {:ok, instance} <- instance(db),
         :ok <- check_name(name),
         {:ok, source} <- source(db, name, opts[:persist] == true),
         :ok <- check_free(db, name) do
      start(instance, name, source)
    end
  end

  @doc "The open database of a fork. A saved one is opened on first use."
  def get(db, name) do
    name = to_string(name)

    with {:ok, instance} <- instance(db) do
      case Registry.lookup(@registry, {:fork, instance, name}) do
        [{_, {_, fork}}] when fork != nil -> {:ok, fork}
        [{pid, _}] -> await(pid, name)
        [] -> reopen(db, instance, name)
      end
    end
  end

  defp reopen(db, instance, name) do
    file = file(db, name)

    if file && name =~ @name && File.exists?(file) do
      case start(instance, name, {:open, file, options(db)}) do
        # Un altro processo lo ha aperto nello stesso momento.
        {:error, %Error{code: :already_exists}} -> get(db, name)
        result -> result
      end
    else
      unknown(name)
    end
  end

  def drop(db, name) do
    name = to_string(name)

    with {:ok, instance} <- instance(db) do
      open = Registry.lookup(@registry, {:fork, instance, name})
      Enum.each(open, fn {pid, _} -> stop(pid) end)
      file = name =~ @name && file(db, name)
      saved = file && File.exists?(file)
      if saved, do: Enum.each([file, file <> ".wal"], &File.rm/1)
      if open != [] or saved, do: :ok, else: unknown(name)
    end
  end

  @doc "Open forks and saved ones, by name."
  def list(db) do
    with {:ok, instance} <- instance(db) do
      open =
        for {name, {mode, fork}} <-
              Registry.select(@registry, [
                {{{:fork, instance, :"$1"}, :_, :"$2"}, [], [{{:"$1", :"$2"}}]}
              ]),
            do: details(name, mode, fork)

      names = MapSet.new(open, & &1.name)

      saved =
        for name <- saved(db),
            name not in names,
            do: %{name: name, mode: :persistent, open: false, objects: nil, revision: nil}

      {:ok, Enum.sort_by(open ++ saved, & &1.name)}
    end
  end

  defp details(name, mode, fork) do
    info =
      with true <- fork != nil, {:ok, info} <- DB.info(fork) do
        Map.take(info, [:objects, :revision])
      else
        _ -> %{objects: nil, revision: nil}
      end

    Map.merge(%{name: name, mode: mode, open: true}, info)
  end

  defp saved(db) do
    with dir when is_binary(dir) <- dir(db), {:ok, files} <- File.ls(dir) do
      for file <- files,
          Path.extname(file) == ".redb",
          name = Path.basename(file, ".redb"),
          name =~ @name,
          do: name
    else
      _ -> []
    end
  end

  @doc "Closes the forks of an instance. Saved ones stay on disk."
  def close_all(instance) do
    for pid <-
          Registry.select(@registry, [{{{:fork, instance, :_}, :"$1", :_}, [], [:"$1"]}]),
        do: stop(pid)

    :ok
  end

  defp stop(pid) do
    GenServer.stop(pid, :normal, :infinity)
  catch
    :exit, _ -> :ok
  end

  # ---- Steps -----------------------------------------------------------

  # Il fork è un database vero: ogni passo si osserva e poi si esegue, solo se
  # nel frattempo nessun altro ha cambiato ciò che legge.
  defp run_steps(fork, texts, params) do
    given = Map.new(params, fn {k, v} -> {to_string(k), v} end)

    with {:ok, plans} <- numbered(texts, &prepare(fork, &1)),
         :ok <- check_params(plans, given),
         {:ok, steps} <-
           numbered(plans, fn {text, used} -> step(fork, text, Map.take(given, used)) end),
         {:ok, %{revision: revision}} <- DB.info(fork) do
      {:ok, %{steps: steps, result: List.last(steps).result, changes: net(steps)}, revision}
    end
  end

  defp numbered(items, fun) do
    items
    |> Enum.with_index(1)
    |> Enum.reduce_while({:ok, []}, fn {item, i}, {:ok, done} ->
      case fun.(item) do
        {:ok, value} -> {:cont, {:ok, [value | done]}}
        {:error, e} -> {:halt, {:error, %{e | message: "step #{i}: #{e.message}"}}}
      end
    end)
    |> then(&with {:ok, done} <- &1, do: {:ok, Enum.reverse(done)})
  end

  defp prepare(fork, text) do
    with {:ok, %{params: params}, _} <- DB.execute(fork, "VALIDATE " <> text),
         do: {:ok, {text, Map.keys(params)}}
  end

  defp check_params(plans, given) do
    used = Enum.flat_map(plans, &elem(&1, 1))

    case Map.keys(given) -- used do
      [] -> :ok
      [name | _] -> error(:unknown_param, "parameter `$#{name}` is not used by any step")
    end
  end

  defp step(fork, text, params) do
    with {:ok, seen, _} <- DB.execute(fork, "SIMULATE " <> text, params) do
      case DB.execute(fork, text, params, expect: seen.basis) do
        {:ok, result, _} ->
          {:ok, seen |> Map.drop([:basis, :subscriptions]) |> Map.put(:result, result)}

        {:error, %Error{code: :stale_simulation}} ->
          step(fork, text, params)

        error ->
          error
      end
    end
  end

  defp net(steps) do
    steps
    |> Enum.flat_map(& &1.changes)
    |> Enum.reduce(%{}, fn change, net ->
      Map.update(net, change.object, change, &%{&1 | after: change.after})
    end)
    |> Map.values()
    |> Enum.reject(&same?(&1.before, &1.after))
    |> Enum.sort_by(& &1.object)
  end

  defp same?(nil, nil), do: true
  defp same?(nil, _), do: false
  defp same?(_, nil), do: false
  defp same?(a, b), do: Map.delete(a, :version) == Map.delete(b, :version)

  # ---- Process ---------------------------------------------------------

  def start_link({instance, name, source}),
    do: GenServer.start_link(__MODULE__, {instance, name, source})

  defp start(instance, name, source) do
    case DynamicSupervisor.start_child(EntiaDB.Forks, {__MODULE__, {instance, name, source}}) do
      {:ok, pid} -> await(pid, name)
      :ignore -> error(:already_exists, "fork `#{name}` already exists")
    end
  end

  defp await(pid, name) do
    GenServer.call(pid, :db, :infinity)
  catch
    :exit, _ -> unknown(name)
  end

  @impl true
  def init({instance, name, source}) do
    Process.flag(:trap_exit, true)
    key = {:fork, instance, name}
    mode = if elem(source, 0) == :memory, do: :memory, else: :persistent

    # Lo snapshot può essere lungo: il supervisore non deve attenderlo.
    case Registry.register(@registry, key, {mode, nil}) do
      {:ok, _} -> {:ok, {:error, nil}, {:continue, {key, source}}}
      {:error, _} -> :ignore
    end
  end

  @impl true
  def handle_continue({key, source}, _state) do
    result = open(source)

    with {:ok, fork} <- result,
         do: Registry.update_value(@registry, key, fn {mode, _} -> {mode, fork} end)

    {:noreply, result}
  end

  @impl true
  def handle_call(:db, _from, {:ok, _} = result), do: {:reply, result, result}
  def handle_call(:db, _from, error), do: {:stop, :normal, error, error}

  @impl true
  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, {:ok, fork}), do: DB.close(fork)
  def terminate(_reason, _), do: :ok

  defp open({:memory, db}), do: DB.fork(db)
  defp open({:open, file, opts}), do: DB.open(file, opts)

  defp open({:save, db, file, opts}) do
    # Il nome definitivo compare solo a copia finita.
    partial = "#{file}.#{System.unique_integer([:positive])}.partial"

    with :ok <- posix(File.mkdir_p(Path.dirname(file)), file),
         {:ok, _} <- DB.backup(db, partial),
         :ok <- posix(File.rename(partial, file), file) do
      DB.open(file, opts)
    else
      error ->
        File.rm(partial)
        error
    end
  end

  defp posix(:ok, _), do: :ok

  defp posix({:error, reason}, file),
    do: error(:storage_error, "cannot save the fork to #{file}: #{:file.format_error(reason)}")

  # ---- Helpers ---------------------------------------------------------

  defp source(db, _name, false), do: {:ok, {:memory, db}}

  defp source(db, name, true) do
    case file(db, name) do
      nil -> error(:invalid_param, "a database in memory has no place for a persistent fork")
      file -> {:ok, {:save, db, file, options(db)}}
    end
  end

  defp check_free(db, name) do
    file = file(db, name)

    if file && File.exists?(file),
      do: error(:already_exists, "fork `#{name}` already exists"),
      else: :ok
  end

  defp check_name(name) do
    if name =~ @name,
      do: :ok,
      else: error(:invalid_name, "a fork name has only letters, digits and `_`")
  end

  defp file(db, name), do: if(dir = dir(db), do: Path.join(dir, name <> ".redb"))

  defp dir(db) do
    with {path, opts} <- Runtime.origin(db) do
      case opts[:namespace] do
        nil -> path <> ".forks"
        name -> Path.join(path <> ".forks", "ns-" <> Base.encode16(to_string(name), case: :lower))
      end
    end
  end

  defp options(db) do
    {_, opts} = Runtime.origin(db)
    Keyword.take(Enum.to_list(opts), [:wal, :history, :log_retention, :runtime])
  end

  defp instance(db), do: Native.execute(db, :instance, nil) |> from_native()
  defp from_native({:ok, _} = ok), do: ok
  defp from_native({:error, e}), do: {:error, Error.from_native(e)}

  defp unknown(name), do: error(:not_found, "fork `#{name}` does not exist")
  defp error(code, message), do: {:error, %Error{code: code, phase: :execute, message: message}}
end
