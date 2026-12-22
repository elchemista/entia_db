defmodule EntiaDB.Service.Registry do
  @moduledoc false
  # Servizi definiti per ogni istanza aperta. Le letture vanno direttamente
  # alla tabella ETS; le definizioni passano dal processo per assegnare
  # versioni crescenti senza corse.

  use GenServer

  @table __MODULE__

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Registers the service and returns its new version."
  def put(db, instance, service, persist),
    do: GenServer.call(__MODULE__, {:put, db, instance, service, persist}, :infinity)

  def load(instance, service),
    do: GenServer.call(__MODULE__, {:load, instance, service}, :infinity)

  def fetch(instance, name) do
    case :ets.lookup(@table, {instance, name}) do
      [{_, service}] -> {:ok, service}
      [] -> :error
    end
  end

  @doc "Removes the services of a closed instance."
  def drop(instance), do: GenServer.call(__MODULE__, {:drop, instance})

  @impl true
  def init(nil) do
    # Le definizioni (frasi compilate, dizionario) sono termini grandi e letti
    # raramente rispetto alle altre operazioni: `:compressed` ne riduce la memoria.
    :ets.new(@table, [:named_table, :protected, :set, :compressed, read_concurrency: true])
    {:ok, %{}}
  end

  @impl true
  def handle_call({:load, instance, service}, _from, versions) do
    key = {instance, service.name}
    :ets.insert(@table, {key, service})
    {:reply, :ok, Map.put(versions, key, {service.version, true})}
  end

  def handle_call({:put, db, instance, service, persist}, _from, versions) do
    key = {instance, service.name}
    {old, saved} = Map.get(versions, key, {0, false})
    version = old + 1
    durable = saved or persist == true

    result =
      cond do
        saved and persist == false ->
          {:error,
           %EntiaDB.Error{
             code: :invalid_service,
             phase: :service,
             message: "service is already persistent"
           }}

        durable ->
          EntiaDB.command(db, {:service, service.name, version, EntiaDB.Service.encode(service)})

        true ->
          :ok
      end

    case result do
      {:error, _} = error ->
        {:reply, error, versions}

      _ ->
        :ets.insert(@table, {key, %{service | version: version}})
        {:reply, {:ok, version}, Map.put(versions, key, {version, durable})}
    end
  end

  def handle_call({:drop, instance}, _from, versions) do
    :ets.match_delete(@table, {{instance, :_}, :_})
    {:reply, :ok, Map.reject(versions, fn {{i, _}, _} -> i == instance end)}
  end
end
