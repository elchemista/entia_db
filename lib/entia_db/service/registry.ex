defmodule EntiaDB.Service.Registry do
  @moduledoc false
  # Servizi definiti per ogni istanza aperta. Le letture vanno direttamente
  # alla tabella ETS; le definizioni passano dal processo per assegnare
  # versioni crescenti senza corse.

  use GenServer

  @table __MODULE__

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Registra il servizio e restituisce la nuova versione."
  def put(instance, name, service),
    do: GenServer.call(__MODULE__, {:put, instance, name, service})

  def fetch(instance, name) do
    case :ets.lookup(@table, {instance, name}) do
      [{_, service}] -> {:ok, service}
      [] -> :error
    end
  end

  @doc "Rimuove i servizi di un'istanza chiusa."
  def drop(instance), do: GenServer.call(__MODULE__, {:drop, instance})

  @impl true
  def init(nil) do
    # Le definizioni (frasi compilate, dizionario) sono termini grandi e letti
    # raramente rispetto alle altre operazioni: `:compressed` ne riduce la memoria.
    :ets.new(@table, [:named_table, :protected, :set, :compressed, read_concurrency: true])
    {:ok, %{}}
  end

  @impl true
  def handle_call({:put, instance, name, service}, _from, versions) do
    version = Map.get(versions, {instance, name}, 0) + 1
    :ets.insert(@table, {{instance, name}, %{service | version: version}})
    {:reply, version, Map.put(versions, {instance, name}, version)}
  end

  def handle_call({:drop, instance}, _from, versions) do
    :ets.match_delete(@table, {{instance, :_}, :_})
    {:reply, :ok, Map.reject(versions, fn {{i, _}, _} -> i == instance end)}
  end
end
