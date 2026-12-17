defmodule EntiaDB.Runtime.Ready do
  @moduledoc false
  # Una callback per famiglia, fuori dal lock del DB e dal coordinatore.
  # Il timer resta quello condiviso. Ogni avviso riguarda solo un indirizzo.
  use GenServer, restart: :transient
  require Logger
  alias EntiaDB.Runtime

  def start_link({db, family, _} = args) do
    name = {:via, Registry, {EntiaDB.Processes, {db, {:ready, to_string(family)}}}}
    GenServer.start_link(__MODULE__, args, name: name)
  end

  @impl true
  def init({db, family, callback}) do
    case EntiaDB.command(db, {:watch_ready, family, true}) do
      {:ok, _, _} ->
        state = %{
          db: db,
          family: family,
          callback: callback,
          batch: Runtime.options(db)[:batch_size],
          queued: false
        }

        {:ok, state, {:continue, :arm}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_continue(:arm, state) do
    Runtime.wake(state.db)
    {:noreply, state}
  end

  @impl true
  def handle_cast(:wake, %{queued: true} = state), do: {:noreply, state}

  def handle_cast(:wake, state) do
    GenServer.cast(self(), :notify)
    {:noreply, %{state | queued: true}}
  end

  def handle_cast(:notify, state) do
    case EntiaDB.command(state.db, {:ready_actors, state.family, state.batch}) do
      {:ok, actors, _} ->
        Enum.each(actors, fn {:actor, _, key} -> notify(state, key) end)
        {:noreply, %{state | queued: false}, {:continue, :arm}}

      {:error, _} ->
        {:stop, :normal, state}
    end
  end

  defp notify(state, key) do
    state.callback.({:actor, state.family, key})
  catch
    kind, reason ->
      Logger.warning(
        "EntiaDB activation failed: #{Exception.format(kind, reason, __STACKTRACE__)}"
      )
  end

  @impl true
  def terminate(_reason, state) do
    EntiaDB.command(state.db, {:watch_ready, state.family, false})
    # Ricalcola il timer se la prossima scadenza era di questa famiglia.
    if pid = Runtime.lookup(state.db, :runtime), do: Runtime.Coordinator.wake(pid)
    :ok
  end
end
