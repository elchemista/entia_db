defmodule EntiaDB.Runtime.Executor do
  @moduledoc false
  # Esegue il lavoro differito dovuto: azioni pianificate, regole AFTER COMMIT,
  # TTL e campi temporali. Un commit per voce, fino a un lotto per giro, poi
  # cede e chiede al coordinatore il prossimo risveglio.
  use GenServer
  alias EntiaDB.Runtime
  alias EntiaDB.Runtime.Coordinator

  @batch 64

  def start_link(db), do: GenServer.start_link(__MODULE__, db)

  def work(nil), do: :ok
  def work(pid), do: GenServer.cast(pid, :work)

  @impl true
  def init(db) do
    {:ok, _} = Registry.register(EntiaDB.Processes, {db, :executor}, nil)
    {:ok, %{db: db}}
  end

  @impl true
  def handle_cast(:work, s) do
    if run(s.db, @batch) == :more, do: GenServer.cast(self(), :work)
    if pid = Runtime.lookup(s.db, :runtime), do: Coordinator.wake(pid)
    {:noreply, s}
  end

  defp run(_db, 0), do: :more

  defp run(db, n) do
    case EntiaDB.command(db, {:after_commit}) do
      {:ok, {:pending, 0}, _} -> run(db, n - 1)
      _ -> :done
    end
  end
end
