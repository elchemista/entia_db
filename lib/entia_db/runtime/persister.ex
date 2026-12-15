defmodule EntiaDB.Runtime.Persister do
  @moduledoc false
  # Porta su disco le scritture buffered dovute. Il flush avviene fuori dal
  # lock del database: commit e consegne non lo attendono.
  use GenServer
  alias EntiaDB.Runtime
  alias EntiaDB.Runtime.Coordinator

  def start_link(db), do: GenServer.start_link(__MODULE__, db)

  def work(nil), do: :ok
  def work(pid), do: GenServer.cast(pid, :work)

  @impl true
  def init(db) do
    {:ok, _} = Registry.register(EntiaDB.Processes, {db, :persister}, nil)
    {:ok, %{db: db}}
  end

  @impl true
  def handle_cast(:work, s) do
    _ = EntiaDB.command(s.db, {:persist})
    if pid = Runtime.lookup(s.db, :runtime), do: Coordinator.wake(pid)
    {:noreply, s}
  end
end
