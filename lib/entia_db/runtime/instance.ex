defmodule EntiaDB.Runtime.Instance do
  @moduledoc false
  # Il gruppo di processi di un database. Si ferma quando il coordinatore,
  # unico figlio significativo, termina normalmente perché non c'è più lavoro.
  use Supervisor, restart: :temporary

  alias EntiaDB.Runtime
  alias EntiaDB.Runtime.{Coordinator, Executor, Partition, Persister}

  def start_link(db), do: Supervisor.start_link(__MODULE__, db)

  @impl true
  def init(db) do
    {:ok, _} = Registry.register(EntiaDB.Processes, {db, :instance}, nil)
    workers = Runtime.options(db)[:workers]

    partitions =
      for i <- 0..(workers - 1),
          do: Supervisor.child_spec({Partition, {db, i}}, id: {:partition, i})

    children =
      partitions ++
        [
          {Executor, db},
          {Persister, db},
          Supervisor.child_spec({Coordinator, db}, restart: :transient, significant: true)
        ]

    Supervisor.init(children, strategy: :one_for_one, auto_shutdown: :any_significant)
  end
end
