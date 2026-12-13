defmodule EntiaDB.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    children = [
      EntiaDB.Service.Registry,
      {Registry, keys: :unique, name: EntiaDB.Processes},
      Supervisor.child_spec({DynamicSupervisor, strategy: :one_for_one, name: EntiaDB.Workers},
        id: EntiaDB.Workers
      ),
      Supervisor.child_spec(
        {DynamicSupervisor, strategy: :one_for_one, name: EntiaDB.CacheWorkers},
        id: EntiaDB.CacheWorkers
      )
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: EntiaDB.Supervisor)
  end
end
