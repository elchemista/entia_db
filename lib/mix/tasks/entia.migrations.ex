defmodule Mix.Tasks.Entia.Migrations do
  use Mix.Task
  alias Mix.Tasks.Entia.Migrate
  @shortdoc "List applied and pending EntiaDB migrations"
  @moduledoc "Run `mix entia.migrations --db PATH [--dir priv/entia/migrations]`."

  @impl true
  def run(args), do: Migrate.execute(args, :status)
end
