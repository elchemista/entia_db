defmodule Mix.Tasks.Entia.Migrations.Check do
  use Mix.Task
  @shortdoc "Test a migration plan on a private copy of a standalone EntiaDB backup"
  @moduledoc """
  Run `mix entia.migrations.check --backup PATH [--dir priv/entia/migrations]`.

  Use the file from `EntiaDB.backup/3` (plain or gzip). Extract ZIP archives
  first. The backup remains read-only. This checks every object on a temporary
  copy, including after reopening. No delivery workers or application jobs run.
  """

  @impl true
  def run(args) do
    {opts, args} = OptionParser.parse!(args, strict: [backup: :string, dir: :string])

    unless opts[:backup] && args == [], do: Mix.raise("Expected --backup PATH [--dir DIRECTORY]")
    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:entia_db)

    case EntiaDB.Migrator.check(opts[:backup], opts[:dir] || "priv/entia/migrations") do
      {:ok, count, objects} ->
        Mix.shell().info(
          "Verified #{count} pending migration(s) and #{objects} unchanged object(s) on a copy"
        )

      {:error, error} ->
        Mix.raise(Exception.message(error))
    end
  end
end
