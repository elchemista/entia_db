defmodule Mix.Tasks.Entia.Migrate do
  use Mix.Task
  @shortdoc "Apply pending migrations to an offline EntiaDB database"
  @moduledoc """
  Run `mix entia.migrate --db PATH [--dir priv/entia/migrations]`.
  Creates the database if needed. For a live database call
  `EntiaDB.Migrator.run/2` on its owner instead.
  """

  @impl true
  def run(args), do: execute(args, :run)

  @doc false
  def execute(args, mode) do
    {opts, args} = OptionParser.parse!(args, strict: [db: :string, dir: :string])

    unless opts[:db] && args == [], do: Mix.raise("Expected --db PATH [--dir DIRECTORY]")
    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:entia_db)
    plan = unwrap(EntiaDB.Migrator.load(opts[:dir] || "priv/entia/migrations"))
    if mode == :status and not File.regular?(opts[:db]), do: Mix.raise("Database does not exist")

    # Open only the native engine, without starting delivery workers or application jobs.
    case EntiaDB.Native.open(opts[:db], []) do
      {:ok, db} ->
        try do
          report(mode, db, plan)
        after
          :ok = EntiaDB.Native.close(db)
        end

      {:error, details} ->
        Mix.raise(Exception.message(EntiaDB.Error.from_native(details)))
    end
  end

  defp report(:run, db, plan) do
    case EntiaDB.Migrator.run(db, plan) do
      {:ok, count, rev} -> Mix.shell().info("Applied #{count} migration(s) at revision #{rev}")
      {:error, error} -> Mix.raise(Exception.message(error))
    end
  end

  defp report(:status, db, plan) do
    for {v, name, status} <- unwrap(EntiaDB.Migrator.status(db, plan)) do
      Mix.shell().info("#{status}  #{v}  #{name}")
    end
  end

  defp unwrap({:ok, result}), do: result
  defp unwrap({:error, error}), do: Mix.raise(Exception.message(error))
end
