defmodule Mix.Tasks.Entia.Doctor do
  use Mix.Task
  alias EntiaDB.Migrator

  @shortdoc "Validate EntiaDB migration files in memory or against a backup"
  @moduledoc """
  Run `mix entia.doctor` in the application that owns the migrations.

      mix entia.doctor
      mix entia.doctor priv/entia/migrations/20261224090000_magic.exs
      mix entia.doctor --dir path/to/migrations --backup /backups/game.redb.gz

  By default, checks the entire directory `priv/entia/migrations`. A file
  path (also accepted with `--file`) checks the plan through that version,
  including earlier migrations in the same directory.

  Checks names, versions, syntax, declarations, types, defaults and conflicts
  in an empty in-memory catalog. With `--backup`, also rehearses the plan on
  a private copy of a standalone EntiaDB backup. The original stays read-only.
  An empty directory or a failed check exits with a nonzero status.
  """

  @usage "Usage: mix entia.doctor [FILE | --file FILE | --dir DIR] [--backup PATH]"

  @impl true
  def run(args) do
    {opts, args} =
      OptionParser.parse!(args, strict: [file: :string, dir: :string, backup: :string])

    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:crypto)

    with {:ok, plan} <- load(opts, args),
         {:ok, count} <- Migrator.validate(plan) do
      if count == 0,
        do: Mix.raise("No migration files found. Check the directory or generate a migration.")

      report(plan, count, opts[:backup])
    else
      {:error, error} -> Mix.raise(Exception.message(error))
    end
  end

  defp load(opts, args) do
    case {opts[:dir], opts[:file], args} do
      {nil, nil, [file]} -> Migrator.load_through(file)
      {nil, file, []} when is_binary(file) -> Migrator.load_through(file)
      {dir, nil, []} -> Migrator.load(dir || "priv/entia/migrations")
      _ -> Mix.raise(@usage)
    end
  end

  defp report(_plan, count, nil) do
    Mix.shell().info("OK. Validated #{count} migration(s) in memory.")
    Mix.shell().info("Use --backup PATH to check existing data and applied migration history.")
  end

  defp report(plan, count, backup) do
    case Migrator.check(backup, plan) do
      {:ok, pending, objects} ->
        Mix.shell().info(
          "OK. Validated #{count} migration(s), #{pending} pending, #{objects} unchanged object(s) on a copy."
        )

      {:error, error} ->
        Mix.raise(Exception.message(error))
    end
  end
end
