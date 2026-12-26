defmodule Mix.Tasks.Entia.Doctor do
  use Mix.Task
  alias EntiaDB.Migrator

  @shortdoc "Check EAL offline or validate EntiaDB migrations in memory or against a backup"
  @moduledoc """
  Checks EAL sources or the migrations owned by the application.

      mix entia.doctor --eal queries/*.eal
      mix entia.doctor --eal - --syntax-only

  With `--eal`, checks each file as one complete EAL input. Use `-` to read
  standard input. Runs `EntiaDB.validate/1` by default, or
  `EntiaDB.check_syntax/1` with `--syntax-only`. No database is opened.
  A failure reports the first error per file and exits with a nonzero status.

  Without `--eal`, validates migrations.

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

  @usage """
  Usage: mix entia.doctor --eal FILE... [--syntax-only]
         mix entia.doctor [FILE | --file FILE | --dir DIR] [--backup PATH]
  """

  @impl true
  def run(args) do
    {opts, args} =
      OptionParser.parse!(args,
        strict: [
          file: :string,
          dir: :string,
          backup: :string,
          eal: [:string, :keep],
          syntax_only: :boolean
        ]
      )

    Mix.Task.run("app.config")

    case Keyword.get_values(opts, :eal) do
      [] ->
        if Keyword.has_key?(opts, :syntax_only), do: Mix.raise(@usage)
        migrations(opts, args)

      files ->
        if Keyword.drop(opts, [:eal, :syntax_only]) != [], do: Mix.raise(@usage)
        eal(files ++ args, opts[:syntax_only])
    end
  end

  defp eal(files, syntax_only) do
    check = if syntax_only, do: &EntiaDB.check_syntax/1, else: &EntiaDB.validate/1
    errors = Enum.flat_map(files, &check_file(&1, check))
    if errors != [], do: Mix.raise(Enum.join(errors, "\n"))

    kind = if syntax_only, do: "EAL syntax", else: "EAL syntax and static checks"
    Mix.shell().info("OK. #{kind} passed for #{length(files)} input(s).")
  end

  defp check_file(file, check) do
    name = if file == "-", do: "<stdin>", else: file

    case read_source(file) do
      {:ok, source} ->
        case check.(source) do
          :ok -> []
          {:error, error} -> [diagnostic(name, source, error)]
        end

      {:error, reason} ->
        ["#{name}: #{:file.format_error(reason)}"]
    end
  end

  # Read one byte past the EAL limit so the parser can reject oversized inputs
  # without buffering a whole file or an unbounded pipe.
  @read_bytes 64 * 1024 + 1

  defp read_source("-") do
    # Keep the original UTF-8 bytes, including malformed sequences. Unicode
    # input devices may silently substitute a replacement character.
    encoding = :io.getopts(:standard_io)[:encoding]

    with :ok <- :io.setopts(:standard_io, encoding: :latin1) do
      try do
        read_bytes(:standard_io)
      after
        :io.setopts(:standard_io, encoding: encoding)
      end
    end
  end

  defp read_source(file) do
    case File.open(file, [:read, :binary], &read_bytes/1) do
      {:ok, result} -> result
      error -> error
    end
  end

  defp read_bytes(device) do
    case :io.request(device, {:get_chars, :latin1, "", @read_bytes}) do
      data when is_binary(data) -> {:ok, data}
      :eof -> {:ok, ""}
      error -> error
    end
  end

  defp diagnostic(name, source, %{position: {line, column}} = error) do
    text = source |> String.split("\n") |> Enum.at(line - 1) |> String.trim_trailing("\r")
    # The lexer counts Unicode code points. Preserve tabs in the caret line.
    indent =
      text
      |> String.to_charlist()
      |> Enum.take(column - 1)
      |> Enum.map_join(&if(&1 == ?\t, do: "\t", else: " "))

    "#{name}:#{line}:#{column}: #{error.phase} #{error.code}: #{error.message}\n#{text}\n#{indent}^"
  end

  defp diagnostic(name, _source, error), do: "#{name}: #{error.phase} #{Exception.message(error)}"

  defp migrations(opts, args) do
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
