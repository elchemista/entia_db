defmodule EntiaDB.Migrator do
  @moduledoc """
  Additive, versioned catalog migrations on an open database.

  Generate a file with `mix entia.gen.migration add_magic`. Each file contains
  declarations with literal arguments. No Elixir code is evaluated.

      add_fields :player, mana: {:integer, 0}, spell: {:string, nil}
      create_object :spell, cost: :integer
      create_actor :wizard, state: :spell

  Pass a directory, an application name (uses `priv/entia/migrations`), or
  a plan returned by `load/1`. The latter can travel to the node holding the
  open database. A deployment must include all previous migration files.

      {:ok, count, revision} = EntiaDB.Migrator.run(db, :my_app)

  All pending files commit together. The catalog, file checksums and schema
  versions are durable. No objects are rewritten. Only unused field names
  can be added. Changing an applied file, omitting it or inserting an older
  version fails the entire plan. Running the same plan again applies zero files.
  """
  alias EntiaDB.Error

  @enforce_keys [:files]
  defstruct [:files]

  @opaque t :: %__MODULE__{files: [{pos_integer(), String.t(), String.t(), [tuple()]}]}
  @type source :: Path.t() | atom() | t()

  @doc """
  Validate declarations together against an empty, in-memory catalog.

  Returns `{:ok, file_count}`. Use `check/2` to also detect conflicts with
  existing objects, catalog entries and checksums from a backup.
  """
  @spec validate(source()) :: {:ok, non_neg_integer()} | {:error, Error.t()}
  def validate(source) do
    with {:ok, plan} <- load(source) do
      case EntiaDB.Native.execute(nil, :validate_migrations, plan.files) do
        {:ok, _} = result -> result
        {:error, details} -> {:error, Error.from_native(details)}
      end
    end
  end

  @doc """
  Rehearse a plan on a temporary copy of a standalone EntiaDB backup.

  Returns `{:ok, pending_files, objects_checked}`. The original stays read-only.
  Validates the backup, applies the plan, reopens the copy and checks that a
  retry is a no-op. Verifies schemas, stored object bytes and protected catalog
  entries. This reads all objects and needs temporary disk space. Run it away
  from the serving node. A later live migration still validates current data.
  """
  @spec check(Path.t(), source()) ::
          {:ok, non_neg_integer(), non_neg_integer()} | {:error, Error.t()}
  def check(backup, source) do
    with {:ok, plan} <- load(source) do
      case EntiaDB.Native.execute(backup, :check_migrations, plan.files) do
        {:ok, _, _} = result -> result
        {:error, details} -> {:error, Error.from_native(details)}
      end
    end
  end

  @doc "Apply pending files on the node owning the database. Returns the count and revision."
  @spec run(EntiaDB.db(), source()) ::
          {:ok, non_neg_integer(), EntiaDB.revision()} | {:error, Error.t()}
  def run(db, source) do
    with {:ok, plan} <- load(source) do
      EntiaDB.command(db, {:catalog_migrate, plan.files})
    end
  end

  @doc "List migration versions, names and status. A changed history returns an error."
  @spec status(EntiaDB.db(), source()) ::
          {:ok, [{pos_integer(), String.t(), :up | :pending}]} | {:error, Error.t()}
  def status(db, source) do
    with {:ok, plan} <- load(source),
         {:ok, applied} <- EntiaDB.migrations(db) do
      files = Enum.map(plan.files, fn {v, name, sum, _} -> {v, name, sum} end)
      {past, pending} = Enum.split(files, length(applied))

      if past == applied do
        {:ok, rows(past, :up) ++ rows(pending, :pending)}
      else
        {:error,
         %Error{
           code: :revision_conflict,
           phase: :validate,
           message: "migration history differs from the applied prefix"
         }}
      end
    end
  end

  defp rows(files, status), do: Enum.map(files, fn {v, name, _} -> {v, name, status} end)

  @doc "Read and parse a complete, ordered migration plan without opening a database."
  @spec load(source()) :: {:ok, t()} | {:error, Error.t()}
  def load(%__MODULE__{} = plan), do: {:ok, plan}
  def load(source), do: read_plan(source, nil)

  @doc """
  Load one migration with all earlier versions from its directory for validation.
  Includes peers at the selected version so duplicates are still rejected.
  """
  @spec load_through(Path.t()) :: {:ok, t()} | {:error, Error.t()}
  def load_through(path), do: read_plan(Path.dirname(path), Path.basename(path))

  defp read_plan(source, through) do
    dir =
      if is_atom(source), do: Application.app_dir(source, "priv/entia/migrations"), else: source

    files =
      dir
      |> File.ls!()
      |> Enum.filter(&String.ends_with?(&1, ".exs"))
      |> through_version(through)
      |> Enum.sort()
      |> Enum.map(&parse_file(dir, &1))

    versions = Enum.map(files, &elem(&1, 0))

    case versions -- Enum.uniq(versions) do
      [] -> {:ok, %__MODULE__{files: files}}
      [version | _] -> raise ArgumentError, "duplicate migration version #{version}"
    end
  rescue
    e in [ArgumentError, File.Error, SyntaxError, TokenMissingError, MismatchedDelimiterError] ->
      {:error, %Error{code: :invalid_param, phase: :validate, message: Exception.message(e)}}
  end

  defp through_version(files, nil), do: files

  defp through_version(files, file) do
    {version, _} = filename!(file)
    unless file in files, do: raise(ArgumentError, "migration file not found: #{file}")

    Enum.filter(files, fn candidate ->
      Regex.match?(~r/\A[0-9]{14}_/, candidate) and String.slice(candidate, 0, 14) <= version
    end)
  end

  defp filename!(file) do
    case Regex.run(~r/\A([0-9]{14})_([a-z][a-z0-9_]*)\.exs\z/, file) do
      [_, version, name] -> {version, name}
      _ -> raise ArgumentError, "expected YYYYMMDDhhmmss_name.exs, got #{file}"
    end
  end

  defp parse_file(dir, file) do
    {version, name} = filename!(file)
    path = Path.join(dir, file)
    text = File.read!(path)
    checksum = Base.encode16(:crypto.hash(:sha256, text), case: :lower)
    ops = declarations(Code.string_to_quoted!(text, file: path))
    if ops == [] or version == "00000000000000", do: invalid!(path)
    {String.to_integer(version), name, checksum, Enum.map(ops, &operation(&1, path))}
  end

  defp declarations({:__block__, _, ops}), do: ops
  defp declarations(op), do: [op]

  defp operation({:create_actor, _, [actor, [state: state]]}, path),
    do: {:create_actor, name!(actor, path), name!(state, path)}

  defp operation({:create_object, _, [type, fields]}, path) when is_list(fields) do
    specs =
      Enum.map(fields, fn
        {key, kind} -> {name!(key, path), name!(kind, path)}
        _ -> invalid!(path)
      end)

    {:create_object, name!(type, path), specs}
  end

  defp operation({:add_fields, _, [type, fields]}, path) when is_list(fields) and fields != [] do
    specs =
      Enum.map(fields, fn
        {key, {kind, default}} -> {name!(key, path), name!(kind, path), literal!(default, path)}
        _ -> invalid!(path)
      end)

    kinds = Enum.map(specs, fn {k, t, _} -> {k, t} end)

    defaults =
      Map.new(specs, fn
        {k, "bytes", v} when is_binary(v) -> {k, {:bytes, v}}
        {k, _, v} -> {k, v}
      end)

    {:add_fields, name!(type, path), kinds, defaults}
  end

  defp operation(_, path), do: invalid!(path)

  defp literal!({:-, _, [n]}, _) when is_number(n), do: -n
  defp literal!(v, _) when is_number(v) or is_boolean(v) or is_binary(v) or is_nil(v), do: v
  defp literal!(_, path), do: invalid!(path)

  defp name!(name, path) when is_atom(name) and name not in [nil, true, false],
    do: name!(Atom.to_string(name), path)

  defp name!(name, _) when is_binary(name) and name != "", do: name
  defp name!(_, path), do: invalid!(path)

  defp invalid!(path) do
    raise ArgumentError,
          "#{path} expects create_object, add_fields or create_actor with literal arguments"
  end
end
