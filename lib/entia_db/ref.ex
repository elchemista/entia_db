defmodule EntiaDB.Ref do
  @moduledoc """
  Reads an `ObjectRef`: an immutable snapshot of an object at one revision.

  A reference stays valid and unchanged after new commits, after the object is
  deleted and after the database closes. It can be passed to other processes.

  As an action parameter, a reference asserts the version that was observed. If
  the object has changed, the action fails with `:revision_conflict` before
  running, for reads and writes alike, so a reference always means the same
  state. To act on the current state, pass the identity from `identity/1`.
  """

  alias EntiaDB.{Error, Native}

  @type t :: reference()

  @doc """
  Reads a field. Returns `{:ok, value}`, `:error` if the field is missing from
  the state, or `{:error, %EntiaDB.Error{code: :field_not_projected}}` if the
  projection excluded it.
  """
  @spec fetch(t(), String.t() | atom()) :: {:ok, term()} | :error | {:error, Error.t()}
  def fetch(ref, field) do
    case read(ref, :fetch, to_string(field)) do
      {:error, details} -> {:error, Error.from_native(details)}
      other -> other
    end
  end

  defp read(ref, op, arg) do
    case Native.try_read(ref, op, nil, arg) do
      :retry -> Native.execute(ref, op, arg)
      result -> result
    end
  end

  @doc "Like `fetch/2`, but returns `default` for a missing field."
  @spec get(t(), String.t() | atom(), term()) :: term()
  def get(ref, field, default \\ nil) do
    case fetch(ref, field) do
      {:ok, value} -> value
      :error -> default
      {:error, error} -> raise error
    end
  end

  @doc "Immutable ETF binary that keeps the native buffer of the projection alive."
  def binary(ref) do
    {:ok, bytes} = Native.execute(ref, :binary, nil)
    bytes
  end

  @doc "Map of all fields included in the projection."
  @spec to_map(t()) :: map()
  def to_map(ref) do
    {:ok, fields} = read(ref, :fields, nil)
    fields
  end

  @doc """
  Identity of the object, for an action that must use the current state instead
  of the observed version.
  """
  @spec identity(t()) :: EntiaDB.identity()
  def identity(ref), do: info(ref).identity

  @doc "Identity, view revision, object version and projection."
  @spec info(t()) :: %{
          identity: EntiaDB.identity(),
          revision: non_neg_integer(),
          version: non_neg_integer(),
          projection: [String.t()] | :all
        }
  def info(ref) do
    {:ok, info} = Native.execute(ref, :info, nil)
    info
  end
end
