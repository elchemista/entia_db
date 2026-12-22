defmodule EntiaDB.Error do
  @moduledoc """
  Error returned by EntiaDB.

  `code` belongs to a closed set of atoms, for example `:syntax_error`,
  `:revision_conflict` or `:not_found`. `phase` tells where the error arose:
  `:parse`, `:validate`, `:execute`, `:storage`, `:subscribe` or `:reference`.
  `position` is `{line, column}` for text, `path` identifies the node of a
  structured AST.
  """

  defexception [:code, :phase, :message, :position, :path]

  @type t :: %__MODULE__{
          code: atom(),
          phase: atom(),
          message: String.t(),
          position: {pos_integer(), pos_integer()} | nil,
          path: String.t() | nil
        }

  @doc false
  def from_native({code, phase, message, position, path}) do
    %__MODULE__{code: code, phase: phase, message: message, position: position, path: path}
  end

  @impl true
  def message(%__MODULE__{code: code, message: message, position: position, path: path}) do
    where =
      cond do
        position -> " (line #{elem(position, 0)}, column #{elem(position, 1)})"
        path -> " (at #{path})"
        true -> ""
      end

    "#{code}: #{message}#{where}"
  end
end
