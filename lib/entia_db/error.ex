defmodule EntiaDB.Error do
  @moduledoc """
  Errore restituito da EntiaDB.

  `code` appartiene a un insieme chiuso di atomi (per esempio
  `:syntax_error`, `:revision_conflict`, `:not_found`). `phase` indica dove
  è nato l'errore: `:parse`, `:validate`, `:execute`, `:storage`,
  `:subscribe` o `:reference`. `position` è `{riga, colonna}` per il testo,
  `path` identifica il nodo di un AST strutturato.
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
