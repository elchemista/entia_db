defmodule EntiaDB.Ref do
  @moduledoc """
  Lettura di un `ObjectRef`: snapshot immutabile di un oggetto a una revisione.

  Un riferimento resta valido e invariato anche dopo nuovi commit, dopo la
  cancellazione dell'oggetto e dopo la chiusura del database. Si può passare
  ad altri processi.

  Passato come parametro di un'azione, un riferimento afferma la versione
  osservata: se l'oggetto è cambiato, l'azione fallisce con
  `:revision_conflict` prima di eseguire, sia in lettura sia in scrittura.
  Un riferimento indica quindi sempre lo stesso stato. Per agire sullo stato
  corrente si passa l'identità, ottenuta con `identity/1`.
  """

  alias EntiaDB.{Error, Native}

  @type t :: reference()

  @doc """
  Legge un campo. Restituisce `{:ok, valore}`, `:error` se il campo è assente
  nello stato oppure `{:error, %EntiaDB.Error{code: :field_not_projected}}`
  se il campo è stato escluso dalla proiezione.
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

  @doc "Come `fetch/2`, ma restituisce `default` per un campo assente."
  @spec get(t(), String.t() | atom(), term()) :: term()
  def get(ref, field, default \\ nil) do
    case fetch(ref, field) do
      {:ok, value} -> value
      :error -> default
      {:error, error} -> raise error
    end
  end

  @doc "Binary ETF immutabile che mantiene vivo il buffer nativo della proiezione."
  def binary(ref) do
    {:ok, bytes} = Native.execute(ref, :binary, nil)
    bytes
  end

  @doc "Mappa di tutti i campi inclusi nella proiezione."
  @spec to_map(t()) :: map()
  def to_map(ref) do
    {:ok, fields} = read(ref, :fields, nil)
    fields
  end

  @doc """
  Identità dell'oggetto, da passare a un'azione che deve usare lo stato
  corrente invece della versione osservata.
  """
  @spec identity(t()) :: EntiaDB.identity()
  def identity(ref), do: info(ref).identity

  @doc "Identità, revisione della vista, versione dell'oggetto e proiezione."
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
