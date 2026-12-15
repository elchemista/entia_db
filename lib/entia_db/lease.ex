defmodule EntiaDB.Lease do
  @moduledoc """
  Autorità temporanea su un oggetto o su un'istanza di attore
  (`{:actor, nome, chiave}`). Passare la lease, o una lista di lease, come
  primo argomento a `EntiaDB.execute/3` o `EntiaDB.write/3` per effettuare
  scritture protette. Scade anche se il proprietario rimane in vita. La
  riapertura invalida tutte le lease.

  `epoch` cresce a ogni nuova lease del database, anche tra le riaperture:
  un effetto esterno può usarla per scartare un proprietario superato.
  """
  @enforce_keys [:db, :object, :token]
  @derive {Inspect, except: [:token]}
  defstruct [:db, :object, :token, :epoch]
  @type t :: %__MODULE__{}

  @doc false
  def new(db, object, token) do
    epoch =
      case Integer.parse(binary_part(token, 0, min(16, byte_size(token))), 16) do
        {n, ""} -> n
        _ -> nil
      end

    %__MODULE__{db: db, object: object, token: token, epoch: epoch}
  end
end

defmodule EntiaDB.Message do
  @moduledoc """
  Comando persistente. Il destinatario riceve {:entia_db, message}.
  EntiaDB.ack(message, update: %{status: "moving"}) conferma la consegna
  e la modifica dei campi nello stesso commit.
  """
  @enforce_keys [:lease, :id, :name, :payload]
  defstruct [:lease, :id, :name, :payload]
end
