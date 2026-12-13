defmodule EntiaDB.Lease do
  @moduledoc """
  Autorità temporanea su un oggetto. Passare la lease come primo argomento
  a EntiaDB.execute/3 per effettuare scritture protette. Scade anche se il
  proprietario rimane in vita. La riapertura invalida tutte le lease.
  """
  @enforce_keys [:db, :object, :token]
  @derive {Inspect, except: [:token]}
  defstruct [:db, :object, :token]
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
