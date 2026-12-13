defmodule EntiaDB.Service.Request do
  @moduledoc """
  Richiesta risolta da un comando testuale o da una chiamata strutturata.

  Un comando e la chiamata strutturata equivalente producono la stessa
  richiesta: servizio, versione del servizio, azione e parametri dell'azione
  con i valori già convertiti nel tipo dichiarato.
  """

  defstruct [:service, :version, :action_id, :params]

  @type t :: %__MODULE__{
          service: String.t(),
          version: pos_integer(),
          action_id: String.t(),
          params: %{String.t() => term()}
        }
end
