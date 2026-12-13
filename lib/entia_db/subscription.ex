defmodule EntiaDB.Subscription do
  @moduledoc """
  Sottoscrizione attiva. `id` compare in tutti i messaggi consegnati:

    * `{:snapshot, id, revision, [{identity, payload}]}`
    * `{:delta, id, revision, [change]}`, dove `change` è
      `{:enter, identity, payload}`, `{:change, identity, payload, removed}`,
      `{:exit, identity}` oppure `{:event, name, fields}`
    * `{:resync_required, id}`: il cursore ha perso continuità, serve
      una nuova sottoscrizione senza `since`.

  Il `payload` dipende dalla modalità `delivery`: mappa dei campi richiesti
  (`:materialized`), soli campi cambiati (`:delta`) oppure un
  `EntiaDB.Ref` (`:reference`).
  """

  defstruct [:id, :resource, :cache, :table]

  @type t :: %__MODULE__{
          id: pos_integer(),
          resource: reference(),
          cache: pid() | nil,
          table: :ets.tid() | nil
        }
end
