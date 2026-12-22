defmodule EntiaDB.Subscription do
  @moduledoc """
  Active subscription. `id` appears in every message delivered:

    * `{:snapshot, id, revision, [{identity, payload}]}`
    * `{:delta, id, revision, [change]}`, where `change` is
      `{:enter, identity, payload}`, `{:change, identity, payload, removed}`,
      `{:exit, identity}` or `{:event, name, fields}`
    * `{:resync_required, id}`: the cursor lost continuity and a new
      subscription without `since` is needed.

  The `payload` depends on the `delivery` mode: a map of the requested fields
  (`:materialized`), only the changed fields (`:delta`) or an `EntiaDB.Ref`
  (`:reference`).
  """

  defstruct [:id, :resource, :cache, :table]

  @type t :: %__MODULE__{
          id: pos_integer(),
          resource: reference(),
          cache: pid() | nil,
          table: :ets.tid() | nil
        }
end
