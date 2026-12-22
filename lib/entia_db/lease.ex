defmodule EntiaDB.Lease do
  @moduledoc """
  Temporary authority over an object or an actor instance
  (`{:actor, name, key}`). Pass the lease, or a list of leases, as the first
  argument of `EntiaDB.execute/3` or `EntiaDB.write/3` for guarded writes. It
  expires even if the owner is alive. Reopening invalidates every lease.

  `epoch` grows with every new lease of the database, across reopens too. An
  external effect can use it to reject a superseded owner.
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
  Persistent command. The recipient receives `{:entia_db, message}`.
  `EntiaDB.ack(message, update: %{status: "moving"})` acknowledges the delivery
  and changes the fields in the same commit.
  """
  @enforce_keys [:lease, :id, :name, :payload]
  defstruct [:lease, :id, :name, :payload]
end
