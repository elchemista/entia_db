defmodule EntiaDB.Service.Request do
  @moduledoc """
  Request resolved from a text command or a structured call.

  A command and its equivalent structured call produce the same request: service,
  service version, action and action parameters, with values already converted to
  the declared type.
  """

  defstruct [:service, :version, :action_id, :params]

  @type t :: %__MODULE__{
          service: String.t(),
          version: pos_integer(),
          action_id: String.t(),
          params: %{String.t() => term()}
        }
end
