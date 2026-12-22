defmodule EntiaDB.Operation do
  @moduledoc false
  # Encodes the operations of `EntiaDB.write/3` for the engine. Raises
  # ArgumentError on invalid options, which write/3 returns as an error.

  def encode({:send, target, name, payload}), do: encode({:send, target, name, payload, []})

  def encode({:send, target, name, payload, opts}) do
    opts = Keyword.validate!(opts, [:after, :at])

    delay =
      case opts do
        [after: ms] when is_integer(ms) and ms >= 0 -> ms
        [at: at] when is_integer(at) -> max(at - System.system_time(:millisecond), 0)
        [] -> 0
        _ -> raise ArgumentError, "use one of after: or at:"
      end

    {:send, target, name, Map.new(payload), delay}
  end

  def encode({:ack, %EntiaDB.Message{lease: lease, id: id}}), do: {:ack, lease.object, id}

  def encode({:schedule, action, target, opts}) do
    opts =
      Keyword.validate!(opts, [
        :after,
        :at,
        :key,
        :expires_after,
        :priority,
        :require,
        params: %{}
      ])

    delay =
      case {opts[:after], opts[:at]} do
        {ms, nil} when is_integer(ms) and ms >= 0 -> ms
        {nil, at} when is_integer(at) -> max(at - System.system_time(:millisecond), 0)
        {nil, nil} -> 0
        _ -> raise ArgumentError, "use one of after: or at:"
      end

    {:schedule, action, target, Map.new(opts[:params]), delay, opts[:key], opts[:expires_after],
     opts[:priority], opts[:require]}
  end

  def encode({:patch, id, fields, opts}) do
    {:patch, id, fields, Keyword.validate!(opts, remove: [])[:remove]}
  end

  def encode({:emit, name, fields}), do: {:emit, name, Map.new(fields)}
  def encode(op), do: op
end
