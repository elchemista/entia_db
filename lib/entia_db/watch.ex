defmodule EntiaDB.Watch do
  @moduledoc """
  Callback after an object commits, run in the process that owns the view. In a
  GenServer, register the watch before loading the initial state and forward
  messages to `handle/3`. No other process is needed.

      watch = EntiaDB.watch(db, key, [:version], fn
        :reload, state -> reload(state)
        %{"version" => v}, state when v > state.version -> reload(state)
        _, state -> state
      end)

      def handle_info(message, state) do
        {:noreply, EntiaDB.Watch.handle(message, state, :watch)}
      end

  The function receives the selected fields after the commit. It receives
  `:reload` on deletion, lost deltas or a reopen. A callback without arguments
  can update ETS directly, leaving the GenServer state alone. It runs
  asynchronously, so the owner must be able to rebuild the view from the current
  state without repeating side effects.
  """
  alias EntiaDB.Subscription

  defstruct [:source, :object, :fields, :callback, :id, :sub, :monitor, :retry]
  @type source :: EntiaDB.db() | (-> {pid(), EntiaDB.db()} | nil)
  @type callback :: (-> term()) | (map() | :reload, map() -> map())
  @opaque t :: %__MODULE__{}

  @doc "Recognizes the private messages of the subscription, stale ones included."
  defguard message?(msg)
           when is_tuple(msg) and tuple_size(msg) > 0 and
                  elem(msg, 0) in [:snapshot, :delta, :resync_required, :entia_down, :entia_retry]

  @doc false
  @spec open(source(), EntiaDB.identity(), [String.t() | atom()], callback()) :: t()
  def open(source, {:object, _, _} = object, [_ | _] = fields, callback)
      when is_function(callback, 0) or is_function(callback, 2) do
    connect(%__MODULE__{source: source, object: object, fields: fields, callback: callback})
  end

  @doc "Processes a delivery in the owner of the view and returns the updated state."
  @spec handle(term(), map(), atom()) :: map()
  def handle(message, state, key \\ :watch) do
    case Map.fetch!(state, key) do
      nil -> state
      watch -> dispatch(message, watch, state, key)
    end
  end

  # The owner seeds its view after registering. The snapshot is a delivery
  # credit, never a request to repeat that initial read.
  defp dispatch({:snapshot, id, _, _}, %{id: id} = watch, state, _) do
    EntiaDB.demand(watch.sub)
    state
  end

  defp dispatch({:delta, id, _, changes}, %{id: id} = watch, state, _) do
    value =
      case changes do
        [{:enter, _, fields}] -> fields
        [{:change, _, fields, _}] -> fields
        _ -> :reload
      end

    next = apply_change(watch.callback, value, state)
    EntiaDB.demand(watch.sub)
    next
  end

  defp dispatch({:resync_required, id}, %{id: id} = watch, state, key),
    do: reconnect(watch, state, key)

  defp dispatch({:entia_down, ref, :process, _, _}, %{monitor: ref} = watch, state, key),
    do: reconnect(watch, state, key)

  defp dispatch({:entia_retry, ref}, %{retry: ref} = watch, state, key),
    do: reconnect(watch, state, key)

  defp dispatch(_, _, state, _), do: state

  defp reconnect(watch, state, key) do
    close(watch)
    next = connect(%{watch | id: nil, sub: nil, monitor: nil, retry: nil})
    state = Map.replace!(state, key, next)
    if next.sub, do: apply_change(next.callback, :reload, state), else: state
  end

  defp apply_change(fun, _value, state) when is_function(fun, 0) do
    fun.()
    state
  end

  defp apply_change(fun, value, state), do: fun.(value, state)

  defp connect(watch) do
    source = if is_function(watch.source, 0), do: watch.source.(), else: {nil, watch.source}

    with {owner, db} <- source,
         {:ok, sub} <-
           EntiaDB.subscribe(db, watch.object,
             fields: watch.fields,
             delivery: :materialized,
             max_pending: 32
           ) do
      ref = if owner, do: :erlang.monitor(:process, owner, tag: :entia_down)
      %{watch | id: sub.id, sub: sub, monitor: ref}
    else
      _ when is_function(watch.source, 0) ->
        ref = make_ref()
        Process.send_after(self(), {:entia_retry, ref}, 500)
        %{watch | retry: ref}

      {:error, reason} ->
        raise reason
    end
  end

  @doc "Closes the watch. It closes by itself when the process exits."
  @spec close(t() | nil) :: :ok
  def close(nil), do: :ok

  def close(watch) do
    if watch.monitor, do: Process.demonitor(watch.monitor, [:flush])
    if match?(%Subscription{}, watch.sub), do: EntiaDB.unsubscribe(watch.sub)
    :ok
  end
end
