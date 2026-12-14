defmodule EntiaDB.Runtime do
  @moduledoc false
  # Un timer per istanza. Lo stato durevole e il controllo delle lease restano in Rust.
  # Il processo esiste solo finché ha lavoro: senza lease né scadenze termina,
  # così non tiene viva un'istanza che l'applicazione ha abbandonato.
  use GenServer, restart: :transient
  alias EntiaDB.{Lease, Message}

  def start_link(db) do
    GenServer.start_link(__MODULE__, db, name: {:via, Registry, {EntiaDB.Processes, db}})
  end

  defp lookup(db) do
    case Registry.lookup(EntiaDB.Processes, db) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  defp worker(db) do
    lookup(db) ||
      case DynamicSupervisor.start_child(EntiaDB.Workers, {__MODULE__, db}) do
        {:ok, pid} -> pid
        {:error, {:already_started, pid}} -> pid
      end
  end

  def wake(db) do
    if pid = lookup(db) do
      GenServer.cast(pid, :wake)
    else
      case EntiaDB.command(db, {:tick}) do
        {:ok, {:pending, delay}, _} when is_integer(delay) -> GenServer.cast(worker(db), :wake)
        _ -> :ok
      end
    end
  end

  def close(db) do
    if pid = lookup(db), do: DynamicSupervisor.terminate_child(EntiaDB.Workers, pid)

    for pid <-
          Registry.select(EntiaDB.Processes, [{{{:cache, db, :"$1"}, :"$2", :_}, [], [:"$2"]}]) do
      EntiaDB.Cache.stop(pid)
    end

    :ok
  end

  def claim(db, obj, pid, ms) when is_pid(pid), do: call(db, {:claim, obj, pid, ms})
  def renew(lease, ms), do: call(lease.db, {:renew, lease, ms})
  def release(lease), do: call(lease.db, {:release, lease})

  # Il processo può terminare fra la ricerca e la chiamata: si riprova una
  # volta con un processo nuovo.
  defp call(db, message, retries \\ 1) do
    GenServer.call(worker(db), message, :infinity)
  catch
    :exit, {reason, _} when retries > 0 and reason in [:normal, :noproc] ->
      call(db, message, retries - 1)
  end

  def acked(lease, id) do
    if pid = lookup(lease.db), do: GenServer.cast(pid, {:acked, lease, id})
  end

  @impl true
  def init(db), do: {:ok, %{db: db, owners: %{}, timer: nil}, {:continue, :refresh}}

  @impl true
  # Chi avvia il processo gli invia subito una chiamata o un risveglio: la
  # decisione di terminare spetta al messaggio successivo.
  def handle_continue(:refresh, state), do: {:noreply, refresh(state)}

  @impl true
  def handle_call({:claim, obj, pid, ms}, _, s) do
    case EntiaDB.command(s.db, {:claim, obj, ms, nil}) do
      {:ok, token, _} ->
        lease = %Lease{db: s.db, object: obj, token: token}

        owner = %{
          lease: lease,
          pid: pid,
          monitor: Process.monitor(pid),
          expires: now() + ms,
          sent: nil
        }

        s = forget(s, obj)
        {:reply, {:ok, lease}, refresh(put_in(s.owners[obj], owner))}

      error ->
        GenServer.cast(self(), :wake)
        {:reply, error, s}
    end
  end

  def handle_call({:renew, lease, ms}, _, s) do
    case EntiaDB.command(s.db, {:claim, lease.object, ms, lease.token}) do
      {:ok, _, _} ->
        {:reply, {:ok, lease}, refresh(put_in(s.owners[lease.object].expires, now() + ms))}

      error ->
        {:reply, error, s}
    end
  end

  def handle_call({:release, lease}, _, s) do
    case EntiaDB.command(s.db, {:release, lease.object, lease.token}) do
      {:ok, _, _} ->
        GenServer.cast(self(), :wake)
        {:reply, :ok, refresh(forget(s, lease.object))}

      error ->
        {:reply, error, s}
    end
  end

  @impl true
  def handle_cast(:wake, s), do: settle(refresh(s))

  def handle_cast({:acked, lease, id}, s) do
    case s.owners[lease.object] do
      %{lease: ^lease, sent: ^id} -> settle(refresh(put_in(s.owners[lease.object].sent, nil)))
      _ -> {:noreply, s}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, :process, _, _}, s) do
    case Enum.find(s.owners, fn {_, owner} -> owner.monitor == ref end) do
      {id, owner} ->
        EntiaDB.command(s.db, {:release, id, owner.lease.token})
        settle(refresh(forget(s, id)))

      nil ->
        {:noreply, s}
    end
  end

  def handle_info({:timeout, timer, :tick}, %{timer: timer} = s),
    do: settle(refresh(%{s | timer: nil}))

  def handle_info({:timeout, _, :tick}, s), do: {:noreply, s}

  # Senza timer né lease il processo termina. Prima di farlo esce dal registro
  # e ricontrolla: un commit concluso prima della rimozione può aver lasciato
  # lavoro, e chi lo ha prodotto ha trovato questo processo senza avviarne un
  # altro. In quel caso si registra di nuovo e continua.
  defp settle(%{timer: nil, owners: owners} = s) when map_size(owners) == 0 do
    Registry.unregister(EntiaDB.Processes, s.db)

    case EntiaDB.command(s.db, {:tick}) do
      {:ok, {:pending, delay}, _} when is_integer(delay) ->
        case Registry.register(EntiaDB.Processes, s.db, nil) do
          {:ok, _} -> {:noreply, refresh(s)}
          {:error, _} -> {:stop, :normal, s}
        end

      _ ->
        {:stop, :normal, s}
    end
  end

  defp settle(s), do: {:noreply, s}

  defp forget(s, id) do
    if owner = s.owners[id], do: Process.demonitor(owner.monitor, [:flush])
    %{s | owners: Map.delete(s.owners, id)}
  end

  defp now, do: System.monotonic_time(:millisecond)

  defp refresh(s) do
    if s.timer, do: Process.cancel_timer(s.timer)

    # Solo il worker esegue il lavoro asincrono, un commit per risveglio.
    delay =
      case EntiaDB.command(s.db, {:after_commit}) do
        {:ok, {:pending, delay}, _} -> delay
        {:error, %{code: :closed}} -> nil
        _ -> 1000
      end

    {s, wait} =
      Enum.reduce(s.owners, {s, delay}, fn {id, owner}, {state, wait} ->
        expires = max(1, owner.expires - now())

        cond do
          owner.expires <= now() ->
            EntiaDB.command(s.db, {:release, id, owner.lease.token})
            {forget(state, id), wait}

          owner.sent != nil ->
            {state, min(wait, expires)}

          true ->
            case EntiaDB.command(s.db, {:peek, id, owner.lease.token}) do
              {:ok, {:mail, n, name, payload}, _} ->
                send(
                  owner.pid,
                  {:entia_db, %Message{lease: owner.lease, id: n, name: name, payload: payload}}
                )

                {put_in(state.owners[id].sent, n), min(wait, expires)}

              {:ok, {:pending, ms}, _} ->
                {state, min(wait, min(ms, expires))}

              {:error, %{code: code}} when code in [:closed, :lease_expired] ->
                {forget(state, id), wait}

              _ ->
                {state, min(wait, 1000)}
            end
        end
      end)

    timer = if wait, do: :erlang.start_timer(min(wait, 4_294_967_295), self(), :tick)
    %{s | timer: timer}
  end
end
