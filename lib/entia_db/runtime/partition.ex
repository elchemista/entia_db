defmodule EntiaDB.Runtime.Partition do
  @moduledoc false
  # Una partizione degli attori: le lease la cui identità cade qui
  # (`:erlang.phash2(identità, workers)`), i loro monitor e la consegna dei
  # messaggi. Prende da Rust un lotto di messaggi dovuti in una chiamata.
  # Alla partenza rilascia le lease di un worker precedente: i loro proprietari
  # non sono più monitorati e i messaggi tornano in coda.
  use GenServer
  alias EntiaDB.{Lease, Message}
  alias EntiaDB.Runtime
  alias EntiaDB.Runtime.Coordinator

  def start_link({db, index}), do: GenServer.start_link(__MODULE__, {db, index})

  def work(pid), do: GenServer.cast(pid, :work)

  @impl true
  def init({db, index}) do
    {:ok, _} = Registry.register(EntiaDB.Processes, {db, {:partition, index}}, nil)
    _ = EntiaDB.command(db, {:reset_partition, index})
    if pid = Runtime.lookup(db, :runtime), do: Coordinator.wake(pid)

    {:ok,
     %{
       db: db,
       index: index,
       batch: Runtime.options(db)[:batch_size],
       owners: %{},
       tokens: %{},
       monitors: %{},
       expiries: :gb_sets.new(),
       timer: nil,
       queued: false
     }}
  end

  @impl true
  def handle_call({:claim, obj, pid, ms}, _, s) do
    case EntiaDB.command(s.db, {:claim, obj, ms, nil, s.index}) do
      {:ok, token, _} ->
        lease = Lease.new(s.db, obj, token)
        owner = %{lease: lease, pid: pid, monitor: Process.monitor(pid), expires: now() + ms}
        address = Runtime.address(obj)
        s = s |> forget(address) |> track(address, owner) |> arm()
        {:reply, {:ok, lease}, queue_work(s)}

      error ->
        {:reply, error, s}
    end
  end

  def handle_call({:renew, lease, ms}, _, s) do
    address = Runtime.address(lease.object)

    case {s.owners[address],
          EntiaDB.command(s.db, {:claim, lease.object, ms, lease.token, s.index})} do
      {%{} = owner, {:ok, _, _}} ->
        # Conserva il monitor originale anche dopo più rinnovi.
        expiries = :gb_sets.delete_any({owner.expires, address}, s.expiries)
        s = track(%{s | expiries: expiries}, address, %{owner | expires: now() + ms}) |> arm()

        {:reply, {:ok, lease}, s}

      {_, {:ok, _, _}} ->
        {:reply, {:ok, lease}, s}

      {_, error} ->
        {:reply, error, s}
    end
  end

  def handle_call({:lease_owner, address}, _, s) do
    case s.owners[address] do
      nil ->
        {:reply, nil, s}

      %{pid: pid, lease: lease} ->
        valid = (node(pid) != node() or Process.alive?(pid)) and EntiaDB.valid_lease?(lease)
        {:reply, if(valid, do: pid), s}
    end
  end

  def handle_call({:release, lease}, _, s) do
    case EntiaDB.command(s.db, {:release, lease.object, lease.token}) do
      {:ok, _, _} ->
        s = forget(s, Runtime.address(lease.object))

        with {:actor, family, _} <- lease.object,
             pid when is_pid(pid) <- Runtime.lookup(s.db, {:ready, to_string(family)}) do
          rearm(s)
        end

        {:reply, :ok, s}

      error ->
        {:reply, error, s}
    end
  end

  @impl true
  def handle_cast(:work, %{queued: true} = s), do: {:noreply, s}

  def handle_cast(:work, s) do
    GenServer.cast(self(), :deliver)
    {:noreply, %{s | queued: true}}
  end

  def handle_cast(:deliver, s) do
    s = %{s | queued: false}

    case EntiaDB.Native.execute(s.db, :take_ready, {s.index, s.batch}) do
      {:ok, messages, _next} ->
        Enum.each(messages, &deliver(&1, s))
        # Un lotto pieno: ce n'è probabilmente un altro.
        s = if length(messages) == s.batch, do: queue_work(s), else: s
        if length(messages) < s.batch, do: rearm(s)
        {:noreply, s}

      _closed ->
        {:noreply, s}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, :process, _, _}, s) do
    case Map.fetch(s.monitors, ref) do
      :error ->
        {:noreply, s}

      {:ok, obj} ->
        EntiaDB.command(s.db, {:release, obj, s.owners[obj].lease.token})
        rearm(s)
        s = forget(s, obj)
        {:noreply, s}
    end
  end

  def handle_info({:timeout, timer, :expire}, %{timer: timer} = s) do
    s = expire(%{s | timer: nil})
    rearm(s)
    {:noreply, arm(s)}
  end

  def handle_info({:timeout, _, :expire}, s), do: {:noreply, s}

  defp deliver({token, _identity, seq, name, payload}, s) do
    with obj when obj != nil <- s.tokens[token],
         %{lease: lease, pid: pid} <- s.owners[obj] do
      send(pid, {:entia_db, %Message{lease: lease, id: seq, name: name, payload: payload}})
    end
  end

  defp queue_work(%{queued: true} = s), do: s

  defp queue_work(s) do
    GenServer.cast(self(), :deliver)
    %{s | queued: true}
  end

  defp rearm(s), do: if(pid = Runtime.lookup(s.db, :runtime), do: Coordinator.wake(pid))

  defp track(s, obj, owner) do
    %{
      s
      | owners: Map.put(s.owners, obj, owner),
        tokens: Map.put(s.tokens, owner.lease.token, obj),
        monitors: Map.put(s.monitors, owner.monitor, obj),
        expiries: :gb_sets.add({owner.expires, obj}, s.expiries)
    }
  end

  defp forget(s, obj) do
    case s.owners[obj] do
      nil ->
        s

      owner ->
        Process.demonitor(owner.monitor, [:flush])

        %{
          s
          | owners: Map.delete(s.owners, obj),
            tokens: Map.delete(s.tokens, owner.lease.token),
            monitors: Map.delete(s.monitors, owner.monitor),
            expiries: :gb_sets.delete_any({owner.expires, obj}, s.expiries)
        }
    end
  end

  # Rilascia le lease scadute, dalla più vecchia.
  defp expire(s) do
    if :gb_sets.is_empty(s.expiries) do
      s
    else
      {expires, obj} = :gb_sets.smallest(s.expiries)

      if expires <= now() do
        EntiaDB.command(s.db, {:release, obj, s.owners[obj].lease.token})
        expire(forget(s, obj))
      else
        s
      end
    end
  end

  defp arm(s) do
    if s.timer, do: :erlang.cancel_timer(s.timer)

    if :gb_sets.is_empty(s.expiries) do
      %{s | timer: nil}
    else
      {expires, _} = :gb_sets.smallest(s.expiries)
      %{s | timer: :erlang.start_timer(max(1, expires - now()), self(), :expire)}
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
