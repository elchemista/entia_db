defmodule EntiaDB.Runtime.Coordinator do
  @moduledoc false
  # Un solo timer per database, sulla scadenza più vicina che Rust conosce.
  # Non consegna messaggi e non esegue lavoro: segnala alle partizioni,
  # all'esecutore e al persister che c'è qualcosa da fare. I risvegli
  # ravvicinati si accorpano in un solo controllo.
  use GenServer
  alias EntiaDB.Runtime
  alias EntiaDB.Runtime.{Executor, Partition, Persister}

  def start_link(db), do: GenServer.start_link(__MODULE__, db)

  def wake(pid), do: GenServer.cast(pid, :wake)

  # Senza lavoro né lease il gruppo si ferma solo dopo questa attesa: evita
  # di fermarlo e riavviarlo fra due comandi ravvicinati.
  @linger 1_000

  @impl true
  def init(db) do
    {:ok, _} = Registry.register(EntiaDB.Processes, {db, :runtime}, nil)
    {:ok, %{db: db, timer: nil, queued: false, idle: nil}, {:continue, :check}}
  end

  @impl true
  def handle_continue(:check, s), do: check(s)

  @impl true
  # Un solo controllo in coda alla volta, per quanti risvegli arrivino.
  def handle_cast(:wake, %{queued: true} = s), do: {:noreply, s}

  def handle_cast(:wake, s) do
    GenServer.cast(self(), :check)
    {:noreply, %{s | queued: true}}
  end

  def handle_cast(:check, s), do: check(%{s | queued: false})

  @impl true
  def handle_info({:timeout, timer, :tick}, %{timer: timer} = s), do: check(%{s | timer: nil})
  def handle_info({:timeout, _, :tick}, s), do: {:noreply, s}

  def handle_info({:timeout, idle, :idle}, %{idle: idle} = s), do: settle(%{s | idle: nil})
  def handle_info({:timeout, _, :idle}, s), do: {:noreply, s}

  defp check(s) do
    if s.timer, do: :erlang.cancel_timer(s.timer)

    case EntiaDB.Native.execute(s.db, :due, nil) do
      {:ok, {partitions, mail, actions, flush, leases, activate}} ->
        wake_workers(s.db, activate, partitions, actions, flush)
        timer = next_timer([mail, actions, flush])

        idle =
          activate == [] and partitions == [] and leases == 0 and
            is_nil(timer) and actions != 0 and flush != 0

        {:noreply, %{s | timer: timer, idle: idle_timer(s, idle)}}

      _closed ->
        {:stop, :normal, s}
    end
  end

  # I worker segnalano la fine del lavoro con un nuovo risveglio.
  defp wake_workers(db, activate, partitions, actions, flush) do
    Enum.each(activate, fn family ->
      if pid = Runtime.lookup(db, {:ready, family}), do: GenServer.cast(pid, :wake)
    end)

    Enum.each(partitions, fn index ->
      if pid = Runtime.lookup(db, {:partition, index}), do: Partition.work(pid)
    end)

    if actions == 0, do: Executor.work(Runtime.lookup(db, :executor))
    if flush == 0, do: Persister.work(Runtime.lookup(db, :persister))
  end

  defp next_timer(delays) do
    later = delays |> Enum.filter(&(is_integer(&1) and &1 > 0)) |> Enum.min(fn -> nil end)
    if later, do: :erlang.start_timer(min(later, 4_294_967_295), self(), :tick)
  end

  defp idle_timer(%{idle: nil}, true), do: :erlang.start_timer(@linger, self(), :idle)
  defp idle_timer(%{idle: timer}, true), do: timer

  defp idle_timer(%{idle: timer}, false) do
    if timer, do: :erlang.cancel_timer(timer)
    nil
  end

  # Senza lavoro né lease il gruppo si ferma. Prima esce dal registro e
  # ricontrolla: chi ha prodotto lavoro dopo l'ultimo controllo ha trovato
  # questo processo e lo ha svegliato, oppure ne avvierà uno nuovo.
  defp settle(s) do
    Registry.unregister(EntiaDB.Processes, {s.db, :runtime})

    case EntiaDB.Native.execute(s.db, :due, nil) do
      {:ok, {[], nil, nil, nil, 0, []}} ->
        {:stop, :normal, s}

      {:ok, _} ->
        case Registry.register(EntiaDB.Processes, {s.db, :runtime}, nil) do
          {:ok, _} -> check(s)
          {:error, _} -> {:stop, :normal, s}
        end

      _ ->
        {:stop, :normal, s}
    end
  end
end
