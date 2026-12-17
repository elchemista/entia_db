# MIX_ENV=test mix run bench/commit.exs [label]
#
# Commit engine: throughput e latenza delle scritture concorrenti, letture
# durante l'fsync, contesa sullo stesso oggetto e consegna. Il file vive sul
# disco del progetto (tmp/), non in /tmp: su tmpfs l'fsync non costa nulla.
# Le metriche assenti nelle versioni precedenti valgono "-".
defmodule CommitBench do
  alias EntiaDB, as: DB

  @duration 3_000

  def run(label) do
    root = Path.expand(System.get_env("BENCH_DIR", "tmp/bench-commit"), File.cwd!())
    File.rm_rf!(root)
    File.mkdir_p!(root)
    IO.puts("== #{label} (#{System.schedulers_online()} scheduler, #{@duration} ms per caso)")

    IO.puts("\n-- scritture DURABLE su oggetti distinti")
    header()
    for w <- [1, 4, 16, 64], do: writes(root, "durable", w)

    IO.puts("\n-- scritture BUFFERED su oggetti distinti")
    header()
    for w <- [1, 16, 64], do: writes(root, "buffered", w)

    IO.puts("\n-- azioni DURABLE sullo stesso oggetto (contesa)")
    header()
    for w <- [1, 16], do: contention(root, w)

    IO.puts("\n-- letture durante 16 scrittori DURABLE")
    reads(root)

    IO.puts("\n-- consegna: 16 sottoscrittori, 16 scrittori DURABLE")
    delivery(root)
    File.rm_rf!(root)
  end

  defp header do
    IO.puts(
      String.pad_trailing("writers", 9) <>
        String.pad_leading("ops/s", 10) <>
        String.pad_leading("p50 µs", 10) <>
        String.pad_leading("p95 µs", 10) <>
        String.pad_leading("p99 µs", 10) <>
        String.pad_leading("writes/op", 10) <>
        String.pad_leading("store µs/tx", 13) <> String.pad_leading("max batch", 11)
    )
  end

  defp open(root, name, plan) do
    {:ok, db} = DB.open(Path.join(root, "#{name}-#{System.unique_integer([:positive])}.redb"))
    {:ok, _, _} = DB.execute(db, plan)
    db
  end

  defp writes(root, policy, writers) do
    plan =
      if policy == "durable",
        do: "DEFINE TYPE item PERSIST DURABLE",
        else: "DEFINE TYPE item PERSIST BUFFERED 50 MS"

    db = open(root, policy, plan)

    {ops, latencies} =
      load(writers, fn w, k ->
        {:ok, _} =
          DB.write(db, [{:put, DB.object(:item, w * 10_000_000 + k), %{"w" => w, "k" => k}}])
      end)

    report(writers, db, ops, latencies)
    DB.close(db)
  end

  defp contention(root, writers) do
    db = open(root, "contention", "DEFINE TYPE counter PERSIST DURABLE")
    {:ok, nil, _} = DB.execute(db, "CREATE counter(1) WITH n = 0")
    {:ok, :ok, _} = DB.define_action(db, :bump, "INCREASE counter(1).n BY 1")
    {ops, latencies} = load(writers, fn _, _ -> {:ok, _, _} = DB.execute(db, :bump) end)
    {:ok, %{"n" => n}} = DB.get(db, DB.object(:counter, 1))
    true = n == ops
    report(writers, db, ops, latencies)
    DB.close(db)
  end

  defp reads(root) do
    db = open(root, "reads", "DEFINE TYPE item PERSIST DURABLE")
    for k <- 1..1000, do: {:ok, _} = DB.write(db, [{:put, DB.object(:item, k), %{"k" => k}}])
    parent = self()

    reader =
      spawn_link(fn ->
        send(parent, {:reads, read_loop(db, %{})})
      end)

    {ops, _} =
      load(16, fn w, k ->
        {:ok, _} =
          DB.write(db, [{:put, DB.object(:item, 1_000_000 + w * 100_000 + k), %{"k" => k}}])
      end)

    send(reader, :stop)
    hist = receive do: ({:reads, h} -> h)
    n = hist |> Map.values() |> Enum.sum()

    IO.puts(
      "letture #{n} (#{round(n * 1000 / @duration)}/s)  p50 #{hpct(hist, n, 50)} µs  p99 #{hpct(hist, n, 99)} µs  " <>
        "p99.9 #{hpct(hist, n, 99.9)} µs  max #{hist |> Map.keys() |> Enum.max()} µs  — scritture #{round(ops * 1000 / @duration)}/s"
    )

    DB.close(db)
  end

  defp read_loop(db, acc) do
    receive do
      :stop -> acc
    after
      0 ->
        k = :rand.uniform(1000)
        {us, {:ok, _}} = :timer.tc(fn -> DB.get(db, DB.object(:item, k)) end)
        # Istogramma: una lista di milioni di campioni misurerebbe la GC.
        read_loop(db, Map.update(acc, us, 1, &(&1 + 1)))
    end
  end

  defp delivery(root) do
    db = open(root, "delivery", "DEFINE TYPE item PERSIST DURABLE")
    parent = self()

    subscribers =
      for _ <- 1..16 do
        spawn_link(fn ->
          {:ok, sub} = DB.subscribe(db, "WATCH item")
          send(parent, :subscribed)
          count = count_deltas(sub.id, 0)
          send(parent, {:received, count})
        end)
      end

    for _ <- subscribers, do: receive(do: (:subscribed -> :ok))

    {ops, latencies} =
      load(16, fn w, k ->
        {:ok, _} = DB.write(db, [{:put, DB.object(:item, w * 10_000_000 + k), %{"k" => k}}])
      end)

    {:ok, _} = DB.write(db, [{:put, DB.object(:item, 0), %{}}])
    received = for _ <- subscribers, do: receive(do: ({:received, c} -> c))
    sorted = Enum.sort(latencies)

    IO.puts(
      "scritture #{round(ops * 1000 / @duration)}/s  p99 #{pct(sorted, 99)} µs  — consegnati #{Enum.sum(received)} " <>
        "(attesi #{16 * (ops + 1)})"
    )

    DB.close(db)
  end

  defp count_deltas(id, n) do
    receive do
      {:snapshot, ^id, _, _} -> count_deltas(id, n)
      {:delta, ^id, _, [{:enter, {:object, "item", 0}, _}]} -> n + 1
      {:delta, ^id, _, _} -> count_deltas(id, n + 1)
    after
      30_000 -> n
    end
  end

  # Ogni scrittore esegue in ciclo per @duration ms; latenze in µs.
  defp load(writers, fun) do
    deadline = System.monotonic_time(:millisecond) + @duration

    results =
      1..writers
      |> Enum.map(fn w -> Task.async(fn -> loop(w, 0, deadline, fun, []) end) end)
      |> Task.await_many(:infinity)

    latencies = Enum.flat_map(results, & &1)
    {length(latencies), latencies}
  end

  defp loop(w, k, deadline, fun, acc) do
    if System.monotonic_time(:millisecond) >= deadline do
      acc
    else
      {us, _} = :timer.tc(fn -> fun.(w, k) end)
      loop(w, k + 1, deadline, fun, [us | acc])
    end
  end

  defp report(writers, db, ops, latencies) do
    sorted = Enum.sort(latencies)
    {:ok, m} = DB.metrics(db)

    writes =
      case m do
        %{physical_writes: p, commits: c} when c > 0 -> Float.round(p / c, 3) |> to_string()
        _ -> "-"
      end

    # Una transazione di storage può servire più commit o un flush.
    storage =
      case m do
        %{storage_us: us, physical_writes: n} when n > 0 -> Integer.to_string(round(us / n))
        _ -> "-"
      end

    IO.puts(
      String.pad_trailing("#{writers}", 9) <>
        String.pad_leading("#{round(ops * 1000 / @duration)}", 10) <>
        String.pad_leading("#{pct(sorted, 50)}", 10) <>
        String.pad_leading("#{pct(sorted, 95)}", 10) <>
        String.pad_leading("#{pct(sorted, 99)}", 10) <>
        String.pad_leading(writes, 10) <>
        String.pad_leading(storage, 13) <>
        String.pad_leading("#{Map.get(m, :max_batch, "-")}", 11)
    )
  end

  defp hpct(hist, n, p) do
    rank = n * p / 100

    hist
    |> Enum.sort()
    |> Enum.reduce_while(0, fn {us, c}, seen ->
      if seen + c >= rank, do: {:halt, {:at, us}}, else: {:cont, seen + c}
    end)
    |> case do
      {:at, us} -> us
      _ -> 0
    end
  end

  defp pct([], _), do: 0
  defp pct(sorted, p), do: Enum.at(sorted, min(length(sorted) - 1, div(length(sorted) * p, 100)))
end

CommitBench.run(List.first(System.argv()) || "working tree")
