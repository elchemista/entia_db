# MIX_ENV=test mix run bench/overlay.exs [writer] [operazioni per writer]
# Stesso file system e stesso carico per entrambi i limiti di lotto.
defmodule OverlayBench do
  alias EntiaDB, as: DB

  def run(writers, each, batch) when writers > 0 and each > 0 do
    File.mkdir_p!("tmp")
    file = Path.join("tmp", "overlay-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}.redb")
    {:ok, db} = DB.open(file, persistent_history: true, commit: [max_batch_size: batch])

    try do
      {:ok, _, _} = DB.execute(db, "DEFINE GROUP depot BY depot_id FOR stock")
      {:ok, _, _} = DB.execute(db, "DEFINE AGGREGATE inventory SUM units OVER GROUP depot(*)")
      {:ok, _, _} = DB.execute(db, "CREATE stock(1) WITH depot_id = 1, units = 0")
      {:ok, _, _} = DB.execute(db, "CREATE ledger(1) WITH entries = 0")

      {:ok, _, _} =
        DB.execute(db, ~S"""
        DEFINE RULE record_delivery
          ON EVENT "received" AS $event
          DO
            INCREASE ledger(1).entries BY 1
            SEND "posted" TO ledger(1) WITH units = $event.units
        END
        """)

      {:ok, plan} =
        DB.prepare(db, ~S"""
        ATOMIC
          INCREASE stock(1).units BY 1
          EMIT "received" WITH units = stock(1).units
          RETURN stock(1).units
        END
        """)

      {:ok, sub} = DB.subscribe(db, {:aggregate, :inventory}, delivery: :binary)
      {:ok, before} = DB.metrics(db)
      {:ok, %{revision: first}} = DB.info(db)

      tasks =
        for _ <- 1..writers do
          Task.async(fn ->
            receive do
              :start -> :ok
            end

            for _ <- 1..each do
              {us, {:ok, counter, rev}} = :timer.tc(fn -> DB.execute(db, plan) end)
              {counter, rev, us}
            end
          end)
        end

      reader = Task.async(fn -> sample(db, first, []) end)

      {duration, results} =
        :timer.tc(fn ->
          Enum.each(tasks, &send(&1.pid, :start))
          Task.await_many(tasks, 120_000)
        end)

      send(reader.pid, :stop)
      samples = reader |> Task.await(5_000) |> Enum.sort()
      n = writers * each
      rows = List.flatten(results)
      expected = Enum.to_list(1..n)
      ^expected = rows |> Enum.map(&elem(&1, 0)) |> Enum.sort()
      true = Enum.all?(rows, fn {counter, rev, _} -> rev == first + counter end)
      {:ok, ^n} = DB.aggregate_value(db, :inventory, 1)
      {:ok, %{"entries" => ^n}} = DB.get(db, DB.object(:ledger, 1))
      {:ok, %{queued_messages: ^n} = stats} = DB.metrics(db)

      for i <- expected do
        receive do
          {:delta, id, rev, [{:change, _, payload, _}]} when id == sub.id ->
            true = rev == first + i
            %{"value" => ^i} = :erlang.binary_to_term(payload)
        after
          5000 -> raise "delta mancante alla revisione #{first + i}"
        end
      end

      latencies = rows |> Enum.map(&elem(&1, 2)) |> Enum.sort()
      percentile = fn p -> Enum.at(latencies, ceil(p * n / 100) - 1) end

      metrics = %{
        writers: writers,
        batch_limit: batch,
        commits: n,
        physical_writes: stats.physical_writes - before.physical_writes,
        max_batch: stats.max_batch,
        ops_s: round(n * 1_000_000 / duration),
        p50_us: percentile.(50),
        p95_us: percentile.(95),
        p99_us: percentile.(99),
        aggregate_reads: length(samples),
        aggregate_read_p99_us: Enum.at(samples, ceil(length(samples) * 0.99) - 1),
        pipeline_wait_us: stats.pipeline_wait_us - before.pipeline_wait_us,
        delivery_peak_bytes: stats.delivery_peak_bytes,
        commit_queue_peak_bytes: stats.commit_queue_peak_bytes
      }

      IO.puts(inspect(metrics, pretty: true))
    after
      DB.close(db)
      File.rm!(file)
    end
  end

  defp sample(db, first, samples) do
    {us, {:ok, [{_, %{"value" => units}}], revision}} =
      :timer.tc(fn -> DB.snapshot(db, {:aggregate, :inventory}) end)

    true = units == revision - first

    receive do
      :stop -> [us | samples]
    after
      1 -> sample(db, first, [us | samples])
    end
  end
end

args = System.argv()
writers = String.to_integer(Enum.at(args, 0, "16"))
each = String.to_integer(Enum.at(args, 1, "40"))
for batch <- [1, 128], do: OverlayBench.run(writers, each, batch)
