# MIX_ENV=test mix run bench/lifetime.exs
# Stato, PID di risposta e messaggio ritardato in un commit. Nessun PID per istanza.
defmodule LifetimeBench do
  alias EntiaDB, as: DB

  def run(count, mode) do
    File.mkdir_p!("tmp")
    path = Path.join("tmp", "expiry-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}.redb")
    {:ok, db} = DB.open(path, runtime: [workers: 4], history: 0)

    try do
      lifetime = if mode == :event, do: ~s|UNTIL EVENT "done" BY job|, else: "1 SECONDS"

      {:ok, _, _} =
        DB.execute(db, """
        DEFINE WORLD scene BY map FOR marker SPATIAL USING x, y CELL 32 END
        DEFINE ACTOR signal STATE marker EPHEMERAL #{lifetime} END
        """)

      {:ok, world} = DB.world(db, :scene, 1)
      {:ok, sub} = DB.subscribe(db, world)
      assert_snapshot(sub.id)
      me = self()

      {codec_us, :ok} =
        :timer.tc(fn ->
          Enum.each(1..10_000, fn _ ->
            {:ok, ^me} = DB.decode_pid(DB.encode_pid(me))
          end)
        end)

      ops =
        Enum.flat_map(1..count, fn n ->
          actor = {:actor, :signal, n}

          put = {:put, actor, %{map: 1, x: n, y: n, reply: DB.pid(me)}}
          if mode == :event, do: [put], else: [put, {:send, actor, :late, %{}, after: 60_000}]
        end)

      before = :erlang.system_info(:process_count)
      started = System.monotonic_time(:microsecond)
      {write_us, {:ok, rev}} = :timer.tc(fn -> DB.write(db, ops) end)
      ^count = receive_batch(sub.id, rev, :enter)
      processes = :erlang.system_info(:process_count) - before
      base = %{actors: count, mode: mode, write_us: write_us, beam_process_delta: processes}

      if mode == :event do
        single = expire(db, sub.id, 1..100, 1)
        batch = expire(db, sub.id, 101..count, 100)
        {:ok, []} = DB.members(db, world)
        metrics = Map.merge(base, %{single: single, batch_100: batch})
        IO.puts(inspect(metrics, pretty: true))
      else
        {:ok, %{queued_messages: ^count, leases: 0}} = DB.metrics(db)
        ^count = receive_batch(sub.id, rev + 1, :exit)
        elapsed = System.monotonic_time(:microsecond) - started
        {:ok, []} = DB.members(db, world)
        {:ok, %{queued_messages: 0, leases: 0}} = DB.metrics(db)

        metrics =
          Map.merge(base, %{
            pid_roundtrip_10000_us: codec_us,
            total_us_including_ttl: elapsed,
            remaining_mail: 0
          })

        IO.puts(inspect(metrics, pretty: true))
      end
    after
      DB.close(db)
      File.rm!(path)
    end
  end

  defp expire(db, id, range, size) do
    {:ok, before} = DB.metrics(db)

    samples =
      for chunk <- Enum.chunk_every(range, size) do
        ops = for n <- chunk, do: {:emit, :done, %{job: n}}
        start = System.monotonic_time(:microsecond)
        {:ok, revision} = DB.write(db, ops)
        written = System.monotonic_time(:microsecond)
        ^size = receive_batch(id, revision, :exit)
        done = System.monotonic_time(:microsecond)
        {done - start, done - written}
      end

    {:ok, stats} = DB.metrics(db)
    sorted = samples |> Enum.map(&elem(&1, 0)) |> Enum.sort()
    n = length(samples)

    %{
      commits: n,
      physical_writes: stats.physical_writes - before.physical_writes,
      storage_us: stats.storage_us - before.storage_us,
      total_us: Enum.sum(sorted),
      batch_to_delta_p50_us: Enum.at(sorted, ceil(0.5 * n) - 1),
      batch_to_delta_p99_us: Enum.at(sorted, ceil(0.99 * n) - 1),
      wait_after_write_p50_us:
        samples |> Enum.map(&elem(&1, 1)) |> Enum.sort() |> Enum.at(ceil(0.5 * n) - 1)
    }
  end

  defp assert_snapshot(id) do
    receive do
      {:snapshot, ^id, _, []} -> :ok
    after
      5000 -> raise "snapshot mancante"
    end
  end

  defp receive_batch(id, rev, kind) do
    receive do
      {:delta, ^id, ^rev, rows} ->
        true = Enum.all?(rows, &(elem(&1, 0) == kind))
        length(rows)
    after
      5000 -> raise "delta mancante"
    end
  end
end

for mode <- [:event, :time], n <- [500, 5000], do: LifetimeBench.run(n, mode)
