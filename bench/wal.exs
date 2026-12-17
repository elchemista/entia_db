# MIX_ENV=test mix run bench/wal.exs
# Stessi mondi, movimenti fra celle, mailbox e limiti di carico in ogni modalità.
defmodule WalBench do
  alias EntiaDB, as: DB

  def run(count, mode) do
    File.mkdir_p!("tmp")
    path = Path.join("tmp", "wal-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}.redb")

    {:ok, db} =
      DB.open(path, wal: mode in [:wal, :buffered_wal], runtime: [workers: 4], history: 0)

    try do
      policy = if mode in [:buffered_redb, :buffered_wal], do: "BUFFERED 50 MS", else: "DURABLE"

      {:ok, _, _} =
        DB.execute(db, """
        DEFINE WORLD scene BY map FOR fleet SPATIAL USING x, y CELL 32 PERSIST #{policy} END
        DEFINE ACTOR pilot STATE fleet END
        """)

      for chunk <- Enum.chunk_every(1..count, 1_000) do
        ops = for n <- chunk, do: {:put, {:actor, :pilot, n}, %{map: 1, x: n, y: n}}
        {:ok, _} = DB.write(db, ops)
      end

      {:ok, _, _} = DB.flush(db)
      {:ok, world} = DB.world(db, :scene, 1)
      {:ok, sub} = DB.subscribe(db, world)
      id = sub.id

      receive do
        {:snapshot, ^id, _, rows} when length(rows) == count -> :ok
      after
        15_000 -> raise "snapshot mancante"
      end

      {:ok, before} = DB.metrics(db)

      samples =
        for i <- 1..500 do
          n = div(i * count, 500)
          actor = {:actor, :pilot, n}

          ops = [
            {:patch, actor, %{x: n + 32}},
            {:send, actor, :arrival, %{x: n + 32}, after: 600_000}
          ]

          t = System.monotonic_time(:microsecond)
          {:ok, rev} = DB.write(db, ops)

          receive do
            {:delta, ^id, ^rev, [_]} -> System.monotonic_time(:microsecond) - t
          after
            5000 -> raise "delta mancante"
          end
        end

      {:ok, stats} = DB.metrics(db)
      {flush, {:ok, _, _}} = :timer.tc(fn -> DB.flush(db) end)
      {:ok, %{queued_messages: 500, wal_bytes: 0, buffered_objects: 0} = final} = DB.metrics(db)
      sorted = Enum.sort(samples)

      metrics = %{
        mode: mode,
        actors: count,
        commits: length(samples),
        p50_us: Enum.at(sorted, 249),
        p99_us: Enum.at(sorted, 494),
        max_us: List.last(sorted),
        total_us: Enum.sum(samples),
        flush_us: flush,
        physical_writes: stats.physical_writes - before.physical_writes,
        storage_us: stats.storage_us - before.storage_us,
        checkpoints_including_flush: final.wal_checkpoints - before.wal_checkpoints
      }

      IO.puts(inspect(metrics, pretty: true))
    after
      DB.close(db)
      File.rm(path)
      File.rm(path <> ".wal")
    end
  end
end

for n <- [500, 5000, 50_000],
    mode <- [:redb, :wal, :buffered_redb, :buffered_wal],
    do: WalBench.run(n, mode)
