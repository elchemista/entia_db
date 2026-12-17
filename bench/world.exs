# MIX_ENV=test mix run bench/world.exs
# 10 mondi con coordinate sovrapposte, 500 mailbox, un unico consumatore.
defmodule WorldBench do
  alias EntiaDB, as: DB
  alias EntiaDB.World

  def run do
    File.mkdir_p!("tmp")
    file = Path.join("tmp", "world-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}.redb")
    {:ok, db} = DB.open(file, runtime: [workers: 4, batch_size: 64])

    try do
      {:ok, _, _} =
        DB.execute(db, """
        DEFINE WORLD scene BY map FOR fleet SPATIAL USING x, y CELL 32 END
        DEFINE ACTOR fleet STATE fleet END
        """)

      for world_id <- 0..9 do
        ops =
          for local <- 0..4999 do
            id = DB.object(:fleet, world_id * 5000 + local)
            {:put, id, %{map: world_id, x: rem(local, 100) * 4, y: div(local, 100) * 4}}
          end

        {:ok, _} = DB.write(db, ops)
      end

      worlds =
        for id <- 0..9, into: %{} do
          {:ok, world} = DB.world(db, :scene, id)
          {id, world}
        end

      reads =
        for i <- 0..4999 do
          world = Map.fetch!(worlds, rem(i, 10))
          cell = World.cell(world, rem(div(i, 10), 12) * 32, rem(div(i, 120), 6) * 32)
          {us, {:ok, ids}} = :timer.tc(fn -> DB.members(db, cell) end)
          64 = length(ids)
          true = Enum.all?(ids, fn {:object, "fleet", id} -> div(id, 5000) == world.key end)
          us
        end

      writes =
        for i <- 0..499 do
          obj = DB.object(:fleet, i)
          {us, {:ok, _}} = :timer.tc(fn -> DB.write(db, [{:patch, obj, %{x: -4}}]) end)
          us
        end

      {:ok, moved} = DB.members(db, World.cell(worlds[0], -4, 0))
      500 = length(moved)
      {:ok, []} = DB.members(db, World.cell(worlds[1], -4, 0))

      delivery = measure_delivery(db)

      metrics = %{
        objects: 50_000,
        worlds: 10,
        cell_members_64: stats(reads),
        durable_move: stats(writes),
        send_claim_deliver_500_us: delivery
      }

      IO.puts(inspect(metrics, pretty: true))
    after
      DB.close(db)
      File.rm!(file)
    end
  end

  defp measure_delivery(db) do
    parent = self()

    {:ok, _} =
      DB.on_ready(db, :fleet, fn address ->
        {:ok, _} = DB.claim(db, address, parent)
      end)

    ops = for i <- 0..499, do: {:send, {:actor, :fleet, i}, :arrive, %{}}

    {delivery, messages} =
      :timer.tc(fn ->
        {:ok, _} = DB.write(db, ops)

        for _ <- ops do
          receive do
            {:entia_db, %DB.Message{name: "arrive"} = message} -> message
          after
            10_000 -> raise "consegna incompleta"
          end
        end
      end)

    500 = messages |> MapSet.new(& &1.lease.object) |> MapSet.size()
    {:ok, _} = DB.write(db, for(message <- messages, do: {:ack, message}))
    {:ok, %{queued_messages: 0}} = DB.metrics(db)

    delivery
  end

  defp stats(samples) do
    sorted = Enum.sort(samples)
    n = length(sorted)

    %{
      n: n,
      p50_us: Enum.at(sorted, ceil(n * 0.5) - 1),
      p99_us: Enum.at(sorted, ceil(n * 0.99) - 1)
    }
  end
end

WorldBench.run()
