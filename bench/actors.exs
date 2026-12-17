# MIX_ENV=test mix run bench/actors.exs
# Stesso carico anche su 25372b9. Il fork isola la CPU e il runtime dal disco.
defmodule ActorBench do
  alias EntiaDB, as: DB

  def run do
    File.mkdir_p!("tmp")
    file = "tmp/actors-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}.redb"
    {:ok, source} = DB.open(file, history: 0, runtime: [workers: 4])

    try do
      {:ok, _, _} =
        DB.execute(source, """
        DEFINE SPATIAL GROUP nearby FOR ship USING x, y CELL 32
        DEFINE ACTOR fleet STATE ship END
        """)

      for i <- 0..15 do
        ops =
          for j <- 0..255 do
            k = i * 256 + j
            {:put, DB.object(:ship, k), %{x: rem(k, 64) * 4, y: div(k, 64) * 4, fuel: 1}}
          end

        {:ok, _} = DB.write(source, ops)
      end

      {:ok, db} = DB.fork(source)

      try do
        ship = DB.object(:ship, 1)
        measure("get", 20_000, fn _ -> {:ok, %{"fuel" => 1}} = DB.get(db, ship) end)

        if function_exported?(DB, :emit, 3) do
          actor = {:actor, :fleet, 1}

          measure("get actor", 20_000, fn _ ->
            {:ok, %{"fuel" => 1}} = apply(DB, :get, [db, actor])
          end)
        end

        measure("cell 64", 1500, fn _ ->
          {:ok, ids} = DB.members(db, {:nearby, "0:0"})
          64 = length(ids)
        end)

        writes(db, 1)

        for part <- 0..3 do
          actors =
            Enum.map_join(1..32, "\n", fn n ->
              k = n + part * 32
              "DEFINE ACTOR kind#{k} STATE unit#{k} END"
            end)

          {:ok, _, _} = DB.execute(db, actors)
        end

        writes(db, 129)

        {:ok, sub} = DB.subscribe(db, "WATCH ship")
        id = sub.id

        receive do
          {:snapshot, ^id, _, rows} -> 4096 = length(rows)
        after
          5000 -> raise "snapshot missing"
        end

        measure("patch + delta", 1000, fn k ->
          {:ok, rev} = DB.write(db, [{:patch, ship, %{fuel: k + 1}}])

          receive do
            {:delta, ^id, ^rev, [_]} -> :ok
          after
            5000 -> raise "delta missing"
          end
        end)

        DB.unsubscribe(sub)

        targets =
          for k <- 1..5000 do
            actor = {:actor, :fleet, k}
            {:ok, _} = DB.claim(db, actor)
            {:send, actor, :ping, %{n: k}}
          end

        for n <- [500, 5000], do: mail(db, Enum.take(targets, n))
        {:ok, %{queued_messages: 0}} = DB.metrics(db)
      after
        DB.close(db)
      end
    after
      DB.close(source)
      File.rm!(file)
    end
  end

  defp mail(db, sends) do
    samples =
      for _ <- 1..9 do
        {send_us, {:ok, _}} = :timer.tc(fn -> DB.write(db, sends) end)

        {receive_us, acks} =
          :timer.tc(fn ->
            for _ <- sends do
              receive do
                {:entia_db, %DB.Message{name: "ping"} = msg} -> {:ack, msg}
              after
                5000 -> raise "mail missing"
              end
            end
          end)

        {ack_us, {:ok, _}} = :timer.tc(fn -> DB.write(db, acks) end)
        {send_us, receive_us, ack_us}
      end

    med = fn i -> samples |> Enum.map(&elem(&1, i)) |> median() end
    IO.inspect(%{messages: length(sends), send_us: med.(0), receive_us: med.(1), ack_us: med.(2)})
  end

  defp writes(db, kinds) do
    patches =
      for x <- [-4, 4], into: %{} do
        {x, for(k <- 1..500, do: {:patch, DB.object(:ship, k), %{x: x}})}
      end

    measure("move 500 (#{kinds} types)", 20, fn n ->
      {:ok, _} = DB.write(db, patches[if(rem(n, 2) == 1, do: -4, else: 4)])
    end)
  end

  defp measure(label, count, f) do
    Enum.each(1..min(count, 20), f)

    times =
      for _ <- 1..5 do
        :erlang.garbage_collect()
        {us, :ok} = :timer.tc(fn -> Enum.each(1..count, f) end)
        Float.round(us / count, 2)
      end

    IO.puts("#{label} #{median(times)} µs   #{inspect(times)}")
  end

  defp median(samples), do: Enum.at(Enum.sort(samples), div(length(samples), 2))
end

ActorBench.run()
