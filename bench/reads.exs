# MIX_ENV=test mix run bench/reads.exs
# Local synthetic workload. Keep DB and history costs separate from encoding.
defmodule ReadBench.Trip do
  use Ecto.Schema

  schema "trips" do
    field(:fleet_id, :integer)
    field(:origin_id, :integer)
    field(:destination_id, :integer)
    field(:departure_at, :utc_datetime_usec)
    field(:arrival_at, :utc_datetime_usec)
    field(:fuel_cost, :integer)
    field(:status, :string, default: "travelling")
    field(:trajectory, :map)
    field(:destination_point, :map)
    field(:purpose, :string, default: "travel")
    field(:work_pending, :boolean, default: false)
  end
end

defmodule ReadBench do
  alias EntiaDB, as: DB
  alias EntiaDB.Ecto, as: Objects
  alias ReadBench.Trip

  def measure(label, count, objects, f) do
    samples =
      for _ <- 1..5 do
        :erlang.garbage_collect()
        {us, _} = :timer.tc(fn -> Enum.each(1..count, f) end)
        us / count / objects
      end

    IO.puts("#{label} #{Float.round(Enum.at(Enum.sort(samples), 2), 2)} µs/object")
  end

  def run do
    dir = Path.join(System.tmp_dir!(), "entia-bench-#{System.pid()}-#{System.monotonic_time()}")
    File.mkdir!(dir)
    path = Path.join(dir, "bench.redb")

    {:ok, db} =
      DB.open(path, history: 0, persistence: [trips: :memory, tiny: :memory, wide: :memory])

    try do
      for {type, width} <- [tiny: 4, wide: 45] do
        fields = Map.new(1..width, &{"f#{&1}", &1})
        ids = Enum.map(1..100, &DB.object(type, &1))
        {:ok, _} = DB.write(db, Enum.map(ids, &{:put, &1, fields}))
        key = hd(ids)
        measure("#{type} get", 3000, 1, fn _ -> {:ok, _} = DB.get(db, key) end)
        measure("#{type} fetch x1", 3000, 1, fn _ -> {:ok, [_], _} = DB.fetch(db, [key]) end)
        keys = Enum.to_list(1..100)
        measure("#{type} fetch x100", 100, 100, fn _ -> {:ok, _, _} = DB.fetch(db, ids) end)

        measure("#{type} fetch typed x100", 100, 100, fn _ ->
          {:ok, _, _} = DB.fetch(db, type, keys)
        end)
      end

      now = DateTime.utc_now(:microsecond)

      trip = %Trip{
        id: 1,
        fleet_id: 1,
        origin_id: 2,
        destination_id: 3,
        departure_at: now,
        arrival_at: DateTime.add(now, 60),
        fuel_cost: 5,
        trajectory: %{
          "kind" => "orbit",
          "points" => for(i <- 1..8, do: %{"x" => i * 0.1, "y" => i + 1.0, "time" => i})
        },
        destination_point: %{"x" => 1.5, "y" => 3.5}
      }

      formats = [json: [], etf: [etf: [:trajectory, :destination_point]]]

      for {format, opts} <- formats do
        measure("trip #{format} write", 1500, 1, fn n ->
          t = %{trip | fuel_cost: n}
          op = Objects.put_op(t, opts)
          {:ok, _} = DB.write(db, [op])
        end)

        measure("trip #{format} get", 2500, 1, fn _ -> %Trip{} = Objects.get(db, Trip, 1) end)
      end

      rows =
        for n <- 1..10_000, do: {:put, DB.object(:tiny, n), %{"fuel" => n, "state" => "idle"}}

      Enum.each(Enum.chunk_every(rows, 1_000), fn ops -> {:ok, _} = DB.write(db, ops) end)

      for compressed <- [true, false] do
        {us, cache} =
          :timer.tc(fn ->
            {:ok, view} = DB.cache(db, {:type, :tiny}, compressed: compressed, batch_size: 256)
            view
          end)

        %{pages: pages} = DB.Cache.status(cache)

        IO.puts(
          "ETS compressed=#{compressed}, 10000 rows, #{pages} pages, #{us / 1000} ms, #{:ets.info(cache.table, :memory)} words"
        )

        measure("ETS get", 10_000, 1, fn n -> {:ok, _} = DB.Cache.get(cache, :tiny, n) end)
        DB.unsubscribe(cache)
      end
    after
      DB.close(db)
      File.rm!(path)
      File.rmdir!(dir)
    end
  end
end

ReadBench.run()
