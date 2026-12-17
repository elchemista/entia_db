# MIX_ENV=test mix run bench/related.exs [viste] [scritture per caso]
# Stessi dati a ogni misura. La policy MEMORY isola il costo di instradamento
# delle notifiche dal tempo di scrittura su disco.
defmodule RelatedBench do
  alias EntiaDB, as: DB

  def run(count, rounds) when count > 0 and rounds > 0 do
    File.mkdir_p!("tmp")
    path = Path.join("tmp", "related-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}.redb")
    {:ok, db} = DB.open(path, history: 0, persistence: [pilot: :memory, ship: :memory])

    try do
      {:ok, seed} =
        DB.prepare(db, """
        ATOMIC
          CREATE ship($n) WITH energy = 100
          CREATE pilot($n) WITH rating = 0
          LINK ship($n) TO pilot($n) AS commander
        END
        """)

      {:ok, _, _} = DB.execute(db, "CREATE pilot(0) WITH rating = 0")
      for n <- 1..count, do: {:ok, _, _} = DB.execute(db, seed, n: n)
      {:ok, change} = DB.prepare(db, "SET pilot($n).rating TO $rating")

      subs =
        [1, min(1000, count), count]
        |> Enum.uniq()
        |> Enum.reduce(%{}, fn size, subs ->
          {:ok, %{revision: rev}} = DB.info(db)

          {setup_us, subs} =
            :timer.tc(fn ->
              Enum.reduce((map_size(subs) + 1)..size, subs, fn n, acc ->
                {:ok, sub} =
                  DB.subscribe(db, DB.object(:ship, n),
                    related: [leader: {:commander, :outgoing, [:rating]}],
                    fields: ["leader.rating"],
                    since: rev
                  )

                Map.put(acc, n, sub)
              end)
            end)

          {:ok, %{related_objects: ^size, related_dependencies: ^size}} = DB.metrics(db)
          metrics = %{subscriptions: size, added_in_ms: round(setup_us / 1000)}
          IO.puts(inspect(metrics, pretty: true))
          measure(db, change, subs, rounds, :unlinked)
          measure(db, change, subs, rounds, :linked)
          subs
        end)

      Enum.each(subs, fn {_, sub} -> :ok = DB.unsubscribe(sub) end)
      {:ok, %{related_objects: 0, related_dependencies: 0}} = DB.metrics(db)
    after
      DB.close(db)
      File.rm!(path)
    end
  end

  defp measure(db, change, subs, rounds, mode) do
    {:ok, start} = DB.metrics(db)

    times =
      for i <- 1..rounds do
        n = if mode == :linked, do: 1 + rem(i * 7919, map_size(subs)), else: 0
        rating = map_size(subs) * rounds + i

        {us, {:ok, _, revision}} =
          :timer.tc(fn -> DB.execute(db, change, n: n, rating: rating) end)

        if mode == :linked do
          sub = Map.fetch!(subs, n)

          receive do
            {:delta, id, ^revision,
             [{:change, {:object, "ship", ^n}, %{"leader.rating" => ^rating}, []}]}
            when id == sub.id ->
              :ok

            other ->
              raise "delta inatteso: #{inspect(other)}"
          after
            5000 -> raise "delta mancante per la nave #{n}"
          end
        end

        us
      end

    {:ok, finish} = DB.metrics(db)
    expected = if mode == :linked, do: rounds, else: 0
    ^expected = finish.related_candidates - start.related_candidates
    ^expected = finish.related_rows - start.related_rows
    ^expected = finish.notifications - start.notifications
    sorted = Enum.sort(times)

    metrics = %{
      case: mode,
      writes: rounds,
      candidates: expected,
      p50_us: Enum.at(sorted, ceil(rounds * 0.5) - 1),
      p99_us: Enum.at(sorted, ceil(rounds * 0.99) - 1)
    }

    IO.puts(inspect(metrics, pretty: true))
  end
end

args = System.argv()

RelatedBench.run(
  String.to_integer(Enum.at(args, 0, "100000")),
  String.to_integer(Enum.at(args, 1, "1000"))
)
