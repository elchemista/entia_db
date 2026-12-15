defmodule EntiaDB.RuntimeTest do
  # Carico pesante: da solo, per non far scadere i timeout degli altri test.
  use ExUnit.Case, async: false

  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Message}

  @moduletag :tmp_dir
  @moduletag timeout: 180_000

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "runtime.redb"), runtime: [workers: 4, batch_size: 128])
    on_exit(fn -> DB.close(db) end)
    {:ok, _, _} = DB.execute(db, "DEFINE ACTOR courier MAILBOX MEMORY END")
    %{db: db}
  end

  defp courier(n), do: {:actor, :courier, n}

  # Circa 20 s per i 100.000 claim: `mix test --include load`.
  @tag :load
  test "100,000 idle leases do not slow down the delivery of a few messages", %{db: db} do
    me = self()

    leases =
      1..100_000
      |> Task.async_stream(fn n -> elem(DB.claim(db, courier(n), me), 1) end,
        max_concurrency: 16,
        ordered: false
      )
      |> Enum.map(fn {:ok, lease} -> lease end)

    started = System.monotonic_time(:millisecond)

    {:ok, _} =
      DB.write(db, for(n <- [7, 70_007, 99_999, 12, 50_000], do: {:send, courier(n), :ping, %{}}))

    for _ <- 1..5, do: assert_receive({:entia_db, %Message{name: "ping"}}, 2_000)
    elapsed = System.monotonic_time(:millisecond) - started
    IO.puts("\n5 messages among 100,000 idle leases delivered in #{elapsed} ms")
    assert elapsed < 1_000, "delivery took #{elapsed} ms with 100,000 idle leases"
    refute_received {:entia_db, %Message{}}
    leases |> Enum.take(10) |> Enum.each(&DB.release/1)
  end

  test "10,000 messages to 100 actors are each delivered once", %{db: db} do
    parent = self()

    owners =
      for n <- 1..100 do
        spawn_link(fn ->
          {:ok, _lease} = DB.claim(db, courier(n), self())
          send(parent, {:claimed, n})

          loop = fn loop, count ->
            receive do
              {:entia_db, %Message{payload: %{"i" => i}} = message} ->
                {:ok, _} = DB.write(db, [{:ack, message}])
                send(parent, {:got, n, i})
                loop.(loop, count + 1)
            end
          end

          loop.(loop, 0)
        end)
      end

    for _ <- owners, do: assert_receive({:claimed, _}, 5_000)

    1..100
    |> Task.async_stream(fn n ->
      {:ok, _} = DB.write(db, for(i <- 1..100, do: {:send, courier(n), :work, %{i: i}}))
    end)
    |> Stream.run()

    received =
      for _ <- 1..10_000 do
        assert_receive {:got, n, i}, 10_000
        {n, i}
      end

    assert length(Enum.uniq(received)) == 10_000
    refute_receive {:got, _, _}, 200
  end

  test "a crashed partition releases its leases and the message is delivered again", %{db: db} do
    {:ok, lease} = DB.claim(db, courier(1), self())
    {:ok, _} = DB.write(db, [{:send, courier(1), :job, %{n: 1}}])
    assert_receive {:entia_db, %Message{name: "job"} = first}, 2_000

    index = EntiaDB.Runtime.partition(db, courier(1))
    [{partition, _}] = Registry.lookup(EntiaDB.Processes, {db, {:partition, index}})
    ref = Process.monitor(partition)
    Process.exit(partition, :kill)
    assert_receive {:DOWN, ^ref, _, _, _}

    # Il nuovo worker rilascia le lease orfane: la conferma vecchia è rifiutata.
    wait = fn wait ->
      case Registry.lookup(EntiaDB.Processes, {db, {:partition, index}}) do
        [{pid, _}] when pid != partition -> :ok
        _ -> Process.sleep(10) && wait.(wait)
      end
    end

    wait.(wait)
    assert {:error, %Error{code: :lease_expired}} = DB.write(lease, [{:ack, first}])

    {:ok, _} = DB.claim(db, courier(1), self())
    assert_receive {:entia_db, %Message{name: "job", id: id}}, 2_000
    assert id == first.id
  end
end
