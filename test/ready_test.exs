defmodule EntiaDB.ReadyTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Message}

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "ready.redb")
    {:ok, db} = DB.open(path, runtime: [workers: 2, batch_size: 2])
    on_exit(fn -> DB.close(db) end)
    {:ok, _, _} = DB.execute(db, "DEFINE ACTOR fleet END DEFINE ACTOR market END")
    %{db: db, path: path}
  end

  defp watch(db, family) do
    parent = self()
    DB.on_ready(db, family, fn target -> send(parent, {:ready, target}) end)
  end

  test "an alert only names its address, the owner claims and acknowledges the message", %{db: db} do
    {:ok, observer} = watch(db, :fleet)
    assert {:error, {:already_started, ^observer}} = watch(db, "fleet")
    target = {:actor, :fleet, "f1"}
    {:ok, _, _} = DB.send(db, {:actor, :market, 10}, :unrelated)
    {:ok, _, _} = DB.send(db, target, :arrival, %{x: 21})
    assert_receive {:ready, ^target}, 2000
    refute_received {:ready, {:actor, :market, _}}
    {:ok, lease} = DB.claim(db, target)
    assert_receive {:entia_db, %Message{payload: %{"x" => 21}, lease: ^lease} = msg}, 2000
    assert {:ok, _} = DB.write(lease, [{:ack, msg}])
    :ok = DB.release(lease)
    :ok = DB.off_ready(db, :fleet)
    assert {:ok, _} = watch(db, "market")
    assert_receive {:ready, {:actor, "market", 10}}, 2000
  end

  test "one callback worker can activate several batches with no polling by the caller", %{db: db} do
    parent = self()

    {:ok, _} =
      DB.on_ready(db, :fleet, fn target ->
        {:ok, lease} = DB.claim(db, target, parent)
        send(parent, {:claimed, lease.object})
      end)

    ids = for i <- 1..9, do: {:actor, :fleet, i}
    {:ok, _} = DB.write(db, for(id <- ids, do: {:send, id, :arrival, %{}, []}))

    for id <- ids do
      assert_receive {:claimed, ^id}, 2000
      assert_receive {:entia_db, %Message{lease: %{object: ^id}} = msg}, 2000
      assert {:ok, _} = DB.write(db, [{:ack, msg}])
    end

    refute_received {:claimed, _}
  end

  test "batch acknowledgments wake all partitions and preserve mailbox order", %{db: db} do
    targets = for i <- 1..40, do: {:actor, :fleet, i}
    for target <- targets, do: {:ok, _} = DB.claim(db, target)

    ops = for target <- targets, name <- [:one, :two, :three], do: {:send, target, name, %{}}
    {:ok, _} = DB.write(db, ops)

    for name <- ~w(one two three) do
      acks =
        for target <- targets do
          assert_receive {:entia_db, %Message{lease: %{object: ^target}, name: ^name} = msg}, 2000
          {:ack, msg}
        end

      refute_received {:entia_db, _}

      if name == "one" do
        [{:ack, msg} | rest] = acks
        invalid = %{msg | lease: %{msg.lease | token: "stale"}}
        assert {:error, %Error{code: :lease_expired}} = DB.write(db, [{:ack, invalid} | rest])
        assert {:ok, %{queued_messages: 120}} = DB.metrics(db)
      end

      assert {:ok, _} = DB.write(db, Enum.reverse(acks))
    end

    assert {:ok, %{queued_messages: 0}} = DB.metrics(db)
  end

  test "a lease prevents alerts until the owner disappears, including in-flight mail", %{db: db} do
    target = {:actor, :fleet, 2}
    parent = self()
    {:ok, _} = watch(db, :fleet)

    owner =
      start_supervised!(
        {Task,
         fn ->
           {:ok, _} = DB.claim(db, target)
           send(parent, :claimed)

           receive do
             {:entia_db, %Message{id: id}} -> send(parent, {:in_flight, id})
           end

           receive do
             :finish -> :ok
           end
         end}
      )

    assert_receive :claimed, 2000
    {:ok, _, _} = DB.send(db, target, :arrival)
    assert_receive {:in_flight, id}, 2000
    refute_received {:ready, _}
    ref = Process.monitor(owner)
    send(owner, :finish)
    assert_receive {:DOWN, ^ref, :process, ^owner, :normal}, 2000
    assert_receive {:ready, ^target}, 2000
    {:ok, _} = DB.claim(db, target)
    assert_receive {:entia_db, %Message{id: ^id}}, 2000
  end

  test "releasing a claimed mailbox wakes its family without another write", %{db: db} do
    target = {:actor, :fleet, 18}
    {:ok, _} = watch(db, :fleet)
    {:ok, lease} = DB.claim(db, target)
    {:ok, _, _} = DB.send(db, target, :arrival)
    assert_receive {:entia_db, %Message{lease: ^lease}}, 2000
    :ok = DB.release(lease)
    assert_receive {:ready, ^target}, 2000
  end

  test "lease expiry recovers even a message already delivered", %{db: db} do
    target = {:actor, :fleet, 42}
    {:ok, _} = watch(db, :fleet)
    {:ok, lease} = DB.claim(db, target, ttl: 200)
    {:ok, _, _} = DB.send(db, target, :arrival)
    assert_receive {:entia_db, %Message{id: id, lease: ^lease}}, 2000
    assert_receive {:ready, ^target}, 2000
    {:ok, next} = DB.claim(db, target)
    assert {:error, %Error{code: :lease_expired}} = DB.release(lease)
    assert_receive {:entia_db, %Message{id: ^id, lease: ^next} = msg}, 2000
    assert {:ok, _} = DB.write(db, [{:ack, msg}])
  end

  test "future mail waits for its deadline, failed activation is retried", %{db: db} do
    target = {:actor, :fleet, 1}
    {:ok, _} = watch(db, :fleet)
    at = System.system_time(:millisecond) + 200
    {:ok, _, _} = DB.send(db, target, :arrival, %{}, at: at)
    assert_receive {:ready, ^target}, 2000
    assert System.system_time(:millisecond) >= at
    assert_receive {:ready, ^target}, 2500
    {:ok, _} = DB.claim(db, target)
    assert_receive {:entia_db, %Message{} = msg}, 2000
    assert {:ok, _} = DB.write(db, [{:ack, msg}])
  end

  test "restores unclaimed work after reopening and stops the observer on close", %{
    db: db,
    path: path
  } do
    {:ok, watcher} = watch(db, :fleet)
    ref = Process.monitor(watcher)
    {:ok, _, _} = DB.send(db, {:actor, :market, 7}, :expire)
    :ok = DB.close(db)
    assert_receive {:DOWN, ^ref, :process, ^watcher, _}, 2000

    {:ok, reopened} = DB.open(path)
    on_exit(fn -> DB.close(reopened) end)
    {:ok, _} = watch(reopened, :market)
    assert_receive {:ready, {:actor, :market, 7}}, 2000
  end

  test "missing family and stop do not consume pending messages", %{db: db} do
    assert {:error, %Error{code: :not_found}} = watch(db, :missing)
    {:ok, _} = watch(db, :fleet)
    :ok = DB.off_ready(db, :fleet)
    {:ok, _, _} = DB.send(db, {:actor, :fleet, 1}, :arrival)
    {:ok, _} = watch(db, :fleet)
    assert_receive {:ready, {:actor, :fleet, 1}}, 2000
  end
end
