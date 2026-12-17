defmodule EntiaDB.LifetimeTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Message, World}

  @moduletag :tmp_dir
  @definition """
  DEFINE WORLD space BY scope FOR beacon SPATIAL USING x, y CELL 10 END
  DEFINE ACTOR signal STATE beacon EPHEMERAL 1 MINUTES END
  """
  @actor {:actor, :signal, 7}
  @state {:object, "beacon", 7}
  @row %{scope: 3, x: -1, y: 1, power: 12}

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "lifetime.redb")
    db = open(path)
    {:ok, _, _} = DB.execute(db, @definition)
    %{db: db, path: path}
  end

  defp open(path) do
    {:ok, db} = DB.open(path, runtime: [workers: 3])
    on_exit(fn -> DB.close(db) end)
    db
  end

  @tag :crash
  test "a VM exit invalidates PIDs while live mail survives and expired mail disappears", %{
    tmp_dir: dir
  } do
    path = Path.join(dir, "restart.redb")
    paths = Path.wildcard(Path.join(Mix.Project.build_path(), "lib/*/ebin"))
    args = Enum.flat_map(paths, &["-pa", &1])

    child = ~S"""
    alias EntiaDB, as: DB
    {:ok, _} = Application.ensure_all_started(:entia_db)
    {:ok, db} = DB.open(hd(System.argv()))
    {:ok, _, _} = DB.execute(db, "DEFINE ACTOR short STATE trace EPHEMERAL 100 MILLISECONDS END DEFINE ACTOR stable STATE record END")
    short = {:actor, :short, 1}
    stable = {:actor, :stable, 1}
    {:ok, _} = DB.write(db, [
      {:put, short, %{n: 7}},
      {:send, short, :forgotten, %{}},
      {:put, stable, %{reply: DB.pid(self())}},
      {:send, stable, :survived, %{}}
    ])
    {:ok, _, _} = DB.temporary(db, stable, :transient, "remove", 100)
    System.halt(0)
    """

    assert {_, 0} = System.cmd("elixir", args ++ ["-e", child, "--", path])
    # Entrambe le scadenze devono trascorrere con il database chiuso.
    ref = make_ref()
    Process.send_after(self(), ref, 110)
    assert_receive ^ref, 2000

    db = open(path)
    assert {:error, %Error{code: :not_found}} = DB.claim(db, {:actor, :short, 1})
    stable = {:actor, :stable, 1}
    assert {:ok, row} = DB.get(db, stable)
    refute Map.has_key?(row, "transient")
    assert {:error, :stale_pid} = DB.decode_pid(Map.fetch!(row, "reply"))
    assert {:ok, %{queued_messages: 1}} = DB.metrics(db)
    {:ok, _} = DB.claim(db, stable)
    assert_receive {:entia_db, %Message{name: "survived"}}, 2000
  end

  test "PID references in messages and objects survive a database reopen in one application", %{
    db: db,
    path: path
  } do
    me = self()
    data = DB.encode_pid(me)
    assert {:ok, ^me} = DB.decode_pid(data)
    assert {:ok, ^me} = DB.decode_pid(DB.pid(me))
    assert {:error, _} = DB.decode_pid(:erlang.term_to_binary(me))
    assert {:error, _} = DB.decode_pid(<<data::binary, 0>>)
    assert {:error, _} = DB.decode_pid(<<"EP", 1, 0::128, 131, 80, 255::32>>)
    assert {:error, _} = DB.decode_pid(binary_part(data, 0, byte_size(data) - 1))
    assert {:error, _} = DB.decode_pid(nil)
    row = Map.put(@row, :owner, DB.pid(me))
    {:ok, _} = DB.write(db, [{:put, @state, row}, {:send, @actor, :ask, %{from: DB.pid(me)}}])
    :ok = DB.close(db)
    db = open(path)
    {:ok, %{"owner" => ^data}} = DB.get(db, @state)
    {:ok, _} = DB.claim(db, @actor)
    assert_receive {:entia_db, %Message{payload: %{"from" => token}}}, 2000
    assert {:ok, ^me} = DB.decode_pid(token)
  end

  test "renewal preserves monitoring and both forms of the address find the next owner", %{db: db} do
    assert DB.lease_owner(db, @actor) == nil
    {:ok, _} = DB.write(db, [{:put, @state, @row}])
    {:ok, address} = DB.owner(db, @state)
    me = self()
    {:ok, _} = DB.on_ready(db, :signal, &send(me, {:ready, &1}))

    owner =
      start_supervised!(
        {Task,
         fn ->
           receive do
             :finish -> :ok
           end
         end}
      )

    ref = Process.monitor(owner)
    token = DB.encode_pid(owner)
    {:ok, lease} = DB.claim(db, @actor, owner)
    {:ok, ^lease} = DB.renew(lease)
    assert DB.lease_owner(db, address) == owner
    {:ok, _, _} = DB.send(db, address, :work)
    send(owner, :finish)
    assert_receive {:DOWN, ^ref, :process, ^owner, :normal}, 2000
    assert_receive {:ready, @actor}, 2000
    assert {:error, :stale_pid} = DB.decode_pid(token)
    {:ok, next} = DB.claim(db, address)
    assert DB.lease_owner(db, @actor) == me
    assert {:error, %Error{code: :lease_expired}} = DB.release(lease)
    assert DB.lease_owner(db, address) == me
    :ok = DB.release(next)
    assert is_nil(DB.lease_owner(db, address))
  end

  test "declaration creates a persistent deadline without subscriptions or an explicit TTL", %{
    db: db,
    path: path
  } do
    {:ok, _, _} = DB.execute(db, "DEFINE ACTOR burst STATE flash EPHEMERAL 180 MILLISECONDS END")
    {:ok, _, _} = DB.execute(db, "CREATE flash(1) WITH power = 2")
    {:ok, _, _} = DB.send(db, {:actor, :burst, 1}, :late, %{}, after: 500)
    :ok = DB.close(db)
    db = open(path)
    {:ok, sub} = DB.subscribe(db, DB.object(:flash, 1))
    assert_receive {:snapshot, id, _, [_]} when id == sub.id
    assert_receive {:delta, id, _, [{:exit, _}]} when id == sub.id, 2000
    assert {:error, %Error{code: :not_found}} = DB.claim(db, {:actor, :burst, 1})
    {:ok, _, _} = DB.execute(db, "CREATE flash(2) WITH power = 3")
    {:ok, sub} = DB.subscribe(db, DB.object(:flash, 2))
    assert_receive {:delta, id, _, [{:exit, _}]} when id == sub.id, 2000
  end

  test "expiry removes membership and mail, fences the owner and permits a fresh incarnation", %{
    db: db,
    path: path
  } do
    assert {:error, %Error{code: :not_found}} = DB.claim(db, @actor)
    assert {:error, %Error{code: :not_found}} = DB.send(db, @actor, :before)
    {:ok, world} = DB.world(db, :space, 3)

    {:ok, _} =
      DB.write(db, [
        {:put, @state, @row},
        {:send, @actor, :work, %{}},
        {:send, @actor, :later, %{}}
      ])

    {:ok, sub} = DB.subscribe(db, World.cell(world, -1, 1))
    assert_receive {:snapshot, id, _, [{@state, _}]} when id == sub.id
    {:ok, lease} = DB.claim(db, @actor)
    assert_receive {:entia_db, %Message{name: "work"} = old}, 2000
    assert {:error, %Error{code: :lease_busy}} = DB.ttl(db, @state, 900)
    assert {:error, %Error{code: :invalid_param}} = DB.ttl(lease, @actor, nil)
    {:ok, _, _} = DB.ttl(lease, @actor, 150)
    {:ok, _} = DB.write(lease, [{:patch, @state, %{power: 1}}])
    assert_receive {:delta, id, _, [{:exit, @state}]} when id == sub.id, 2000
    assert {:ok, []} = DB.members(db, world)
    assert is_nil(DB.lease_owner(db, @actor))
    assert {:error, %Error{code: :lease_expired}} = DB.ack(old)
    assert {:error, %Error{code: :not_found}} = DB.send(db, @actor, :after)
    :ok = DB.close(db)
    db = open(path)
    assert {:error, %Error{code: :not_found}} = DB.claim(db, @actor)
    {:ok, _} = DB.write(db, [{:put, @state, @row}, {:send, @actor, :fresh, %{}}])
    {:ok, _} = DB.claim(db, @actor)
    assert_receive {:entia_db, %Message{name: name}}, 2000
    assert name == "fresh"
  end

  test "the actor address resolves to one object for both reads and batch mutations", %{db: db} do
    {:ok, _} = DB.write(db, [{:expect, @actor, nil}, {:put, @actor, @row}])
    assert {:ok, %{"power" => 12}} = DB.get(db, @state)
    assert {:error, %Error{code: :revision_conflict}} = DB.write(db, [{:expect, @actor, nil}])
    {:ok, lease} = DB.claim(db, @actor)
    {:ok, _} = DB.write(lease, [{:patch, @actor, %{power: 11}}])
    assert {:ok, %{"power" => 11}} = DB.get(db, @actor, fields: [:power])
    assert DB.get(db, @actor) == DB.get(db, @state)
    assert DB.get(db, {:actor, "signal", 7}) == DB.get(db, @state)
    assert {:ok, ref} = DB.get(db, @actor, ref: true)
    assert {:ok, 11} = DB.Ref.fetch(ref, :power)
    {:ok, _} = DB.write(lease, [{:delete, @actor}])
    assert {:error, %Error{code: :not_found}} = DB.get(db, @state)
  end

  test "manual removal clears pending mail and releases the actor lease", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, @state, @row}, {:send, @actor, :old, %{}}])
    {:ok, lease} = DB.claim(db, @actor)
    assert_receive {:entia_db, %Message{name: "old"}}, 2000
    {:ok, _} = DB.write(lease, [{:delete, @state}])
    assert {:error, %Error{code: :not_found}} = DB.claim(db, @actor)
    {:ok, _} = DB.write(db, [{:put, @state, @row}, {:send, @actor, :new, %{}}])
    assert {:error, %Error{code: :lease_expired}} = DB.write(lease, [{:delete, @state}])
    {:ok, _} = DB.claim(db, @actor)
    assert_receive {:entia_db, %Message{name: name}}, 2000
    assert name == "new"
  end

  test "temporary fields and numeric clocks respect ownership and survive reopening", %{
    db: db,
    path: path
  } do
    {:ok, _} = DB.write(db, [{:put, @state, @row}])
    {:ok, lease} = DB.claim(db, @actor)
    assert {:error, %Error{code: :lease_busy}} = DB.temporary(db, @state, :note, 2, 20)

    assert {:error, %Error{code: :lease_busy}} =
             DB.temporal(db, @actor, :power, initial: 12, rate: 1)

    {:ok, _, _} =
      DB.temporal(lease, @actor, :power,
        initial: 0,
        rate: 2,
        max: 10,
        start_at: System.system_time(:millisecond) - 10_000
      )

    {:ok, _, _} = DB.temporary(lease, @actor, :note, "saved", 100)
    {:ok, _} = DB.write(lease, [{:patch, @state, %{note: "permanent"}}])
    {:ok, _, _} = DB.temporary(lease, @actor, :reply, DB.pid(self()), 350)
    {:ok, _, _} = DB.temporary(lease, @actor, :reply, DB.pid(self()), 250)
    :ok = DB.close(db)
    db = open(path)
    {:ok, sub} = DB.subscribe(db, @state)
    assert_receive {:snapshot, id, _, [{@state, %{"reply" => token}}]} when id == sub.id
    assert DB.decode_pid(token) == {:ok, self()}
    assert_receive {:delta, id, _, [{:change, @state, _, ["reply"]}]} when id == sub.id, 2000
    assert {:ok, row} = DB.get(db, @state)
    assert row["power"] == 10
    assert row["note"] == "permanent"
    refute Map.has_key?(row, "reply")
  end

  test "temporary fields cannot invalidate a schema or a world key", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, @state, @row}])
    {:ok, _, _} = DB.define_object(db, :beacon, power: :number)
    assert {:error, %Error{code: :invalid_param}} = DB.temporary(db, @actor, :power, 0, 100)
    assert {:error, %Error{code: :invalid_param}} = DB.temporary(db, @actor, :scope, 1, 100)
    {:ok, _, _} = DB.temporary(db, @actor, :code, 9, 60_000)
    assert {:error, _} = DB.define_object(db, :beacon, code: :number)
    assert {:error, _} = DB.execute(db, "DEFINE WORLD other BY code FOR beacon END")
    assert {:error, _} = DB.execute(db, "DEFINE GROUP tags BY code FOR beacon")
    assert {:ok, %{"power" => 12, "scope" => 3}} = DB.get(db, @state)
  end

  test "actor handlers use the persisted STATE and trusted key", %{db: db, path: path} do
    {:ok, _, _} = DB.on_message(db, :signal, :use, "ATOMIC RETURN 999 END")

    {:ok, _, _} =
      DB.on_message(
        db,
        {:actor, :signal},
        :use,
        "ATOMIC DECREASE $self.power BY $amount SET $self.seen TO $actor_key RETURN $self.power END"
      )

    {:ok, _} =
      DB.write(db, [{:put, @state, @row}, {:send, @actor, :use, %{amount: 3, actor_key: 99}}])

    :ok = DB.close(db)
    db = open(path)
    {:ok, _} = DB.claim(db, @actor)
    assert_receive {:entia_db, %Message{} = msg}, 2000
    assert {:ok, 9, _} = DB.handle(msg)
    assert {:error, _} = DB.handle(msg)
    {:ok, _, _} = DB.send(db, @actor, :next)
    assert_receive {:entia_db, %Message{} = next}, 2000
    assert {:ok, _, _} = DB.ack(next, update: %{done: true})
    assert {:ok, %{"power" => 9, "seen" => 7, "done" => true}} = DB.get(db, @state)
  end

  test "invalid lifetimes and ambiguous state fail without changing existing records", %{db: db} do
    for declaration <- [
          "DEFINE ACTOR none EPHEMERAL 2 SECONDS END",
          "DEFINE ACTOR many STATE a,b EPHEMERAL 2 SECONDS END",
          "DEFINE ACTOR bad STATE a EPHEMERAL 0 SECONDS END",
          "DEFINE ACTOR bad STATE a EPHEMERAL 3 SECONDS MAILBOX MEMORY END",
          "DEFINE ACTOR bad STATE a EPHEMERAL 999999999999999999 MINUTES END"
        ] do
      assert {:error, _} = DB.execute(db, declaration)
    end

    {:ok, _} = DB.write(db, [{:put, @state, @row}])
    assert {:ok, _, _} = DB.execute(db, @definition)
    assert {:error, _} = DB.execute(db, "DEFINE ACTOR signal STATE beacon END")
    {:ok, _, _} = DB.execute(db, "DEFINE ACTOR nested STATE a,b END")
    assert {:error, _} = DB.temporary(db, {:actor, :nested, 7}, :x, 1, 100)
    assert {:error, _} = DB.on_message(db, {:actor, :missing}, :test, "ATOMIC RETURN 1 END")
  end
end
