defmodule EntiaDB.EventLifetimeTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Message, World}

  @moduletag :tmp_dir

  @definition """
  DEFINE WORLD scene BY map FOR marker SPATIAL USING x,y CELL 16 END
  DEFINE ACTOR signal STATE marker EPHEMERAL UNTIL EVENT "done" BY job END
  """
  @signal {:actor, :signal, 42}
  @marker {:object, "marker", 42}
  @row %{map: 3, x: -1, y: 1}
  @other {:actor, :signal, "42"}
  @device {:object, "device", 9}

  defp open(path) do
    {:ok, db} = DB.open(path, runtime: [workers: 2])
    on_exit(fn -> DB.close(db) end)
    db
  end

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "events.redb")
    db = open(path)
    {:ok, _, _} = DB.execute(db, @definition)

    {:ok, _} =
      DB.write(db, [{:put, @signal, @row}, {:put, @other, @row}, {:put, @device, %{n: 1}}])

    %{db: db, path: path}
  end

  test "one event removes only its typed actor, optional fields and related objects in one revision",
       %{db: db, path: path} do
    job = DB.object(:job, 42)
    {:ok, _} = DB.write(db, [{:put, job, %{}}])
    {:ok, _, _} = DB.ttl(db, job, until: {:event, :done, :job})
    {:ok, _, _} = DB.temporary(db, @device, :busy, true, until: {:event, "done", :job, 42})
    {:ok, _, _} = DB.temporary(db, @device, :pending, "yes", until: {:event, :done, :job, 42})
    :ok = DB.close(db)
    db = open(path)
    {:ok, _, _} = DB.execute(db, @definition)

    for {name, fields} <- [
          {:unrelated, %{job: 42}},
          {:done, %{id: 42}},
          {:done, %{job: nil}},
          {:done, %{job: 8}}
        ] do
      {:ok, _} = DB.emit(db, name, fields)
    end

    assert {:ok, _} = DB.get(db, @signal)
    assert {:ok, _} = DB.get(db, job)
    assert {:ok, %{"busy" => true}} = DB.get(db, @device)
    {:ok, world} = DB.world(db, :scene, 3)
    {:ok, cell} = DB.subscribe(db, World.cell(world, -1, 1))
    {:ok, device} = DB.subscribe(db, @device)
    {:ok, events} = DB.subscribe(db, {:events, "done"})
    assert {:ok, rev} = DB.emit(db, :done, job: 42)
    assert_receive {:delta, id, ^rev, [{:exit, @marker}]} when id == cell.id, 1000

    assert_receive {:delta, id, ^rev, [{:change, @device, _, ["busy", "pending"]}]}
                   when id == device.id,
                   1000

    assert_receive {:delta, id, ^rev, [{:event, "done", %{"job" => 42}}]} when id == events.id,
                   1000

    assert {:error, %Error{code: :not_found}} = DB.get(db, @signal)
    assert {:error, %Error{code: :not_found}} = DB.get(db, job)
    assert {:ok, %{"map" => 3}} = DB.get(db, @other)
    assert {:ok, [object]} = DB.members(db, world)
    assert object == DB.object(:marker, "42")
    assert {:ok, _} = DB.emit(db, :done, job: 42)
    :ok = DB.close(db)
    db = open(path)
    assert {:error, %Error{code: :not_found}} = DB.claim(db, @signal)
    assert {:error, %Error{code: :not_found}} = DB.send(db, @signal, :work)
    assert DB.get(db, @device) == {:ok, %{"n" => 1}}
  end

  test "a rule can trigger expiry and its deletion can trigger a second rule, including SIMULATE",
       %{db: db} do
    {:ok, _, _} =
      DB.execute(
        db,
        ~s|DEFINE RULE complete ON device WHEN $self.n = 0 DO EMIT "done" WITH job = 42 END|
      )

    {:ok, _, _} =
      DB.execute(
        db,
        ~s|DEFINE RULE finish ON marker DELETE DO SET device(9).last TO $self.id END|
      )

    assert {:ok, %{changes: changes, fired: rules}, _} =
             DB.execute(db, "SIMULATE SET device(9).n TO 0")

    assert length(changes) == 2
    assert Enum.map(rules, & &1.rule) == ["complete", "finish"]
    assert {:ok, _} = DB.get(db, @signal)
    {:ok, _, _} = DB.execute(db, "SET device(9).n TO 0")
    assert DB.get(db, @device) == {:ok, %{"n" => 0, "last" => 42}}
    assert {:error, %Error{code: :not_found}} = DB.claim(db, @signal)
  end

  test "lease conflicts roll back the event, field removal and unrelated writes", %{db: db} do
    {:ok, _, _} = DB.temporary(db, @device, :busy, true, until: {:event, :done, :job, 42})
    {:ok, signal} = DB.claim(db, @signal)
    {:ok, device} = DB.claim(db, @device)
    {:ok, %{revision: before}} = DB.info(db)
    ops = [{:patch, @other, %{x: 22}}, {:emit, :done, %{job: 42}}]
    assert {:error, %Error{code: :lease_busy}} = DB.write(signal, ops)
    assert {:ok, %{revision: ^before}} = DB.info(db)
    assert {:ok, %{"x" => -1}} = DB.get(db, @other)
    assert {:ok, _} = DB.get(db, @signal)
    assert {:ok, %{"busy" => true}} = DB.get(db, @device)
    assert {:ok, _} = DB.write([signal, device], ops)
    assert is_nil(DB.lease_owner(db, @signal))
    assert DB.get(db, @device) == {:ok, %{"n" => 1}}
    assert {:error, %Error{code: :lease_expired}} = DB.write(signal, [{:put, @signal, @row}])
  end

  test "a handler ends its own actor and retires mail in the acknowledgment commit", %{db: db} do
    {:ok, _, _} =
      DB.on_message(db, {:actor, :signal}, :close, ~s|EMIT "done" WITH job = $actor_key|)

    {:ok, _} = DB.write(db, [{:send, @signal, :close, %{}}, {:send, @signal, :later, %{}}])
    {:ok, _} = DB.claim(db, @signal)
    assert_receive {:entia_db, %Message{name: "close"} = message}, 1000
    assert {:ok, _, _} = DB.handle(message)
    assert {:error, %Error{code: :not_found}} = DB.claim(db, @signal)
    assert {:ok, %{leases: 0, queued_messages: 0}} = DB.metrics(db)
    assert {:ok, _} = DB.write(db, [{:put, @signal, @row}, {:send, @signal, :new, %{}}])
    {:ok, _} = DB.claim(db, @signal)
    assert_receive {:entia_db, %Message{name: name}}, 1000
    assert name == "new"
  end

  test "changing a value or its deadline detaches old event filters", %{db: db, path: path} do
    {:ok, _, _} = DB.temporary(db, @device, :a, 5, until: {:event, :old, :id})
    {:ok, _, _} = DB.temporary(db, @device, :a, 5, until: {:event, :new, :id})
    {:ok, _, _} = DB.temporary(db, @device, :b, 5, until: {:event, :old, :id})
    {:ok, _, _} = DB.temporary(db, @device, :c, 5, until: {:event, :old, :id})
    {:ok, _, _} = DB.temporary(db, @device, :c, 5, 60_000)
    {:ok, _, _} = DB.ttl(db, @device, until: {:event, :old, :id})
    {:ok, _, _} = DB.ttl(db, @device, nil)
    {:ok, _} = DB.write(db, [{:patch, @device, %{b: 6}}, {:emit, "old", %{id: 9}}])
    assert {:ok, %{"a" => 5, "b" => 6, "c" => 5}} = DB.get(db, @device)
    :ok = DB.close(db)
    db = open(path)
    {:ok, _, _} = DB.execute(db, ~s|EMIT "new" WITH id = 9|)
    {:ok, _} = DB.emit(db, :old, id: 9)
    assert DB.get(db, @device) == {:ok, %{"n" => 1, "b" => 6, "c" => 5}}
  end

  test "a rejected cascade preserves actor, mail and filters", %{db: db} do
    {:ok, _, _} = DB.execute(db, ~s|DEFINE RULE guard ON marker DELETE DO REQUIRE false END|)
    {:ok, _, _} = DB.send(db, @signal, :later)
    {:ok, _, _} = DB.temporary(db, @device, :busy, true, until: {:event, :done, :job, 42})
    assert {:error, %Error{code: :requirement_failed}} = DB.emit(db, :done, job: 42)
    assert {:ok, %{queued_messages: 1}} = DB.metrics(db)
    assert {:ok, _} = DB.get(db, @signal)
    assert {:ok, %{"busy" => true}} = DB.get(db, @device)
    {:ok, _, _} = DB.execute(db, "DROP RULE guard")
    assert {:ok, _} = DB.emit(db, :done, job: 42)
    assert {:ok, %{queued_messages: 0}} = DB.metrics(db)
    assert DB.get(db, @device) == {:ok, %{"n" => 1}}
  end

  test "invalid or unkeyed declarations and invalid selectors are rejected", %{db: db} do
    for declaration <- [
          ~s|DEFINE ACTOR x STATE x EPHEMERAL UNTIL EVENT "done" END|,
          ~s|DEFINE ACTOR x STATE x EPHEMERAL UNTIL EVENT "" BY job END|,
          ~s|DEFINE ACTOR x EPHEMERAL UNTIL EVENT "done" BY job END|
        ] do
      assert {:error, _} = DB.execute(db, declaration)
    end

    for selector <- [{:event, :done}, {:event, :done, :job, nil}, {:event, :done, :job, 5.2}] do
      assert {:error, _} = DB.temporary(db, @device, :busy, true, until: selector)
    end

    assert DB.get(db, @device) == {:ok, %{"n" => 1}}
  end
end
