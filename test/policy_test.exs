defmodule EntiaDB.PolicyTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.{Cache, Error}

  @moduletag :tmp_dir

  defp open(path) do
    {:ok, db} = DB.open(path, persistent_history: true)
    on_exit(fn -> DB.close(db) end)
    db
  end

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "policy.redb")
    %{path: path, db: open(path)}
  end

  defp fleet(n), do: DB.object(:fleet, n)
  defp present(n), do: DB.object(:presence, n)

  @plan """
  -- explicit families apply to any key
  DEFINE TYPE fleet PERSIST DURABLE;
  DEFINE TYPE presence PERSIST MEMORY
  DEFINE TYPE ship PERSIST BUFFERED 60000 MS
  DEFINE GROUP fleet PERSIST BUFFERED 30000 MS OVERRIDE
  DEFINE GROUP payments PERSIST DURABLE
  """

  test "the boot plan is atomic, repeatable, scoped to explicit groups and shared with the Elixir API",
       %{db: db, path: path} do
    assert {:ok, :ok, rev} = DB.execute(db, @plan)
    assert {:ok, :ok, ^rev} = DB.execute(db, @plan)
    assert {:ok, :ok, ^rev} = DB.persistence(db, {:group, :payments}, :durable)

    assert {:ok, :ok, ^rev} =
             DB.persistence(db, {:group, :fleet}, {:buffered, 30_000}, mode: :override)

    {:ok, _, _} = DB.group(db, :payments, type: :fleet, where: {:gt, :n, 0})

    assert {:ok, nil, _} =
             DB.execute(db, """
             ATOMIC
               CREATE fleet(1) WITH n = 1
               JOIN fleet(1) TO group fleet(123)
               CREATE fleet(2) WITH n = 1
               JOIN fleet(2) TO group fleet(456)
             END
             """)

    assert {:ok, %{buffered_objects: 2}} = DB.metrics(db)
    assert {:ok, {:buffered, 30_000}} = DB.persistence(db, fleet(1))
    {:ok, _, _} = DB.execute(db, "JOIN fleet(1) TO group payments(10)")
    assert {:ok, %{buffered_objects: 0}} = DB.metrics(db)
    assert {:ok, :durable} = DB.persistence(db, fleet(1))
    :ok = DB.close(db)
    db = open(path)
    assert {:ok, :durable} = DB.persistence(db, fleet(1))
    assert {:ok, {:buffered, 30_000}} = DB.persistence(db, fleet(2))
    {:ok, _, _} = DB.execute(db, "LEAVE fleet(2) FROM group fleet(456)")
    assert {:ok, :durable} = DB.persistence(db, fleet(2))
  end

  test "FORCE removes persisted copies without rewriting the live view or object versions", %{
    db: db,
    path: path
  } do
    {:ok, _, rev} =
      DB.execute(db, "ATOMIC CREATE fleet(1) WITH n = 5 JOIN fleet(1) TO group ships(27) END")

    {:ok, view} = DB.cache(db, {:type, :fleet})

    assert {:error, %Error{code: :invalid_param, message: message}} =
             DB.execute(db, """
             DEFINE TYPE fleet PERSIST BUFFERED 20 MS
             DEFINE GROUP ships PERSIST MEMORY OVERRIDE
             """)

    assert message =~ "FORCE"
    assert {:ok, %{revision: ^rev}} = DB.info(db)
    assert {:ok, :durable} = DB.persistence(db, fleet(1))
    assert {:ok, :ok, _} = DB.execute(db, "define group ships persist memory override force")
    assert {:ok, :memory} = DB.persistence(db, fleet(1))
    assert {:ok, [{1, ^rev, %{"n" => 5}}], _} = DB.fetch(db, [fleet(1)])
    assert {:ok, %{"n" => 5}} = Cache.get(view, fleet(1))
    {:ok, _, _} = DB.execute(db, "SET fleet(1).n TO 7")
    {:ok, _} = Cache.sync(view)
    assert {:ok, %{"n" => 7}} = Cache.get(view, fleet(1))
    :ok = DB.close(db)
    db = open(path)
    assert {:ok, [nil], _} = DB.fetch(db, [fleet(1)])
    assert {:ok, %{history_count: 0}} = DB.info(db)
  end

  test "changing policy migrates existing rows and flushes pending state", %{db: db, path: path} do
    {:ok, :ok, _} = DB.persistence(db, :fleet, :memory)
    {:ok, _, _} = DB.execute(db, "CREATE fleet(1) WITH n = 1")
    {:ok, :ok, _} = DB.execute(db, "DEFINE TYPE fleet PERSIST BUFFERED 60000 MS")
    {:ok, _} = DB.write(db, [{:patch, fleet(1), %{"n" => 4}}])
    assert {:ok, %{buffered_objects: 1}} = DB.metrics(db)
    {:ok, :ok, _} = DB.execute(db, "DEFINE TYPE fleet PERSIST DURABLE")
    assert {:ok, %{buffered_objects: 0}} = DB.metrics(db)
    :ok = DB.close(db)
    db = open(path)
    assert {:ok, %{"n" => 4}} = DB.get(db, fleet(1))
    assert {:error, %Error{code: :invalid_param}} = DB.persistence(db, :fleet, :memory)
    assert {:ok, :ok, _} = DB.persistence(db, :fleet, :memory, force: true)
    :ok = DB.close(db)
    assert {:ok, [nil], _} = DB.fetch(open(path), [fleet(1)])
  end

  test "membership moves objects on and off disk and survives backup", %{db: db, path: path} do
    {:ok, _, _} =
      DB.execute(db, """
      DEFINE TYPE presence PERSIST MEMORY
      DEFINE GROUP keep PERSIST DURABLE
      DEFINE GROUP temporary PERSIST MEMORY OVERRIDE
      """)

    {:ok, _, _} = DB.execute(db, "CREATE presence(1) WITH n = 1")
    {:ok, _, _} = DB.execute(db, "JOIN presence(1) TO group keep(7)")
    {:ok, _, _} = DB.execute(db, "CREATE fleet(1) WITH n = 2")
    {:ok, _, _} = DB.execute(db, "JOIN fleet(1) TO group temporary(3)")
    assert {:ok, %{"n" => 2}} = DB.get(db, fleet(1))

    assert {:ok, _} = DB.backup(db, path <> ".backup")
    assert {:ok, copy} = DB.restore(path <> ".backup", path <> ".copy")
    on_exit(fn -> DB.close(copy) end)
    assert {:ok, :durable} = DB.persistence(copy, present(1))
    assert {:ok, [nil], _} = DB.fetch(copy, [fleet(1)])

    :ok = DB.close(db)
    db = open(path)
    assert {:ok, [{1, _, %{"n" => 1}}, nil], _} = DB.fetch(db, [present(1), fleet(1)])
    {:ok, _, _} = DB.execute(db, "LEAVE presence(1) FROM group keep(7)")
    assert {:ok, :memory} = DB.persistence(db, present(1))
    :ok = DB.close(db)
    assert {:ok, [nil], _} = DB.fetch(open(path), [present(1)])
  end

  test "unrelated FORCE cannot authorize data loss and active timers require durable objects",
       %{db: db} do
    {:ok, _, _} = DB.execute(db, "DEFINE GROUP temporary PERSIST MEMORY OVERRIDE")
    {:ok, _, _} = DB.execute(db, "CREATE fleet(1) WITH n = 1")

    assert {:error, %Error{code: :invalid_param}} =
             DB.execute(db, """
             DEFINE TYPE fleet PERSIST MEMORY
             DEFINE GROUP other PERSIST MEMORY OVERRIDE FORCE
             """)

    {:ok, :ok, rev} = DB.ttl(db, fleet(1), 60_000)

    for action <- [
          "DEFINE TYPE fleet PERSIST MEMORY FORCE",
          "SIMULATE JOIN fleet(1) TO group temporary(1)",
          "JOIN fleet(1) TO group temporary(1)"
        ] do
      assert {:error, %Error{code: :mixed_persistence}} = DB.execute(db, action)
    end

    assert {:ok, %{revision: ^rev}} = DB.info(db)
    assert {:ok, :durable} = DB.persistence(db, fleet(1))
  end

  test "rule effects participate in the originating action's durability", %{db: db, path: path} do
    {:ok, _, _} = DB.execute(db, @plan)

    {:ok, _, _} =
      DB.execute(db, """
      DEFINE RULE online ON fleet CREATE DO
        CREATE presence($self.id) WITH n = $self.n
      END
      """)

    {:ok, _, rev} = DB.execute(db, "CREATE fleet(1) WITH n = 1")
    {:ok, _, _} = DB.execute(db, "ATOMIC RELAXED CREATE fleet(2) WITH n = 2 END")
    assert {:ok, %{"n" => 2}} = DB.get(db, present(2))
    :ok = DB.close(db)
    # MEMORY rows stay off disk even when a rule creates them in a durable commit.
    db = open(path)
    assert {:ok, [nil, nil], _} = DB.fetch(db, [present(1), present(2)])
    assert {:ok, [{1, ^rev, _}], _} = DB.fetch(db, [fleet(1)])
  end

  test "AST selects the commit mode and MEMORY stays off disk in both", %{db: db, path: path} do
    {:ok, _, _} = DB.execute(db, @plan)

    for {mode, n} <- [strongest: 1, relaxed: 2] do
      statements = [{:create, DB.object(:ship, n)}, {:create, present(n)}]
      assert {:ok, nil, _} = DB.execute(db, {:atomic, mode, statements})
    end

    assert {:ok, %{buffered_objects: 2}} = DB.metrics(db)
    :ok = DB.close(db)
    db = open(path)
    assert {:ok, [nil, nil], _} = DB.fetch(db, :presence, [1, 2])
    assert {:ok, [{1, _, _}, {2, _, _}], _} = DB.fetch(db, :ship, [1, 2])
  end

  test "write arms the buffered flush timer without a subsequent action", %{db: db} do
    {:ok, _, _} = DB.persistence(db, :fleet, {:buffered, 25})
    {:ok, _} = DB.write(db, [{:put, fleet(1), %{"n" => 1}}])

    assert Enum.reduce_while(1..100, false, fn _, _ ->
             Process.sleep(10)

             case DB.metrics(db) do
               {:ok, %{buffered_objects: 0}} -> {:halt, true}
               {:ok, %{buffered_objects: 1}} -> {:cont, false}
             end
           end)
  end

  test "ordinary, prepared relaxed, and explicit strongest commands retain one revision each", %{
    db: db,
    path: path
  } do
    {:ok, _, _} = DB.execute(db, @plan)

    {:ok, plan} =
      DB.prepare(
        db,
        "ATOMIC RELAXED CREATE fleet(1) WITH n = 1 CREATE presence(1) WITH n = 1 END"
      )

    {:ok, nil, a} = DB.execute(db, plan)

    {:ok, nil, b} =
      DB.execute(
        db,
        "ATOMIC STRONGEST CREATE fleet(2) WITH n = 1 CREATE presence(2) WITH n = 1 END"
      )

    assert b == a + 1
    ops = fn i -> [{:put, fleet(i), %{"n" => i}}, {:put, present(i), %{"n" => i}}] end
    {:ok, _} = DB.write(db, ops.(3), atomic: false)
    {:ok, _} = DB.write(db, ops.(4))

    assert {:error, %Error{code: :requirement_failed}} =
             DB.execute(db, "ATOMIC RELAXED DELETE fleet(1) REQUIRE false END")

    assert {:ok, _} = DB.get(db, present(1))
    :ok = DB.close(db)
    db = open(path)
    assert {:ok, [nil, nil, nil, nil], _} = DB.fetch(db, :presence, [1, 2, 3, 4])

    assert {:ok, [{1, ^a, _}, {2, ^b, _}, {3, _, _}, {4, _, _}], _} =
             DB.fetch(db, :fleet, [1, 2, 3, 4])
  end

  test "invalid declarations never install a prefix or accept dynamic groups", %{db: db} do
    {:ok, %{revision: revision}} = DB.info(db)

    for bad <- [
          "TYPE a PERSIST BUFFERED 0 MS",
          "TYPE a PERSIST BUFFERED 33",
          "TYPE a PERSIST BUFFERED 4294967296 MS",
          "TYPE a PERSIST MEMORY OVERRIDE",
          "GROUP fleet(5) PERSIST DURABLE",
          "GROUP safe FOR fleet WHERE n = 1 PERSIST DURABLE",
          "GROUP safe PERSIST DURABLE FORCE",
          "GROUP x PERSIST MEMORY AT",
          "TYPE fleet PERSIST DURABLE"
        ] do
      assert {:error, %Error{}} =
               DB.execute(db, "DEFINE TYPE fleet PERSIST MEMORY\nDEFINE " <> bad)

      assert {:ok, %{revision: ^revision}} = DB.info(db)
    end

    assert {:error, %Error{}} = DB.persistence(db, {:group, :ships}, :durable, mode: :other)
    assert {:error, %Error{}} = DB.persistence(db, :fleet, :durable, mode: :override)
    assert {:error, %Error{}} = DB.write(db, [], atomic: :no)
    assert {:error, %Error{}} = DB.execute(db, "CREATE fleet(2) WITH n = 2 PERSIST MEMORY")
    {:ok, _, _} = DB.execute(db, "CREATE fleet(2) WITH n = 2")
    assert {:ok, :durable} = DB.persistence(db, fleet(2))
  end
end
