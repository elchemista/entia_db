defmodule EntiaDB.SimulateTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "simulate.redb"), wal: true)
    on_exit(fn -> DB.close(db) end)

    for text <- [
          ~s|ATOMIC CREATE order(1) WITH status = "new", total = 10 CREATE order(2) WITH status = "new", total = 20 END|,
          ~s|DEFINE EVENT ship_order WITH id integer|,
          ~s|DEFINE RULE ship ON EVENT "ship_order" DO SET order($event.id).status TO "shipped" END|,
          ~s|DEFINE RULE log ON EVENT "ship_order" AFTER COMMIT DO CREATE log($event.id) END|
        ],
        do: {:ok, _, _} = DB.execute(db, text)

    {:ok, _, _} =
      DB.define_action(
        db,
        :close,
        ~s|ATOMIC SET $order.status TO "closed" RETURN $order.status END|
      )

    %{db: db}
  end

  test "SIMULATE DO returns every step and leaves nothing behind", %{db: db} do
    {:ok, sub} = DB.subscribe(db, {:type, :order})
    assert_receive {:snapshot, _, _, _}, 1_000
    {:ok, info} = DB.info(db)

    script = """
    SIMULATE DO
      UPDATE order SCAN WHERE total >= $min SET total = total + 5
      EMIT ship_order WITH id = 1
      EXECUTE close WITH order = order(2)
      GET order SCAN
      RETURN COUNT log SCAN
    END
    """

    assert {:ok, sim, revision} = DB.execute(db, script, min: 20)
    assert revision == info.revision
    assert [update, emit, close, get, log] = sim.steps
    assert [%{object: {:object, "order", 2}}] = update.changes
    assert [{:event, "ship_order", %{"id" => 1}}] = emit.events
    assert Enum.map(emit.fired, & &1.rule) == ["log", "ship"]
    assert close.result == "closed"
    assert [%{"status" => "shipped"}, %{"status" => "closed", "total" => 25}] = get.result
    assert log.result == 1 and sim.result == 1
    assert length(sim.changes) == 3

    assert {:ok, ^info} = DB.info(db)
    assert {:ok, [%{"status" => "new"}, %{"total" => 20}], _} = DB.execute(db, "GET order SCAN")
    refute_receive {:delta, _, _, _}, 100
    DB.unsubscribe(sub)
  end

  test "explain describes a sequence and lists schedules", %{db: db} do
    {:ok, plan} = DB.explain(db, "DO EMIT ship_order WITH id = 1 END")
    assert [%{rules: [_, _], failed: [], changes: changes}] = plan.steps

    assert %{fields: %{"status" => {"new", "shipped"}}} =
             Enum.find(changes, &(&1.action == :update))

    {:ok, plan} = DB.explain(db, "SCHEDULE ACTION close FOR order(1) AFTER 2 SECONDS")
    assert [%{action: "close", target: {:object, "order", 1}, after: 2000}] = plan.schedules
  end

  test "a failing step names itself", %{db: db} do
    assert {:error, %Error{code: :missing_field, message: "step 2: " <> _, position: {1, _}}} =
             DB.execute(db, "SIMULATE DO GET order(1) EMIT ship_order END")

    assert {:error, %Error{code: :syntax_error}} = DB.prepare(db, "SIMULATE DO GET order(1) END")
    assert {:ok, 2, _} = DB.execute(db, "RETURN COUNT order SCAN")
  end

  test "EXECUTE keeps its form without WITH", %{db: db} do
    order = DB.object(:order, 1)
    assert {:ok, %{params: %{"order" => :object}}, _} = DB.execute(db, "VALIDATE EXECUTE close")
    assert {:ok, %{result: "closed"}, _} = DB.execute(db, "simulate execute close;", order: order)
    assert {:ok, "closed", _} = DB.execute(db, "EXECUTE close", order: order)
    assert {:ok, "closed", _} = DB.execute(db, "EXECUTE close WITH order = order(2)")
    assert {:ok, "closed", _} = DB.execute(db, "EXECUTE close WITH order = $o", o: order)
    assert {:ok, "closed", _} = DB.execute(db, {:execute, :close, order: {:object, :order, 1}})
  end

  test "SHOW and declared events", %{db: db} do
    assert {:ok,
            [
              %{
                "name" => "ship_order",
                "fields" => %{"id" => "integer"},
                "rules" => ["log", "ship"]
              }
            ], _} =
             DB.execute(db, "SHOW EVENTS")

    assert {:ok, [%{"name" => "close", "params" => %{"order" => "object"}}], _} =
             DB.execute(db, "SHOW ACTIONS")

    assert {:error, %Error{code: :type_error}} = DB.emit(db, :ship_order, %{id: "1"})
    {:ok, _, _} = DB.execute(db, "DEFINE EVENTS STRICT")

    assert {:error, %Error{code: :unknown_event, message: message}} =
             DB.execute(db, "EMIT ship_oder WITH id = 1")

    assert message =~ "ship_order"
  end

  test "simulations and commits can run together", %{db: db} do
    {:ok, _, _} = DB.execute(db, "CREATE counter(1) WITH n = 0")

    1..400
    |> Task.async_stream(
      fn
        i when rem(i, 2) == 0 ->
          {:ok, _, _} = DB.execute(db, "INCREASE counter(1).n BY 1")

        _ ->
          {:ok, sim, _} =
            DB.execute(
              db,
              "SIMULATE DO RETURN counter(1).n INCREASE counter(1).n BY 7 RETURN counter(1).n END"
            )

          assert List.last(sim.steps).result == hd(sim.steps).result + 7
      end,
      max_concurrency: 16
    )
    |> Stream.run()

    assert {:ok, 200, _} = DB.execute(db, "RETURN counter(1).n")
  end

  test "a named fork lives across calls and ignores later commits", %{db: db} do
    assert {:ok, :ok, _} = DB.execute(db, "FORK trial")
    {:ok, _, _} = DB.execute(db, "IN FORK trial DO SET order(1).total TO 99 END")
    {:ok, _, _} = DB.execute(db, "DELETE order(2)")

    assert {:ok, %{result: [%{"total" => 99}, %{"id" => 2}], changes: [_]}, _} =
             DB.execute(db, "IN FORK trial DO GET order SCAN END")

    assert {:ok, [%{"id" => 1, "total" => 10}], _} = DB.execute(db, "GET order SCAN")
    assert {:ok, [%{"name" => "trial", "changed" => 1}], _} = DB.execute(db, "SHOW FORKS")
    assert {:ok, :ok, _} = DB.execute(db, "DROP FORK trial")

    assert {:error, %Error{code: :not_found}} =
             DB.execute(db, "IN FORK trial DO GET order SCAN END")
  end

  test "forks keep a consistent state while others write", %{db: db} do
    {:ok, _, _} =
      DB.execute(db, "ATOMIC CREATE acc(1) WITH n = 500 CREATE acc(2) WITH n = 500 END")

    move = "ATOMIC DECREASE acc(1).n BY 1 INCREASE acc(2).n BY 1 END"

    writers =
      for _ <- 1..4,
          do: Task.async(fn -> for _ <- 1..100, do: {:ok, _, _} = DB.execute(db, move) end)

    for i <- 1..100 do
      steps = String.duplicate("RETURN acc(1).n RETURN acc(2).n ", 10)
      {:ok, sim, _} = DB.execute(db, "SIMULATE DO #{steps} END")
      totals = sim.steps |> Enum.map(& &1.result) |> Enum.chunk_every(2)
      assert [[a, b]] = Enum.uniq(totals)
      assert a + b == 1000, "simulation #{i}"
    end

    Task.await_many(writers)
    assert {:ok, 100, _} = DB.execute(db, "RETURN acc(1).n")
  end
end
