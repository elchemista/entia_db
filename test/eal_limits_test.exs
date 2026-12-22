defmodule EntiaDB.EalLimitsTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "eal.redb"))
    on_exit(fn -> DB.close(db) end)
    %{db: db}
  end

  test "deep actions return an error instead of exhausting the native stack", %{db: db} do
    chain = &("RETURN " <> String.duplicate("1 + ", &1) <> "1")
    assert {:ok, 257, _} = DB.execute(db, chain.(256))

    for n <- [257, 10_000],
        do: assert({:error, %Error{code: :limit_exceeded}} = DB.execute(db, chain.(n)))

    # The deepest accepted shape: parentheses around the longest chain.
    inner = String.duplicate("(", 30) <> "1" <> String.duplicate(" + 1", 256)
    assert {:ok, 257, _} = DB.execute(db, "RETURN " <> inner <> String.duplicate(")", 30))

    # AND and OR chains are balanced, so generated filters can be long.
    any = "RETURN " <> Enum.map_join(1..3_000, " OR ", &"$n = #{&1}")
    assert {:ok, true, _} = DB.execute(db, any, n: 3_000)
    assert {:ok, false, _} = DB.execute(db, any, n: 0)

    loops = fn n, body ->
      Enum.map_join(1..n, " ", &"FOR EACH $v#{&1} IN GROUP g(1) DO") <>
        " #{body} " <> String.duplicate("END ", n)
    end

    {:ok, _, _} = DB.execute(db, "ATOMIC CREATE t(1) WITH n = 0 JOIN t(1) TO GROUP g(1) END")
    sum = "1" <> String.duplicate(" + 1", 256)
    assert {:ok, _, _} = DB.execute(db, loops.(30, "SET t(1).n TO #{sum}"))
    assert {:ok, %{"n" => 257}} = DB.get(db, {:object, "t", 1})
    assert {:error, %Error{code: :limit_exceeded}} = DB.execute(db, loops.(1500, "DELETE t(1)"))
  end

  test "MIN and MAX skip NULL and booleans", %{db: db} do
    for {v, i} <- Enum.with_index([nil, true, 5, 3]) do
      {:ok, _, _} =
        DB.execute(db, "ATOMIC CREATE t($i) WITH v = $v JOIN t($i) TO GROUP g(1) END", %{
          i: i,
          v: v
        })
    end

    assert {:ok, %{"low" => 3, "high" => 5}, _} =
             DB.execute(db, "RETURN MIN v IN GROUP g(1) AS low, MAX v IN GROUP g(1) AS high")
  end

  test "EMIT in FOR EACH respects the event limit", %{db: db} do
    {:ok, _} = DB.write(db, for(i <- 1..257, do: {:put, {:object, "m", i}, %{"g" => 1}}))
    {:ok, _, _} = DB.execute(db, "DEFINE GROUP team BY g FOR m")
    emit = ~s|FOR EACH m $m IN GROUP team(1) DO EMIT "seen" WITH id = $m.id END|
    assert {:error, %Error{code: :limit_exceeded}} = DB.execute(db, emit)
    {:ok, _, _} = DB.execute(db, "DELETE m(257)")
    assert {:ok, _, _} = DB.execute(db, emit)
  end

  test "a rejected declaration leaves the earlier ones unapplied", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, {:object, "t", 1}, %{"k" => 1}}])
    {:ok, _, _} = DB.execute(db, "DEFINE AGGREGATE total COUNT OVER GROUP other(1)")
    {:ok, before} = DB.info(db)

    for {bad, code} <- [
          {"DEFINE AGGREGATE total COUNT OVER GROUP g(1)", :already_exists},
          {"DEFINE SPATIAL GROUP g FOR t USING x, y CELL 5", :invalid_param}
        ] do
      assert {:error, %Error{code: ^code}} =
               DB.execute(
                 db,
                 "DEFINE TYPE t PERSIST BUFFERED 50 MS DEFINE GROUP g BY k FOR t " <> bad
               )

      assert {:ok, []} = DB.members(db, {:group, "g", 1})
      assert {:ok, after_error} = DB.info(db)
      assert after_error.revision == before.revision
    end

    # A valid declaration set still reaches existing subscribers.
    {:ok, %{id: id}} = DB.subscribe(db, {:group, "g", 1})
    assert_receive {:snapshot, ^id, _, []}

    {:ok, _, _} =
      DB.execute(db, "DEFINE GROUP g BY k FOR t DEFINE AGGREGATE size COUNT OVER GROUP g(1)")

    assert_receive {:delta, ^id, _, [{:enter, {:object, "t", 1}, _}]}
    assert {:ok, 1} = DB.aggregate_value(db, "size")
  end

  test "a stored rule with a long condition survives reopening", %{db: db, tmp_dir: dir} do
    any = Enum.map_join(1..600, " OR ", &"$new.n = #{&1}")

    {:ok, _, _} =
      DB.execute(db, "DEFINE RULE long ON t CHANGE n WHERE #{any} DO SET $self.hit TO TRUE END")

    :ok = DB.close(db)
    {:ok, db} = DB.open(Path.join(dir, "eal.redb"))
    on_exit(fn -> DB.close(db) end)
    {:ok, _, _} = DB.execute(db, "CREATE t(1) WITH n = 0")
    {:ok, _, _} = DB.execute(db, "SET t(1).n TO 600")
    assert {:ok, %{"hit" => true}} = DB.get(db, {:object, "t", 1})
  end

  test "a float aggregate recovers after exceeding the largest float", %{db: db} do
    {:ok, _, _} = DB.execute(db, "DEFINE GROUP lane BY g FOR w")
    {:ok, _, _} = DB.execute(db, "DEFINE AGGREGATE load SUM v OVER GROUP lane(1)")
    {:ok, _, _} = DB.execute(db, "DEFINE AGGREGATE mean AVG v OVER GROUP lane(1)")
    row = fn id, v -> {:put, {:object, "w", id}, %{"g" => 1, "v" => v}} end
    {:ok, _} = DB.write(db, [row.(1, 1.5e308), row.(2, 1.5e308), row.(3, 2.5)])
    assert {:ok, nil} = DB.aggregate_value(db, "load")
    assert {:ok, mean} = DB.aggregate_value(db, "mean")
    assert_in_delta mean / 1.0e308, 1.0, 1.0e-9
    {:ok, _} = DB.write(db, for(i <- 1..2, do: {:delete, {:object, "w", i}}))
    assert {:ok, 2.5} = DB.aggregate_value(db, "load")
  end

  test "a float aggregate keeps small values when a large one leaves", %{db: db} do
    {:ok, _, _} = DB.execute(db, "DEFINE GROUP lane BY g FOR w")
    {:ok, _, _} = DB.execute(db, "DEFINE AGGREGATE load SUM v OVER GROUP lane(1)")
    row = fn id, v -> {:put, {:object, "w", id}, %{"g" => 1, "v" => v}} end
    {:ok, _} = DB.write(db, [row.(1, 1.0e16), row.(2, 1.0), row.(3, 0.5)])
    {:ok, _} = DB.write(db, [{:delete, {:object, "w", 1}}])
    assert {:ok, 1.5} = DB.aggregate_value(db, "load")
  end
end
