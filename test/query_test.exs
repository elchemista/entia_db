defmodule EntiaDB.QueryTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "query.redb"))
    on_exit(fn -> DB.close(db) end)

    for {id, guild, gold} <- [{1, 1, 50}, {2, 1, 300}, {3, 2, 200}, {4, 1, 100}] do
      {:ok, _} =
        DB.write(db, [{:put, DB.object(:player, id), %{guild: guild, gold: gold, name: "p#{id}"}}])
    end

    {:ok, :ok, _} = DB.index(db, :player, :guild)
    {:ok, :ok, _} = DB.index(db, :player, [:guild, :gold])
    %{db: db}
  end

  test "a filtered GET returns a list of maps with the id", %{db: db} do
    text = """
    GET player WHERE guild = $guild AND gold >= $min
      ORDER BY gold DESC LIMIT $n FIELDS name, gold
    """

    expected = [
      %{"id" => 2, "name" => "p2", "gold" => 300},
      %{"id" => 4, "name" => "p4", "gold" => 100}
    ]

    assert {:ok, ^expected, _} = DB.execute(db, text, guild: 1, min: 100, n: 10)

    ast =
      {:get,
       {:query, :player,
        where:
          {:and, {:==, {:field, :guild}, {:param, :guild}},
           {:>=, {:field, :gold}, {:param, :min}}},
        order: {:gold, :desc},
        limit: {:param, :n}}, fields: [:name, :gold]}

    {:ok, plan} = DB.prepare(db, ast)
    assert {:ok, ^expected, _} = DB.execute(db, plan, guild: 1, min: 100, n: 10)

    assert {:ok, [], _} = DB.execute(db, "GET player WHERE guild = 9")
    assert {:ok, 450, _} = DB.execute(db, "RETURN SUM player.gold WHERE guild = 1")
  end

  test "a query without an index asks for one or for SCAN", %{db: db} do
    assert {:error, %Error{code: :index_required, message: message}} =
             DB.execute(db, ~s|GET player WHERE name = "p1"|)

    assert message =~ "SCAN"
    assert {:ok, [%{"id" => 1}], _} = DB.execute(db, ~s|GET player SCAN WHERE name = "p1"|)
  end

  test "UPSERT, UPDATE and DELETE", %{db: db} do
    {:ok, nil, _} = DB.execute(db, "UPSERT player(1) WITH gold = 60")
    {:ok, nil, _} = DB.execute(db, "UPSERT player(9) WITH gold = 9, guild = 3")
    assert {:ok, %{"gold" => 60, "name" => "p1"}} = DB.get(db, DB.object(:player, 1))
    assert {:ok, %{"gold" => 9, "guild" => 3}} = DB.get(db, DB.object(:player, 9))

    {:ok, plan} = DB.explain(db, "UPDATE player WHERE guild = 1 SET gold = gold + 1")
    assert length(plan.changes) == 3

    {:ok, _, _} =
      DB.execute(db, "UPDATE player SET gold = gold + 1 WHERE guild = 1", %{}, expect: plan.basis)

    assert {:ok, 463, _} = DB.execute(db, "RETURN SUM player.gold WHERE guild = 1")

    {:ok, nil, _} = DB.execute(db, "DELETE player WHERE guild = 1 AND gold < 200")
    assert {:ok, rows, _} = DB.execute(db, "GET player SCAN FIELDS gold")
    assert Enum.map(rows, & &1["id"]) == [2, 3, 9]
  end

  test "a registered query survives a reopen", %{db: db, tmp_dir: dir} do
    {:ok, :ok, _} =
      DB.define_action(db, :rich, "GET player WHERE guild = $g ORDER BY id DESC LIMIT 1")

    :ok = DB.close(db)
    {:ok, db} = DB.open(Path.join(dir, "query.redb"))
    assert {:ok, [%{"id" => 4}], _} = DB.execute(db, :rich, g: 1)
    DB.close(db)
  end

  test "concurrent claims never take the same row", %{db: db} do
    {:ok, :ok, _} = DB.index(db, :job, :state)
    ops = for id <- 1..100, do: {:put, DB.object(:job, id), %{state: "open"}}
    {:ok, _} = DB.write(db, ops)

    claim = """
    ATOMIC
      UPDATE job WHERE state = "open" LIMIT 1 SET state = "taken"
      INCREASE counter(1).n BY 1
    END
    """

    {:ok, _, _} = DB.execute(db, "CREATE counter(1) WITH n = 0")

    1..100
    |> Task.async_stream(fn _ -> {:ok, _, _} = DB.execute(db, claim) end, max_concurrency: 16)
    |> Stream.run()

    assert {:ok, 100, _} = DB.execute(db, ~s|RETURN COUNT job WHERE state = "taken"|)
    assert {:ok, 0, _} = DB.execute(db, ~s|RETURN COUNT job WHERE state = "open"|)
  end

  test "a nil or mistyped parameter never matches", %{db: db} do
    for {filter, value} <- [
          {"guild = $x", nil},
          {"guild != $x", nil},
          {"NOT guild = $x", nil},
          {"guild != $x", "1"},
          {"NOT guild = $x", "1"},
          {"NOT gild = $x", 1}
        ] do
      assert {:ok, [], _} = DB.execute(db, "GET player SCAN WHERE #{filter}", x: value)
      assert {:ok, nil, revision} = DB.execute(db, "DELETE player SCAN WHERE #{filter}", x: value)
      assert {:ok, 4, ^revision} = DB.execute(db, "RETURN COUNT player SCAN")
    end

    assert {:ok, 4, _} = DB.execute(db, "RETURN COUNT player SCAN WHERE owner = null")
  end

  test "a schema rejects a value of another type", %{db: db} do
    {:ok, :ok, _} = DB.define_object(db, :player, %{guild: :integer})

    assert {:error, %Error{code: :type_error, message: message}} =
             DB.execute(db, "GET player WHERE guild = $g", g: "1")

    assert message =~ "player.guild is declared integer"
  end

  test "mistakes stop at prepare, validate and registration", %{db: db} do
    wrong = "DELETE player SCAN WHERE guild = guild"

    for result <- [
          DB.prepare(db, wrong),
          DB.execute(db, "VALIDATE " <> wrong),
          DB.explain(db, wrong),
          DB.define_action(db, :wipe, wrong)
        ] do
      assert {:error, %Error{code: :type_error, position: {1, _}}} = result
    end

    assert {:error, %Error{code: :syntax_error, message: message}} =
             DB.execute(db, "SELECT * FROM player")

    assert message =~ "GET type WHERE"
    assert {:error, %Error{message: message}} = DB.execute(db, "GET player WEHRE guild = 1")
    assert message =~ "did you mean `WHERE`"
  end
end
