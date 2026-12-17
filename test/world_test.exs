defmodule EntiaDB.WorldTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.{Cache, Error, World}

  @moduletag :tmp_dir

  @definition """
  DEFINE WORLD universe BY world_id FOR fleet, market
    SPATIAL USING x, y CELL 32
  END
  """

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "worlds.redb")
    {:ok, db} = DB.open(path)
    on_exit(fn -> DB.close(db) end)
    %{db: db, path: path}
  end

  defp fleet(id), do: DB.object(:fleet, id)
  defp row(key, x), do: %{world_id: key, x: x, y: -1}

  test "same coordinates in independent instances, including typed and delimited keys", %{db: db} do
    {:ok, _, _} = DB.execute(db, @definition)
    keys = [7, "7", "a:7:-1", -1, String.duplicate("x", 255)]
    market = DB.object(:market, 7)
    puts = for key <- keys, do: {:put, fleet(key), row(key, -32)}
    {:ok, _} = DB.write(db, [{:put, market, %{world_id: 7}} | puts])

    for key <- keys do
      {:ok, world} = DB.world(db, :universe, key)
      assert world.cell_size == 32
      assert world.by == "world_id"
      id = fleet(key)
      assert {:ok, [^id]} = DB.members(db, World.cell(world, -1, -32))
      assert {:ok, []} = DB.members(db, World.cell(world, -33, -1))

      assert {:ok, [{^id, %{"x" => -32}}], _} =
               DB.snapshot(db, World.of_type(world, :fleet), fields: [:x])
    end

    {:ok, world} = DB.world(db, "universe", 7)
    assert {:ok, [_, ^market]} = DB.members(db, world)
    assert {:ok, cells} = World.cells(world, 0, 0, 32, 9)
    assert length(cells) == 9
    assert World.cell(world, -1, -32) in cells
    assert {:error, :too_many_cells} = World.cells(world, 0, 0, 1_000_000, 9)
  end

  test "moves and transfers publish coherent deltas, deletion leaves no membership", %{db: db} do
    {:ok, _, _} = DB.execute(db, @definition)
    {:ok, a} = DB.world(db, :universe, "A")
    {:ok, b} = DB.world(db, :universe, "B")
    obj = fleet(1)
    {:ok, start} = DB.write(db, [{:put, obj, row("A", 31)}])
    left = World.cell(a, 31, -1)
    right = World.cell(a, 32, -1)
    {:ok, s1} = DB.subscribe(db, left)
    {:ok, s2} = DB.subscribe(db, right)
    {:ok, s3} = DB.subscribe(db, World.cell(b, 32, -1))
    assert_receive {:snapshot, id, ^start, [{^obj, _}]} when id == s1.id
    assert_receive {:snapshot, id, ^start, []} when id == s2.id
    assert_receive {:snapshot, id, ^start, []} when id == s3.id

    {:ok, _, moved} = DB.execute(db, "SET fleet(1).x TO 32")
    assert_receive {:delta, id, ^moved, [{:exit, ^obj}]} when id == s1.id
    assert_receive {:delta, id, ^moved, [{:enter, ^obj, %{"x" => 32}}]} when id == s2.id

    {:ok, transfer} = DB.write(db, [{:patch, obj, %{world_id: "B"}}])
    assert_receive {:delta, id, ^transfer, [{:exit, ^obj}]} when id == s2.id
    assert_receive {:delta, id, ^transfer, [{:enter, ^obj, _}]} when id == s3.id
    assert {:ok, []} = DB.members(db, a)
    assert {:ok, [^obj]} = DB.members(db, b)
    {:ok, removed} = DB.write(db, [{:delete, obj}])
    assert_receive {:delta, id, ^removed, [{:exit, ^obj}]} when id == s3.id
    assert {:ok, []} = DB.members(db, b)
    assert {:ok, []} = DB.members(db, World.cell(b, 32, -1))
  end

  test "reopening preserves the declaration, old cells and indexing of new records", %{
    db: db,
    path: path
  } do
    {:ok, _} = DB.write(db, [{:put, fleet(1), row(1, 0)}])
    {:ok, _, rev} = DB.execute(db, @definition)
    assert {:ok, _, ^rev} = DB.execute(db, @definition)
    :ok = DB.close(db)
    {:ok, reopened} = DB.open(path)
    on_exit(fn -> DB.close(reopened) end)
    {:ok, world} = DB.world(reopened, :universe, 1)
    cell = World.cell(world, 0, -1)
    assert {:ok, [_]} = DB.members(reopened, cell)
    {:ok, _} = DB.write(reopened, [{:put, fleet(2), row(1, 1)}])
    {:ok, cache} = DB.cache(reopened, cell, compressed: true)
    assert {:ok, %{"x" => 0}} = Cache.get(cache, fleet(1))
    assert {:ok, %{"x" => 1}} = Cache.get(cache, fleet(2))
    :ok = DB.unsubscribe(cache)
  end

  test "declarations backfill atomically, change geometry and remove former types", %{db: db} do
    market = DB.object(:market, 1)
    {:ok, _} = DB.write(db, [{:put, fleet(1), row(1, 64)}, {:put, market, %{x: 64}}])
    assert {:error, %Error{code: :missing_field}} = DB.execute(db, @definition)
    assert {:error, %Error{code: :not_found}} = DB.world(db, :universe, 1)
    assert {:ok, []} = DB.members(db, {:universe, 1})
    {:ok, _} = DB.write(db, [{:patch, market, row(1, 64)}])
    {:ok, _, _} = DB.execute(db, @definition)
    {:ok, world} = DB.world(db, :universe, 1)
    old = World.cell(world, 64, -1)
    assert {:ok, [_, _]} = DB.members(db, old)

    {:ok, _, _} =
      DB.execute(db, "DEFINE WORLD universe BY world_id FOR fleet SPATIAL USING x, y CELL 64 END")

    {:ok, new} = DB.world(db, :universe, 1)
    assert {:ok, []} = DB.members(db, old)
    assert {:ok, [{:object, "fleet", 1}]} = DB.members(db, World.cell(new, 64, -1))
    assert {:ok, [{:object, "fleet", 1}]} = DB.members(db, new)
    {:ok, _, _} = DB.execute(db, "DEFINE WORLD universe BY world_id FOR fleet END")
    {:ok, plain} = DB.world(db, :universe, 1)
    assert {:error, :no_grid} = World.cells(plain, 1, 2, 3, 10)
    assert {:ok, []} = DB.members(db, World.cell(new, 64, -1))
    assert {:ok, [_]} = DB.members(db, plain)
  end

  test "membership allows coordination without transferring ownership", %{db: db} do
    {:ok, _, _} =
      DB.execute(
        db,
        @definition <>
          """
          DEFINE GROUP empire BY player FOR fleet
          DEFINE ACTOR empire OWNS GROUP empire END
          DEFINE ACTOR observers MEMBERS GROUP universe END
          """
      )

    obj = fleet(1)
    {:ok, _} = DB.write(db, [{:put, obj, Map.put(row("A", 0), :player, 10)}])
    assert {:ok, [^obj]} = DB.actor_members(db, {:actor, :observers, "A"})
    assert {:ok, {:actor, "empire", 10}} = DB.owner(db, obj)
    {:ok, lease} = DB.claim(db, {:actor, :empire, 10})
    assert {:error, %Error{code: :lease_busy}} = DB.write(db, [{:patch, obj, %{x: 45}}])
    assert {:ok, _} = DB.write(lease, [{:patch, obj, %{x: 45}}])
    :ok = DB.release(lease)
    assert {:ok, [^obj]} = DB.actor_members(db, {:actor, :observers, "A"})
  end

  test "manual membership, invalid keys and failed commands cannot corrupt either index", %{
    db: db
  } do
    {:ok, _, _} = DB.execute(db, @definition)
    {:ok, world} = DB.world(db, :universe, 1)
    obj = fleet(1)
    other = DB.object(:outsider, 1)
    {:ok, rev} = DB.write(db, [{:put, obj, row(1, 0)}, {:put, other, %{}}])
    assert {:error, %Error{code: :keyed_group}} = DB.join(db, other, world)
    assert {:error, %Error{code: :keyed_group}} = DB.leave(db, obj, world)
    assert {:error, _} = DB.write(db, [{:patch, obj, %{x: 72}}, {:put, fleet(2), row(true, 0)}])
    assert {:error, _} = DB.execute(db, "ATOMIC SET fleet(1).world_id TO 2 REQUIRE 1 = 0 END")

    assert {:ok, [{^obj, %{"x" => 0}}], ^rev} =
             DB.snapshot(db, World.cell(world, 0, -1), fields: [:x])

    assert {:ok, []} = DB.members(db, {:universe, 2})
  end

  test "type ranges work for world and cell members, snapshots and subscriptions", %{db: db} do
    {:ok, _, _} =
      DB.execute(
        db,
        "DEFINE WORLD city BY region FOR car, road, tree SPATIAL USING east, north CELL 2.5 END"
      )

    {:ok, city} = DB.world(db, :city, "S")
    assert {city.x, city.y} == {"east", "north"}
    ids = for type <- [:car, :road, :tree], id <- [-1, "1"], do: DB.object(type, id)

    {:ok, start} =
      DB.write(db, for(id <- ids, do: {:put, id, %{region: "S", east: -2.5, north: 4}}))

    cell = World.cell(city, -2.5, 4)
    assert {:ok, ^ids} = DB.members(db, cell)
    assert {:ok, rows, ^start} = DB.snapshot(db, cell)
    assert Enum.map(rows, &elem(&1, 0)) == ids
    roads = World.of_type(cell, :road)
    expected = [DB.object(:road, -1), DB.object(:road, "1")]
    assert {:ok, ^expected} = DB.members(db, roads)
    assert {:ok, ^expected} = DB.members(db, World.of_type(city, :road))
    assert {:ok, []} = DB.members(db, World.of_type(city, :robot))
    assert {:ok, [{_, _}, {_, _}], ^start} = DB.snapshot(db, roads)
    {:ok, sub} = DB.subscribe(db, roads, fields: [:state])
    assert_receive {:snapshot, sid, ^start, [_, _]} when sid == sub.id

    [first, second] = expected

    {:ok, rev} =
      DB.write(db, [{:patch, first, %{state: "blocked"}}, {:patch, second, %{east: nil}}])

    assert_receive {:delta, sid, ^rev,
                    [{:change, ^first, %{"state" => "blocked"}, []}, {:exit, ^second}]}
                   when sid == sub.id

    assert {:ok, [^first]} = DB.members(db, roads)
    assert {:ok, ^expected} = DB.members(db, World.of_type(city, :road))
  end

  test "a command checks world membership in its transaction and updates the right world", %{
    db: db
  } do
    {:ok, _, _} = DB.execute(db, @definition)
    {:ok, _} = DB.write(db, [{:put, fleet(1), row("A", 0)}])

    command = """
    ATOMIC
      REQUIRE $fleet IN group universe($world)
      SET $fleet.x TO 64
    END
    """

    assert {:error, _} = DB.execute(db, command, %{fleet: fleet(1), world: "B"})
    assert {:ok, _, _} = DB.execute(db, command, %{fleet: fleet(1), world: "A"})
    {:ok, a} = DB.world(db, :universe, "A")
    assert {:ok, [_]} = DB.members(db, World.cell(a, 64, -1))
  end

  test "rejects ambiguous declarations", %{db: db} do
    for sql <- [
          "DEFINE WORLD u BY id FOR fleet, fleet END",
          "DEFINE WORLD u BY id FOR fleet SPATIAL USING x, y CELL 0 END",
          "DEFINE WORLD u BY id FOR fleet SPATIAL USING x, x CELL 1 END",
          "DEFINE WORLD u BY id FOR fleet END DEFINE GROUP u BY id FOR fleet",
          "DEFINE WORLD u BY id FOR fleet END DEFINE SPATIAL GROUP u FOR fleet USING x, y CELL 1",
          "DEFINE WORLD u BY id FOR fleet END DEFINE WORLD u BY id FOR market END"
        ] do
      assert {:error, _} = DB.execute(db, sql)
      assert {:error, %Error{code: :not_found}} = DB.world(db, :u, 1)
    end
  end
end
