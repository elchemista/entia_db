defmodule EntiaDB.RelatedIndexTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.Cache

  @moduletag :tmp_dir
  @opts [
    related: [leader: {:commander, :outgoing, [:name, :status]}],
    where: {"leader.status", "active"},
    fields: ["leader.name"]
  ]

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "related.redb"))
    on_exit(fn -> DB.close(db) end)

    {:ok, _, _} =
      DB.execute(db, """
      ATOMIC
        CREATE pilot(1) WITH name = "Ada", status = "resting"
        CREATE ship(1) WITH hp = 5
        LINK ship(1) TO pilot(1) AS commander
      END
      """)

    %{db: db}
  end

  test "a hidden row enters both ETS and a shared live view on a peer change", %{db: db} do
    ship = DB.object(:ship, 1)
    {:ok, :ok, _} = DB.index(db, :ship, "leader.status")
    {:ok, sub} = DB.subscribe(db, {:type, :ship}, @opts)
    assert_receive {:snapshot, _, _, []}, 1000
    {:ok, cache} = DB.cache(db, {:type, :ship}, @opts)
    assert :error = Cache.get(cache, ship)
    assert {:ok, %{related_objects: 1, related_dependencies: 1}} = DB.metrics(db)
    {:ok, _, rev} = DB.execute(db, ~s|SET pilot(1).status TO "active"|)
    assert_receive {:delta, _, ^rev, [{:enter, ^ship, %{"leader.name" => "Ada"}}]}, 1000
    assert {:ok, ^rev} = Cache.sync(cache)
    assert {:ok, %{"leader.name" => "Ada"}} = Cache.get(cache, ship)
    assert {:ok, %{related_candidates: 1, related_rows: 1}} = DB.metrics(db)
    :ok = DB.unsubscribe(sub)
    {:ok, _, rev} = DB.execute(db, ~s|SET pilot(1).status TO "resting"|)
    assert {:ok, ^rev} = Cache.sync(cache)
    assert :error = Cache.get(cache, ship)
    :ok = DB.unsubscribe(cache)
    assert {:ok, %{related_objects: 0, related_dependencies: 0}} = DB.metrics(db)
  end

  test "window overflow releases the final listener and its dependencies", %{db: db} do
    {:ok, sub} = DB.subscribe(db, {:type, :ship}, @opts ++ [max_pending: 1])
    id = sub.id
    assert_receive {:snapshot, ^id, _, []}, 1000
    {:ok, _, _} = DB.execute(db, ~s|SET pilot(1).status TO "active"|)
    assert_receive {:resync_required, ^id}, 1000
    assert {:ok, %{related_objects: 0, related_dependencies: 0}} = DB.metrics(db)
  end
end
