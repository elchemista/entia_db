defmodule EntiaDB.CacheTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.{Cache, Error}

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "cache.redb"), history: 0, persistence: [fleet: :memory])
    on_exit(fn -> DB.close(db) end)
    %{db: db}
  end

  defp fleet(n), do: DB.object(:fleet, n)
  defp put(n), do: {:put, fleet(n), %{"sector" => rem(n, 2), "health" => n}}

  test "named caches are shared inside a database and configured again on reopen", %{
    db: other,
    tmp_dir: dir
  } do
    path = Path.join(dir, "shared.redb")
    {:ok, db} = DB.open(path)
    {:ok, rev} = DB.write(db, [put(1), put(2)])
    :ok = DB.close(db)
    opts = [caches: [universe: [selector: {:type, :fleet}, async: true, batch_size: 1]]]
    assert {:ok, db} = DB.open(path, opts)
    assert {:ok, view} = Task.async(fn -> Cache.fetch(db, :universe) end) |> Task.await()
    assert {:ok, ^rev} = Cache.sync(view)
    assert %{pages: 2} = Cache.status(view)
    assert {:ok, _} = Cache.get(view, fleet(1))
    assert :error = Cache.fetch(other, :universe)
    assert {:error, %Error{code: :already_exists}} = DB.cache(db, fleet(2), name: :universe)
    assert {:ok, sector} = DB.cache(db, fleet(2), name: {:sector, 2})
    assert {:ok, ^sector} = Cache.fetch(db, {:sector, 2})
    :ok = DB.close(db)
    assert :error = Cache.fetch(db, :universe)
    refute Process.alive?(sector.cache)

    bad = [universe: [selector: {:type, :fleet}], bad: [selector: fleet(2), compressed: 5]]
    assert {:error, %Error{code: :invalid_param}} = DB.open(path, caches: bad)
    assert {:ok, db} = DB.open(path)
    assert :ok = DB.close(db)
  end

  test "a type loads in pages, including filtered pages with no results", %{db: db} do
    {:ok, rev} = DB.write(db, Enum.map(1..9, &put/1))

    {:ok, view} =
      DB.subscribe(db, {:type, :fleet},
        cache: {:ets, [batch_size: 2, compressed: false]},
        where: {:gt, :health, 6},
        fields: [:health]
      )

    assert %{state: :ready, revision: ^rev, pages: 5, compressed: false} = Cache.status(view)
    assert :ets.info(view.table, :protection) == :protected
    assert :ets.info(view.table, :read_concurrency)
    refute :ets.info(view.table, :compressed)
    assert Cache.get(view, fleet(6)) == :error
    assert Cache.get(view, :fleet, 7) == {:ok, %{"health" => 7}}

    assert {:ok, [%{"health" => 7}, nil, %{"health" => 7}], ^rev} =
             Cache.get_many(view, [fleet(7), fleet(2), fleet(7)])

    assert Map.new(Cache.stream(view, 1)) == Map.new(7..9, &{fleet(&1), %{"health" => &1}})
    assert [_] = Enum.take(Cache.stream(view, 2), 1)
    refute :ets.info(view.table, :fixed)
    assert :ok == DB.unsubscribe(view)
    assert Cache.get(view, fleet(7)) == :error
    assert Cache.status(view) == %{state: :closed}
    assert Enum.to_list(Cache.stream(view)) == []
    assert Cache.sync(view) == {:error, :closed}
  end

  test "sector membership, projections, removals and barriers on unrelated commits", %{db: db} do
    {:ok, _, _} =
      DB.execute(
        db,
        "ATOMIC CREATE fleet(1) WITH hp = 5, fuel = 3 JOIN fleet(1) TO group sector(1) END"
      )

    {:ok, left} = DB.cache(db, {:sector, 1}, batch_size: 1)
    {:ok, right} = DB.cache(db, {:sector, 2}, fields: [:hp], async: true)
    assert {:ok, _} = Cache.sync(right)
    assert [] == Enum.to_list(Cache.stream(right))
    {:ok, _, rev} = DB.execute(db, "MOVE fleet(1) FROM group sector(1) TO group sector(2)")
    assert {:ok, ^rev} = Cache.sync(right)
    assert {:ok, ^rev} = Cache.sync(left)
    assert :error = Cache.get(left, fleet(1))
    assert {:ok, %{"hp" => 5} = row} = Cache.get(right, fleet(1))
    assert map_size(row) == 1
    {:ok, single} = DB.cache(db, "WATCH fleet(1)")
    {:ok, _} = DB.write(db, [{:put, fleet(1), %{"hp" => 1}}])
    {:ok, last} = DB.write(db, [{:put, DB.object(:other, 2), %{"n" => 2}}])
    assert {:ok, ^last} = Cache.sync(single)
    assert Cache.revision(single) == last
    assert Cache.get(single, fleet(1)) == {:ok, %{"hp" => 1}}
  end

  test "keyed groups follow a field and feed caches without JOIN", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, fleet(1), %{"player_id" => 7, "hp" => 1}}])
    {:ok, _, _} = DB.execute(db, "DEFINE GROUP empire BY player_id FOR fleet")
    {:ok, seven} = DB.cache(db, {:empire, 7})
    {:ok, eight} = DB.cache(db, {:empire, 8}, fields: [:hp])
    assert {:ok, _} = Cache.get(seven, fleet(1))

    {:ok, rev} = DB.write(db, [{:patch, fleet(1), %{"player_id" => 8}}, put(2)])
    assert {:ok, ^rev} = Cache.sync(seven)
    assert {:ok, ^rev} = Cache.sync(eight)
    assert :error = Cache.get(seven, fleet(1))
    assert {:ok, %{"hp" => 1}} = Cache.get(eight, fleet(1))
    assert :error = Cache.get(eight, fleet(2))

    assert {:error, %Error{code: :keyed_group}} =
             DB.execute(db, "JOIN fleet(1) TO group empire(7)")
  end

  test "concurrent commits during an async import converge without replay history", %{db: db} do
    {:ok, _} = DB.write(db, Enum.map(1..3000, &put/1))
    {:ok, view} = DB.cache(db, {:type, :fleet}, async: true, batch_size: 1, where: {:sector, 1})
    assert %{state: :loading} = Cache.status(view)

    1..100
    |> Task.async_stream(fn n ->
      DB.write(db, [
        {:delete, fleet(n)},
        {:patch, fleet(2000 + n), %{"sector" => 1, "health" => -n}},
        {:patch, fleet(2800 + n), %{"sector" => 0}},
        put(4000 + n)
      ])
    end)
    |> Enum.each(fn {:ok, {:ok, _}} -> :ok end)

    assert {:ok, rev} = Cache.sync(view, 10_000)
    assert {:ok, rows, ^rev} = DB.snapshot(db, {:type, :fleet}, where: {:sector, 1})
    assert Map.new(Cache.stream(view, 19)) == Map.new(rows)
    assert %{state: :ready, pages: pages, reloads: 0} = Cache.status(view)
    assert pages > 2700
  end

  test "one overflow rebuilds a fresh generation and keeps the original handle", %{db: db} do
    {:ok, _} = DB.write(db, Enum.map(1..100, &put/1))
    {:ok, view} = DB.cache(db, {:type, :fleet}, batch_size: 1, max_pending: 1)

    :sys.suspend(view.cache)

    try do
      {:ok, _} = DB.write(db, [{:delete, fleet(1)}])
      {:ok, _} = DB.write(db, [{:delete, fleet(2)}])
      {:ok, _} = DB.write(db, [put(101)])
      assert {:ok, %{subscriptions: 0}} = DB.info(db)
      assert Cache.sync(view, 1) == {:error, :timeout}
      assert {:ok, _} = Cache.get(view, fleet(2))
    after
      :sys.resume(view.cache)
    end

    assert {:ok, rev} = Cache.sync(view)
    assert %{reloads: 1, state: :ready, revision: ^rev} = Cache.status(view)
    assert {:ok, rows, ^rev} = DB.snapshot(db, {:type, :fleet})
    assert Map.new(Cache.stream(view)) == Map.new(rows)
    assert :ets.info(view.table, :size) == length(rows) + 1
    assert {:ok, %{subscriptions: 1}} = DB.info(db)
    {:ok, rev} = DB.write(db, [{:delete, fleet(3)}])
    assert {:ok, ^rev} = Cache.sync(view)
    assert :error = Cache.get(view, fleet(3))
    assert :ok = DB.close(db)
    refute Process.alive?(view.cache)
    assert :undefined == :ets.info(view.table)
  end

  test "notify reports changes after their rows are readable, and reloads", %{db: db} do
    {:ok, _} = DB.write(db, Enum.map(1..10, &put/1))
    opts = [notify: true, max_pending: 1, where: {:sector, 1}]
    {:ok, view} = DB.cache(db, {:type, :fleet}, opts)
    pid = view.cache
    refute_received {:cache_reloaded, _, _}

    {:ok, rev} = DB.write(db, [{:patch, fleet(1), %{"health" => 7}}, {:delete, fleet(9)}])
    assert_receive {:cache_changed, ^pid, ^rev, ids}
    assert Enum.sort(ids) == Enum.filter([fleet(1), fleet(9)], &(&1 in ids))
    for id <- ids, {:ok, row} <- [Cache.get(view, id)], do: assert(row["health"] == 7)

    :sys.suspend(pid)

    for n <- 11..14,
        do: {:ok, _} = DB.write(db, [Tuple.insert_at({:put, fleet(n)}, 2, %{"sector" => 1})])

    :sys.resume(pid)
    assert {:ok, rev} = Cache.sync(view)
    # The reply follows the messages of every earlier commit.
    assert_received {:cache_reloaded, ^pid, ^rev}
    assert {:ok, _} = Cache.get(view, fleet(14))
    assert {:error, %{code: :invalid_param}} = DB.cache(db, {:type, :fleet}, notify: self())
  end

  test "initial load defers notifications until the view is readable", %{db: db} do
    {:ok, _} = DB.write(db, Enum.map(1..3000, &put/1))
    {:ok, view} = DB.cache(db, {:type, :fleet}, notify: true, async: true, batch_size: 1)
    pid = view.cache
    :sys.suspend(pid)

    {a, b} =
      try do
        assert Cache.status(view).state == :loading
        {:ok, a} = DB.write(db, [{:patch, fleet(1), %{health: 7}}])
        {:ok, b} = DB.write(db, [{:delete, fleet(3000)}])
        {a, b}
      after
        :sys.resume(pid)
      end

    assert {:ok, ^b} = Cache.sync(view, 10_000)
    assert {:ok, %{"health" => 7}} = Cache.get(view, fleet(1))
    assert :error = Cache.get(view, fleet(3000))
    assert_received {:cache_changed, ^pid, ^a, [{:object, "fleet", 1}]}
    assert_received {:cache_changed, ^pid, ^b, [{:object, "fleet", 3000}]}
  end

  test "no mixed revisions across multiple rows and the owner releases the view", %{db: db} do
    ids = Enum.map(1..30, &fleet/1)
    write = fn n -> DB.write(db, Enum.map(ids, &{:put, &1, %{"n" => n}})) end
    {:ok, _} = write.(0)

    parent = self()

    owner =
      spawn(fn ->
        {:ok, view} = DB.cache(db, {:type, :fleet})
        send(parent, {:view, view})

        receive do
          :stop -> :ok
        end
      end)

    assert_receive {:view, view}, 5_000
    task = Task.async(fn -> Enum.each(1..100, write) end)

    for _ <- 1..200 do
      assert {:ok, rows, _} = Cache.get_many(view, ids)
      assert [%{"n" => _}] = Enum.uniq(rows)
    end

    Task.await(task)
    assert {:ok, _} = Cache.sync(view)
    assert {:ok, %{"n" => 100}} = Cache.get(view, fleet(1))
    monitor = Process.monitor(view.cache)
    send(owner, :stop)
    assert_receive {:DOWN, ^monitor, :process, _, :normal}, 5_000
    assert {:ok, %{subscriptions: 0}} = DB.info(db)
    assert :undefined == :ets.info(view.table)
  end

  test "rejects invalid configurations and incomplete streams without a subscription", %{db: db} do
    for opts <- [[batch_size: 0], [batch_size: -1], [async: 1], [compressed: :maybe]] do
      assert {:error, %Error{code: :invalid_param}} = DB.cache(db, {:type, :fleet}, opts)
    end

    for opts <- [[since: 0], [on: [:enter]], [delivery: :materialized]] do
      assert {:error, %Error{code: :invalid_selector}} = DB.cache(db, {:type, :fleet}, opts)
    end

    assert {:error, %Error{code: :invalid_selector}} = DB.cache(db, "WATCH fleet(1) ON CHANGE")
    assert {:error, %Error{code: :invalid_selector}} = DB.cache(db, {:events, nil})

    assert {:error, %Error{code: :invalid_param}} =
             DB.subscribe(db, {:type, :fleet}, cache: {:ets, [typo: false]})

    assert {:ok, %{subscriptions: 0}} = DB.info(db)
  end
end
