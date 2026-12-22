defmodule EntiaDB.MonitoringTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  defp sensor(id), do: DB.object(:sensor, id)

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "monitoring.redb")
    {:ok, db} = DB.open(path)
    on_exit(fn -> DB.close(db) end)

    {:ok, nil, _} =
      DB.execute(db, """
      ATOMIC
        CREATE sensor(1) WITH room = "A", channel = "07", online = true, east = 3, north = 4, temp = 2
        CREATE sensor(2) WITH room = "A", channel = "7", online = true, east = -5, north = 0, temp = 4.0
        CREATE sensor(3) WITH room = "B", channel = "7", online = true, east = 0, north = 0
        CREATE sensor(4) WITH room = "B", channel = "9", online = true, east = 4, north = 4, temp = 8
      END
      """)

    %{db: db, path: path}
  end

  test "memory attributes objects, fields and memberships to their type", %{tmp_dir: dir} do
    {:ok, db} = EntiaDB.open(Path.join(dir, "memory.redb"))
    assert EntiaDB.memory(db) == {:ok, %{}}
    {:ok, _, _} = EntiaDB.execute(db, "DEFINE GROUP town BY city FOR person")
    text = String.duplicate("x", 1_000)

    put = fn type, n, fields ->
      for(i <- 1..n, do: {:put, EntiaDB.object(type, i), fields.(i)})
      |> then(&EntiaDB.write(db, &1))
    end

    {:ok, _} = put.(:person, 100, &%{"city" => "c#{&1}", "bio" => text <> "#{&1}"})
    {:ok, _} = put.(:tree, 100, &%{"height" => &1})
    assert {:ok, %{"person" => person, "tree" => tree}} = EntiaDB.memory(db)
    assert %{objects: 100, fields: fields, memberships: memberships} = person
    assert fields in 100_000..150_000
    # One group per person: the nodes of its set weigh more than those of a list.
    assert tree.objects == 100 and tree.fields < 30_000
    assert memberships > tree.memberships * 5
    :ok = EntiaDB.close(db)
  end

  test "la batteria si scarica a ore intere e la sostituzione azzera il vecchio timer",
       %{db: db, path: path} do
    {:ok, :ok, _} = DB.group(db, :low_battery, type: :sensor, where: {:lt, :charge, 20})
    # Avvii retrodatati per provare ore di funzionamento senza attese reali.
    now = System.system_time(:millisecond)

    for {id, minutes, expected} <- [{1, 150, 80}, {2, 510, 20}, {3, 560, 10}, {4, 900, 0}] do
      {:ok, :ok, _} =
        DB.temporal(db, sensor(id), :charge,
          initial: 100,
          rate: -10,
          unit: :hour,
          min: 0,
          start_at: now - minutes * 60_000
        )

      assert {:ok, %{"charge" => ^expected}} = DB.get(db, sensor(id))
    end

    assert DB.members(db, :low_battery) == {:ok, [sensor(3), sensor(4)]}
    {:ok, nil, _} = DB.execute(db, "SET sensor(4).charge TO 100")
    :ok = DB.close(db)
    {:ok, reopened} = DB.open(path)
    on_exit(fn -> DB.close(reopened) end)
    assert {:ok, %{"charge" => 100}} = DB.get(reopened, sensor(4))
    assert DB.members(reopened, :low_battery) == {:ok, [sensor(3)]}
  end

  test "le medie delle celle frigo ignorano misure assenti e seguono spostamenti e guasti",
       %{db: db} do
    {:ok, :ok, _} = DB.group(db, :monitored, type: :sensor, where: {:online, true})
    {:ok, :ok, _} = DB.aggregate(db, :devices, group: :monitored, count: true)
    {:ok, :ok, _} = DB.aggregate(db, :readings, group: :monitored, count: :temp)
    {:ok, :ok, _} = DB.aggregate(db, :mean, group: :monitored, avg: :temp)
    {:ok, :ok, _} = DB.aggregate(db, :by_room, group: :monitored, avg: :temp, group_by: :room)

    assert {:ok, 4} = DB.aggregate_value(db, :devices)
    assert {:ok, 3} = DB.aggregate_value(db, :readings)
    assert DB.aggregate_value(db, :by_room) == {:ok, %{"A" => 3.0, "B" => 8.0}}
    {:ok, initial} = DB.aggregate_value(db, :mean)
    assert_in_delta initial, 14 / 3, 1.0e-10

    {:ok, nil, _} =
      DB.execute(db, """
      ATOMIC
        UPDATE sensor(4) SET room = "A", temp = 6
        REMOVE sensor(2).temp
      END
      """)

    assert DB.aggregate_value(db, :by_room) == {:ok, %{"A" => 4.0}}
    assert {:ok, 2} = DB.aggregate_value(db, :readings)

    {:ok, nil, _} = DB.execute(db, "ATOMIC DELETE sensor(1) SET sensor(4).online TO false END")
    assert {:ok, 2} = DB.aggregate_value(db, :devices)
    assert {:ok, 0} = DB.aggregate_value(db, :readings)
    assert {:ok, nil} = DB.aggregate_value(db, :mean)
    assert DB.aggregate_value(db, :by_room) == {:ok, %{}}

    {:ok, nil, _} = DB.execute(db, "SET sensor(3).temp TO -1.5")
    assert DB.aggregate_value(db, :by_room) == {:ok, %{"B" => -1.5}}
    assert {:ok, -1.5} = DB.aggregate_value(db, :mean)
  end

  test "la mappa indicizzata include il bordo, esclude gli angoli e reagisce a coordinate mancanti",
       %{db: db} do
    area = [type: :sensor, coordinates: {:east, :north}, center: {0, 0}, radius: 5]
    opts = [fields: [:room], where: {:ge, :temp, 2}]
    expected = [{sensor(1), %{"room" => "A"}}, {sensor(2), %{"room" => "A"}}]
    assert {:ok, ^expected, _} = DB.snapshot(db, {:region, area}, opts)
    {:ok, :ok, rev} = DB.index(db, :sensor, :east)
    {:ok, sub} = DB.subscribe_region(db, area ++ opts)
    id = sub.id
    assert_receive {:snapshot, ^id, ^rev, ^expected}

    {:ok, nil, update} =
      DB.execute(db, """
      ATOMIC
        REMOVE sensor(1).north
        SET sensor(2).temp TO 1
        SET sensor(3).temp TO 3
        SET sensor(4).east TO 2.5
      END
      """)

    assert_receive {:delta, ^id, ^update, changes}

    assert Enum.sort(changes) ==
             Enum.sort([
               {:exit, sensor(1)},
               {:exit, sensor(2)},
               {:enter, sensor(3), %{"room" => "B"}},
               {:enter, sensor(4), %{"room" => "B"}}
             ])

    rows = [{sensor(3), %{"room" => "B"}}, {sensor(4), %{"room" => "B"}}]
    assert {:ok, ^rows, ^update} = DB.snapshot(db, {:region, area}, opts)
  end

  test "un display lento si risincronizza senza interrompere l'altro display", %{db: db} do
    target = sensor(1)
    opts = [fields: [:temp], max_pending: 2]
    {:ok, slow} = DB.subscribe(db, target, opts)
    {:ok, fast} = DB.subscribe(db, target, opts)
    assert_receive {:snapshot, id, _, _} when id == slow.id
    assert_receive {:snapshot, id, _, _} when id == fast.id
    {:ok, 0} = DB.demand(fast)

    for t <- 3..6 do
      {:ok, nil, rev} = DB.execute(db, "SET sensor(1).temp TO $t", t: t)

      assert_receive {:delta, id, ^rev, [{:change, ^target, %{"temp" => ^t}, []}]}
                     when id == fast.id

      assert {:ok, 0} = DB.demand(fast)
    end

    assert_receive {:delta, id, _, [{:change, ^target, %{"temp" => 3}, []}]} when id == slow.id
    assert_receive {:resync_required, id} when id == slow.id
    assert {:ok, %{subscriptions: 1, revision: latest}} = DB.info(db)
    {:ok, fresh} = DB.subscribe(db, target, opts)
    assert_receive {:snapshot, id, ^latest, [{^target, %{"temp" => 6}}]} when id == fresh.id
    {:ok, 0} = DB.demand(fresh)

    {:ok, nil, live} = DB.execute(db, "SET sensor(1).temp TO 7")

    for id <- [fast.id, fresh.id] do
      assert_receive {:delta, ^id, ^live, [{:change, ^target, %{"temp" => 7}, []}]}
    end

    refute_received {:delta, _, _, _}
  end

  test "la migrazione dei canali rileva collisioni e attende la fine della manutenzione",
       %{db: db} do
    keys = [:room, :channel]
    {:ok, :ok, start} = DB.index(db, :sensor, keys, unique: true)
    {:ok, original, ^start} = DB.snapshot(db, {:type, :sensor})

    migrate = fn ->
      DB.migrate_schema(db, :sensor, 0, [room: :string, channel: :integer], convert: [:channel])
    end

    # "07" e "7" diventano la stessa chiave nella cella A.
    assert {:error, %Error{code: :unique_conflict}} = migrate.()
    assert {:ok, ^original, ^start} = DB.snapshot(db, {:type, :sensor})
    assert DB.lookup(db, :sensor, keys, ["A", "07"]) == {:ok, [sensor(1)]}
    assert DB.lookup(db, :sensor, keys, ["A", "7"]) == {:ok, [sensor(2)]}

    {:ok, nil, fixed} = DB.execute(db, ~s|SET sensor(2).channel TO "10"|)
    {:ok, lease} = DB.claim(db, sensor(4))
    assert {:error, %Error{code: :lease_busy}} = migrate.()
    assert {:ok, "07", ^fixed} = DB.execute(db, "RETURN sensor(1).channel")
    assert {:error, %Error{code: :not_found}} = DB.schema(db, :sensor)
    :ok = DB.release(lease)

    assert {:ok, 1, rev} = migrate.()
    assert rev == fixed + 1
    assert {:ok, %{"channel" => "07"}} = DB.at(db, sensor(1), fixed)
    assert {:ok, []} = DB.lookup(db, :sensor, keys, ["A", "07"])
    assert DB.lookup(db, :sensor, keys, ["B", 7]) == {:ok, [sensor(3)]}
    assert DB.range(db, :sensor, keys, ["A", 7], ["A", 10]) == {:ok, [sensor(1), sensor(2)]}
  end
end
