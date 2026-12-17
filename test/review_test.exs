defmodule EntiaDB.ReviewTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "review.redb"))
    on_exit(fn -> DB.close(db) end)
    %{db: db}
  end

  defp ship(n), do: DB.object(:ship, n)

  defp eventually(fun, tries \\ 100) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("condition never became true")
      true -> Process.sleep(20) && eventually(fun, tries - 1)
    end
  end

  defp field(db, object, name) do
    {:ok, fields} = DB.get(db, object)
    fields[name]
  end

  describe "scheduled actions" do
    setup %{db: db} do
      {:ok, _, _} = DB.define_action(db, :arrive, ~s|SET $self.status TO "arrived"|)
      {:ok, _} = DB.write(db, [{:put, ship(1), %{"status" => "travelling"}}])
      :ok
    end

    test "run in the engine at their deadline", %{db: db} do
      {:ok, _} = DB.schedule(db, :arrive, ship(1), after: 300)
      assert field(db, ship(1), "status") == "travelling"
      eventually(fn -> field(db, ship(1), "status") == "arrived" end)
    end

    test "are dropped when their condition no longer holds", %{db: db} do
      {:ok, _, _} =
        DB.execute(db, """
        SCHEDULE ACTION arrive FOR ship(1) AFTER 50 MILLISECONDS
          REQUIRE ship(1).status = "travelling" KEY "trip:1"
        """)

      {:ok, _} = DB.write(db, [{:patch, ship(1), %{"status" => "recalled"}}])
      Process.sleep(200)
      assert field(db, ship(1), "status") == "recalled"
    end

    test "the same key replaces, cancel removes, all inside one write", %{db: db} do
      {:ok, _} =
        DB.write(db, [
          {:patch, ship(1), %{"departed" => true}},
          {:schedule, :arrive, ship(1), after: 60_000, key: "trip:1"}
        ])

      {:ok, _} = DB.schedule(db, :arrive, ship(1), after: 30, key: "trip:1")
      eventually(fn -> field(db, ship(1), "status") == "arrived" end)

      {:ok, _} = DB.write(db, [{:patch, ship(1), %{"status" => "travelling"}}])
      {:ok, _} = DB.schedule(db, :arrive, ship(1), after: 50, key: "trip:2")
      {:ok, _} = DB.cancel_schedule(db, "trip:2")
      Process.sleep(200)
      assert field(db, ship(1), "status") == "travelling"
    end
  end

  test "explain distinguishes creation and deletion without mutating the object", %{db: db} do
    object = DB.object(:item, 7)
    create = "CREATE item(7) WITH stock = 12"

    assert {:ok,
            %{changes: [%{action: :create, object: ^object, fields: %{"stock" => {nil, 12}}}]}} =
             DB.explain(db, create)

    assert {:error, %Error{code: :not_found}} = DB.get(db, object, delivery: :binary)

    {:ok, _, _} = DB.execute(db, create)

    assert {:ok,
            %{changes: [%{action: :delete, object: ^object, fields: %{"stock" => {12, nil}}}]}} =
             DB.explain(db, "DELETE item(7)")

    assert {:ok, %{"stock" => 12}} = DB.get(db, object)
  end

  test "invalid units, delays and selectors return validation errors", %{db: db} do
    object = DB.object(:item, 7)

    for result <- [
          DB.temporal(db, object, :stock, initial: 1, rate: 1, unit: :invalid),
          DB.send(db, object, :restock, %{}, after: :never),
          DB.group(db, :small, type: :item, where: {:stock}),
          DB.aggregate(db, :total, sum: :stock),
          DB.subscribe_relations(db, object, [])
        ] do
      assert {:error, %Error{code: :invalid_param, phase: :validate}} = result
    end
  end

  test "explain lists the consequences and expect: refuses a stale plan", %{db: db} do
    {:ok, _, _} = DB.execute(db, "DEFINE GROUP sector BY sector_id FOR ship")
    {:ok, _} = DB.write(db, [{:put, ship(1), %{"sector_id" => 1, "fuel" => 10}}])
    {:ok, watcher} = DB.subscribe(db, {:sector, 2})
    assert_receive {:snapshot, _, _, _}

    action = ~s|ATOMIC DECREASE ship(1).fuel BY 4 SET ship(1).sector_id TO 2 EMIT "moved" END|
    assert {:ok, explained} = DB.explain(db, action)
    assert [%{object: {:object, "ship", 1}, action: :update} = change] = explained.changes
    assert change.fields["fuel"] == {10, 6}
    assert change.entered == [{:group, "sector", 2}]
    assert change.exited == [{:group, "sector", 1}]
    assert [{:event, "moved", _}] = explained.events
    assert explained.subscriptions == 1

    {:ok, _} = DB.write(db, [{:patch, ship(1), %{"fuel" => 9}}])

    assert {:error, %Error{code: :stale_simulation}} =
             DB.execute(db, action, %{}, expect: explained.basis)

    {:ok, again} = DB.explain(db, action)
    assert {:ok, _, _} = DB.execute(db, action, %{}, expect: again.basis)
    assert field(db, ship(1), "fuel") == 5
    :ok = DB.unsubscribe(watcher)
  end

  test "a fork is an isolated copy", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, ship(1), %{"hp" => 10}}])
    {:ok, trial} = DB.fork(db)
    {:ok, _} = DB.write(trial, [{:patch, ship(1), %{"hp" => 0}}])
    assert field(trial, ship(1), "hp") == 0
    assert field(db, ship(1), "hp") == 10
    :ok = DB.close(trial)
    assert field(db, ship(1), "hp") == 10
  end

  test "a view follows a relation and reacts when the related object changes", %{db: db} do
    {:ok, _, _} =
      DB.execute(db, """
      ATOMIC
        CREATE pilot(1) WITH name = "Vega", status = "active"
        CREATE ship(1) WITH energy = 80
        JOIN ship(1) TO group fleet(12)
        LINK ship(1) TO pilot(1) AS commander
      END
      """)

    {:ok, view} =
      DB.subscribe(db, {:fleet, 12},
        related: [commander: {:commander, :outgoing, [:name, :status]}],
        where: {"commander.status", "active"},
        fields: ["energy", "commander.name"]
      )

    assert_receive {:snapshot, _, _, [{{:object, "ship", 1}, row}]}
    assert row == %{"energy" => 80, "commander.name" => "Vega"}

    # Cambia solo il pilota: la nave riceve il delta.
    {:ok, _, rev} = DB.execute(db, ~s|SET pilot(1).name TO "Altair"|)

    assert_receive {:delta, _, ^rev,
                    [{:change, {:object, "ship", 1}, %{"commander.name" => "Altair"}, []}]}

    {:ok, _, rev} = DB.execute(db, ~s|SET pilot(1).status TO "resting"|)
    assert_receive {:delta, _, ^rev, [{:exit, {:object, "ship", 1}}]}
    :ok = DB.unsubscribe(view)
  end

  test "open(max_pending:) bounds direct subscriptions that never confirm", %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "window.redb"), max_pending: 2)
    {:ok, sub} = DB.subscribe(db, {:type, :ship})
    {:ok, free} = DB.subscribe(db, {:type, :ship}, max_pending: :infinity)

    for n <- 1..3, do: {:ok, _} = DB.write(db, [{:put, ship(n), %{"n" => n}}])
    bounded = sub.id
    assert_receive {:resync_required, ^bounded}
    refute_received {:resync_required, _}
    :ok = DB.unsubscribe(free)
    DB.close(db)
  end

  test "the runtime delivers to the ready owner among many idle ones", %{db: db} do
    {:ok, _, _} = DB.execute(db, "DEFINE ACTOR courier MAILBOX MEMORY END")
    leases = for n <- 1..200, do: elem(DB.claim(db, {:actor, :courier, n}), 1)
    {:ok, nil, _} = DB.send(db, {:actor, :courier, 137}, :ping, %{})
    assert_receive {:entia_db, %DB.Message{name: "ping", lease: lease}}, 2_000
    assert lease.object == {:actor, :courier, 137}
    Enum.each(leases, &DB.release/1)
  end

  test "concurrent commits are delivered in revision order without gaps", %{db: db} do
    {:ok, sub} = DB.subscribe(db, {:type, :ship})
    assert_receive {:snapshot, _, start, []}

    1..8
    |> Task.async_stream(
      fn worker ->
        for n <- 1..100,
            do: {:ok, _} = DB.write(db, [{:put, ship(worker * 1000 + n), %{"n" => n}}])
      end,
      max_concurrency: 8
    )
    |> Stream.run()

    revisions =
      for _ <- 1..800 do
        assert_receive {:delta, _, rev, [_]}, 2_000
        rev
      end

    assert revisions == Enum.to_list((start + 1)..(start + 800))
    :ok = DB.unsubscribe(sub)
  end

  test "a schedule survives a reopen and fires afterwards", %{tmp_dir: dir} do
    path = Path.join(dir, "reopen.redb")
    {:ok, db} = DB.open(path)
    {:ok, _, _} = DB.define_action(db, :arrive, ~s|SET $self.status TO "arrived"|)
    {:ok, _} = DB.write(db, [{:put, ship(1), %{"status" => "travelling"}}])
    {:ok, _} = DB.schedule(db, :arrive, ship(1), after: 300)
    :ok = DB.close(db)

    {:ok, db} = DB.open(path)
    eventually(fn -> field(db, ship(1), "status") == "arrived" end)
    DB.close(db)
  end

  describe "SCHEDULE in EAL" do
    setup %{db: db} do
      {:ok, _, _} =
        DB.define_action(
          db,
          :dock,
          "ATOMIC SET $self.status TO \"docked\" SET $self.port TO $port END"
        )

      {:ok, _} = DB.write(db, [{:put, ship(1), %{"status" => "idle"}}])
      :ok
    end

    test "inside an action, with parameters, a condition and a key", %{db: db} do
      {:ok, _, _} =
        DB.execute(
          db,
          """
          ATOMIC
            SET $ship.status TO "travelling"
            SCHEDULE ACTION dock FOR $ship AFTER $ms MILLISECONDS WITH port = $to
              REQUIRE $self.status = "travelling" KEY $key PRIORITY 2
          END
          """,
          ship: ship(1),
          ms: 40,
          to: 7,
          key: "trip:1"
        )

      eventually(fn -> field(db, ship(1), "status") == "docked" end)
      assert field(db, ship(1), "port") == 7
    end

    test "from a rule, and cancelled in EAL", %{db: db} do
      {:ok, _, _} =
        DB.execute(db, """
        DEFINE RULE depart ON ship CHANGE status WHERE $self.status = "travelling" DO
          SCHEDULE ACTION dock FOR $self AFTER 40 MILLISECONDS WITH port = 3 KEY "depart"
        END
        """)

      {:ok, _, _} = DB.execute(db, ~s|SET ship(1).status TO "travelling"|)
      eventually(fn -> field(db, ship(1), "port") == 3 end)

      {:ok, _} = DB.write(db, [{:patch, ship(1), %{"status" => "idle", "port" => nil}}])
      {:ok, _, _} = DB.execute(db, ~s|SET ship(1).status TO "travelling"|)
      {:ok, _, _} = DB.execute(db, ~s|CANCEL SCHEDULE "depart"|)
      Process.sleep(200)
      assert field(db, ship(1), "port") == nil
    end
  end

  test "spatial cells as the engine computes them", %{db: db} do
    {:ok, _, _} = DB.execute(db, "DEFINE SPATIAL GROUP nearby FOR ship USING x, y CELL 100")
    {:ok, _} = DB.write(db, [{:put, ship(1), %{"x" => 120, "y" => -30}}])
    assert DB.spatial_cell(120, -30, 100) == "1:-1"
    assert {:ok, [_]} = DB.members(db, {:nearby, DB.spatial_cell(120, -30, 100)})
    assert "1:-1" in DB.spatial_cells(150, 10, 60, 100)
    # x 90..210 copre le colonne 0..2, y -50..70 le righe -1..0.
    assert length(DB.spatial_cells(150, 10, 60, 100)) == 6
  end
end
