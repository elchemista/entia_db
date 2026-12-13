defmodule EntiaDB.RulesTest do
  use ExUnit.Case, async: true

  alias EntiaDB.Error

  @moduletag :tmp_dir

  @consume """
  DEFINE RULE consume_on_arrival
    ON ship MOVE FROM group sector(*) TO group sector(*) AS $jump
    DO
      DECREASE $self.fuel BY $self.burn
      REQUIRE $self.fuel >= 0
      SET $self.status TO "docked"
      EMIT "ship_arrived" WITH ship = $self.id, sector = $jump.to
  END
  """

  @refuel """
  DEFINE RULE refuel_from_depot
    ON EVENT "ship_arrived" AS $e
    WHERE EXISTS depot($e.sector) AND depot($e.sector).fuel >= 50
    DO
      DECREASE depot($e.sector).fuel BY 50
      INCREASE ship($e.ship).fuel BY 50
  END
  """

  @travel ~s|MOVE ship("S1") FROM group sector("south") TO group sector("north")|

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "rules.redb")
    {:ok, db} = EntiaDB.open(path)

    {:ok, _, _} =
      EntiaDB.execute(db, """
      ATOMIC
          CREATE ship("S1") WITH fuel = 450, burn = 30, status = "moving"
          JOIN ship("S1") TO group sector("south")
          CREATE depot("north") WITH fuel = 200
      END
      """)

    {:ok, :ok, _} = EntiaDB.execute(db, @consume)
    {:ok, :ok, _} = EntiaDB.execute(db, @refuel)
    on_exit(fn -> EntiaDB.close(db) end)
    %{db: db, path: path}
  end

  defp ship, do: EntiaDB.object(:ship, "S1")
  defp depot, do: EntiaDB.object(:depot, "north")

  test "l'arrivo consuma e rifornisce senza passare da Elixir, in una revisione", %{db: db} do
    {:ok, sector} =
      EntiaDB.subscribe(db, {:group, "sector", "north", "ship"}, fields: [:fuel, :status])

    {:ok, depot_sub} = EntiaDB.subscribe(db, depot(), fields: [:fuel])
    {sector_id, depot_id} = {sector.id, depot_sub.id}
    assert_receive {:snapshot, ^sector_id, _, []}
    assert_receive {:snapshot, ^depot_id, _, _}

    assert {:ok, nil, rev} = EntiaDB.execute(db, @travel)

    assert_receive {:delta, ^sector_id, ^rev,
                    [{:enter, {:object, "ship", "S1"}, %{"fuel" => 470, "status" => "docked"}}]}

    assert_receive {:delta, ^depot_id, ^rev, [{:change, _, %{"fuel" => 150}, []}]}
    assert {:ok, %{"fuel" => 150}} = EntiaDB.get(db, depot())
  end

  test "SIMULATE mostra le regole che scatterebbero", %{db: db} do
    {:ok, %{fired: fired, changes: changes}, _} = EntiaDB.execute(db, "SIMULATE " <> @travel)

    assert [
             %{rule: "consume_on_arrival", object: {:object, "ship", "S1"}, event: nil, depth: 1},
             %{rule: "refuel_from_depot", object: nil, event: "ship_arrived", depth: 2}
           ] = fired

    assert length(changes) == 2
    assert {:ok, %{"fuel" => 200}} = EntiaDB.get(db, depot())
  end

  test "un REQUIRE in una regola annulla anche lo spostamento", %{db: db} do
    {:ok, nil, _} = EntiaDB.execute(db, ~s|SET ship("S1").burn TO 1000|)

    assert {:error, %Error{code: :requirement_failed, message: message}} =
             EntiaDB.execute(db, @travel)

    assert message =~ "rule `consume_on_arrival`"
    assert {:ok, [{:object, "ship", "S1"}]} = EntiaDB.members(db, {:sector, "south"})
  end

  test "le regole sopravvivono alla riapertura e DROP RULE le rimuove", %{db: db, path: path} do
    assert {:ok, ["consume_on_arrival", "refuel_from_depot"]} = EntiaDB.rules(db)
    {:ok, :ok, _} = EntiaDB.execute(db, "DROP RULE refuel_from_depot")
    :ok = EntiaDB.close(db)

    {:ok, db} = EntiaDB.open(path)
    assert {:ok, ["consume_on_arrival"]} = EntiaDB.rules(db)
    {:ok, nil, _} = EntiaDB.execute(db, @travel)
    assert {:ok, %{"fuel" => 420}} = EntiaDB.get(db, ship(), fields: [:fuel])
    assert {:ok, %{"fuel" => 200}} = EntiaDB.get(db, depot())
    EntiaDB.close(db)
  end

  test "regole non valide restituiscono errori con posizione", %{db: db} do
    assert {:error, %Error{code: :unknown_param, message: message}} =
             EntiaDB.execute(db, "DEFINE RULE r ON ship CREATE DO SET $ghost.a TO 1 END")

    assert message =~ "$self"

    assert {:error, %Error{code: :syntax_error, position: {2, _}}} =
             EntiaDB.execute(db, "DEFINE RULE r ON ship CREATE\nSET $self.a TO 1 END")

    assert {:error, %Error{code: :invalid_param}} =
             EntiaDB.execute(db, "DEFINE RULE r ON ship CREATE DO SET $self.a TO 1 END", x: 1)

    assert {:error, %Error{code: :not_found}} = EntiaDB.execute(db, "DROP RULE nope")
  end
end
