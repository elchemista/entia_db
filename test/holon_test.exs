defmodule EntiaDB.HolonTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "holon.redb"))
    on_exit(fn -> DB.close(db) end)

    {:ok, _, _} =
      DB.execute(db, """
      DEFINE GROUP empire BY player_id FOR fleet
      DEFINE GROUP union BY union_id FOR fleet
      DEFINE ACTOR empire OWNS GROUP empire MAILBOX BUFFERED 50 MS END
      DEFINE ACTOR union STATE alliance MEMBERS GROUP union END
      DEFINE AGGREGATE union_speed MIN speed OVER GROUP union(*)
      DEFINE AGGREGATE union_damage SUM damage BY player_id OVER GROUP union(*)
      """)

    %{db: db}
  end

  defp fleet(n, union, damage, speed),
    do:
      {:put, DB.object(:fleet, n),
       %{"player_id" => n, "union_id" => union, "damage" => damage, "speed" => speed}}

  test "per-group aggregates follow members joining and leaving", %{db: db} do
    {:ok, _} = DB.write(db, [fleet(1, 77, 60, 3), fleet(2, 77, 30, 5), fleet(3, 88, 10, 4)])
    assert {:ok, 3} = DB.aggregate_value(db, "union_speed", 77)
    assert {:ok, 4} = DB.aggregate_value(db, "union_speed", 88)
    assert {:ok, %{1 => 60, 2 => 30}} = DB.aggregate_value(db, "union_damage", 77)

    {:ok, _} = DB.write(db, [{:patch, DB.object(:fleet, 1), %{"union_id" => nil}}])
    assert {:ok, 5} = DB.aggregate_value(db, "union_speed", 77)
    assert {:ok, %{2 => 30}} = DB.aggregate_value(db, "union_damage", 77)

    assert {:ok, members} = DB.actor_members(db, {:actor, :union, 77})
    assert members == [DB.object(:fleet, 2)]
  end

  test "the Elixir API defines a family aggregate too", %{db: db} do
    {:ok, _} = DB.write(db, [fleet(1, 77, 60, 3), fleet(2, 77, 30, 5)])
    {:ok, _, _} = DB.aggregate(db, :union_size, group: {:union, :*}, count: true)
    assert {:ok, 2} = DB.aggregate_value(db, :union_size, 77)
  end
end
