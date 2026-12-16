defmodule EntiaDB.NestedTreeTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "tree.redb"))
    on_exit(fn -> DB.close(db) end)

    {:ok, _, _} =
      DB.execute(db, """
      DEFINE GROUP orbit BY parent_id FOR body WITHIN body
      DEFINE GROUP system BY system_id FOR body
      """)

    {:ok, _} =
      DB.write(db, [
        {:put, DB.object(:body, "sun"), %{"system_id" => "sun"}},
        {:put, DB.object(:body, "vega"), %{"system_id" => "vega"}},
        {:put, DB.object(:body, "earth"), %{"parent_id" => "sun"}},
        {:put, DB.object(:body, "moon"), %{"parent_id" => "earth"}}
      ])

    %{db: db}
  end

  test "every body follows the system of its root", %{db: db} do
    moon = DB.object(:body, "moon")
    {:ok, members} = DB.members(db, {:system, "sun"})
    assert moon in members and length(members) == 3

    {:ok, sub} = DB.subscribe(db, {:group, :system, "vega"}, fields: [:parent_id])
    assert_receive {:snapshot, _, _, [_]}

    {:ok, nil, _} = DB.execute(db, ~s|SET body("earth").parent_id TO "vega"|)
    assert_receive {:delta, _, _, changes}
    assert Enum.any?(changes, &match?({:enter, ^moon, _}, &1))
    assert {:ok, [_]} = DB.members(db, {:system, "sun"})
    :ok = DB.unsubscribe(sub)
  end

  test "a cycle is refused", %{db: db} do
    assert {:error, %DB.Error{code: :cyclic_containment}} =
             DB.execute(db, ~s|SET body("sun").parent_id TO "moon"|)
  end
end
