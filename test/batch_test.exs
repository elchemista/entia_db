defmodule EntiaDB.BatchTest do
  # Letture in blocco e scrittura ottimistica usate dagli adattatori (per esempio Ecto).
  use ExUnit.Case, async: true

  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = EntiaDB.open(Path.join(dir, "batch.redb"))
    on_exit(fn -> EntiaDB.close(db) end)
    %{db: db}
  end

  defp order(id), do: EntiaDB.object(:order, id)

  test "ordered append is atomic and bounded scans do not consume jobs", %{db: db} do
    job = {:append, :jobs, %{"task" => "export"}}
    assert {:ok, first} = EntiaDB.write(db, [{:put, order("a"), %{"cost" => 1}}, job])

    assert {:error, %Error{code: :revision_conflict}} =
             EntiaDB.write(db, [job, {:expect, order("a"), nil}])

    assert {:error, %Error{code: :revision_conflict}} = EntiaDB.write(db, [job, job])
    assert {:ok, last} = EntiaDB.write(db, [job])
    assert {:ok, [], _} = EntiaDB.scan(db, :jobs, 0)
    assert {:ok, [{^first, _, _}], _} = EntiaDB.scan(db, :jobs, 1)
    assert {:ok, [{^first, _, _}, {^last, _, _}], _} = EntiaDB.scan(db, :jobs)
    assert {:ok, _} = EntiaDB.write(db, [{:delete, EntiaDB.object(:jobs, first)}])
    assert {:ok, [{^last, _, _}], _} = EntiaDB.scan(db, :jobs, 1)
  end

  test "concurrent append keys follow the native commit order", %{db: db} do
    revisions =
      1..100
      |> Task.async_stream(fn n -> EntiaDB.write(db, [{:append, :jobs, %{"n" => n}}]) end)
      |> Enum.map(fn {:ok, {:ok, rev}} -> rev end)

    assert {:ok, rows, _} = EntiaDB.scan(db, :jobs, 30)
    assert Enum.map(rows, &elem(&1, 0)) == revisions |> Enum.sort() |> Enum.take(30)
    assert {:ok, %{batched_commits: 100}} = EntiaDB.metrics(db)
  end

  test "write commits every operation or none", %{db: db} do
    {:ok, :ok, _} = EntiaDB.index(db, :order, :customer)

    {:ok, rev} =
      EntiaDB.write(db, [
        {:expect, order("a"), nil},
        {:put, order("a"), %{"customer" => "c1", "total" => 10}},
        {:put, order("b"), %{"customer" => "c1", "total" => 5}}
      ])

    assert {:ok, [{"a", version, %{"total" => 10}}, nil], ^rev} =
             EntiaDB.fetch(db, [order("a"), order("zz")])

    assert {:ok, rows, _} = EntiaDB.find(db, :order, :customer, "c1")
    assert rows |> Enum.map(&elem(&1, 0)) |> Enum.sort() == ["a", "b"]

    {:ok, _} =
      EntiaDB.write(db, [{:expect, order("a"), version}, {:patch, order("a"), %{"total" => 11}}])

    assert {:error, %Error{code: :revision_conflict}} =
             EntiaDB.write(db, [
               {:delete, order("b")},
               {:expect, order("a"), version}
             ])

    assert {:ok, rows, _} = EntiaDB.scan(db, :order)
    assert length(rows) == 2
  end

  test "find_many joins several simple and composite keys in one generation", %{db: db} do
    {:ok, :ok, _} = EntiaDB.index(db, :order, :customer)
    {:ok, :ok, _} = EntiaDB.index(db, :order, [:customer, :status])

    {:ok, rev} =
      EntiaDB.write(db, [
        {:put, order("one"), %{"customer" => "a", "status" => "open"}},
        {:put, order("two"), %{"customer" => "a", "status" => "paid"}},
        {:put, order("three"), %{"customer" => "b", "status" => "open"}}
      ])

    assert {:ok, rows, ^rev} = EntiaDB.find_many(db, :order, :customer, ~w(b missing a b))
    assert ["three", "one", "two"] == Enum.map(rows, &elem(&1, 0))
    keys = [["b", "open"], ["a", "open"], ["a", "open"]]
    assert {:ok, rows, ^rev} = EntiaDB.find_many(db, :order, [:customer, :status], keys)
    assert ["three", "one"] == Enum.map(rows, &elem(&1, 0))
    assert {:ok, [], ^rev} = EntiaDB.find_many(db, :order, :customer, [])
    assert {:error, %Error{code: :not_found}} = EntiaDB.find_many(db, :order, :x, ["a"])
    assert {:error, %Error{}} = EntiaDB.find_many(db, :order, [:customer, :status], [["a"]])
  end

  test "patches change only the affected memberships and composite keys", %{db: db} do
    {:ok, _, _} = EntiaDB.execute(db, "DEFINE SPATIAL GROUP nearby FOR order USING x, y CELL 10")
    fields = [:customer, :status]
    {:ok, _, _} = EntiaDB.index(db, :order, fields, unique: true)
    obj = order("one")
    {:ok, _} = EntiaDB.write(db, [{:put, obj, %{customer: 1, status: "new", x: 1, y: 1}}])

    {:ok, rev} = EntiaDB.write(db, [{:patch, obj, %{note: "ok"}}])

    assert {:ok, [{"one", ^rev, %{"note" => "ok"}}], ^rev} =
             EntiaDB.find(db, :order, fields, [1, "new"])

    assert {:ok, [^obj]} = EntiaDB.members(db, {:nearby, "0:0"})

    {:ok, rev} = EntiaDB.write(db, [{:patch, obj, %{status: "paid", y: -1}}])
    assert {:ok, [], ^rev} = EntiaDB.find(db, :order, fields, [1, "new"])
    assert {:ok, [{"one", ^rev, _}], ^rev} = EntiaDB.find(db, :order, fields, [1, "paid"])
    assert {:ok, []} = EntiaDB.members(db, {:nearby, "0:0"})
    assert {:ok, [^obj]} = EntiaDB.members(db, {:nearby, "0:-1"})

    {:ok, _} = EntiaDB.write(db, [{:delete, obj}])
    assert {:ok, [], _} = EntiaDB.find(db, :order, fields, [1, "paid"])
    assert {:ok, []} = EntiaDB.members(db, {:nearby, "0:-1"})
  end

  test "invalid operations are rejected", %{db: db} do
    assert {:error, %Error{code: :invalid_param}} = EntiaDB.write(db, [{:upsert, order("a")}])

    assert {:error, %Error{code: :not_found}} =
             EntiaDB.write(db, [{:patch, order("a"), %{"n" => 1}}])
  end
end
