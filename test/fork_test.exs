defmodule EntiaDB.ForkTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "main.redb")
    {:ok, db} = DB.open(path, wal: true)
    on_exit(fn -> DB.close(db) end)

    {:ok, _, _} =
      DB.execute(db, "ATOMIC CREATE order(1) WITH total = 10 CREATE order(2) WITH total = 30 END")

    %{db: db, path: path}
  end

  defp eal!(db, text, params \\ %{}) do
    assert {:ok, result, _} = DB.execute(db, text, params)
    result
  end

  defp code(db, text) do
    assert {:error, %Error{code: code}} = DB.execute(db, text)
    code
  end

  for mode <- ["", " PERSIST"] do
    test "fork#{mode} and original never affect each other", %{db: db} do
      eal!(db, "FORK trial#{unquote(mode)}")
      eal!(db, "UPDATE order SCAN SET total = 0")
      eal!(db, "CREATE order(3) WITH total = 1")
      assert [%{"total" => 10}, %{"total" => 30}] = eal!(db, "IN FORK trial GET order SCAN")

      eal!(db, "IN FORK trial DELETE order SCAN WHERE total < $max", max: 25)
      eal!(db, "IN FORK trial DEFINE RULE log ON order DELETE DO CREATE log($self.id) END")
      eal!(db, "IN FORK trial DELETE order(2)")
      assert 1 == eal!(db, "IN FORK trial RETURN COUNT log SCAN")
      assert 3 == eal!(db, "RETURN COUNT order SCAN")
      assert "-- no rules" == eal!(db, "SHOW RULES")
    end
  end

  test "SHOW FORKS and DB.forks list memory and saved forks", %{db: db} do
    assert [] == eal!(db, "SHOW FORKS")
    eal!(db, "FORK b PERSIST")
    eal!(db, "FORK a")

    assert [
             %{"name" => "a", "mode" => "memory", "open" => true, "objects" => 2},
             %{"name" => "b", "mode" => "persistent", "open" => true}
           ] = eal!(db, "SHOW FORKS")

    assert {:ok, [%{name: "a", mode: :memory}, %{name: "b", mode: :persistent}]} = DB.forks(db)
    assert :already_exists == code(db, "FORK a PERSIST")
    assert :already_exists == code(db, "FORK b")
    eal!(db, "DROP FORK a")
    assert :not_found == code(db, "IN FORK a GET order(1)")
    assert :not_found == code(db, "DROP FORK a")
  end

  test "a saved fork survives a restart, one in memory does not", %{db: db, path: path} do
    eal!(db, "FORK kept PERSIST")
    eal!(db, "FORK lost")
    eal!(db, "IN FORK kept SET order(1).total TO 77")
    :ok = DB.close(db)

    {:ok, db} = DB.open(path, wal: true)
    assert {:ok, [%{name: "kept", open: false}]} = DB.forks(db)
    # Molti processi lo riaprono insieme: un solo database.
    1..20
    |> Task.async_stream(fn _ -> eal!(db, "IN FORK kept INCREASE order(1).total BY 1") end)
    |> Stream.run()

    assert %{"total" => 97} = eal!(db, "IN FORK kept GET order(1)")
    assert %{"total" => 10} = eal!(db, "GET order(1)")
    eal!(db, "DROP FORK kept")
    assert {:ok, []} = File.ls(path <> ".forks")
    DB.close(db)
  end

  test "DO runs the steps for real and reports each", %{db: db} do
    eal!(db, "FORK t")

    sim =
      eal!(
        db,
        """
        IN FORK t DO
          UPDATE order SCAN WHERE total > $min SET total = total + 1;
          CREATE tmp(1)
          DELETE tmp(1)
          GET order(2)
        END
        """,
        min: 20
      )

    assert [%{changes: [_]}, %{changes: [_]}, _, %{result: %{"total" => 31}}] = sim.steps
    assert sim.result == %{"total" => 31}

    assert [%{object: {:object, "order", 2}, before: %{fields: %{"total" => 30}}}] = sim.changes
    assert %{"total" => 31} = eal!(db, "IN FORK t GET order(2)")

    assert {:error, %Error{code: :already_exists, message: "step 2: " <> _}} =
             DB.execute(db, "IN FORK t DO CREATE a(1) CREATE a(1) END")

    assert 1 == eal!(db, "IN FORK t RETURN COUNT a SCAN")

    assert {:error, %Error{code: :unknown_param}} =
             DB.execute(db, "IN FORK t DO GET order(1) END", x: 1)
  end

  test "the Elixir API gives a database like any other", %{db: db} do
    {:ok, fork} = DB.fork(db, :trial)
    {:ok, ^fork} = DB.get_fork(db, "trial")
    {:ok, _} = DB.write(fork, [{:put, DB.object(:order, 9), %{total: 9}}])
    assert {:ok, %{"total" => 9}} = DB.get(fork, DB.object(:order, 9))
    # Un fork può averne altri, chiusi insieme a lui.
    {:ok, child} = DB.fork(fork, :child)
    assert {:ok, %{"total" => 9}} = DB.get(child, DB.object(:order, 9))
    :ok = DB.drop_fork(db, :trial)
    assert {:error, %Error{code: :closed}} = DB.info(fork)
    assert {:error, %Error{code: :closed}} = DB.info(child)

    assert {:error, %Error{code: :invalid_name}} = DB.fork(db, "../out", persist: true)
    assert {:error, %Error{code: :not_found}} = DB.drop_fork(db, "../main")
    {:ok, plain} = DB.fork(db)
    assert {:error, %Error{code: :invalid_param}} = DB.fork(plain, :x, persist: true)
    DB.close(plain)
  end

  test "closing the database closes its forks", %{db: db} do
    {:ok, fork} = DB.fork(db, :trial)
    :ok = DB.close(db)
    assert {:error, %Error{code: :closed}} = DB.info(fork)
  end

  test "only one of many concurrent creations wins", %{db: db} do
    results =
      1..10
      |> Task.async_stream(fn _ -> DB.fork(db, :one, persist: true) end)
      |> Enum.map(fn {:ok, {status, _}} -> status end)

    assert Enum.count(results, &(&1 == :ok)) == 1
    assert {:ok, [_]} = DB.forks(db)
  end

  test "a snapshot taken during writes is consistent", %{db: db} do
    rows = for i <- 1..20_000, do: {:put, DB.object(:acc, i), %{n: 1}}
    {:ok, _} = DB.write(db, rows)

    writer =
      Task.async(fn ->
        for i <- 1..2_000 do
          move =
            "ATOMIC DECREASE acc(#{i}).n BY 1 INCREASE acc(#{20_001 - i}).n BY 1 END"

          {:ok, _, _} = DB.execute(db, move)
        end
      end)

    for mode <- [false, true], i <- 1..4 do
      {:ok, fork} = DB.fork(db, "s#{i}_#{mode}", persist: mode)
      assert 20_000 == eal!(fork, "RETURN SUM acc.n SCAN")
      :ok = DB.drop_fork(db, "s#{i}_#{mode}")
    end

    Task.await(writer, 60_000)
  end
end
