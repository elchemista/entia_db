defmodule EntiaDB.PageTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  defmodule Task do
    use Ecto.Schema

    schema "task" do
      field(:state, Ecto.Enum, values: [:open, :done])
      field(:due, :utc_datetime_usec)
      field(:cost, :decimal)
    end
  end

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "page.redb")
    {:ok, db} = DB.open(path, wal: true)
    on_exit(fn -> DB.close(db) end)

    tasks =
      for i <- 1..1_000 do
        %Task{
          id: i,
          state: if(rem(i, 2) == 0, do: :open, else: :done),
          due: DateTime.from_unix!(rem(i * 37, 100) * 1_000_000, :microsecond),
          cost: Decimal.new(i)
        }
      end

    {:ok, _} = DB.write(db, Enum.map(tasks, &EntiaDB.Ecto.put_op/1))
    {:ok, _, _} = DB.index(db, :task, [:state, :due])
    %{db: db, path: path}
  end

  @open "GET task WHERE state = $s ORDER BY due DESC"

  test "EAL returns the rows and the next position", %{db: db} do
    assert {:ok, %{rows: [%{"id" => 1}, %{"id" => 2}], next: next}, _} =
             DB.execute(db, "GET task PAGE 2 FIELDS state")

    assert {:ok, %{rows: [%{"id" => 3} = row | _]}, _} =
             DB.execute(db, "GET task PAGE 2 AFTER $next FIELDS state", next: next)

    assert Map.keys(row) == ["id", "state"]
    ast = {:get, {:query, :task, page: 2, after: {:param, :next}}}
    assert {:ok, %{rows: [%{"id" => 3}, _]}, _} = DB.execute(db, ast, next: next)
  end

  test "page/4 walks a list, also after a restart", %{db: db, path: path} do
    {:ok, %{rows: first, next: next}} = DB.page(db, @open, %{s: "open"}, size: 300)
    :ok = DB.close(db)
    {:ok, db} = DB.open(path, wal: true)

    assert {:ok, %{rows: second, next: nil}} =
             DB.page(db, @open <> ";", [s: "open"], size: 300, after: next)

    rows = first ++ second
    assert length(rows) == 500 and length(Enum.uniq(rows)) == 500
    assert rows == Enum.sort_by(rows, &{&1["due"], &1["id"]}, :desc)

    assert {:error, %Error{code: :invalid_param}} =
             DB.page(db, @open, %{s: "done"}, after: next)

    assert {:error, %Error{code: :invalid_param}} = DB.page(db, @open, %{s: "open"}, sizes: 3)
    assert {:error, %Error{code: :invalid_ast}} = DB.page(db, "GET task LIMIT 3")
    DB.close(db)
  end

  test "stream/4 reads only the pages it needs", %{db: db} do
    ids = db |> DB.stream(@open, %{s: "open"}, size: 7) |> Enum.map(& &1["id"])
    assert length(ids) == 500 and Enum.uniq(ids) == ids

    {:ok, before} = DB.metrics(db)
    assert [_, _, _] = db |> DB.stream("GET task", %{}, size: 2) |> Enum.take(3)
    {:ok, now} = DB.metrics(db)
    assert now.executions - before.executions == 2

    assert Enum.empty?(DB.stream(db, "GET ghost"))

    assert_raise Error, ~r/index/, fn ->
      Enum.to_list(DB.stream(db, "GET task WHERE cost = 1"))
    end

    # Ogni passaggio ricomincia: lo stream si può riusare.
    stream = DB.stream(db, "GET task -- tutti", %{}, size: 400)
    for _ <- 1..2, do: assert(Enum.count(stream) == 1_000)
  end

  test "a stream from a fork ignores later changes", %{db: db} do
    {:ok, still} = DB.fork(db, :list)

    count =
      still
      |> DB.stream("GET task", %{}, size: 100)
      |> Stream.each(fn %{"id" => id} -> DB.execute(db, "DELETE task(#{id})") end)
      |> Enum.count()

    assert count == 1_000
    assert {:ok, 0, _} = DB.execute(db, "RETURN COUNT task SCAN")
  end

  test "Ecto pages and streams return structs", %{db: db} do
    since = DateTime.from_unix!(50_000_000, :microsecond)
    clauses = "WHERE state = $s AND due >= $since ORDER BY due"
    params = %{s: "open", since: since}

    {:ok, %{rows: [%Task{state: :open, due: due, cost: %Decimal{}} | _] = rows, next: next}} =
      EntiaDB.Ecto.page(db, Task, clauses, params, size: 100)

    assert due == since
    {:ok, %{rows: more}} = EntiaDB.Ecto.page(db, Task, clauses, params, size: 100, after: next)
    streamed = db |> EntiaDB.Ecto.stream(Task, clauses, params) |> Enum.to_list()
    assert Enum.take(streamed, 200) == rows ++ more
    assert Enum.all?(streamed, &(DateTime.compare(&1.due, since) != :lt))
  end

  test "SHOW gives the command of the next page", %{db: db} do
    {:ok, text, _} = DB.execute(db, "SHOW task WHERE state = $s ORDER BY due PAGE 3", s: "open")
    [_, command] = String.split(text, "-- next page\n")
    assert command =~ "AFTER"
    assert {:ok, "-- 3 task found" <> _, _} = DB.execute(db, command, s: "open")
  end

  test "a long read keeps one consistent state while others write", %{db: db} do
    for ids <- Enum.chunk_every(1..60_000, 10_000),
        do: {:ok, _} = DB.write(db, for(i <- ids, do: {:put, DB.object(:acc, i), %{n: 1}}))

    writer =
      Elixir.Task.async(fn ->
        for i <- 1..3_000 do
          move = "ATOMIC DECREASE acc(#{i}).n BY 1 INCREASE acc(#{60_001 - i}).n BY 1 END"
          {:ok, _, _} = DB.execute(db, move)
        end
      end)

    for _ <- 1..15, do: assert({:ok, 60_000, _} = DB.execute(db, "RETURN SUM acc.n SCAN"))
    Elixir.Task.await(writer, 60_000)
  end
end
