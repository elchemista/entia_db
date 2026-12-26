defmodule EntiaDB.EalIntegrationTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "data.redb"), wal: true)
    on_exit(fn -> DB.close(db) end)
    %{db: db}
  end

  defp run!(db, text) do
    assert {:ok, value, _} = DB.execute(db, text)
    value
  end

  defp put!(db, rows) do
    {:ok, _} = DB.write(db, for({i, fields} <- rows, do: {:put, DB.object(:t, i), fields}))
  end

  defp index!(db, fields) do
    {:ok, :ok, _} = DB.index(db, :t, fields)
  end

  test "a secondary index ending in id must not hide EAL rows", %{db: db} do
    run!(db, "ATOMIC CREATE t(1) WITH n = 1 CREATE t(2) WITH n = 1 END")
    sql = "GET t SCAN WHERE n = 1 PAGE 1"
    before = run!(db, sql)
    assert [%{"id" => 1}] = before.rows
    index!(db, [:n, :id])
    index!(db, :id)
    assert run!(db, sql) == before
    assert 2 == run!(db, "RETURN COUNT t WHERE id > 0")
    run!(db, "UPDATE t WHERE id > 0 SET n = n + 1")
    assert 4 == run!(db, "RETURN SUM t.n SCAN")
  end

  test "rows expose the actual key, even with an id in the payload", %{db: db} do
    put!(db, [{1, %{id: 42, n: 9}}])
    assert [%{"id" => 1}] = run!(db, "GET t WHERE id = 1")
    assert [%{"id" => 1}] = run!(db, "GET t SCAN FIELDS id")
    assert 1 == run!(db, "RETURN SUM t.id SCAN")
    assert 1 == run!(db, "RETURN MIN t.id SCAN")
    assert {:ok, %{"id" => 42}} = DB.get(db, DB.object(:t, 1))
  end

  test "explicit ORDER BY id compares keys across pages", %{db: db} do
    put!(db, for(i <- 1..5, do: {i, %{id: 10 - i, n: i}}))
    stream = DB.stream(db, "GET t ORDER BY id", %{}, size: 1)
    assert Enum.map(Enum.take(stream, 6), & &1["n"]) == [1, 2, 3, 4, 5]
  end

  test "a long index read resumes on a lazy default", %{db: db, tmp_dir: dir} do
    put!(db, for(i <- 1..12_000, do: {i, %{hp: 10}}))
    File.write!(Path.join(dir, "20261224090000_magic.exs"), "add_fields :t, mana: {:integer, 0}")
    {:ok, 1, _} = EntiaDB.Migrator.run(db, dir)
    index!(db, :mana)
    assert 12_000 == run!(db, "RETURN COUNT t SCAN WHERE mana + 0 = 0")
    assert {:ok, 12_000, _} = DB.execute(db, "RETURN COUNT t WHERE mana = 0")
  end

  test "prepared scans belong to one instance", %{db: db} do
    {:ok, plan} = DB.prepare(db, "GET t SCAN")
    {:ok, fork} = DB.fork(db, :trial)
    run!(fork, "CREATE t(7)")
    assert {:error, %Error{code: :foreign_plan}} = DB.execute(fork, plan)
  end

  test "constant arithmetic does not silently select every row for delete", %{db: db} do
    put!(db, [{1, %{n: 1}}, {2, %{n: 2}}])

    assert {:error, %Error{phase: :validate}} =
             DB.execute(db, "SIMULATE DELETE t SCAN WHERE n = 99 OR 1 + 1 = 2")
  end

  test "a cursor is bound to the content of binary parameters", %{db: db} do
    put!(
      db,
      for({i, b} <- [{1, "b"}, {2, "a"}, {3, "b"}, {4, "a"}], do: {i, %{tag: DB.bytes(b)}})
    )

    index!(db, :tag)
    sql = "GET t WHERE tag = $tag"
    {:ok, a} = DB.page(db, sql, %{tag: DB.bytes("a")}, size: 1)
    assert is_binary(a.next)

    assert {:error, %Error{code: :invalid_param}} =
             DB.page(db, sql, %{tag: DB.bytes("b")}, size: 1, after: a.next)

    ast = fn tag ->
      filter = {:==, {:field, :tag}, {:lit, DB.bytes(tag)}}
      {:get, {:query, :t, where: filter, page: 1, after: {:param, :next}}}
    end

    {:ok, %{next: next}, _} = DB.execute(db, ast.("a"), next: nil)
    assert {:error, %Error{code: :invalid_param}} = DB.execute(db, ast.("b"), next: next)
    assert {:ok, %{rows: [%{"id" => 4}]}, _} = DB.execute(db, ast.("a"), next: next)
  end

  test "the order field can be an equality on an indexed field", %{db: db} do
    put!(db, [{1, %{n: 1}}, {2, %{n: 1}}])
    index!(db, :n)

    assert {:ok, %{rows: [%{"id" => 2}], next: next}} =
             DB.page(db, "GET t WHERE n = 1 ORDER BY n DESC", %{}, size: 1)

    assert is_binary(next)

    assert {:ok, %{rows: [%{"id" => 1}], next: nil}} =
             DB.page(db, "GET t WHERE n = 1 ORDER BY n DESC", %{}, size: 1, after: next)
  end

  test "creating an index must not break an exact key lookup", %{db: db} do
    put!(db, [{1, %{n: 2}}])
    sql = "GET t WHERE id = 1 ORDER BY n PAGE 1"
    before = run!(db, sql)
    index!(db, :n)
    assert {:ok, ^before, _} = DB.execute(db, sql)
  end

  test "page size never silently replaces a filter parameter", %{db: db} do
    put!(db, [{1, %{n: 1}}, {2, %{n: 2}}])
    index!(db, :n)

    assert {:ok, %{rows: [%{"id" => 2}]}} =
             DB.page(db, "GET t WHERE n = $__page_size", %{__page_size: 2}, size: 1)

    assert [%{"id" => 2}] =
             Enum.to_list(
               DB.stream(db, "GET t WHERE n = $__page_after", %{"__page_after" => 2}, size: 1)
             )

    assert {:error, %Error{code: :duplicate_argument}} =
             DB.page(db, "GET t WHERE n = $x", x: 1, x: 2)
  end

  test "SHOW reports the revision that contains the displayed object", %{db: db} do
    # The only stamp present at each commit has that revision as its id.
    {:ok, _, 1} = DB.execute(db, "CREATE stamp(1)")

    writer =
      Task.async(fn ->
        for n <- 2..500 do
          assert {:ok, _, ^n} =
                   DB.execute(db, "ATOMIC DELETE stamp($a) CREATE stamp($b) END", a: n - 1, b: n)
        end
      end)

    for _ <- 1..500 do
      assert {:ok, text, revision} = DB.execute(db, "SHOW stamp SCAN")
      assert text =~ "GET stamp(#{revision})"
    end

    Task.await(writer, 30_000)
  end

  test "SHOW continuation works after a trailing comment", %{db: db} do
    put!(db, [{1, %{}}, {2, %{}}])
    [_, command] = run!(db, "SHOW t PAGE 1 -- tasks") |> String.split("-- next page\n")
    assert run!(db, command) =~ "GET t(2)"
  end

  test "the next cursor returned for a valid large sort field can be used", %{db: db} do
    text = String.duplicate("a", 1_048_576)
    put!(db, [{1, %{text: text}}, {2, %{text: text}}])
    index!(db, :text)
    sql = "GET t ORDER BY text FIELDS id"
    {:ok, first} = DB.page(db, sql, %{}, size: 1)
    assert byte_size(first.next) > 1_048_576
    assert {:error, %Error{code: :limit_exceeded}} = DB.execute(db, "RETURN $s", s: first.next)
    assert {:error, %Error{code: :limit_exceeded}} = DB.execute(db, "SHOW t ORDER BY text PAGE 1")

    assert {:ok, %{rows: [%{"id" => 2}], next: nil}} =
             DB.page(db, sql, %{}, size: 1, after: first.next)
  end

  test "the last semicolon may precede a comment", %{db: db} do
    put!(db, [{1, %{}}])
    assert {:ok, %{rows: [%{"id" => 1}]}} = DB.page(db, "GET t; -- tasks")
  end

  test "page accepts only an executable GET", %{db: db} do
    for text <- ["VALIDATE GET t", "SIMULATE GET t", "GET t(1)", "GET t PAGE 1", "DELETE t SCAN"] do
      assert {:error, %Error{code: :invalid_ast}} = DB.page(db, text)
      assert_raise Error, fn -> Enum.to_list(DB.stream(db, text)) end
    end
  end

  test "a step reports all effects of AFTER COMMIT jobs", %{db: db} do
    run!(db, "CREATE t(1) WITH n = 1")
    run!(db, "DEFINE ACTION inc AS INCREASE $self.n BY 1")

    run!(
      db,
      ~s|DEFINE RULE notify ON EVENT "ping" AFTER COMMIT DO SEND "ok" TO t(1) SCHEDULE ACTION inc FOR t(1) AFTER 1 SECONDS EMIT further END|
    )

    run!(db, ~s|DEFINE RULE follow ON EVENT "further" DO INCREASE t(1).n BY 1 END|)
    out = run!(db, "SIMULATE DO EMIT ping GET t(1) END")
    assert out.result == %{"n" => 2}
    assert [step, _] = out.steps
    assert step.failed == []

    assert {length(step.mail), length(step.schedules), Enum.map(step.fired, & &1.rule)} ==
             {1, 1, ["notify", "follow"]}
  end

  test "resuming a scan conserves the action byte budget", %{db: db} do
    put!(db, for(i <- 1..12_000, do: {i, %{n: 1}}))
    script = ~s|ATOMIC REQUIRE (COUNT t SCAN WHERE id > 0 AND $s != "y") > 0 CREATE ok(1) END|
    params = %{s: String.duplicate("x", 16_384)}
    assert {:error, %Error{code: :limit_exceeded}} = DB.execute(db, script, params)

    assert {:error, %Error{code: :limit_exceeded}} =
             DB.execute(db, "SIMULATE DO " <> script <> " END", params)
  end

  test "an existing dotted action name still works via text", %{db: db} do
    run!(db, "DEFINE ACTION shop.add AS RETURN 123")
    assert {:ok, 123, _} = DB.execute(db, :"shop.add")
    assert {:ok, 123, _} = DB.execute(db, "EXECUTE shop.add")
    assert {:ok, %{result: 123}} = DB.explain(db, :"shop.add")
    assert 123 == run!(db, run!(db, "SHOW ACTIONS"))
    run!(db, "DEFINE ACTION shop.sum AS RETURN $a + $b")
    assert 3 == run!(db, "EXECUTE shop.sum WITH a = 1, b = 2")
    {:ok, :ok, _} = DB.define_action(db, "add-item", "RETURN 7")
    [command | _] = String.split(run!(db, "SHOW ACTIONS"), "
")
    assert 7 == run!(db, command)
  end

  test "a handler can pass self through EXECUTE", %{db: db} do
    run!(db, "DEFINE ACTION inc AS INCREASE $target.n BY $delta")

    assert {:ok, :ok, _} =
             DB.on_message(db, :t, :inc, "EXECUTE inc WITH target = $self, delta = $amount")

    run!(db, "CREATE t(1) WITH n = 2")
    obj = DB.object(:t, 1)
    {:ok, _, _} = DB.send(db, obj, :inc, %{amount: 3})
    {:ok, lease} = DB.claim(db, obj)
    assert_receive {:entia_db, %EntiaDB.Message{} = msg}, 2_000
    assert {:ok, _, _} = DB.handle(msg)
    :ok = DB.release(lease)
    assert 5 == run!(db, "RETURN t(1).n")
  end

  test "a service can pass a scalar slot through EXECUTE", %{db: db} do
    run!(db, "DEFINE ACTION example AS RETURN $amount + 1")

    spec = %{
      id: "test",
      action: "EXECUTE example WITH amount = $x",
      phrases: ["TEST {x}"],
      slots: [x: :integer],
      context: [],
      examples: ["TEST 7"]
    }

    assert {:ok, _} = DB.define_service(db, :svc, [spec])
    {:ok, request} = EntiaDB.Service.resolve(db, :svc, "TEST 7")
    assert {:ok, 8, _} = EntiaDB.Service.execute(db, :svc, request)
  end

  test "structured EXECUTE requires exactly one name in a param tuple", %{db: db} do
    assert {:error, %Error{code: :invalid_ast}} =
             DB.prepare(db, {:execute, :inc, target: {:param, :first, :second}})
  end

  test "a reduction in a structured query rejects LIMIT like text does", %{db: db} do
    put!(db, [{1, %{}}, {2, %{}}])
    assert {:error, %Error{}} = DB.execute(db, "RETURN COUNT t SCAN LIMIT 1")

    for clause <- [limit: 1, order: :id, page: 1] do
      assert {:error, %Error{code: :invalid_ast}} =
               DB.execute(db, {:return, [{:count, {:query, :t, [clause, scan: true]}}]})
    end
  end
end
