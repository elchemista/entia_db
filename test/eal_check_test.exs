defmodule EntiaDB.EalCheckTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  test "complete EAL inputs can be checked without an instance, catalog or arguments" do
    for text <- [
          "-- header\n get task where done = $done order by id page $size after $next;",
          "ATOMIC CREATE task(1) WITH done = false RETURN task(1).id END",
          "GET task LIMIT 0",
          "GET task PAGE 4096 AFTER null",
          "VALIDATE EXECUTE inventory.add",
          "WATCH task WHERE done = false RETURN id ON ENTER, CHANGE",
          "DEFINE TYPE task PERSIST MEMORY",
          "DEFINE RULE added ON task CREATE DO SET $self.done TO false END",
          "DROP RULE added",
          "DEFINE ACTION inventory.add AS INCREASE $item.qty BY $n",
          "SHOW task WHERE done = false PAGE 20",
          "TRACE EVENT created",
          "SIMULATE DO CREATE task(1); GET task(1) END",
          "FORK preview MEMORY",
          "SHOW FORKS",
          "IN FORK preview DO CREATE task(1); GET task(1) END",
          "IN FORK preview IN FORK next SHOW TYPES",
          "DROP FORK preview"
        ] do
      assert :ok == DB.check_syntax(text), text
      assert :ok == DB.validate(text), text
    end
  end

  test "syntax checks consume the full input, including fork bodies, with original positions" do
    for {source, pos, hint} <- [
          {"-- only a comment\n", {2, 1}, "statement"},
          {"GTE task", {1, 1}, "did you mean `GET`"},
          {"GET task\n  WEHRE x = 1", {2, 3}, "did you mean `WHERE`"},
          {"RETURN 1; DELETE task(1)", {1, 11}, "ATOMIC"},
          {"ATOMIC\n  CREATE task(1)\n", {3, 1}, "END"},
          {"IN FORK f IN FORK g\n  GET task WHERE", {2, 17}, "expression"},
          {"WATCH task ON", {1, 14}, "ENTER"},
          {"RETURN \"é界\" @", {1, 13}, "unexpected"},
          {"-- π\nDEFINE ACTION x AS\n  RETRUN 1", {3, 3}, "did you mean `RETURN`"}
        ] do
      assert {:error, %Error{phase: :parse, code: :syntax_error, position: ^pos} = e} =
               DB.check_syntax(source)

      assert e.message =~ hint
      assert {:error, ^e} = DB.validate(source)
    end
  end

  test "invalid encoding, non-text and size limits return errors" do
    for input <- [<<255>>, nil, 1, [:invalid]] do
      assert {:error, %Error{code: :type_error, phase: :parse}} = DB.check_syntax(input)
      assert {:error, %Error{code: :type_error, phase: :parse}} = DB.validate(input)
    end

    assert {:error, %Error{code: :limit_exceeded}} =
             DB.check_syntax(String.duplicate(" ", 65_537))
  end

  test "static checks identify clauses, step numbers, rule bindings and parameter conflicts" do
    for {text, pos, hint} <- [
          {"GET task\n  PAGE 0", {2, 3}, "4096"},
          {"SHOW task PAGE 4097", {1, 11}, "4096"},
          {"GET task\n LIMIT 3 PAGE 1", {2, 2}, "remove LIMIT"},
          {"GET task AFTER $cursor", {1, 10}, "PAGE"},
          {"GET task PAGE 1 AFTER \"bad\"", {1, 17}, "next"},
          {"DELETE task SCAN\n  WHERE id = id", {2, 3}, "itself"},
          {"ATOMIC SET $x.n TO 2\n RETURN $x END", {2, 2}, "both"},
          {"IN FORK foo DO RETURN 1;\n GET task PAGE -1 END", {2, 11}, "step 2"},
          {"SIMULATE DO RETURN 1;\n GET task PAGE 0 END", {2, 11}, "step 2"},
          {"DEFINE ACTION a AS\n GET task PAGE 0", {2, 11}, "4096"},
          {"DEFINE RULE r ON task CREATE DO\n RETURN 1 END", {2, 2}, "no result"},
          {"DEFINE RULE r ON task CREATE DO SET $other.n TO 1 END", {1, 1}, "not bound"}
        ] do
      assert :ok = DB.check_syntax(text)
      assert {:error, %Error{phase: :validate, position: ^pos} = error} = DB.validate(text)
      assert error.message =~ hint
    end
  end

  test "structural checks preserve the AST path, including the clause value" do
    assert :ok = DB.validate({:get, {:query, :task, page: {:param, :size}}})

    assert {:error, %Error{code: :type_error, path: "$[2][1][2][1][1]", position: nil}} =
             DB.validate({:get, {:query, :task, scan: true, page: 0}})

    assert {:error, %Error{code: :type_error, path: "$[2][1][2].page"}} =
             DB.validate({:get, {:query, :task, %{page: 0}}})

    assert {:error, %Error{code: :unsupported_version}} = DB.validate({:eal, 99, {:get, :task}})
  end

  @tag :tmp_dir
  test "validation agrees with preparation and leaves registration to execution", %{tmp_dir: dir} do
    path = Path.join(dir, "check.redb")
    {:ok, db} = DB.open(path)
    text = "-- demo\n define action \"a AS b\" as\n RETURN $n + 1;"

    try do
      assert {:ok, %{revision: rev}} = DB.info(db)
      assert :ok = DB.validate(text)
      assert :ok = DB.check_syntax("DELETE task(1)")
      assert {:ok, []} = DB.actions(db)
      assert {:ok, %{revision: ^rev}} = DB.info(db)

      for source <- ["GET task PAGE 0", "GET task\n WHERE id = id", "ATOMIC RETURN 1"] do
        assert {:error, error} = DB.validate(source)
        assert {:error, ^error} = DB.prepare(db, source)
      end

      assert {:ok, :ok, _} = DB.execute(db, text)
      assert {:ok, 42, _} = DB.execute(db, ~s(EXECUTE "a AS b"), n: 41)

      assert {:error, %Error{position: {2, 2}}} =
               DB.execute(db, "DEFINE ACTION bad AS\n GTE task")
    after
      DB.close(db)
    end

    {:ok, reopened} = DB.open(path)
    on_exit(fn -> DB.close(reopened) end)
    assert {:ok, ["a AS b"]} = DB.actions(reopened)
    assert {:ok, 3, _} = DB.execute(reopened, ~s(EXECUTE "a AS b"), n: 2)
  end
end
