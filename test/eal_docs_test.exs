defmodule EntiaDB.EalDocsTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB

  @tag :tmp_dir
  test "the agent reference runs in order on a fresh database", %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "examples.redb"))
    on_exit(fn -> DB.close(db) end)

    text = File.read!(Path.expand("../llms.txt", __DIR__))
    examples = Regex.scan(~r/^```eal\R(.*?)^```/ms, text, capture: :all_but_first)
    assert examples != []

    for [example] <- examples do
      assert :ok = DB.validate(example)
      run_example(db, example)
    end
  end

  defp run_example(db, "WATCH " <> _ = text) do
    assert {:ok, sub} = DB.subscribe(db, text)
    assert :ok = DB.unsubscribe(sub)
  end

  defp run_example(db, text) do
    assert {:ok, _, _} = DB.execute(db, text)
  end
end
