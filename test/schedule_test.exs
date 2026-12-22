defmodule EntiaDB.ScheduleTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir
  @one {:object, "t", 1}

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "schedule.redb"))
    on_exit(fn -> DB.close(db) end)
    {:ok, _, _} = DB.execute(db, "CREATE t(1) WITH n = 0")
    {:ok, _, _} = DB.define_action(db, :add, "INCREASE $self.n BY $by")
    %{db: db}
  end

  defp value(db, field \\ "n") do
    {:ok, fields} = DB.get(db, @one)
    fields[field]
  end

  defp eventually(fun, tries \\ 100) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("condition not reached")
      true -> Process.sleep(20) && eventually(fun, tries - 1)
    end
  end

  test "the last statement on a key wins", %{db: db} do
    set = &"SCHEDULE ACTION add FOR t(1) AFTER #{&1} WITH by = #{&2} KEY \"#{&3}\" "
    {:ok, _, _} = DB.execute(db, set.("60 SECONDS", 1000, "a"))

    {:ok, _, _} =
      DB.execute(
        db,
        "ATOMIC CANCEL SCHEDULE \"a\" " <>
          set.("50 MILLISECONDS", 1, "a") <>
          set.("50 MILLISECONDS", 10, "b") <> "CANCEL SCHEDULE \"b\" END"
      )

    eventually(fn -> value(db) == 1 end)
    Process.sleep(200)
    assert value(db) == 1
  end

  test "a simulation reports an invalid schedule", %{db: db} do
    bad = "SCHEDULE ACTION missing FOR t(1) AFTER 1 SECONDS"
    assert {:error, %Error{code: :not_found}} = DB.execute(db, bad)
    assert {:error, %Error{code: :not_found}} = DB.execute(db, "SIMULATE " <> bad)
    good = "SCHEDULE ACTION add FOR t(1) AFTER 0 SECONDS WITH by = 1"
    assert {:ok, _, _} = DB.execute(db, "SIMULATE " <> good)
    Process.sleep(100)
    assert value(db) == 0
  end

  test "schedules and jobs wait for an active lease", %{db: db} do
    {:ok, _, _} = DB.execute(db, "CREATE s(1) WITH n = 0")

    {:ok, _, _} =
      DB.execute(db, "DEFINE RULE copy AFTER COMMIT ON s CHANGE n DO SET t(1).copied TO TRUE END")

    {:ok, lease} = DB.claim(db, @one)
    {:ok, _} = DB.schedule(db, :add, @one, after: 0, params: %{by: 1})
    {:ok, _, _} = DB.execute(db, "SET s(1).n TO 1")

    # Three failed attempts would take 1.4 seconds.
    Process.sleep(1_700)
    assert value(db) == 0
    {:ok, before} = DB.info(db)
    Process.sleep(600)
    assert {:ok, %{revision: revision}} = DB.info(db)
    assert revision == before.revision

    :ok = DB.release(lease)
    eventually(fn -> value(db) == 1 and value(db, "copied") end)
    assert {:ok, []} = DB.after_commit_jobs(db)
  end
end
