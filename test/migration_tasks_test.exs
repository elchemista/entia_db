defmodule EntiaDB.MigrationTasksTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureIO

  alias Mix.Tasks.Entia.{Gen, Migrate, Migrations}
  @moduletag :tmp_dir

  test "generate, rehearse, apply, list and retry using the offline tasks", %{tmp_dir: dir} do
    backup = Path.join([__DIR__, "fixtures", "b8e0438.redb.gz"])
    path = Path.join(dir, "live.redb")
    args = ["--dir", dir, "--db", path]
    check = ["--dir", dir, "--backup", backup]
    assert_raise Mix.Error, fn -> Migrations.run(args) end
    refute File.exists?(path)
    assert_raise Mix.Error, fn -> Gen.Migration.run(["bad-name", "--dir", dir]) end

    capture_io(fn ->
      Gen.Migration.run(["add_magic", "--dir", dir])
      Gen.Migration.run(["add_title", "--dir", dir])
    end)

    [first, second] = Path.wildcard(Path.join(dir, "*.exs"))
    assert String.ends_with?(first, "_add_magic.exs")
    assert String.ends_with?(second, "_add_title.exs")
    assert_raise Mix.Error, fn -> Migrations.Check.run(check) end
    File.write!(first, "add_fields :player, mana: {:integer, 100}")
    File.write!(second, "add_fields :player, title: {:string, nil}")

    assert capture_io(fn -> Migrations.Check.run(check) end) =~
             "2 pending migration(s) and 3 unchanged"

    refute File.exists?(path)

    {:ok, db} = EntiaDB.restore(backup, path)
    :ok = EntiaDB.close(db)
    assert capture_io(fn -> Migrations.run(args) end) =~ "pending"
    assert capture_io(fn -> Migrate.run(args) end) =~ "Applied 2"
    assert capture_io(fn -> Migrations.run(args) end) =~ "up "
    assert capture_io(fn -> Migrate.run(args) end) =~ "Applied 0"
    File.write!(first, "\n", [:append])
    assert_raise Mix.Error, ~r/revision_conflict/, fn -> Migrate.run(args) end
    assert_raise Mix.Error, ~r/revision_conflict/, fn -> Migrations.run(args) end

    {:ok, db} = EntiaDB.open(path)
    on_exit(fn -> EntiaDB.close(db) end)

    assert {:ok, %{"hp" => 10, "mana" => 100, "title" => nil}} =
             EntiaDB.get(db, EntiaDB.object(:player, 1))
  end
end
