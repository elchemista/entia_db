defmodule EntiaDB.MigrationDoctorTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureIO

  alias Mix.Tasks.Entia.Doctor

  @moduletag :tmp_dir
  @first "20261224090000_magic.exs"
  @second "20261224090100_extra.exs"
  @valid """
  add_fields :player, mana: {:integer, 100}, title: {:string, nil}
  create_object :spell, cost: :integer
  create_actor :wizard, state: :spell
  """

  test "validates the default directory without creating any files", %{tmp_dir: dir} do
    migrations = Path.join(dir, "priv/entia/migrations")
    File.mkdir_p!(migrations)
    File.write!(Path.join(migrations, @first), @valid)

    File.cd!(dir, fn ->
      assert capture_io(fn -> Doctor.run([]) end) =~ "Validated 1 migration(s) in memory"
    end)

    assert File.ls!(migrations) == [@first]
  end

  test "a single file includes previous declarations and excludes later files", %{tmp_dir: dir} do
    first = Path.join(dir, @first)
    second = Path.join(dir, @second)
    File.write!(first, @valid)
    File.write!(second, "add_fields :player, mana: {:integer, 20}")
    assert capture_io(fn -> Doctor.run([first]) end) =~ "Validated 1"

    assert_raise Mix.Error, ~r/extra.exs.*player.mana already exists/, fn ->
      Doctor.run([second])
    end

    File.write!(second, "add_fields :player, hp: {:integer, 20}")
    assert capture_io(fn -> Doctor.run(["--file", second]) end) =~ "Validated 2"
    File.write!(Path.join(dir, "20261224090100_later_name.exs"), @valid)

    assert_raise Mix.Error, ~r/duplicate migration version 20261224090100/, fn ->
      Doctor.run([second])
    end
  end

  test "empty plans, missing files and ambiguous input cannot pass", %{tmp_dir: dir} do
    file = Path.join(dir, @first)
    assert_raise Mix.Error, ~r/No migration files/, fn -> Doctor.run(["--dir", dir]) end
    assert_raise Mix.Error, ~r/file not found/, fn -> Doctor.run([file]) end
    assert_raise Mix.Error, ~r/Usage/, fn -> Doctor.run(["--dir", dir, file]) end
    assert_raise Mix.Error, ~r/expected YYYY/, fn -> Doctor.run([Path.join(dir, "bad.exs")]) end
  end

  test "uses the engine's type, default and actor validation without executing code", %{
    tmp_dir: dir
  } do
    file = Path.join(dir, @first)

    for {source, expected} <- [
          {"add_fields :player, title: {:string, 10}", ~r/type_error.*magic.exs.*player.title/},
          {"create_object :ship, shields: :unknown", ~r/unsupported field type/},
          {@valid <> "create_actor :other, state: :spell", ~r/another actor/},
          {"send(self(), :executed)", ~r/invalid_param/},
          {"add_fields(", ~r/invalid_param/}
        ] do
      File.write!(file, source)
      assert_raise Mix.Error, expected, fn -> Doctor.run(["--dir", dir]) end
    end

    refute_received :executed
  end

  test "a backup exposes legacy conflicts and remains unchanged on success and failure", %{
    tmp_dir: dir
  } do
    backup = Path.join([__DIR__, "fixtures", "b8e0438.redb.gz"])
    original = File.read!(backup)
    file = Path.join(dir, @first)
    args = [file, "--backup", backup]
    File.write!(file, @valid)
    assert capture_io(fn -> Doctor.run(args) end) =~ "1 pending, 3 unchanged"
    assert File.read!(backup) == original

    File.write!(file, "add_fields :player, hp: {:integer, 5}")
    assert capture_io(fn -> Doctor.run([file]) end) =~ "--backup"
    assert_raise Mix.Error, ~r/already_exists.*player.hp/, fn -> Doctor.run(args) end
    assert File.read!(backup) == original
  end
end
