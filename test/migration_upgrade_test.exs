defmodule EntiaDB.MigrationUpgradeTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.Ecto, as: Objects
  alias EntiaDB.{Error, Migrator}

  @moduletag :tmp_dir

  @player DB.object(:player, 1)
  @other DB.object(:player, 2)
  @pilot {:actor, :pilot, 7}
  @old %{"hp" => 10, "team" => "red", "payload" => <<0, 255, 1>>}
  @defaults %{"mana" => 100, "title" => nil, "active" => false}
  @plan """
  add_fields :player, mana: {:integer, 100}, title: {:string, nil}, active: {:boolean, false}
  add_fields :ship, shields: {:integer, 10}
  """

  defmodule OldPlayer do
    use Ecto.Schema

    schema "player" do
      field(:hp, :integer)
      field(:team, :string)
      field(:payload, :binary)
    end
  end

  defmodule NewPlayer do
    use Ecto.Schema

    schema "player" do
      field(:hp, :integer)
      field(:team, :string)
      field(:payload, :binary)
      field(:mana, :integer)
      field(:title, :string)
      field(:active, :boolean)
    end
  end

  defp legacy(rev), do: Path.join([__DIR__, "fixtures", "#{rev}.redb.gz"])

  defp stage(dir) do
    File.write!(Path.join(dir, "20261224090000_magic.exs"), @plan)
    {:ok, plan} = Migrator.load(dir)
    plan
  end

  defp check_legacy(db) do
    assert {:ok, []} = DB.migrations(db)
    assert {:ok, %{"name" => "Aurora"}} = DB.get(db, @pilot)
    assert DB.fetch(db, [@player]) == {:ok, [{1, 4, @old}], 4}
    assert DB.schema(db, :player) == {:ok, %{version: 1, fields: %{"hp" => "integer"}}}
    assert {:ok, [@player]} = DB.lookup(db, :player, :team, "red")
  end

  test "an older Ecto schema can keep writing after the new version goes live", %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "ecto.redb"), wal: true)
    on_exit(fn -> DB.close(db) end)
    original = %OldPlayer{id: 1, hp: 10, team: "red", payload: <<0, 255, 1>>}
    assert {:ok, _} = Objects.insert(db, Ecto.Changeset.change(original))
    assert %OldPlayer{hp: 10, payload: <<0, 255, 1>>} = Objects.get(db, OldPlayer, 1)
    assert {:ok, 1, _} = Migrator.run(db, stage(dir))

    assert %NewPlayer{mana: 100, active: false, title: nil} =
             player = Objects.get(db, NewPlayer, 1)

    assert {:ok, _} = Objects.update(db, Ecto.Changeset.change(player, mana: 17, title: "Scout"))
    {:ok, [{old, version}]} = Objects.fetch(db, OldPlayer, [1])
    assert {:ok, _} = Objects.update(db, Ecto.Changeset.change(old, hp: 11), version)

    assert %NewPlayer{hp: 11, mana: 17, title: "Scout", payload: <<0, 255, 1>>} =
             Objects.get(db, NewPlayer, 1)

    assert {:ok, _} = Objects.insert(db, Ecto.Changeset.change(%OldPlayer{id: 3, hp: 20}))

    assert %NewPlayer{hp: 20, mana: 100, active: false, title: nil} =
             Objects.get(db, NewPlayer, 3)
  end

  for rev <- ["v0.1.0", "b8e0438"], wal <- [false, true] do
    test "upgrade #{rev}, wal=#{wal}, with a separate deploy before migration", %{tmp_dir: dir} do
      backup = legacy(unquote(rev))
      path = Path.join(dir, "db.redb")
      options = [wal: unquote(wal)]
      plan = stage(dir)
      original = File.read!(backup)
      assert {:ok, 1, 3} = Migrator.check(backup, plan)
      assert File.read!(backup) == original

      {:ok, db} = DB.restore(backup, path, options)
      check_legacy(db)
      :ok = DB.close(db)
      {:ok, live} = DB.open(path, options)
      check_legacy(live)
      {:ok, before} = DB.write(live, [{:patch, @other, %{hp: 21}}])
      assert {:ok, 1, rev} = Migrator.run(live, plan)
      assert rev == before + 1
      :ok = DB.close(live)

      {:ok, reopened} = DB.open(path, options)
      on_exit(fn -> DB.close(reopened) end)
      assert {:ok, 0, ^rev} = Migrator.run(reopened, plan)
      assert {:ok, [{1, 4, first}, {2, ^before, second}], ^rev} = DB.scan(reopened, :player)
      assert first == Map.merge(@old, @defaults)
      assert second == Map.merge(%{"hp" => 21, "team" => "blue", "extra" => true}, @defaults)
      assert DB.at(reopened, @player, before) == {:ok, @old}
      assert DB.at(reopened, @player, rev) == {:ok, first}
      assert {:ok, [@player]} = DB.lookup(reopened, :player, :team, "red")
      assert {:ok, %{"name" => "Aurora", "shields" => 10}} = DB.get(reopened, @pilot)
      assert {:ok, {:actor, "pilot", 7}} = DB.owner(reopened, DB.object(:ship, 7))
      assert {:ok, %{version: 2, defaults: @defaults}} = DB.schema(reopened, :player)
      assert {:ok, _} = DB.write(reopened, [{:patch, @player, %{mana: 5}}])
      assert {:ok, _} = DB.write(reopened, [{:patch, @player, %{hp: 11}}])
      assert DB.get(reopened, @player) == {:ok, %{first | "hp" => 11, "mana" => 5}}

      saved = Path.join(dir, "after.redb")
      assert {:ok, _} = DB.backup(reopened, saved)
      assert {:ok, 0, 3} = Migrator.check(saved, plan)
    end
  end

  test "a failed rehearsal and a damaged backup both leave the input intact", %{tmp_dir: dir} do
    backup = legacy("b8e0438")
    original = File.read!(backup)
    stage(dir)

    File.write!(
      Path.join(dir, "20261224090100_conflict.exs"),
      "add_fields :player, extra: {:boolean, false}"
    )

    assert {:error, %Error{code: :already_exists}} = Migrator.check(backup, dir)
    assert File.read!(backup) == original
    path = Path.join(dir, "broken.redb.gz")
    truncated = binary_part(original, 0, byte_size(original) - 8)
    File.write!(path, truncated)
    assert {:error, %Error{phase: :storage}} = Migrator.check(path, dir)
    assert File.read!(path) == truncated
  end

  test "a successful rehearsal cannot bypass a later conflict on the live database", %{
    tmp_dir: dir
  } do
    backup = legacy("b8e0438")
    plan = stage(dir)
    assert {:ok, 1, 3} = Migrator.check(backup, plan)
    path = Path.join(dir, "live.redb")
    {:ok, db} = DB.restore(backup, path, wal: true)
    {:ok, rev} = DB.write(db, [{:patch, @other, %{title: "legacy"}}])
    assert {:error, %Error{code: :already_exists}} = Migrator.run(db, plan)
    :ok = DB.close(db)
    {:ok, db} = DB.open(path, wal: true)
    on_exit(fn -> DB.close(db) end)
    assert {:ok, %{revision: ^rev}} = DB.info(db)
    assert {:ok, []} = DB.migrations(db)
    assert DB.get(db, @player) == {:ok, @old}
    assert {:ok, %{"title" => "legacy"}} = DB.get(db, @other)
    assert {:ok, %{version: 1}} = DB.schema(db, :player)
    assert {:ok, _} = DB.write(db, [{:patch, @player, %{hp: 9}}])
  end
end
