defmodule EntiaDB.MigratorTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Migrator}

  @moduletag :tmp_dir

  @first "20261224090000_magic.exs"
  @second "20261224090100_wizard.exs"
  @magic "add_fields :player, mana: {:integer, 0}, spell: {:string, nil}"
  @wizard """
  create_object :spell, cost: :integer
  add_fields :spell, penalty: {:integer, -1}
  create_actor :wizard, state: :spell
  """

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "game.redb")
    db = open(path)
    %{db: db, path: path, player: DB.object(:player, 42)}
  end

  defp open(path) do
    {:ok, db} = DB.open(path, wal: true, persistent_history: true)
    on_exit(fn -> DB.close(db) end)
    db
  end

  defp file(dir, name, text), do: File.write!(Path.join(dir, name), text)

  test "one catalog commit, no row rewrites, durable history, lazy defaults on every read", %{
    db: db,
    tmp_dir: dir,
    player: p,
    path: path
  } do
    {:ok, :ok, _} = DB.define_object(db, :player, hp: :integer)
    {:ok, old} = DB.write(db, [{:put, p, %{hp: 100}}])
    file(dir, @second, @wizard)
    file(dir, @first, @magic)
    assert {:ok, [{_, "magic", :pending}, {_, "wizard", :pending}]} = Migrator.status(db, dir)
    assert {:ok, plan} = Migrator.load(dir)
    assert {:ok, 2, rev} = Migrator.run(db, plan)
    assert rev == old + 1
    assert {:ok, 0, ^rev} = Migrator.run(db, dir)
    assert {:ok, %{version: 2, defaults: %{"mana" => 0, "spell" => nil}}} = DB.schema(db, :player)
    assert {:ok, %{version: 2}} = DB.schema(db, :spell)
    assert {:ok, [{_, "magic", :up}, {_, "wizard", :up}]} = Migrator.status(db, dir)

    row = %{"hp" => 100, "mana" => 0, "spell" => nil}
    assert {:ok, ^row} = DB.get(db, p)
    assert {:ok, [{42, ^old, ^row}], ^rev} = DB.fetch(db, [p])
    assert {:ok, [{42, ^old, ^row}], ^rev} = DB.scan(db, :player)
    assert {:ok, ^row, ^rev} = DB.execute(db, "GET player(42)")
    assert {:ok, ^row} = DB.at(db, p, rev)
    assert DB.at(db, p, old) == {:ok, %{"hp" => 100}}
    {:ok, :ok, _} = DB.index(db, :player, :mana)
    assert {:ok, [^p]} = DB.lookup(db, :player, :mana, 0)
    assert {:ok, fork} = DB.fork(db)
    assert {:ok, ^row} = DB.get(fork, p)
    assert {:ok, 0, _} = Migrator.run(fork, plan)
    :ok = DB.close(fork)
    :ok = DB.close(db)

    live = open(path)
    assert {:ok, 0, _} = Migrator.run(live, plan)
    assert {:ok, [{42, ^old, ^row}], _} = DB.fetch(live, :player, [42])
    assert {:ok, [^p]} = DB.lookup(live, :player, :mana, 0)

    assert {:ok, 5, _} =
             DB.execute(live, "ATOMIC INCREASE player(42).mana BY 5 RETURN player(42).mana END")

    assert {:ok, []} = DB.lookup(live, :player, :mana, 0)
    assert {:ok, [^p]} = DB.lookup(live, :player, :mana, 5)
    assert {:ok, ^row} = DB.at(live, p, rev)
    assert DB.at(live, p, old) == {:ok, %{"hp" => 100}}
    assert {:ok, _} = DB.write(live, [{:put, {:actor, :wizard, 1}, %{cost: 5}}])
    assert {:ok, %{"cost" => 5, "penalty" => -1}} = DB.get(live, {:actor, :wizard, 1})
    assert {:ok, {:actor, "wizard", 1}} = DB.owner(live, DB.object(:spell, 1))
  end

  test "old writers preserve lazy fields, new objects get defaults, validation stays strict", %{
    db: db,
    tmp_dir: dir,
    player: p
  } do
    file(dir, @first, @magic)
    {:ok, _, _} = Migrator.run(db, dir)

    assert {:ok, 0, _} =
             DB.execute(db, "ATOMIC CREATE player(42) WITH hp = 8 RETURN player(42).mana END")

    assert {:ok, _} = DB.write(db, [{:patch, p, %{mana: 9, spell: "fire", extra: 1}}])
    assert {:ok, _} = DB.write(db, [{:put, p, %{hp: 6}}])
    assert DB.get(db, p) == {:ok, %{"hp" => 6, "mana" => 9, "spell" => "fire"}}
    assert {:ok, _} = DB.write(db, [{:patch, p, %{spell: nil}}])
    assert {:error, %Error{code: :type_error}} = DB.write(db, [{:patch, p, %{mana: nil}}])
    assert {:error, %Error{code: :type_error}} = DB.execute(db, "SET player(42).spell TO 2")
    assert {:error, %Error{code: :invalid_param}} = DB.define_object(db, :player, hp: :integer)
    assert {:ok, _} = DB.write(db, [{:delete, p}, {:put, p, %{hp: 10}}])
    assert DB.get(db, p) == {:ok, %{"mana" => 0, "spell" => nil, "hp" => 10}}
  end

  test "a late conflict aborts all files, including actor and schema edits", %{
    db: db,
    tmp_dir: dir,
    player: p
  } do
    {:ok, orig} = DB.write(db, [{:put, p, %{mana: "old"}}])
    file(dir, @first, @wizard)
    file(dir, @second, @magic)
    assert {:error, %Error{code: :already_exists}} = Migrator.run(db, dir)
    assert {:ok, %{revision: ^orig}} = DB.info(db)
    assert {:ok, []} = DB.migrations(db)
    assert {:error, %Error{code: :not_found}} = DB.schema(db, :spell)
    assert {:ok, %{"mana" => "old"}} = DB.get(db, p)
    file(dir, @second, "add_fields :player, count: {:integer, false}")
    assert {:error, %Error{code: :type_error}} = Migrator.run(db, dir)
    assert {:ok, []} = DB.migrations(db)
    {:ok, _} = DB.write(db, [{:put, p, %{hp: 1}}])
    file(dir, @second, @magic)
    assert {:ok, 2, _} = Migrator.run(db, dir)
  end

  test "append-only files, no code execution or data transformations", %{db: db, tmp_dir: dir} do
    file(dir, @first, @magic)
    assert {:ok, 1, _} = Migrator.run(db, dir)
    file(dir, @first, @magic <> "\n")
    assert {:error, %Error{code: :revision_conflict}} = Migrator.run(db, dir)
    assert {:error, %Error{code: :revision_conflict}} = Migrator.status(db, dir)
    File.rm!(Path.join(dir, @first))
    assert {:error, %Error{code: :revision_conflict}} = Migrator.run(db, dir)
    file(dir, @first, @magic)

    for bad <- [
          "send(self(), :executed)",
          "add_fields :player, a: {:integer, send(self(), :executed)}",
          "drop :player",
          "# empty",
          "add_fields("
        ] do
      file(dir, @second, bad)
      assert {:error, %Error{code: :invalid_param}} = Migrator.run(db, dir)
    end

    refute_received :executed
    file(dir, @second, @wizard)
    file(dir, "20261224090100_another.exs", @magic)
    assert {:error, %Error{code: :invalid_param}} = Migrator.run(db, dir)
    assert {:ok, [{_, "magic", _}]} = DB.migrations(db)
  end

  test "subscriptions that can see the new field resync and others stay live", %{
    db: db,
    tmp_dir: dir,
    player: p
  } do
    {:ok, old} = DB.write(db, [{:put, p, %{hp: 12}}])
    {:ok, %{id: all}} = DB.subscribe(db, p)
    {:ok, %{id: hp}} = DB.subscribe(db, p, fields: [:hp])
    assert_receive {:snapshot, ^all, _, _}
    assert_receive {:snapshot, ^hp, _, _}
    file(dir, @first, @magic)
    {:ok, 1, rev} = Migrator.run(db, dir)
    assert_receive {:resync_required, ^all}
    {:ok, %{id: replay}} = DB.subscribe(db, p, since: old)
    assert_receive {:resync_required, ^replay}
    {:ok, %{id: new}} = DB.subscribe(db, {:type, :player}, where: {:eq, :mana, 0})
    assert_receive {:snapshot, ^new, ^rev, [{^p, %{"mana" => 0}}]}
    {:ok, _} = DB.write(db, [{:patch, p, %{hp: 11, mana: 1}}])
    assert_receive {:delta, ^hp, _, [{:change, ^p, %{"hp" => 11}, []}]}
    assert_receive {:delta, ^new, _, [{:exit, ^p}]}
  end

  test "concurrent deploy attempts commit once and live updates survive", %{
    db: db,
    tmp_dir: dir,
    player: p
  } do
    {:ok, _} = DB.write(db, [{:put, p, %{hp: 0}}])
    file(dir, @first, @magic)
    tasks = for _ <- 1..6, do: Task.async(fn -> Migrator.run(db, dir) end)
    for _ <- 1..50, do: assert({:ok, _, _} = DB.execute(db, "INCREASE player(42).hp BY 1"))
    counts = Enum.map(Task.await_many(tasks), fn {:ok, n, _} -> n end)
    assert Enum.sum(counts) == 1
    assert {:ok, %{"hp" => 50, "mana" => 0}} = DB.get(db, p)
  end

  test "a second deployment updates ETS, projections, history and backups", %{
    db: db,
    tmp_dir: dir,
    player: p
  } do
    {:ok, r1} = DB.write(db, [{:put, p, %{mana: "legacy"}}])
    {:ok, r2} = DB.write(db, [{:put, p, %{hp: 100}}])
    {:ok, cache} = DB.cache(db, {:type, :player})
    file(dir, @first, @magic)
    assert {:ok, 1, r3} = Migrator.run(db, dir)
    assert {:ok, ^r3} = DB.Cache.sync(cache)
    assert {:ok, %{"mana" => 0}} = DB.Cache.get(cache, p)
    assert {:ok, ref} = DB.get(db, p, ref: true)
    assert {:ok, 0} = DB.Ref.fetch(ref, :mana)
    file(dir, @second, ~s/add_fields :player, tag: {:bytes, "abc"}, level: {:integer, 1}/)
    assert {:ok, 1, r4} = Migrator.run(db, dir)
    assert {:ok, ^r4} = DB.Cache.sync(cache)
    assert {:ok, %{"mana" => 0, "level" => 1, "tag" => "abc"}} = DB.Cache.get(cache, p)
    assert :error = DB.Ref.fetch(ref, :level)
    assert {:ok, _} = DB.write(db, [{:patch, p, %{hp: 70}}])
    assert DB.at(db, p, r1) == {:ok, %{"mana" => "legacy"}}
    assert DB.at(db, p, r2) == {:ok, %{"hp" => 100}}
    assert DB.at(db, p, r3) == {:ok, %{"hp" => 100, "mana" => 0, "spell" => nil}}
    assert {:ok, %{"level" => 1, "mana" => 0}} = DB.at(db, p, r4)
    backup = Path.join(dir, "snapshot.redb")
    assert {:ok, _} = DB.backup(db, backup)
    assert {:ok, copy} = DB.restore(backup, Path.join(dir, "restored.redb"))
    on_exit(fn -> DB.close(copy) end)
    assert {:ok, 0, _} = Migrator.run(copy, dir)
    assert DB.get(copy, p) == DB.get(db, p)
  end

  test "detects dependencies on an absent field and avoids rebuilding views", %{
    db: db,
    tmp_dir: dir,
    player: p
  } do
    {:ok, _} = DB.write(db, [{:put, p, %{hp: 5}}])
    {:ok, :ok, rev} = DB.index(db, :player, :mana)
    file(dir, @first, @magic)
    assert {:error, %Error{code: :invalid_param}} = Migrator.run(db, dir)
    assert {:ok, %{revision: ^rev}} = DB.info(db)
    assert {:ok, []} = DB.lookup(db, :player, :mana, 0)
    assert {:ok, []} = DB.migrations(db)
  end
end
