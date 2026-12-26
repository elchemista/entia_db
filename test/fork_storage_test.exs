defmodule EntiaDB.ForkStorageTest do
  use ExUnit.Case, async: false
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    path = Path.expand("data.redb", dir)
    db = open!(path, wal: true)
    %{db: db, path: path}
  end

  defp open!(path, opts) do
    {:ok, db} = DB.open(path, opts)
    on_exit(fn -> DB.close(db) end)
    db
  end

  defp run!(db, text) do
    assert {:ok, value, _} = DB.execute(db, text)
    value
  end

  test "a relative path stays attached to its original directory", %{tmp_dir: tmp} do
    a = Path.expand("a", tmp)
    b = Path.expand("b", tmp)
    for dir <- [a, b], do: File.mkdir_p!(dir)
    # Il cambio di directory riguarda soltanto la VM del test.
    db_a =
      File.cd!(a, fn ->
        db = open!("store.redb", [])
        {:ok, _} = DB.fork(db, :trial, persist: true)
        db
      end)

    File.cd!(b, fn ->
      db_b = open!("store.redb", [])
      {:ok, _} = DB.fork(db_b, :trial, persist: true)
      :ok = DB.close(db_b)
      :ok = DB.drop_fork(db_a, :trial)
    end)

    file = "store.redb.forks/trial.redb"
    assert File.exists?(Path.join(b, file))
    refute File.exists?(Path.join(a, file))
  end

  test "persistent fork namespaces match the namespaces opened by the NIF", %{path: path} do
    red = open!(path, %{"namespace" => "red"})
    blue = open!(path, %{"namespace" => "blue"})
    run!(red, "CREATE red(1)")
    assert [] == run!(blue, "GET red SCAN")
    run!(red, "FORK trial PERSIST")
    assert {:ok, []} = DB.forks(blue)
    assert {:error, %Error{code: :not_found}} = DB.get_fork(blue, :trial)
    assert {:error, %Error{code: :not_found}} = DB.drop_fork(blue, :trial)
    :ok = DB.close(red)
    red = open!(path, namespace: :red)
    assert [%{"id" => 1}] = run!(red, "IN FORK trial GET red SCAN")

    assert {:error, %Error{code: :duplicate_argument}} =
             DB.open(path, %{"namespace" => "x", namespace: :y})
  end

  test "dropping a persistent fork reports an unlink error", %{db: db, path: path} do
    {:ok, fork} = DB.fork(db, :trial, persist: true)
    :ok = DB.close(fork)

    # A directory is not removable with unlink, even as root.
    file = path <> ".forks/trial.redb"
    File.rename!(file, file <> ".original")
    File.mkdir!(file)
    File.write!(file <> ".wal", "untouched")
    assert {:error, %Error{code: :storage_error}} = DB.drop_fork(db, :trial)
    assert File.read!(file <> ".wal") == "untouched"
  end

  test "an invalid WAL path cannot leave a half-deleted fork", %{db: db, path: path} do
    {:ok, fork} = DB.fork(db, :trial, persist: true)
    :ok = DB.close(fork)
    file = path <> ".forks/trial.redb"
    File.rm(file <> ".wal")
    File.mkdir!(file <> ".wal")
    assert {:error, %Error{code: :storage_error}} = DB.drop_fork(db, :trial)
    assert File.regular?(file)
  end

  test "a restored database has a persistent location", %{db: db, path: path} do
    {:ok, _} = DB.backup(db, path <> ".bak")
    {:ok, restored} = DB.restore(path <> ".bak", path <> ".restored")
    on_exit(fn -> DB.close(restored) end)
    assert {:ok, _fork} = DB.fork(restored, :trial, persist: true)
  end

  test "get_fork never returns a closed handle", %{db: db} do
    {:ok, fork} = DB.fork(db, :trial, persist: true)
    :ok = DB.close(fork)
    assert {:ok, reopened} = DB.get_fork(db, :trial)
    assert {:ok, _} = DB.info(reopened)
  end

  test "dropping a parent requires dropping its persistent children first", %{db: db} do
    {:ok, parent} = DB.fork(db, :parent, persist: true)
    {:ok, child} = DB.fork(parent, :child, persist: true)
    run!(child, "CREATE old(1)")
    assert {:error, %Error{code: :invalid_param}} = DB.drop_fork(db, :parent)
    :ok = DB.close(parent)
    assert {:error, %Error{code: :invalid_param}} = DB.drop_fork(db, :parent)
    {:ok, parent} = DB.get_fork(db, :parent)
    assert [%{"id" => 1}] = run!(parent, "IN FORK child GET old SCAN")
    :ok = DB.drop_fork(parent, :child)
    :ok = DB.drop_fork(db, :parent)
    {:ok, fresh} = DB.fork(db, :parent, persist: true)
    assert {:ok, []} = DB.forks(fresh)
  end

  test "a memory fork disappears on direct close", %{db: db} do
    {:ok, fork} = DB.fork(db, :trial)
    :ok = DB.close(fork)
    assert {:error, %Error{code: :not_found}} = DB.get_fork(db, :trial)
    assert {:ok, []} = DB.forks(db)
  end
end
