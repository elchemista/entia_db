defmodule EntiaDB.BytesTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.{Cache, Error, Ref}

  @moduletag :tmp_dir

  test "opaque fields survive a caller exit, a backup, a restart, replay and references", %{
    tmp_dir: dir
  } do
    path = Path.join(dir, "bytes.redb")
    backup = Path.join(dir, "bytes.gz")
    {:ok, db} = DB.open(path, persistent_history: true)
    obj = DB.object(:trip, "journey")
    {:ok, _, _} = DB.define_object(db, :trip, cargo: :bytes, fleet: :integer)
    {:ok, _, _} = DB.index(db, :trip, :fleet)
    {:ok, view} = DB.cache(db, {:type, :trip}, fields: [:cargo])

    {:ok, _, rev} =
      Task.async(fn ->
        bytes = :binary.copy(<<0, 255, 254, 123>>, 16_384)

        DB.execute(db, "CREATE trip(\"journey\") WITH fleet = 17, cargo = $data",
          data: DB.bytes(bytes)
        )
      end)
      |> Task.await()

    :erlang.garbage_collect()
    data = :binary.copy(<<0, 255, 254, 123>>, 16_384)
    assert {:ok, ^rev} = Cache.sync(view)
    assert {:ok, %{"cargo" => ^data}} = Cache.get(view, obj)
    assert {:ok, %{"cargo" => ^data, "fleet" => 17}} = DB.get(db, obj)
    assert {:ok, [{"journey", ^rev, %{"cargo" => ^data}}], ^rev} = DB.find(db, :trip, :fleet, 17)
    assert {:ok, ref} = DB.get(db, obj, ref: true)
    assert {:ok, etf} = DB.get(db, obj, delivery: :binary)
    assert %{"cargo" => ^data} = :erlang.binary_to_term(etf, [:safe])
    assert {:ok, ^rev} = DB.backup(db, backup, compression: :gzip)
    assert {:ok, _} = DB.verify_backup(backup)

    replacement = <<0, 255, 1, 2>>
    assert {:ok, changed} = DB.write(db, [{:patch, obj, %{"cargo" => DB.bytes(replacement)}}])
    assert {:ok, ^changed} = Cache.sync(view)
    assert Cache.get(view, obj) == {:ok, %{"cargo" => replacement}}
    assert {:ok, ^changed} = DB.write(db, [{:patch, obj, %{"cargo" => DB.bytes(replacement)}}])
    assert {:error, %Error{}} = DB.write(db, [{:patch, obj, %{"cargo" => "text"}}])
    assert :ok = DB.close(db)
    assert {:ok, ^data} = Ref.fetch(ref, :cargo)
    assert %{"cargo" => ^data} = :erlang.binary_to_term(Ref.binary(ref), [:safe])

    {:ok, db} = DB.open(path)
    assert {:ok, sub} = DB.subscribe(db, obj, since: rev)
    id = sub.id
    assert_receive {:delta, ^id, ^changed, [{:change, ^obj, %{"cargo" => ^replacement}, []}]}
    assert {:ok, %{"cargo" => ^replacement}} = DB.get(db, obj)
    :ok = DB.close(db)
    {:ok, copy} = DB.restore(backup, Path.join(dir, "restored.redb"))
    assert {:ok, %{"cargo" => restored}} = DB.get(copy, obj)
    :ok = DB.close(copy)
    assert restored == data
  end

  test "empty and non UTF-8 bytes work in batches, params, filters and projections", %{
    tmp_dir: dir
  } do
    {:ok, db} = DB.open(Path.join(dir, "raw.redb"))
    on_exit(fn -> DB.close(db) end)
    one = DB.object(:x, 1)
    two = DB.object(:x, 2)

    {:ok, rev} =
      DB.write(db, [
        {:put, one, %{"bin" => DB.bytes(<<>>)}},
        {:put, two, %{"bin" => DB.bytes(<<255>>)}}
      ])

    assert {:ok, [{2, ^rev, %{"bin" => <<255>>}}, nil, {1, ^rev, %{"bin" => <<>>}}, {2, ^rev, _}],
            ^rev} =
             DB.fetch(db, :x, [2, 3, 1, 2])

    assert {:ok, [{^two, %{"bin" => <<255>>}}], _} =
             DB.snapshot(db, {:type, :x}, where: {:bin, DB.bytes(<<255>>)})

    assert {:ok, <<255>>, _} = DB.execute(db, "RETURN x(2).bin")
    assert {:ok, %{"bin" => <<>>}} = DB.get(db, one, fields: [:bin])

    assert {:error, %Error{code: :type_error}} =
             DB.write(db, [{:patch, one, %{"bin" => <<255>>}}])

    assert {:error, %Error{code: :limit_exceeded}} =
             DB.write(db, [{:patch, one, %{"bin" => DB.bytes(:binary.copy(<<0>>, 1_048_577))}}])

    assert {:ok, _, _} = DB.index(db, :x, :bin, unique: true)
    assert {:ok, [^two]} = DB.lookup(db, :x, :bin, DB.bytes(<<255>>))
  end

  test "batch encoding handles different field names, missing objects and repeated keys", %{
    tmp_dir: dir
  } do
    {:ok, db} = DB.open(Path.join(dir, "batch.redb"))
    on_exit(fn -> DB.close(db) end)
    a = DB.object(:row, "a")
    b = DB.object(:row, "b")
    first = %{"left" => false, "x" => 1}
    second = %{"right" => nil, "x" => 2}
    {:ok, rev} = DB.write(db, [{:put, a, first}, {:put, b, second}])
    keys = ["b", "missing", "a", "a", "b"]
    expected = [{"b", rev, second}, nil, {"a", rev, first}, {"a", rev, first}, {"b", rev, second}]
    assert DB.fetch(db, :row, keys) == {:ok, expected, rev}
    assert DB.fetch(db, Enum.map(keys, &DB.object(:row, &1))) == {:ok, expected, rev}
    assert {:ok, view} = DB.cache(db, {:type, :row})
    assert Cache.get_many(view, [a, b]) == {:ok, [first, second], rev}
  end

  test "point reads take the bounded path or fall back with identical results", %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "point.redb"))
    key = DB.object(:item, 1)

    for count <- [1, 45, 64, 65, 110] do
      fields = Map.new(1..count, &{"f#{&1}", &1})
      {:ok, rev} = DB.write(db, [{:put, key, fields}])

      if count <= 64 do
        assert {:ok, ^fields} = DB.Native.try_read(db, :get, "item", 1)
      else
        assert :retry = DB.Native.try_read(db, :get, "item", 1)
      end

      assert {:ok, ^fields} = DB.get(db, key)
      assert {:ok, [{1, ^rev, ^fields}], ^rev} = DB.fetch(db, [key])
      assert {:ok, [{1, ^rev, ^fields}, nil], ^rev} = DB.fetch(db, :item, [1, 2])
      assert {:ok, [nil], ^rev} = DB.fetch(db, :item, [2])
    end

    large = :binary.copy("a", 16_384)
    {:ok, _} = DB.write(db, [{:put, key, %{"body" => large}}])
    assert :retry = DB.Native.try_read(db, :get, "item", 1)
    assert {:ok, %{"body" => ^large}} = DB.get(db, key)
    assert {:ok, [], _} = DB.fetch(db, :item, [])
    assert {:error, %Error{code: :not_found}} = DB.get(db, DB.object(:item, 2))
    assert :ok = DB.close(db)
    assert {:error, %Error{code: :closed}} = DB.fetch(db, [key])
    assert {:error, %Error{code: :closed}} = DB.get(db, key)
  end
end
