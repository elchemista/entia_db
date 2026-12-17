defmodule EntiaDB.WalTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.{Error, World}

  @moduletag :tmp_dir

  @world """
  DEFINE WORLD scene BY map FOR fleet, marker, trade SPATIAL USING x,y CELL 16 PERSIST BUFFERED 60000 MS END
  DEFINE ACTOR pilot STATE fleet END
  DEFINE ACTOR signal STATE marker EPHEMERAL UNTIL EVENT "done" BY job END
  DEFINE ACTOR market STATE trade MAILBOX DURABLE END
  DEFINE TYPE trade PERSIST DURABLE
  """
  @pilot {:actor, :pilot, 7}
  @signal {:actor, :signal, 42}
  @state {:object, "fleet", 7}
  @row %{map: 3, x: -1, y: 1}

  defp open(path, opts) do
    {:ok, db} = DB.open(path, opts)
    on_exit(fn -> DB.close(db) end)
    db
  end

  defp stats(db) do
    {:ok, metrics} = DB.metrics(db)
    metrics
  end

  test "world publishes a consistent state, expiry, mailbox and schedule before persistence", %{
    tmp_dir: dir
  } do
    path = Path.join(dir, "scene.redb")
    db = open(path, wal: true, persistent_history: true)
    {:ok, _, _} = DB.execute(db, @world)
    {:ok, _, _} = DB.define_action(db, :arrive, "SET $self.x TO 88")
    {:ok, world} = DB.world(db, :scene, 3)
    {:ok, sub} = DB.subscribe(db, World.cell(world, -1, 1))
    assert_receive {:snapshot, _, _, []}
    {:ok, rev} = DB.write(db, [{:put, @pilot, @row}])
    assert_receive {:delta, id, ^rev, [{:enter, @state, _}]} when id == sub.id
    assert {:ok, {:buffered, 60_000}} = DB.persistence(db, @state)
    before = stats(db)
    assert before.buffered_objects == 1

    {:ok, _} = DB.write(db, [{:put, @signal, @row}, {:send, @signal, :late, %{}, after: 120_000}])
    {:ok, _, _} = DB.send(db, @pilot, :move, %{}, after: 120_000)
    {:ok, _, _} = DB.send(db, @state, :move, %{}, after: 120_000)
    {:ok, _, _} = DB.temporary(db, @pilot, :busy, true, until: {:event, :done, :job, 42})
    {:ok, _, _} = DB.temporal(db, @pilot, :power, initial: 5, rate: 1, unit: :hour)
    {:ok, _, _} = DB.ttl(db, @pilot, 300_000)
    {:ok, _} = DB.schedule(db, :arrive, @state, after: 120_000, key: "trip")
    {:ok, _} = DB.cancel_schedule(db, "trip")
    after_commands = stats(db)
    assert after_commands.queued_messages == 3
    assert after_commands.physical_writes == before.physical_writes
    assert after_commands.wal_bytes == before.wal_bytes

    {:ok, trial} = DB.fork(db)
    on_exit(fn -> DB.close(trial) end)
    assert stats(trial).queued_messages == 3
    assert {:ok, _} = DB.emit(trial, :done, job: 42)
    assert {:error, %Error{code: :not_found}} = DB.get(trial, @signal)
    assert stats(trial).queued_messages == 2
    assert {:ok, %{"busy" => true}} = DB.get(db, @pilot)
    assert {:ok, _, rev} = DB.flush(db)
    assert %{wal_bytes: 0, buffered_objects: 0} = stats(db)
    :ok = DB.close(db)
    db = open(path, wal: true)
    assert {:ok, %{revision: ^rev}} = DB.info(db)
    assert {:ok, {:buffered, 60_000}} = DB.persistence(db, @state)
    assert stats(db).queued_messages == 3
    assert {:ok, %{"power" => 5, "busy" => true}} = DB.get(db, @pilot)
    assert {:ok, _} = DB.emit(db, :done, job: 42)
    assert stats(db).queued_messages == 2
    assert {:ok, row} = DB.get(db, @pilot)
    refute Map.has_key?(row, "busy")
    assert {:error, %Error{code: :not_found}} = DB.get(db, @signal)
    :ok = DB.close(db)
    assert stats(open(path, [])).queued_messages == 2
  end

  test "durable exceptions drain the pending prefix and backups stand alone", %{tmp_dir: dir} do
    path = Path.join(dir, "game")
    db = open(path, wal: true)
    {:ok, _, _} = DB.execute(db, @world)
    {:ok, _} = DB.write(db, [{:put, @pilot, @row}])
    assert stats(db).buffered_objects == 1
    {:ok, _, _} = DB.send(db, {:actor, :market, 1}, :pay)
    assert stats(db).buffered_objects == 0
    {:ok, _} = DB.write(db, [{:put, DB.object(:trade, 1), @row}, {:patch, @pilot, %{x: 2}}])
    assert {:ok, :durable} = DB.persistence(db, DB.object(:trade, 1))
    assert stats(db).buffered_objects == 0
    assert stats(db).wal_bytes > 0
    {:ok, rev} = DB.write(db, [{:patch, @pilot, %{x: 3}}])
    backup = Path.join(dir, "backup")
    assert {:ok, ^rev} = DB.backup(db, backup, compression: :gzip)
    assert {:ok, %{revision: ^rev}} = DB.verify_backup(backup)
    assert {:ok, copy} = DB.restore(backup, Path.join(dir, "copy"), wal: true)
    on_exit(fn -> DB.close(copy) end)
    assert {:ok, %{"x" => 3}} = DB.get(copy, @pilot)
    assert stats(copy).queued_messages == 1

    assert {:ok, _, _} =
             DB.execute(
               copy,
               "DEFINE WORLD scene BY map FOR fleet, marker, trade PERSIST DURABLE END"
             )

    assert {:ok, :durable} = DB.persistence(copy, @state)
    assert {:ok, {:buffered, 60_000}} = DB.persistence(db, @state)
  end

  test "OTP persists and checkpoints even when the last operation is buffered", %{tmp_dir: dir} do
    path = Path.join(dir, "game")
    db = open(path, wal: 512, namespace: :one)
    {:ok, _, _} = DB.execute(db, "DEFINE WORLD scene BY map FOR fleet PERSIST BUFFERED 25 MS END")

    assert %{wal_checkpoints: 0, wal_bytes: bytes} = stats(db)
    assert bytes < 512

    {:ok, _} =
      DB.write(db, [{:put, @state, Map.put(@row, :payload, String.duplicate("x", 1024))}])

    await_checkpoint(db, System.monotonic_time(:millisecond) + 5000)
    :ok = DB.close(db)
    assert {:ok, %{"x" => -1}} = DB.get(open(path, namespace: :one), @state)

    assert {:error, %Error{code: :not_found}} =
             DB.get(open(path, namespace: :two, wal: true), @state)
  end

  test "invalid WAL sizes and volatile world defaults fail without changing existing data", %{
    tmp_dir: dir
  } do
    path = Path.join(dir, "game")
    for value <- [0, -1, :bad], do: assert({:error, _} = DB.open(path, wal: value))
    db = open(path, [])
    {:ok, _} = DB.write(db, [{:put, @state, @row}])

    assert {:error, %Error{code: :invalid_param}} =
             DB.execute(db, "DEFINE WORLD scene BY map FOR fleet PERSIST MEMORY END")

    assert {:ok, :durable} = DB.persistence(db, @state)
    refute File.exists?(path <> ".wal")
  end

  defp await_checkpoint(db, deadline) do
    case stats(db) do
      %{buffered_objects: 0, wal_checkpoints: n, wal_bytes: 0, queued_messages: 0} when n > 0 ->
        :ok

      other ->
        if System.monotonic_time(:millisecond) >= deadline, do: flunk(inspect(other))

        receive do
        after
          10 -> await_checkpoint(db, deadline)
        end
    end
  end
end
