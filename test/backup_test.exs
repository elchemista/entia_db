defmodule EntiaDB.BackupTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "source.redb")
    {:ok, db} = DB.open(path)
    on_exit(fn -> DB.close(db) end)

    %{
      db: db,
      path: path,
      backup: Path.join(dir, "backups/one.redb"),
      dest: Path.join(dir, "restored/db.redb")
    }
  end

  test "ripristina dati, relazioni e catalogo senza modificare originale o backup", ctx do
    %{db: db, backup: backup, dest: dest} = ctx
    item = DB.object(:item, 1)
    box = DB.object(:box, 1)

    {:ok, nil, _} =
      DB.execute(db, """
      ATOMIC
        CREATE item(1) WITH stock = 12
        JOIN item(1) TO group warehouse(2)
        CREATE box(1)
      END
      """)

    {:ok, nil, _} = DB.link(db, item, :packed_in, box)
    {:ok, :ok, _} = DB.index(db, :item, :stock)
    {:ok, :ok, _} = DB.define_action(db, :take_one, "DECREASE item(1).stock BY 1")

    {:ok, :ok, rev} =
      DB.execute(
        db,
        "DEFINE RULE track ON item CHANGE stock DO SET $self.previous TO $old.stock END"
      )

    {:ok, sub} = DB.subscribe(db, item)
    {:ok, before} = DB.info(db)

    assert {:ok, ^rev} = DB.backup(db, backup)
    assert {:ok, ^before} = DB.info(db)
    {:ok, nil, _} = DB.execute(db, "DELETE item(1)")
    assert_receive {:delta, id, _, [{:exit, ^item}]} when id == sub.id

    bytes = File.read!(backup)
    assert {:ok, copy} = DB.restore(backup, dest, history: 3)
    on_exit(fn -> DB.close(copy) end)
    assert {:ok, info} = DB.info(copy)
    assert info.db_id == before.db_id
    assert info.instance != before.instance
    assert info.revision == rev
    assert info.history_capacity == 3
    assert info.history_count == 0
    assert info.subscriptions == 0
    assert {:ok, [^item]} = DB.members(copy, {:warehouse, 2})
    assert {:ok, [^box]} = DB.related(copy, item, :packed_in)
    assert {:ok, [^item]} = DB.lookup(copy, :item, :stock, 12)
    assert {:ok, nil, _} = DB.execute(copy, :take_one)
    :ok = DB.close(copy)

    {:ok, reopened} = DB.open(dest)
    on_exit(fn -> DB.close(reopened) end)
    assert {:ok, %{"previous" => 12, "stock" => 11}} = DB.get(reopened, item)
    assert {:error, %Error{code: :not_found}} = DB.get(db, item)
    assert File.read!(backup) == bytes
  end

  test "include le modifiche buffered in attesa ed esclude gli oggetti memory", ctx do
    %{db: db, backup: backup, dest: dest} = ctx
    {:ok, :ok, _} = DB.persistence(db, :session, :memory)
    {:ok, :ok, _} = DB.persistence(db, :probe, {:buffered, 60_000})
    {:ok, nil, _} = DB.execute(db, "CREATE session(1) WITH user = 7")
    {:ok, nil, _} = DB.execute(db, "CREATE probe(1) WITH value = 2")
    {:ok, nil, rev} = DB.execute(db, "SET probe(1).value TO 42")

    assert {:ok, ^rev} = DB.backup(db, backup)
    {:ok, nil, _} = DB.execute(db, "DELETE probe(1)")
    assert {:ok, copy} = DB.restore(backup, dest)
    on_exit(fn -> DB.close(copy) end)
    assert {:ok, %{revision: restored_rev}} = DB.info(copy)
    assert restored_rev == rev + 1
    assert {:ok, %{"value" => 42}} = DB.get(copy, DB.object(:probe, 1))
    assert {:error, %Error{code: :not_found}} = DB.get(copy, DB.object(:session, 1))
    assert {:ok, %{"user" => 7}} = DB.get(db, DB.object(:session, 1))
  end

  test "ripristina i messaggi non confermati senza trasferire la lease", ctx do
    %{db: db, backup: backup, dest: dest} = ctx
    item = DB.object(:item, 1)
    {:ok, nil, _} = DB.execute(db, "CREATE item(1) WITH qty = 4")
    {:ok, _, _} = DB.send(db, item, :reserve, %{amount: 2})
    {:ok, lease} = DB.claim(db, item)
    assert_receive {:entia_db, %DB.Message{lease: ^lease, id: id} = message}, 1_000
    {:ok, _} = DB.backup(db, backup)
    {:ok, _, _} = DB.ack(message)

    {:ok, copy} = DB.restore(backup, dest)
    on_exit(fn -> DB.close(copy) end)
    assert {:ok, new_lease} = DB.claim(copy, item)

    assert_receive {:entia_db,
                    %DB.Message{lease: ^new_lease, id: ^id, payload: %{"amount" => 2}}},
                   1_000
  end

  test "close durante un backup permette di riaprire subito l'originale", ctx do
    %{db: db, path: path, backup: backup, dest: dest} = ctx
    data = String.duplicate("x", 512 * 1024)
    {:ok, nil, rev} = DB.execute(db, "CREATE doc(1) WITH a = $d, b = $d, n = 0", d: data)
    task = Task.async(fn -> DB.backup(db, backup) end)

    # La directory viene creata solo dopo aver fissato la revisione redb.
    assert Enum.any?(1..1_000, fn _ ->
             Process.sleep(1)
             File.dir?(Path.dirname(backup))
           end)

    assert {:ok, nil, _} = DB.execute(db, "SET doc(1).n TO 1")
    assert :ok = DB.close(db)
    assert {:ok, live} = DB.open(path)
    on_exit(fn -> DB.close(live) end)
    assert {:ok, ^rev} = Task.await(task)
    {:ok, copy} = DB.restore(backup, dest)
    on_exit(fn -> DB.close(copy) end)
    doc = DB.object(:doc, 1)
    assert {:ok, %{"n" => 1}} = DB.get(live, doc, fields: [:n])
    assert {:ok, %{"n" => 0}} = DB.get(copy, doc, fields: [:n])
  end

  test "rifiuta destinazioni esistenti, anche il database aperto e il backup", ctx do
    %{db: db, path: path, backup: backup} = ctx
    assert {:ok, 0} = DB.backup(db, backup)
    {:ok, nil, _} = DB.execute(db, "CREATE item(1)")

    for existing <- [path, backup] do
      assert {:error, %Error{code: :already_exists, phase: :storage}} = DB.backup(db, existing)

      assert {:error, %Error{code: :already_exists, phase: :storage}} =
               DB.restore(backup, existing)
    end

    assert {:ok, %{objects: 1}} = DB.info(db)
    {:ok, copy} = DB.restore(backup, ctx.dest)
    on_exit(fn -> DB.close(copy) end)
    assert {:ok, %{objects: 0}} = DB.info(copy)
  end

  test "input errati, sorgente assente o danneggiata e istanza chiusa", ctx do
    %{db: db, backup: backup, dest: dest} = ctx

    for bad <- [nil, "", <<255>>, "x\0y"] do
      assert {:error, %Error{code: :invalid_param}} = DB.backup(db, bad)
      assert {:error, %Error{code: :invalid_param}} = DB.restore(bad, dest)
      assert {:error, %Error{code: :invalid_param}} = DB.restore(backup, bad)
    end

    assert {:error, %Error{code: :invalid_param}} = DB.restore(backup, dest, history: -1)
    assert {:error, %Error{code: :not_found}} = DB.restore(backup, dest)
    refute File.exists?(backup)
    File.mkdir_p!(Path.dirname(backup))
    File.write!(backup, "corrupt")
    assert {:error, %Error{code: :storage_error}} = DB.restore(backup, dest)
    :ok = DB.close(db)
    assert {:error, %Error{code: :closed}} = DB.backup(db, dest)
    refute File.exists?(dest)
  end
end
