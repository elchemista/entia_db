defmodule EntiaDB.PersistentFeaturesTest do
  use ExUnit.Case, async: true
  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Service}

  @moduletag :tmp_dir

  defp open(dir, opts \\ []) do
    {:ok, db} = DB.open(Path.join(dir, "test.redb"), opts)
    on_exit(fn -> DB.close(db) end)
    db
  end

  defp item(id), do: DB.object(:item, id)

  test "lo storico persistente conserva solo la finestra, inclusi eventi e aggregati", %{
    tmp_dir: dir
  } do
    db = open(dir, persistent_history: true, history: 3)

    {:ok, _, _} =
      DB.execute(db, "ATOMIC CREATE item(1) WITH n = 1 JOIN item(1) TO group warehouse(1) END")

    {:ok, _, _} = DB.aggregate(db, :total, group: {:warehouse, 1}, sum: :n)
    {:ok, _, cursor} = DB.execute(db, "SET item(1).n TO 2")
    {:ok, _, changed} = DB.execute(db, "SET item(1).n TO 4")
    {:ok, _, event} = DB.execute(db, ~s|EMIT "sent" WITH n = 4|)
    {:ok, _, last} = DB.execute(db, "SET item(1).n TO 9")
    :ok = DB.close(db)
    db = open(dir, history: 3)
    assert {:ok, %{revision: ^last, history_count: 3, persistent_history: true}} = DB.info(db)
    assert {:ok, %{"n" => 2}} = DB.at(db, item(1), cursor)
    {:ok, expired} = DB.subscribe(db, item(1), since: cursor - 1)
    assert_receive {:resync_required, id} when id == expired.id
    {:ok, sub} = DB.subscribe(db, item(1), since: cursor)
    assert_receive {:delta, id, ^changed, [{:change, _, %{"n" => 4}, []}]} when id == sub.id
    assert_receive {:delta, id, ^last, [{:change, _, %{"n" => 9}, []}]} when id == sub.id
    {:ok, agg} = DB.subscribe(db, {:aggregate, :total}, since: cursor)
    assert_receive {:delta, id, ^changed, [{:change, _, %{"value" => 4}, []}]} when id == agg.id
    {:ok, events} = DB.subscribe(db, "WATCH EVENTS", since: cursor)
    assert_receive {:delta, id, ^event, [{:event, "sent", %{"n" => 4}}]} when id == events.id
    {:ok, _, live} = DB.execute(db, "SET item(1).n TO 10")
    assert_receive {:delta, id, ^live, _} when id == sub.id
    :ok = DB.close(db)
    db = open(dir, persistent_history: false)
    assert {:ok, %{history_count: 0}} = DB.info(db)
    :ok = DB.close(db)
    assert {:ok, %{history_count: 0}} = DB.info(open(dir, persistent_history: true))
  end

  test "flush conserva il replay buffered, i dati memory non finiscono sul disco", %{tmp_dir: dir} do
    db = open(dir, persistent_history: true, persistence: [item: {:buffered, 60_000}])
    {:ok, _, cursor} = DB.execute(db, "CREATE item(1) WITH n = 5")
    {:ok, _, _} = DB.execute(db, "SET item(1).n TO 6")
    :ok = DB.close(db)
    db = open(dir)
    assert {:ok, %{"n" => 5}} = DB.at(db, item(1), cursor)
    {:ok, _, _} = DB.persistence(db, :session, :memory)
    {:ok, _, _} = DB.execute(db, ~s|CREATE session(1) WITH s = "secret-volatile-marker"|)
    :ok = DB.close(db)
    refute File.read!(Path.join(dir, "test.redb")) =~ "secret-volatile-marker"
    assert {:ok, %{history_count: 0}} = DB.info(open(dir))
  end

  test "migrazione atomica per versione con rinomina, valori di default e rollback", %{
    tmp_dir: dir
  } do
    db = open(dir)
    {:ok, _, _} = DB.define_object(db, :item, old: :integer)

    {:ok, _, _} =
      DB.execute(
        db,
        "ATOMIC CREATE item(1) WITH old = 1, obsolete = true CREATE item(2) WITH old = 2 END"
      )

    {:ok, _, initial} = DB.index(db, :item, :code, unique: true)
    assert {:ok, %{version: 1, fields: %{"old" => "integer"}}} = DB.schema(db, :item)

    assert {:error, %Error{code: :unique_conflict}} =
             DB.migrate_schema(db, :item, 1, [code: :integer], defaults: [code: 1])

    assert {:error, %Error{code: :type_error}} =
             DB.migrate_schema(db, :item, 1, [code: :string], rename: [old: :code])

    assert {:ok, %{revision: ^initial}} = DB.info(db)
    assert {:ok, %{"old" => 1, "obsolete" => true}} = DB.get(db, item(1))
    {:ok, sub} = DB.subscribe(db, item(1))

    assert {:ok, 2, rev} =
             DB.migrate_schema(db, :item, 1, [code: :integer, state: :string],
               rename: [old: :code],
               drop: [:obsolete],
               defaults: [state: "ok"]
             )

    assert rev == initial + 1

    assert_receive {:delta, id, ^rev, [{:change, _, %{"code" => 1, "state" => "ok"}, _}]}
                   when id == sub.id

    assert {:error, %Error{code: :revision_conflict}} = DB.migrate_schema(db, :item, 1, [])
    :ok = DB.close(db)
    db = open(dir)
    assert {:ok, %{version: 2}} = DB.schema(db, :item)
    assert {:ok, [{:object, "item", 2}]} = DB.lookup(db, :item, :code, 2)
    assert DB.get(db, item(1)) == {:ok, %{"code" => 1, "state" => "ok"}}
    assert {:error, %Error{code: :missing_field}} = DB.execute(db, "CREATE item(3) WITH old = 9")
  end

  test "conversione esplicita, anche un solo valore errato annulla il batch", %{tmp_dir: dir} do
    db = open(dir)

    {:ok, _, _} =
      DB.execute(db, ~s|ATOMIC CREATE item(1) WITH n = "42" CREATE item(2) WITH n = "bad" END|)

    assert {:error, %Error{code: :type_error}} =
             DB.migrate_schema(db, :item, 0, [n: :integer], convert: [:n])

    assert DB.get(db, item(1)) == {:ok, %{"n" => "42"}}
    assert {:error, %Error{code: :not_found}} = DB.schema(db, :item)
    {:ok, _, _} = DB.execute(db, ~s|SET item(2).n TO "7"|)
    assert {:ok, 1, _} = DB.migrate_schema(db, :item, 0, [n: :integer], convert: [:n])
    assert DB.get(db, item(1)) == {:ok, %{"n" => 42}}
    assert DB.get(db, item(2)) == {:ok, %{"n" => 7}}
  end

  test "indici composti e intervalli lessicografici, univocità e scambio", %{tmp_dir: dir} do
    db = open(dir)

    for {id, group, n} <- [{1, "a", 20}, {2, "a", 10}, {3, "b", 10}] do
      {:ok, _, _} =
        DB.execute(db, "CREATE item($i) WITH category = $c, n = $n", i: id, c: group, n: n)
    end

    fields = [:category, :n]
    {:ok, _, _} = DB.index(db, :item, fields, unique: true)
    {:ok, _, _} = DB.index(db, :item, :n)
    assert DB.range(db, :item, fields, ["a", 10], ["a", 20]) == {:ok, [item(2), item(1)]}
    assert DB.range(db, :item, :n, 10, 20, include_max: false) == {:ok, [item(2), item(3)]}
    assert {:error, %Error{code: :unique_conflict}} = DB.execute(db, "SET item(1).n TO 10.0")
    {:ok, _, _} = DB.execute(db, "ATOMIC SET item(1).n TO 10 SET item(2).n TO 20 END")
    :ok = DB.close(db)
    db = open(dir)
    assert DB.lookup(db, :item, fields, {"a", 10.0}) == {:ok, [item(1)]}
    assert DB.range(db, :item, fields, ["a", 20], ["b", 10]) == {:ok, [item(2), item(3)]}
    assert {:error, %Error{code: :invalid_param}} = DB.range(db, :item, :n, 21, 10)
    assert {:error, %Error{code: :invalid_param}} = DB.lookup(db, :item, fields, [10])
    {:ok, _, _} = DB.execute(db, "REMOVE item(1).n")
    assert DB.lookup(db, :item, fields, ["a", 10]) == {:ok, []}
  end

  test "AFTER COMMIT attiva un nuovo commit e usa i binding dello stesso evento", %{tmp_dir: dir} do
    db = open(dir, persistent_history: true)
    {:ok, _, _} = DB.execute(db, "CREATE item(1) WITH n = 0")

    {:ok, _, _} =
      DB.execute(
        db,
        ~s|DEFINE RULE notify ON EVENT "inc" AS $e WHERE $e.amount > 0 AFTER COMMIT DO INCREASE item(1).n BY $e.amount END|
      )

    {:ok, sub} = DB.subscribe(db, item(1))
    {:ok, _, _} = DB.execute(db, ~s|SIMULATE EMIT "inc" WITH amount = 100|)
    assert {:ok, []} = DB.after_commit_jobs(db)
    {:ok, _, rev} = DB.execute(db, ~s|EMIT "inc" WITH amount = 2|)
    assert_receive {:delta, id, next, [{:change, _, %{"n" => 2}, []}]} when id == sub.id, 2000
    assert next == rev + 1
    assert DB.at(db, item(1), rev) == {:ok, %{"n" => 0}}
    assert {:ok, []} = DB.after_commit_jobs(db)
    :ok = DB.close(db)
    assert DB.get(open(dir), item(1)) == {:ok, %{"n" => 2}}
  end

  test "errori asincroni isolati, tentativi limitati e diagnostica persistente", %{tmp_dir: dir} do
    db = open(dir)

    {:ok, _, _} =
      DB.execute(
        db,
        "DEFINE RULE bad AFTER COMMIT ON item CREATE DO SET $self.n TO 2 REQUIRE false END"
      )

    {:ok, _, rev} = DB.execute(db, "CREATE item(1) WITH n = 1")

    assert Enum.any?(1..200, fn _ ->
             Process.sleep(10)
             match?({:ok, [%{failed: true}]}, DB.after_commit_jobs(db))
           end)

    assert {:ok, %{metrics: %{failed_jobs: 1, pending_jobs: 0}}} = DB.diagnostics(db)
    :ok = DB.close(db)
    db = open(dir)
    assert {:ok, [%{origin: ^rev, attempts: 3, error: msg}]} = DB.after_commit_jobs(db)
    assert msg =~ "requirement_failed"
    assert DB.get(db, item(1)) == {:ok, %{"n" => 1}}
  end

  @service [
    %{
      id: "stock",
      action: "RETURN item($id).n",
      slots: %{id: :integer},
      phrases: ["STOCK {id}"],
      examples: ["STOCK 1"]
    }
  ]
  test "servizi durevoli, AST, invalidazione versione e backup gzip", %{tmp_dir: dir} do
    db = open(dir, persistent_history: true)

    {:ok, _, _} =
      DB.execute(db, "CREATE item(1) WITH n = 7, data = $d", d: String.duplicate("ab", 150_000))

    {:ok, 1} = DB.define_service(db, :inventory, @service, persist: true)
    {:ok, old} = Service.resolve(db, :inventory, "STOCK 1")
    ast = {:return, [{:field, {:object, :item, {:param, :id}}, :n}]}
    assert {:ok, 2} = DB.define_service(db, :inventory, [%{hd(@service) | action: ast}])
    assert {:ok, dictionary} = DB.dictionary(db, :inventory)
    assert {:ok, %{revision: rev, db_id: db_id}} = DB.info(db)
    raw = Path.join(dir, "raw.redb")
    gzip = Path.join(dir, "compressed.backup")
    assert {:ok, ^rev} = DB.backup(db, raw)
    assert {:ok, ^rev} = DB.backup(db, gzip, compression: :gzip)
    assert File.stat!(gzip).size < File.stat!(raw).size
    assert {:ok, %{compressed: false, db_id: ^db_id, objects: 1}} = DB.verify_backup(raw)
    bytes = File.read!(gzip)

    assert {:ok, %{compressed: true, db_id: ^db_id, revision: ^rev, history_count: 3}} =
             DB.verify_backup(gzip)

    assert File.read!(gzip) == bytes
    assert {:error, %Error{code: :already_exists}} = DB.backup(db, gzip, compression: :gzip)
    assert {:error, %Error{code: :invalid_param}} = DB.backup(db, raw, compression: :bad)
    :ok = DB.close(db)
    {:ok, restored} = DB.restore(gzip, Path.join(dir, "test.redb"), namespace: :copy)
    on_exit(fn -> DB.close(restored) end)

    for copy <- [open(dir), restored] do
      assert {:ok, ^dictionary} = DB.dictionary(copy, :inventory)
      assert {:error, %Error{code: :stale_request}} = Service.execute(copy, :inventory, old, [])
      assert {:ok, %{version: 2} = fresh} = Service.resolve(copy, :inventory, "STOCK 1")
      assert {:ok, 7, ^rev} = Service.execute(copy, :inventory, fresh, [])
      assert {:ok, %{history_count: 3}} = DB.info(copy)
      assert {:ok, 3} = DB.define_service(copy, :inventory, @service)
    end
  end

  test "verifica segnala file mancanti o corrotti senza creare destinazioni", %{tmp_dir: dir} do
    db = open(dir)
    path = Path.join(dir, "snapshot.gz")
    assert {:error, %Error{code: :not_found}} = DB.verify_backup(path)
    assert {:ok, 0} = DB.backup(db, path, compression: :gzip)
    bytes = File.read!(path)
    File.write!(path, binary_part(bytes, 0, byte_size(bytes) - 5))
    files = File.ls!(dir)
    assert {:error, %Error{phase: :storage}} = DB.verify_backup(path)
    assert {:error, %Error{phase: :storage}} = DB.restore(path, Path.join(dir, "restored.redb"))
    assert File.ls!(dir) == files
    File.write!(path, "garbage")
    assert {:error, %Error{phase: :storage}} = DB.verify_backup(path)
  end

  test "namespace separano dati, catalogo, osservatori, piani e riferimenti", %{tmp_dir: dir} do
    path = Path.join(dir, "test.redb")
    assert {:error, %Error{code: :invalid_param}} = DB.open(path, namespace: "")
    db1 = open(dir, namespace: :acme)
    db2 = open(dir, namespace: "ACME")
    default = open(dir)
    {:ok, _, _} = DB.execute(db1, "CREATE item(1) WITH n = 1")
    {:ok, 1} = DB.define_service(db1, :stock, @service, persist: true)
    {:ok, sub} = DB.subscribe(db1, item(1))
    {:ok, plan} = DB.prepare(db1, "RETURN item(1).n")
    {:ok, ref} = DB.get(db1, item(1), ref: true)
    {:ok, _, 1} = DB.execute(db2, "CREATE item(1) WITH n = 2")
    {:ok, _, 2} = DB.execute(db2, "SET item(1).n TO 3")
    assert {:error, %Error{code: :foreign_plan}} = DB.execute(db2, plan)

    assert {:error, %Error{code: :foreign_reference}} =
             DB.execute(db2, "RETURN $item.n", item: ref)

    assert {:error, %Error{code: :unknown_service}} = DB.dictionary(db2, :stock)
    sub_id = sub.id
    refute_receive {:delta, ^sub_id, _, _}, 30
    assert {:ok, %{objects: 0, namespace: nil}} = DB.info(default)
    assert {:ok, %{namespace: "acme", db_id: one}} = DB.info(db1)
    assert {:ok, %{namespace: "ACME", db_id: two}} = DB.info(db2)
    assert one != two
    :ok = DB.close(db1)
    assert DB.get(open(dir, namespace: "acme"), item(1)) == {:ok, %{"n" => 1}}
    assert DB.get(db2, item(1)) == {:ok, %{"n" => 3}}
  end

  test "metriche per istanza, letture ed errori separati dai commit", %{tmp_dir: dir} do
    db = open(dir)
    assert {:ok, %{commits: 0, executions: 0}} = DB.metrics(db)
    {:ok, _, _} = DB.execute(db, "CREATE item(1) WITH n = 0")
    {:ok, _} = DB.subscribe(db, item(1))
    {:ok, _, _} = DB.index(db, :item, :n)

    for _ <- 1..10 do
      {:ok, _, _} = DB.execute(db, "INCREASE item(1).n BY 1")
    end

    {:ok, 10, _} = DB.execute(db, "RETURN item(1).n")
    assert {:error, _} = DB.execute(db, "REQUIRE false")
    assert {:ok, %{metrics: m, info: %{revision: 12}, jobs: []}} = DB.diagnostics(db)

    assert %{
             commits: 12,
             executions: 13,
             execution_errors: 1,
             indexes: 1,
             notifications: 10,
             changes: 11
           } = m

    assert m.commit_us >= m.persistence_us
    assert m.p50_commit_us <= m.p95_commit_us and m.p95_commit_us <= m.p99_commit_us
    assert m.p99_commit_us <= m.max_commit_us
    :ok = DB.close(db)
    assert {:ok, %{commits: 0, indexes: 1}} = DB.metrics(open(dir))
  end
end
