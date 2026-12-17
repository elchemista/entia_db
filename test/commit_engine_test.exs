defmodule EntiaDB.CommitEngineTest do
  # Concorrenza reale sul group commit: niente test in parallelo che
  # falserebbero lotti e tempi.
  use ExUnit.Case, async: false
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir
  @moduletag timeout: 120_000

  defp open(dir, opts \\ []) do
    {:ok, db} = DB.open(Path.join(dir, "engine.redb"), opts)
    on_exit(fn -> DB.close(db) end)
    db
  end

  defp concurrently(n, fun) do
    1..n
    |> Enum.map(fn i -> Task.async(fn -> fun.(i) end) end)
    |> Task.await_many(60_000)
  end

  defp item(n), do: DB.object(:item, n)

  test "scritture durevoli indipendenti condividono le transazioni fisiche", %{tmp_dir: dir} do
    db = open(dir)
    {:ok, %{revision: start}} = DB.info(db)
    writers = 64
    each = 20

    revisions =
      concurrently(writers, fn w ->
        for k <- 1..each do
          {:ok, rev} = DB.write(db, [{:put, item(w * 1000 + k), %{"w" => w, "k" => k}}])
          rev
        end
      end)
      |> List.flatten()

    total = writers * each
    assert length(Enum.uniq(revisions)) == total
    assert Enum.min(revisions) == start + 1
    assert Enum.max(revisions) == start + total
    # Ogni scrittore vede le proprie revisioni crescere.
    {:ok, %{revision: last}} = DB.info(db)
    assert last == start + total

    for w <- 1..writers, k <- 1..each do
      assert {:ok, %{"w" => ^w, "k" => ^k}} = DB.get(db, item(w * 1000 + k))
    end

    {:ok, m} = DB.metrics(db)
    assert m.commits == total
    assert m.batched_commits == total
    assert m.max_batch > 1
    assert m.physical_writes < total
    assert m.storage_us > 0
    assert m.commit_queue == 0
  end

  test "incrementi concorrenti sullo stesso oggetto non si perdono", %{tmp_dir: dir} do
    db = open(dir)
    {:ok, nil, _} = DB.execute(db, "CREATE counter(1) WITH n = 0")
    {:ok, :ok, _} = DB.define_action(db, :bump, "INCREASE counter(1).n BY 1")

    concurrently(32, fn _ ->
      for _ <- 1..25, do: {:ok, _, _} = DB.execute(db, :bump)
    end)

    assert {:ok, %{"n" => 800}} = DB.get(db, DB.object(:counter, 1))
    assert {:ok, stats} = DB.metrics(db)
    assert stats.max_batch > 1
    assert stats.physical_writes < 800

    concurrently(32, fn i ->
      for k <- 1..10,
          do:
            {:ok, _} = DB.write(db, [{:patch, DB.object(:counter, 1), %{"last" => "#{i}-#{k}"}}])
    end)

    assert {:ok, %{"n" => 800, "last" => _}} = DB.get(db, DB.object(:counter, 1))
  end

  test "i limiti in byte rifiutano una richiesta senza lasciare revisioni o dati", %{tmp_dir: dir} do
    db = open(dir, commit: [max_queue_bytes: 4096, max_batch_bytes: 8192])
    {:ok, %{revision: start}} = DB.info(db)
    large = String.duplicate("x", 5000)

    assert {:error, %Error{code: :overloaded}} =
             DB.write(db, [{:put, item(1), %{"body" => large}}])

    assert {:error, %Error{code: :overloaded}} =
             DB.execute(db, "CREATE item(2) WITH body = $data", data: large)

    assert {:ok, %{revision: ^start, objects: 0}} = DB.info(db)
    assert {:ok, rev} = DB.write(db, [{:put, item(3), %{"v" => 1}}])
    assert rev == start + 1
    assert {:ok, %{commit_queue_bytes: 0, commit_overloaded: 2}} = DB.metrics(db)
  end

  test "una sola posizione in coda applica backpressure ai writer concorrenti", %{tmp_dir: dir} do
    db = open(dir, commit: [max_queue_size: 1])
    {:ok, %{revision: start}} = DB.info(db)
    parent = self()

    writers =
      for i <- 1..64 do
        Task.async(fn ->
          send(parent, :ready)

          receive do
            :go -> DB.write(db, [{:append, :entry, %{"value" => i}}])
          end
        end)
      end

    for _ <- writers, do: assert_receive(:ready, 2000)
    for task <- writers, do: send(task.pid, :go)
    results = Task.await_many(writers, 30_000)
    revisions = for {:ok, rev} <- results, do: rev
    rejected = Enum.count(results, &match?({:error, %Error{code: :overloaded}}, &1))
    assert rejected > 0
    assert length(revisions) + rejected == length(writers)
    assert Enum.sort(revisions) == Enum.to_list((start + 1)..(start + length(revisions)))
    {:ok, stats} = DB.metrics(db)
    assert stats.commit_overloaded == rejected
    assert stats.commit_queue == 0
    assert stats.max_batch == 1
  end

  test "il budget di ciascun lotto limita i writer senza bloccare la coda", %{tmp_dir: dir} do
    db = open(dir, commit: [max_batch_size: 3, max_batch_bytes: 4096, max_queue_size: 128])

    assert {:error, %Error{code: :overloaded}} =
             DB.write(db, [{:put, item(0), %{"data" => String.duplicate("x", 5000)}}])

    revisions =
      concurrently(48, fn i ->
        {:ok, rev} = DB.write(db, [{:put, item(i), %{"v" => i}}])
        rev
      end)

    assert length(Enum.uniq(revisions)) == 48
    {:ok, stats} = DB.metrics(db)
    assert stats.max_batch in 1..3
    assert stats.max_batch_bytes in 1..4096
    assert stats.commit_queue == 0
    assert stats.commit_queue_bytes == 0
    assert stats.commit_overloaded == 1
  end

  test "il budget di delivery è globale e il resync non annulla il commit", %{tmp_dir: dir} do
    db = open(dir, delivery: [workers: 1, max_queue_bytes: 256, max_lane_batch: 1])
    {:ok, sub} = DB.subscribe(db, "WATCH item")
    assert_receive {:snapshot, id, _, []} when id == sub.id
    data = String.duplicate("large", 500)
    {:ok, _} = DB.write(db, [{:put, item(1), %{"data" => data}}])
    assert_receive {:resync_required, ^id}, 1000
    assert {:ok, %{"data" => ^data}} = DB.get(db, item(1))
    {:ok, metrics} = DB.metrics(db)
    assert metrics.delivery_workers == 1
    assert metrics.delivery_peak_bytes <= 256
    assert metrics.resyncs == 1
    assert {:ok, %{subscriptions: 0}} = DB.info(db)
  end

  test "un worker alterna le corsie e mantiene in ordine i delta di ciascuna", %{tmp_dir: dir} do
    db = open(dir, delivery: [workers: 1, max_lane_batch: 1, max_lane_bytes: 64])

    ids =
      for _ <- 1..8 do
        {:ok, sub} = DB.subscribe(db, "WATCH item")
        assert_receive {:snapshot, id, _, []} when id == sub.id
        id
      end

    revs =
      concurrently(32, fn n ->
        {:ok, rev} = DB.write(db, [{:put, item(n), %{"v" => n}}])
        rev
      end)
      |> Enum.sort()

    for id <- ids do
      assert Enum.map(revs, fn _ ->
               assert_receive {:delta, ^id, rev, _}, 2000
               rev
             end) == revs
    end
  end

  test "opzioni non valide vengono rifiutate prima di aprire il file", %{tmp_dir: dir} do
    for opts <- [
          [commit: [max_queue_size: 0]],
          [delivery: [workers: 65]],
          [delivery: [max_lane_batch: -1]],
          [commit: [bad_option: 1]]
        ] do
      assert {:error, %Error{code: :invalid_param}} = DB.open(Path.join(dir, "bad.redb"), opts)
    end
  end

  test "una chiave univoca ripetuta nello stesso lotto ammette un solo scrittore", %{tmp_dir: dir} do
    db = open(dir)
    {:ok, :ok, _} = DB.index(db, :item, :code, unique: true)

    for round <- 1..5 do
      results =
        concurrently(32, fn i ->
          DB.write(db, [{:put, item(round * 100 + i), %{"code" => "C#{round}"}}])
        end)

      assert Enum.count(results, &match?({:ok, _}, &1)) == 1
      assert Enum.all?(results, &(match?({:ok, _}, &1) or match?({:error, %Error{}}, &1)))
      assert {:ok, [_]} = DB.lookup(db, :item, :code, "C#{round}")
    end
  end

  test "le notifiche seguono l'ordine delle revisioni e arrivano solo dopo il commit",
       %{tmp_dir: dir} do
    db = open(dir)
    {:ok, sub} = DB.subscribe(db, "WATCH item")
    assert_receive {:snapshot, id, _, []} when id == sub.id
    writers = 32
    each = 10

    acked =
      concurrently(writers, fn w ->
        for k <- 1..each do
          {:ok, rev} = DB.write(db, [{:put, item(w * 100 + k), %{"w" => w}}])
          rev
        end
      end)
      |> List.flatten()
      |> MapSet.new()

    seen =
      for _ <- 1..(writers * each) do
        assert_receive {:delta, id, rev, [{:enter, _, _}]} when id == sub.id, 5_000
        rev
      end

    assert seen == Enum.sort(seen)
    assert MapSet.new(seen) == acked
  end

  test "messaggi e conferme dipendenti attendono il lotto successivo", %{tmp_dir: dir} do
    db = open(dir)
    target = DB.object(:inbox, 1)
    {:ok, _} = DB.write(db, [{:put, target, %{}}])

    results =
      concurrently(48, fn i ->
        if rem(i, 2) == 0,
          do: DB.write(db, [{:send, target, :ping, %{"i" => i}}]),
          else: DB.write(db, [{:put, item(i), %{"i" => i}}, {:send, target, :ping, %{"i" => i}}])
      end)

    assert Enum.all?(results, &match?({:ok, _}, &1))
    {:ok, lease} = DB.claim(db, target)

    received =
      Enum.reduce(1..48, MapSet.new(), fn _, seen ->
        assert_receive {:entia_db,
                        %EntiaDB.Message{name: "ping", payload: %{"i" => i}} = message},
                       5_000

        {:ok, _} = DB.write(lease, [{:ack, message}])
        MapSet.put(seen, i)
      end)
      |> MapSet.size()

    assert received == 48
  end

  test "una scrittura fallita su disco non pubblica nulla del lotto", %{tmp_dir: dir} do
    db = open(dir)
    {:ok, rev} = DB.write(db, [{:put, item(1), %{"v" => 1}}])
    # Una chiave univoca violata fallisce in preparazione senza toccare gli
    # altri richiedenti del lotto.
    {:ok, :ok, _} = DB.index(db, :item, :code, unique: true)
    {:ok, _} = DB.write(db, [{:put, item(2), %{"code" => "x"}}])

    results =
      concurrently(16, fn i ->
        code = if rem(i, 4) == 0, do: "x", else: "y#{i}"
        DB.write(db, [{:put, item(100 + i), %{"code" => code}}])
      end)

    assert Enum.count(results, &match?({:error, _}, &1)) == 4
    assert {:ok, %{"v" => 1}} = DB.get(db, item(1))
    assert {:ok, %{revision: now}} = DB.info(db)
    assert now == rev + 2 + 12
  end

  describe "finestra in byte delle sottoscrizioni" do
    test "un delta oltre la finestra chiede la risincronizzazione", %{tmp_dir: dir} do
      db = open(dir)
      {:ok, _} = DB.write(db, [{:put, item(1), %{"v" => "x"}}])
      {:ok, sub} = DB.subscribe(db, item(1), max_pending: 100, max_pending_bytes: 300)
      assert_receive {:snapshot, id, _, _} when id == sub.id
      {:ok, _} = DB.write(db, [{:patch, item(1), %{"v" => String.duplicate("a", 1000)}}])
      assert_receive {:resync_required, id} when id == sub.id
      {:ok, m} = DB.metrics(db)
      assert m.resyncs >= 1
    end

    test "dopo la conferma un messaggio grande passa", %{tmp_dir: dir} do
      db = open(dir)
      {:ok, _} = DB.write(db, [{:put, item(1), %{"v" => "x"}}])
      {:ok, sub} = DB.subscribe(db, item(1), max_pending: 100, max_pending_bytes: 300)
      assert_receive {:snapshot, id, _, _} when id == sub.id
      {:ok, 0} = DB.demand(sub, 1)
      {:ok, _} = DB.write(db, [{:patch, item(1), %{"v" => String.duplicate("a", 1000)}}])
      assert_receive {:delta, id, _, [{:change, _, %{"v" => _}, _}]} when id == sub.id
      refute_received {:resync_required, _}
    end

    test "richiede una finestra a conteggio", %{tmp_dir: dir} do
      db = open(dir)
      assert {:error, %Error{}} = DB.subscribe(db, item(1), max_pending_bytes: 300)
      assert {:ok, _} = DB.subscribe(db, item(1), max_pending: 4, max_pending_bytes: :infinity)
    end

    test "open accetta una finestra in byte predefinita", %{tmp_dir: dir} do
      db = open(dir, max_pending: 100, max_pending_bytes: 300)
      {:ok, _} = DB.write(db, [{:put, item(1), %{"v" => "x"}}])
      {:ok, sub} = DB.subscribe(db, item(1))
      assert_receive {:snapshot, id, _, _} when id == sub.id
      {:ok, _} = DB.write(db, [{:patch, item(1), %{"v" => String.duplicate("a", 1000)}}])
      assert_receive {:resync_required, id} when id == sub.id
    end
  end

  test "molte sottoscrizioni ricevono tutto in ordine con corsie separate", %{tmp_dir: dir} do
    db = open(dir)
    parent = self()

    listeners =
      for n <- 1..16 do
        spawn_link(fn ->
          {:ok, sub} = DB.subscribe(db, "WATCH item")
          send(parent, {:ready, n})
          revs = collect(sub.id, [])
          send(parent, {:done, n, revs})
        end)
      end

    for n <- 1..16, do: assert_receive({:ready, ^n}, 5_000)

    concurrently(16, fn w ->
      for k <- 1..20, do: {:ok, _} = DB.write(db, [{:put, item(w * 100 + k), %{}}])
    end)

    {:ok, _} = DB.write(db, [{:put, DB.object(:item, 0), %{}}])

    for n <- 1..16 do
      assert_receive {:done, ^n, revs}, 10_000
      assert length(revs) == 321
      assert revs == Enum.sort(revs)
    end

    # Il worker nativo aggiorna i contatori subito dopo l'ultimo invio.
    m = await_delivery(db, 100)
    assert m.delivery_backlog == 0
    assert m.delivery_bytes == 0
    assert length(listeners) == 16
  end

  defp await_delivery(db, attempts) do
    {:ok, m} = DB.metrics(db)

    if m.delivery_backlog == 0 or attempts == 0 do
      m
    else
      receive do
      after
        2 -> await_delivery(db, attempts - 1)
      end
    end
  end

  defp collect(id, acc) do
    receive do
      {:snapshot, ^id, _, _} ->
        collect(id, acc)

      {:delta, ^id, rev, [{:enter, {:object, "item", 0}, _}]} ->
        Enum.reverse([rev | acc])

      {:delta, ^id, rev, _} ->
        collect(id, [rev | acc])
    after
      10_000 -> Enum.reverse(acc)
    end
  end
end
