defmodule EntiaDB.FeaturesTest do
  # Una prova per ogni funzionalità dichiarata nel resoconto delle estensioni.
  use ExUnit.Case, async: true

  alias EntiaDB.{Cache, Error, Ref}

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "features.redb")
    {:ok, db} = EntiaDB.open(path)
    on_exit(fn -> EntiaDB.close(db) end)
    %{db: db, path: path}
  end

  defp f(id), do: EntiaDB.object(:fleet, id)

  defp seed(db) do
    {:ok, _, _} =
      EntiaDB.execute(db, """
      ATOMIC
          CREATE fleet("F1") WITH health = 20, x = 20.0, y = 0.0, code = "a"
          CREATE fleet("F2") WITH health = 80, x = 80.0, y = 0.0, code = "b"
          CREATE fleet("F3") WITH health = 10, x = 10.0, y = 0.0, code = "c"
          JOIN fleet("F1") TO group sector(12)
          JOIN fleet("F2") TO group sector(12)
          JOIN fleet("F3") TO group sector(13)
      END
      """)
  end

  describe "indici secondari e unicità" do
    test "lookup, violazione e scambio di valori nello stesso batch", %{db: db} do
      seed(db)
      assert {:ok, :ok, _} = EntiaDB.index(db, :fleet, :code, unique: true)
      assert {:ok, [{:object, "fleet", "F2"}]} = EntiaDB.lookup(db, :fleet, :code, "b")

      assert {:error, %Error{code: :unique_conflict}} =
               EntiaDB.execute(db, ~s|CREATE fleet("F9") WITH code = "a"|)

      assert {:ok, nil, _} =
               EntiaDB.execute(
                 db,
                 ~s|ATOMIC SET fleet("F1").code TO "b" SET fleet("F2").code TO "a" END|
               )

      assert {:ok, [{:object, "fleet", "F1"}]} = EntiaDB.lookup(db, :fleet, :code, "b")
      assert {:error, %Error{code: :already_exists}} = EntiaDB.index(db, :fleet, :code)
    end

    test "un indice unico non si crea su dati duplicati", %{db: db} do
      {:ok, _, _} =
        EntiaDB.execute(db, ~s|ATOMIC CREATE item(1) WITH k = 1 CREATE item(2) WITH k = 1.0 END|)

      assert {:error, %Error{code: :unique_conflict}} = EntiaDB.index(db, :item, :k, unique: true)
    end
  end

  describe "gruppi dinamici e intersezioni" do
    test "l'intersezione segue ingresso e uscita dal predicato", %{db: db} do
      seed(db)
      {:ok, :ok, _} = EntiaDB.group(db, :damaged, type: :fleet, where: {:lt, :health, 30})

      assert {:ok, [{:object, "fleet", "F1"}, {:object, "fleet", "F3"}]} =
               EntiaDB.members(db, :damaged)

      {:ok, sub} =
        EntiaDB.subscribe(db, {:intersection, [{:sector, 12}, :damaged]}, fields: [:health])

      id = sub.id
      assert_receive {:snapshot, ^id, _, [{{:object, "fleet", "F1"}, %{"health" => 20}}]}

      {:ok, nil, rev} = EntiaDB.execute(db, ~s|SET fleet("F1").health TO 90|)
      assert_receive {:delta, ^id, ^rev, [{:exit, {:object, "fleet", "F1"}}]}

      {:ok, nil, rev} = EntiaDB.execute(db, ~s|SET fleet("F2").health TO 5|)
      assert_receive {:delta, ^id, ^rev, [{:enter, {:object, "fleet", "F2"}, %{"health" => 5}}]}

      assert {:error, %Error{code: :already_exists}} =
               EntiaDB.group(db, :damaged, type: :fleet, where: {:lt, :health, 1})
    end
  end

  describe "aggregazioni incrementali" do
    test "sum, min dopo la rimozione del minimo, count e group_by sopravvivono alla riapertura",
         %{db: db, path: path} do
      seed(db)
      {:ok, :ok, _} = EntiaDB.aggregate(db, :hp, group: {:sector, 12}, sum: :health)
      {:ok, :ok, _} = EntiaDB.aggregate(db, :weakest, group: {:sector, 12}, min: :health)

      {:ok, :ok, _} =
        EntiaDB.aggregate(db, :by_code, group: {:sector, 12}, max: :health, group_by: :code)

      assert {:ok, 100} = EntiaDB.aggregate_value(db, :hp)
      assert {:ok, 20} = EntiaDB.aggregate_value(db, :weakest)

      {:ok, nil, _} = EntiaDB.execute(db, ~s|SET fleet("F1").health TO 95|)
      assert {:ok, 80} = EntiaDB.aggregate_value(db, :weakest)
      assert {:ok, %{"a" => 95, "b" => 80}} = EntiaDB.aggregate_value(db, :by_code)

      {:ok, nil, _} = EntiaDB.execute(db, ~s|LEAVE fleet("F2") FROM group sector(12)|)
      assert {:ok, 95} = EntiaDB.aggregate_value(db, :hp)

      :ok = EntiaDB.close(db)
      {:ok, db} = EntiaDB.open(path)
      assert {:ok, 95} = EntiaDB.aggregate_value(db, :hp)
      assert {:ok, %{"a" => 95}} = EntiaDB.aggregate_value(db, :by_code)
      EntiaDB.close(db)
    end
  end

  describe "relazioni" do
    test "indici nei due sensi, sottoscrizione e pulizia alla cancellazione", %{db: db} do
      seed(db)
      {:ok, sub} = EntiaDB.subscribe_relations(db, f("F1"), outgoing: :tows)
      id = sub.id
      assert_receive {:snapshot, ^id, _, []}

      {:ok, nil, rev} = EntiaDB.link(db, f("F1"), :tows, f("F2"))
      assert_receive {:delta, ^id, ^rev, [{:enter, {:object, "fleet", "F2"}, _}]}
      assert {:ok, [{:object, "fleet", "F2"}]} = EntiaDB.related(db, f("F1"), :tows)
      assert {:ok, [{:object, "fleet", "F1"}]} = EntiaDB.incoming(db, f("F2"), :tows)

      {:ok, nil, rev} = EntiaDB.execute(db, ~s|DELETE fleet("F2")|)
      assert_receive {:delta, ^id, ^rev, [{:exit, {:object, "fleet", "F2"}}]}
      assert {:ok, []} = EntiaDB.related(db, f("F1"), :tows)
    end
  end

  describe "sottoscrizioni spaziali" do
    test "ingresso e uscita da un'area circolare", %{db: db} do
      seed(db)
      {:ok, sub} = EntiaDB.subscribe_region(db, type: :fleet, center: {15.0, 0.0}, radius: 10.0)
      id = sub.id
      assert_receive {:snapshot, ^id, _, rows}
      assert rows |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [f("F1"), f("F3")]

      {:ok, nil, rev} = EntiaDB.execute(db, ~s|SET fleet("F1").x TO 100.0|)
      assert_receive {:delta, ^id, ^rev, [{:exit, {:object, "fleet", "F1"}}]}

      {:ok, nil, rev} = EntiaDB.execute(db, ~s|SET fleet("F2").x TO 25.0|)
      assert_receive {:delta, ^id, ^rev, [{:enter, {:object, "fleet", "F2"}, _}]}

      assert {:error, %Error{code: :invalid_selector}} = EntiaDB.subscribe(db, {:region, 1})
    end
  end

  describe "tempo" do
    test "TTL cancella l'oggetto e lo notifica", %{db: db} do
      seed(db)
      {:ok, sub} = EntiaDB.subscribe(db, f("F3"))
      id = sub.id
      assert_receive {:snapshot, ^id, _, [_]}
      {:ok, :ok, _} = EntiaDB.ttl(db, f("F3"), 50)
      assert_receive {:delta, ^id, _, [{:exit, {:object, "fleet", "F3"}}]}, 2_000
      assert {:error, %Error{code: :not_found}} = EntiaDB.get(db, f("F3"))
    end

    test "un campo temporale cresce fino al massimo", %{db: db} do
      seed(db)
      {:ok, _sub} = EntiaDB.subscribe(db, f("F1"))

      {:ok, :ok, _} =
        EntiaDB.temporal(db, f("F1"), :fuel, initial: 0, rate: 100, unit: :millisecond, max: 1000)

      Process.sleep(100)
      assert {:ok, %{"fuel" => 1000}} = EntiaDB.get(db, f("F1"), fields: [:fuel])

      assert {:error, %Error{code: :invalid_param}} =
               EntiaDB.temporal(db, f("F1"), :fuel, rate: 1)
    end

    test "il timer campiona al più ogni temporal_interval, la lettura resta esatta", %{
      tmp_dir: dir
    } do
      {:ok, db} = EntiaDB.open(Path.join(dir, "interval.redb"), temporal_interval: 100)
      {:ok, _, _} = EntiaDB.execute(db, "CREATE fleet(1) WITH v = 0")

      {:ok, :ok, _} =
        EntiaDB.temporal(db, {:object, "fleet", 1}, :fuel,
          initial: 0,
          rate: 1,
          unit: :millisecond
        )

      {:ok, _sub} = EntiaDB.subscribe(db, {:object, "fleet", 1})
      {:ok, %{revision: r0}} = EntiaDB.info(db)
      Process.sleep(500)
      {:ok, %{revision: r1}} = EntiaDB.info(db)
      # Con passo di 1 ms erano circa 250 commit in 500 ms.
      assert r1 - r0 <= 10
      {:ok, %{"fuel" => fuel}} = EntiaDB.get(db, {:object, "fleet", 1}, fields: [:fuel])
      assert fuel >= 500
      EntiaDB.close(db)
    end

    test "il processo dei timer termina quando non ha più lavoro", %{db: db} do
      seed(db)
      # Installa il monitor prima della scadenza breve, anche se il primo
      # commit durevole impiega più di 30 ms.
      {:ok, :ok, _} = EntiaDB.ttl(db, f("F3"), 60_000)
      [{pid, _}] = Registry.lookup(EntiaDB.Processes, {db, :runtime})
      ref = Process.monitor(pid)
      {:ok, :ok, _} = EntiaDB.ttl(db, f("F3"), 30)
      # Dopo la scadenza e una breve attesa senza lavoro il gruppo si ferma.
      assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 3_000
      assert {:error, %Error{code: :not_found}} = EntiaDB.get(db, f("F3"))
      wait_until(fn -> Registry.lookup(EntiaDB.Processes, {db, :instance}) == [] end)

      # Il lavoro successivo avvia un nuovo processo.
      {:ok, :ok, _} = EntiaDB.ttl(db, f("F2"), 30)
      wait_until(fn -> match?({:error, %Error{code: :not_found}}, EntiaDB.get(db, f("F2"))) end)
    end

    test "time travel entro lo storico in RAM", %{db: db} do
      seed(db)
      {:ok, nil, rev} = EntiaDB.execute(db, ~s|SET fleet("F1").health TO 1|)
      {:ok, nil, _} = EntiaDB.execute(db, ~s|DELETE fleet("F1")|)
      assert {:ok, %{"health" => 20}} = EntiaDB.at(db, f("F1"), rev - 1)
      assert {:ok, %{"health" => 1}} = EntiaDB.at(db, f("F1"), rev)
      assert {:error, %Error{code: :not_found}} = EntiaDB.at(db, f("F1"), rev + 1)
    end
  end

  describe "mailbox, lease e comportamento" do
    test "gestore registrato, conferma con aggiornamento e ricorrenza", %{db: db} do
      seed(db)

      {:ok, :ok, _} =
        EntiaDB.on_message(
          db,
          :fleet,
          :damage,
          "ATOMIC DECREASE $self.health BY $amount RETURN $self.health END"
        )

      {:ok, _, _} = EntiaDB.send(db, f("F2"), :damage, %{amount: 25})
      {:ok, lease} = EntiaDB.claim(db, f("F2"))

      assert {:error, %Error{code: :lease_busy}} =
               EntiaDB.execute(db, ~s|SET fleet("F2").health TO 1|)

      assert_receive {:entia_db,
                      %EntiaDB.Message{name: "damage", payload: %{"amount" => 25}} = m},
                     1_000

      assert {:ok, 55, _} = EntiaDB.handle(m)

      {:ok, _, _} = EntiaDB.send(db, f("F2"), :beat, %{}, every: 20)
      assert_receive {:entia_db, %EntiaDB.Message{name: "beat"} = m}, 1_000
      {:ok, _, _} = EntiaDB.ack(m, update: %{seen: true})
      assert_receive {:entia_db, %EntiaDB.Message{name: "beat"} = m}, 1_000
      {:ok, _, _} = EntiaDB.ack(m, repeat: false)
      refute_receive {:entia_db, _}, 150

      assert {:ok, nil, _} = EntiaDB.execute(lease, ~s|SET fleet("F2").health TO 99|)
      :ok = EntiaDB.release(lease)

      assert {:ok, %{"health" => 99, "seen" => true}} =
               EntiaDB.get(db, f("F2"), fields: [:health, :seen])
    end

    test "un invio a un gruppo conta i destinatari attuali", %{db: db} do
      seed(db)
      assert {:ok, 2, _} = EntiaDB.send(db, {:sector, 12}, :ping, %{})
      assert {:ok, 0, _} = EntiaDB.send(db, {:sector, 99}, :ping, %{})
    end

    test "reazione sincrona su una soglia", %{db: db} do
      seed(db)

      {:ok, :ok, _} =
        EntiaDB.when_changed(db, :alarm,
          type: :fleet,
          where: {:lt, :health, 15},
          do: "SET $self.alarm TO true"
        )

      {:ok, nil, _} = EntiaDB.execute(db, ~s|SET fleet("F2").health TO 14|)
      assert {:ok, %{"alarm" => true}} = EntiaDB.get(db, f("F2"), fields: [:alarm])
      assert {:error, %Error{code: :invalid_param}} = EntiaDB.when_changed(db, :x, type: :fleet)
    end
  end

  describe "azioni registrate" do
    test "DEFINE ACTION sopravvive alla riapertura", %{db: db, path: path} do
      seed(db)
      {:ok, :ok, _} = EntiaDB.execute(db, "DEFINE ACTION heal AS SET $s.health TO 100")
      :ok = EntiaDB.close(db)
      {:ok, db} = EntiaDB.open(path)
      assert {:ok, ["heal"]} = EntiaDB.actions(db)
      assert {:ok, nil, _} = EntiaDB.execute(db, :heal, s: f("F1"))
      assert {:ok, %{"health" => 100}} = EntiaDB.get(db, f("F1"), fields: [:health])
      EntiaDB.close(db)
    end
  end

  describe "consegna e memoria" do
    test "ETF compresso per le proiezioni grandi, identico dopo binary_to_term", %{db: db} do
      body = String.duplicate("telemetria ", 500)
      {:ok, _, _} = EntiaDB.execute(db, "CREATE doc(1) WITH body = $b, n = 1", b: body)
      {:ok, etf} = EntiaDB.get(db, {:object, "doc", 1}, delivery: :binary)
      assert <<131, 80, _::binary>> = etf
      assert byte_size(etf) < div(byte_size(body), 10)
      assert :erlang.binary_to_term(etf) == %{"body" => body, "n" => 1}
    end

    test "etf/1 comprime i termini grandi e lascia leggibili i piccoli" do
      large = Enum.map(1..500, &%{"id" => &1, "kind" => "planet"})
      {:bytes, packed} = EntiaDB.etf(large)
      assert byte_size(packed) < div(byte_size(:erlang.term_to_binary(large)), 4)
      assert :erlang.binary_to_term(packed, [:safe]) == large
      assert EntiaDB.etf(%{a: 1}) == EntiaDB.bytes(:erlang.term_to_binary(%{a: 1}))
    end

    test "la cache ETS è compressa e segue i delta", %{db: db} do
      seed(db)
      {:ok, sub} = EntiaDB.subscribe(db, {:sector, 12}, fields: [:health], cache: :ets)
      assert :ets.info(sub.table, :compressed)
      assert {:ok, %{"health" => 20}} = Cache.get(sub, :fleet, "F1")

      {:ok, nil, rev} = EntiaDB.execute(db, ~s|SET fleet("F1").health TO 33|)
      wait_until(fn -> Cache.revision(sub) >= rev end)
      assert {:ok, %{"health" => 33}} = Cache.get(sub, :fleet, "F1")

      {:ok, nil, rev} = EntiaDB.execute(db, ~s|LEAVE fleet("F1") FROM group sector(12)|)
      wait_until(fn -> Cache.revision(sub) >= rev end)
      assert :error = Cache.get(sub, :fleet, "F1")
      :ok = EntiaDB.unsubscribe(sub)
    end

    test "backpressure: oltre la finestra arriva resync_required", %{db: db} do
      seed(db)
      {:ok, sub} = EntiaDB.subscribe(db, f("F1"), max_pending: 2)
      id = sub.id
      assert_receive {:snapshot, ^id, _, _}
      for i <- 1..3, do: {:ok, nil, _} = EntiaDB.execute(db, ~s|SET fleet("F1").health TO #{i}|)
      assert_receive {:delta, ^id, _, _}
      assert_receive {:resync_required, ^id}
      assert {:ok, %{subscriptions: 0}} = EntiaDB.info(db)
    end

    test "demand libera la finestra", %{db: db} do
      seed(db)
      {:ok, sub} = EntiaDB.subscribe(db, f("F1"), max_pending: 1)
      id = sub.id
      assert_receive {:snapshot, ^id, _, _}

      for i <- 1..3 do
        {:ok, 0} = EntiaDB.demand(sub)
        {:ok, nil, _} = EntiaDB.execute(db, ~s|SET fleet("F1").health TO #{i}|)
        assert_receive {:delta, ^id, _, _}
      end

      refute_receive {:resync_required, ^id}, 50
    end
  end

  describe "persistenza per tipo" do
    test "memory si perde, buffered si conserva, i batch misti usano la policy più forte",
         %{tmp_dir: dir} do
      path = Path.join(dir, "modes.redb")
      opts = [persistence: [session: :memory, probe: {:buffered, 60_000}]]
      {:ok, db} = EntiaDB.open(path, opts)
      {:ok, _, _} = EntiaDB.execute(db, "CREATE session(1) WITH user = 1")
      {:ok, _, _} = EntiaDB.execute(db, "CREATE probe(1) WITH v = 1")
      {:ok, _, _} = EntiaDB.execute(db, "CREATE fleet(1) WITH v = 1")

      assert {:ok, _, _} =
               EntiaDB.execute(
                 db,
                 "ATOMIC SET fleet(1).v TO 2 CREATE session(2) WITH user = 2 END"
               )

      :ok = EntiaDB.close(db)
      {:ok, db} = EntiaDB.open(path, opts)
      assert {:error, %Error{code: :not_found}} = EntiaDB.get(db, {:object, "session", 1})
      assert {:ok, %{"v" => 1}} = EntiaDB.get(db, {:object, "probe", 1})
      assert {:ok, %{"v" => 2}} = EntiaDB.get(db, {:object, "fleet", 1})
      # MEMORY non va su disco nemmeno dentro un commit durevole.
      assert {:error, %Error{code: :not_found}} = EntiaDB.get(db, {:object, "session", 2})
      EntiaDB.close(db)
    end
  end

  describe "input non validi" do
    test "restituiscono errori invece di sollevare eccezioni", %{db: db} do
      assert {:error, %Error{code: :invalid_param}} = EntiaDB.group(db, :x, [])

      assert {:error, %Error{code: :invalid_param}} =
               EntiaDB.group(db, :x, type: :fleet, where: :bad)

      assert {:error, %Error{code: :invalid_param}} = EntiaDB.aggregate(db, :x, group: {:s, 1})
      assert {:error, %Error{}} = EntiaDB.members(db, 42)
      assert {:error, %Error{code: :invalid_param}} = EntiaDB.subscribe_relations(db, f("F1"), [])
      assert {:error, %Error{}} = EntiaDB.send(db, f("F1"), :x, %{a: self()})
      assert {:error, %Error{}} = EntiaDB.send(db, f("F1"), :x, :not_a_map)
    end
  end

  test "Ref legge lo snapshot anche dopo la chiusura", %{db: db} do
    seed(db)
    {:ok, ref} = EntiaDB.get(db, f("F1"), ref: true)
    :ok = EntiaDB.close(db)
    assert Ref.get(ref, :health) == 20
  end

  defp wait_until(fun, attempts \\ 100) do
    cond do
      fun.() ->
        :ok

      attempts == 0 ->
        flunk("condition not met")

      true ->
        Process.sleep(10)
        wait_until(fun, attempts - 1)
    end
  end
end
