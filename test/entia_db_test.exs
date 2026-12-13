defmodule EntiaDBTest do
  use ExUnit.Case, async: true

  alias EntiaDB.{Error, Ref}

  @moduletag :tmp_dir

  @travel """
  ATOMIC
      REQUIRE $ship IS fleet
      REQUIRE $cost > 0
      REQUIRE $ship.fuel >= $cost
      DECREASE $ship.fuel BY $cost
      SET $ship.status TO "moving"
      MOVE $ship FROM group sector($from) TO group sector($to)
      EMIT "fleet_departed" WITH fleet = $ship.id, destination = $to
      RETURN $ship.fuel
  END
  """

  defp open!(%{tmp_dir: dir}, name \\ "db.redb", opts \\ []) do
    {:ok, db} = EntiaDB.open(Path.join(dir, name), opts)
    db
  end

  defp seed_atlas(db) do
    {:ok, _, _} =
      EntiaDB.execute(db, """
      ATOMIC
          CREATE fleet("F6") WITH fuel = 500, health = 100, status = "idle"
          JOIN fleet("F6") TO group sector(12)
          JOIN fleet("F6") TO group empire("A")
          JOIN fleet("F6") TO group mission(5)
      END
      """)
  end

  defp f6, do: EntiaDB.object("fleet", "F6")

  defp travel_params(overrides \\ []) do
    Map.merge(%{ship: f6(), cost: 50, from: 12, to: 13}, Map.new(overrides))
  end

  describe "azioni" do
    test "testo, AST e piano preparato producono lo stesso risultato", ctx do
      ast =
        {:atomic,
         [
           {:require, {:is, {:param, "ship"}, "fleet"}},
           {:require, {:>, {:param, "cost"}, 0}},
           {:require, {:>=, {:field, {:param, "ship"}, "fuel"}, {:param, "cost"}}},
           {:decrease, {:field, {:param, "ship"}, "fuel"}, {:param, "cost"}},
           {:set, {:field, {:param, "ship"}, "status"}, "moving"},
           {:move, {:param, "ship"}, {:group, "sector", {:param, "from"}},
            {:group, "sector", {:param, "to"}}},
           {:emit, "fleet_departed",
            [{"fleet", {:id, {:param, "ship"}}}, {"destination", {:param, "to"}}]},
           {:return, [{:field, {:param, "ship"}, "fuel"}]}
         ]}

      results =
        for {kind, idx} <- Enum.with_index([:text, :ast, :plan]) do
          db = open!(ctx, "db#{idx}.redb")
          seed_atlas(db)

          action =
            case kind do
              :text -> @travel
              :ast -> ast
              :plan -> elem(EntiaDB.prepare(db, @travel), 1)
            end

          ok = EntiaDB.execute(db, action, travel_params())
          {:error, err} = EntiaDB.execute(db, action, travel_params(from: 13, to: 12, cost: 5000))
          state = EntiaDB.get(db, f6())
          EntiaDB.close(db)
          {ok, err.code, state}
        end

      assert [{{:ok, 450, 2}, :requirement_failed, {:ok, state}} | _] = results
      assert Enum.uniq(results) |> length() == 1
      assert state == %{"fuel" => 450, "health" => 100, "status" => "moving"}
    end

    test "errori con codice, fase e posizione", ctx do
      db = open!(ctx)

      assert {:error, %Error{code: :syntax_error, phase: :parse, position: {2, 15}}} =
               EntiaDB.execute(db, "ATOMIC\n  SET $s.fuel 10\nEND")

      assert {:error, %Error{code: :invalid_ast, path: "$[2]"}} =
               EntiaDB.execute(db, {:frobnicate, 1})

      assert {:error, %Error{code: :not_found}} = EntiaDB.get(db, f6())

      assert {:error, %Error{code: :duplicate_argument}} =
               EntiaDB.execute(db, "RETURN $a", a: 1, a: 2)

      assert {:error, %Error{code: :missing_param}} = EntiaDB.execute(db, "RETURN $a")
      assert {:error, %Error{code: :unknown_param}} = EntiaDB.execute(db, "RETURN 1", x: 1)

      assert {:error, %Error{code: :type_error}} =
               EntiaDB.execute(db, "RETURN $a", a: self())

      assert {:error, %Error{code: :out_of_range}} =
               EntiaDB.execute(db, "RETURN $a", a: Bitwise.bsl(1, 70))

      assert {:error, %Error{code: :type_error}} =
               EntiaDB.execute(db, "RETURN $a", a: <<0xFF, 0xFE>>)

      assert {:error, %Error{code: :invalid_param}} =
               EntiaDB.execute(db, "RETURN 1", :not_params)

      assert Exception.message(elem(EntiaDB.execute(db, "SET"), 1)) =~ "line 1"
    end

    test "rollback completo e nessuna nuova revisione dopo un errore", ctx do
      db = open!(ctx)

      {:ok, nil, 1} =
        EntiaDB.execute(
          db,
          ~s|ATOMIC CREATE colony("A") WITH stock = 100 CREATE colony("B") WITH stock = "x" END|
        )

      assert {:error, %Error{code: :type_error}} =
               EntiaDB.execute(db, """
               ATOMIC
                 DECREASE colony("A").stock BY 40
                 INCREASE colony("B").stock BY 40
               END
               """)

      assert {:ok, 100, 1} = EntiaDB.execute(db, ~s|RETURN colony("A").stock|)
      assert {:ok, %{revision: 1}} = EntiaDB.info(db)
    end

    test "VALIDATE e SIMULATE non modificano dati né revisioni", ctx do
      db = open!(ctx)
      seed_atlas(db)

      assert {:ok, %{params: %{"ship" => :object, "cost" => :value}}, 1} =
               EntiaDB.execute(db, "VALIDATE " <> @travel)

      assert {:ok, %{result: 450, changes: [change], events: [{:event, "fleet_departed", _}]}, 1} =
               EntiaDB.execute(db, "SIMULATE " <> @travel, travel_params())

      assert change.object == f6()
      assert change.before.fields["fuel"] == 500 and change.after.fields["fuel"] == 450
      assert {:group, "sector", 12} in change.before.groups
      assert {:group, "sector", 13} in change.after.groups
      refute {:group, "sector", 12} in change.after.groups
      assert {:group, "mission", 5} in change.after.groups
      assert change.before.version == 1 and change.after.version == 2
      assert {:ok, %{"fuel" => 500}} = EntiaDB.get(db, f6(), fields: [:fuel])
    end

    test "un piano è legato alla sua istanza", ctx do
      db = open!(ctx, "a.redb")
      other = open!(ctx, "b.redb")
      {:ok, plan} = EntiaDB.prepare(db, "RETURN 1")
      assert {:ok, 1, 0} = EntiaDB.execute(db, plan)
      assert {:error, %Error{code: :foreign_plan}} = EntiaDB.execute(other, plan)
    end
  end

  describe "riferimenti" do
    test "uno snapshot è immutabile, condivisibile e protegge le scritture", ctx do
      db = open!(ctx)
      seed_atlas(db)
      {:ok, ref} = EntiaDB.get(db, f6(), ref: true, fields: [:fuel])

      assert Ref.fetch(ref, "fuel") == {:ok, 500}
      assert {:error, %Error{code: :field_not_projected}} = Ref.fetch(ref, :health)

      assert %{identity: {:object, "fleet", "F6"}, revision: 1, version: 1, projection: ["fuel"]} =
               Ref.info(ref)

      parent = self()

      for _ <- 1..2 do
        spawn(fn -> send(parent, {:read, Ref.get(ref, :fuel)}) end)
      end

      assert_receive {:read, 500}
      assert_receive {:read, 500}

      {:ok, 400, 2} =
        EntiaDB.execute(
          db,
          ~s|ATOMIC DECREASE fleet("F6").fuel BY 100 RETURN fleet("F6").fuel END|
        )

      assert Ref.get(ref, :fuel) == 500

      assert {:error, %Error{code: :revision_conflict}} =
               EntiaDB.execute(db, "DECREASE $s.fuel BY 1", s: ref)

      # Anche in lettura un riferimento non osserva mai uno stato diverso.
      assert {:error, %Error{code: :revision_conflict}} =
               EntiaDB.execute(db, "RETURN $s.fuel", s: ref)

      assert {:ok, 400, 2} = EntiaDB.execute(db, "RETURN $s.fuel", s: Ref.identity(ref))

      {:ok, fresh} = EntiaDB.get(db, f6(), ref: true)

      assert {:ok, new_ref, 3} =
               EntiaDB.execute(db, "ATOMIC DECREASE $s.fuel BY 1 RETURN REF $s FIELDS fuel END",
                 s: fresh
               )

      assert Ref.to_map(new_ref) == %{"fuel" => 399}
      assert Ref.to_map(fresh) == %{"fuel" => 400, "health" => 100, "status" => "idle"}
    end

    test "i riferimenti restano leggibili dopo close e sono rifiutati da una nuova istanza",
         ctx do
      db = open!(ctx)
      seed_atlas(db)
      {:ok, ref} = EntiaDB.get(db, f6(), ref: true)
      {:ok, plan} = EntiaDB.prepare(db, "RETURN 1")
      :ok = EntiaDB.close(db)

      assert Ref.get(ref, "fuel") == 500
      assert {:error, %Error{code: :closed}} = EntiaDB.execute(db, "RETURN 1")
      assert {:error, %Error{code: :closed}} = EntiaDB.execute(db, plan)

      db2 = open!(ctx)
      assert {:ok, %{"fuel" => 500}} = EntiaDB.get(db2, f6())

      assert {:error, %Error{code: :foreign_reference}} =
               EntiaDB.execute(db2, "RETURN $s.fuel", s: ref)
    end
  end

  describe "sottoscrizioni" do
    test "prova di accettazione Atlas", ctx do
      db = open!(ctx)
      seed_atlas(db)
      {:ok, ref} = EntiaDB.get(db, f6(), ref: true, fields: [:fuel])

      {:ok, s12} = EntiaDB.subscribe(db, "WATCH fleet IN group sector(12)")
      {:ok, s13} = EntiaDB.subscribe(db, {:group, "sector", 13, "fleet"})
      {:ok, sa} = EntiaDB.subscribe(db, {:group, "empire", "A"}, fields: [:fuel])
      {:ok, sh} = EntiaDB.subscribe(db, {:object, "fleet", "F6"}, fields: [:health])
      {:ok, sev} = EntiaDB.subscribe(db, {:events, "fleet_departed"})

      for sub <- [s12, s13, sa, sh, sev] do
        assert_receive {:snapshot, id, 1, _rows} when id == sub.id
      end

      {:ok, %{revision: cursor}} = EntiaDB.info(db)
      {:ok, plan} = EntiaDB.prepare(db, @travel)
      assert {:ok, 450, rev} = EntiaDB.execute(db, plan, travel_params())

      s12_id = s12.id
      s13_id = s13.id
      sa_id = sa.id
      sev_id = sev.id
      assert_receive {:delta, ^s12_id, ^rev, [{:exit, {:object, "fleet", "F6"}}]}

      assert_receive {:delta, ^s13_id, ^rev,
                      [{:enter, {:object, "fleet", "F6"}, %{"fuel" => 450, "status" => "moving"}}]}

      assert_receive {:delta, ^sa_id, ^rev,
                      [{:change, {:object, "fleet", "F6"}, %{"fuel" => 450}, []}]}

      assert_receive {:delta, ^sev_id, ^rev,
                      [{:event, "fleet_departed", %{"fleet" => "F6", "destination" => 13}}]}

      sh_id = sh.id
      refute_receive {:delta, ^sh_id, _, _}, 50

      assert Ref.get(ref, :fuel) == 500
      assert {:ok, %{"fuel" => 450}} = EntiaDB.get(db, f6(), fields: [:fuel])

      assert {:ok, 450, ^rev} =
               EntiaDB.execute(
                 db,
                 ~s|RETURN fleet("F6") IN group mission(5) AND fleet("F6").fuel = 450 AS ok, fleet("F6").fuel|
               )
               |> then(fn {:ok, %{"ok" => true, "fuel" => fuel}, r} -> {:ok, fuel, r} end)

      assert {:error, %Error{code: :revision_conflict}} =
               EntiaDB.execute(db, plan, travel_params(ship: ref, from: 13, to: 14))

      {:ok, fresh} = EntiaDB.get(db, f6(), ref: true)

      assert {:error, %Error{code: :not_member}} =
               EntiaDB.execute(db, plan, travel_params(ship: fresh))

      assert {:ok, %{"fuel" => 450}} = EntiaDB.get(db, f6(), fields: [:fuel])
      refute_receive {:delta, _, _, _}, 50

      # Il replay è disponibile solo finché l'istanza rimane aperta.
      {:ok, resumed} = EntiaDB.subscribe(db, "WATCH fleet IN group sector(13)", since: cursor)
      resumed_id = resumed.id
      assert_receive {:delta, ^resumed_id, ^rev, [{:enter, {:object, "fleet", "F6"}, _}]}
      refute_receive {:delta, ^resumed_id, _, _}, 50
      refute_receive {:snapshot, ^resumed_id, _, _}, 10

      EntiaDB.close(db)
      db = open!(ctx)
      assert {:ok, %{revision: ^rev, history_count: 0}} = EntiaDB.info(db)
      {:ok, stale} = EntiaDB.subscribe(db, "WATCH fleet IN group sector(13)", since: cursor)
      assert_receive {:resync_required, id} when id == stale.id
      {:ok, fresh} = EntiaDB.subscribe(db, "WATCH fleet IN group sector(13)")
      assert_receive {:snapshot, id, ^rev, [{_, %{"fuel" => 450}}]} when id == fresh.id
    end

    test "WHERE e proiezione: ingresso, uscita e campi invisibili", ctx do
      db = open!(ctx)

      {:ok, _, _} =
        EntiaDB.execute(
          db,
          ~s|ATOMIC CREATE fleet(1) WITH status = "idle", health = 80, fuel = 9 JOIN fleet(1) TO group sector(13) END|
        )

      {:ok, sub} =
        EntiaDB.subscribe(
          db,
          ~s|WATCH fleet IN group sector(13) WHERE status = "moving" RETURN id, health|
        )

      id = sub.id
      assert_receive {:snapshot, ^id, 1, []}
      {:ok, _, 2} = EntiaDB.execute(db, ~s|SET fleet(1).status TO "moving"|)
      assert_receive {:delta, ^id, 2, [{:enter, {:object, "fleet", 1}, %{"health" => 80}}]}
      {:ok, _, 3} = EntiaDB.execute(db, "SET fleet(1).fuel TO 1")
      refute_receive {:delta, ^id, 3, _}, 50
      {:ok, _, 4} = EntiaDB.execute(db, ~s|SET fleet(1).status TO "idle"|)
      assert_receive {:delta, ^id, 4, [{:exit, {:object, "fleet", 1}}]}
    end

    test "modalità reference e materialized", ctx do
      db = open!(ctx)
      {:ok, _, _} = EntiaDB.execute(db, ~s|CREATE fleet(1) WITH fuel = 10, tag = "x"|)
      {:ok, r} = EntiaDB.subscribe(db, {:object, "fleet", 1}, delivery: :reference)
      {:ok, m} = EntiaDB.subscribe(db, {:object, "fleet", 1}, delivery: :materialized)
      {r_id, m_id} = {r.id, m.id}
      assert_receive {:snapshot, ^r_id, 1, [{_, snap_ref}]}
      assert_receive {:snapshot, ^m_id, 1, [{_, %{"fuel" => 10, "tag" => "x"}}]}
      {:ok, _, 2} = EntiaDB.execute(db, ~s|ATOMIC SET fleet(1).fuel TO 9 REMOVE fleet(1).tag END|)
      assert_receive {:delta, ^r_id, 2, [{:change, _, new_ref, ["tag"]}]}
      assert_receive {:delta, ^m_id, 2, [{:change, _, %{"fuel" => 9}, ["tag"]}]}
      assert Ref.to_map(snap_ref) == %{"fuel" => 10, "tag" => "x"}
      assert Ref.to_map(new_ref) == %{"fuel" => 9}
      assert Ref.info(new_ref).version == 2
    end

    test "log_retention resta un alias della capacità in RAM", ctx do
      db = open!(ctx, "db.redb", log_retention: 2)
      {:ok, _, _} = EntiaDB.execute(db, "CREATE item(1) WITH n = 0")
      for i <- 1..4, do: {:ok, _, _} = EntiaDB.execute(db, "SET item(1).n TO #{i}")
      {:ok, sub} = EntiaDB.subscribe(db, "WATCH item(1)", since: 1)
      id = sub.id
      assert_receive {:resync_required, ^id}

      assert {:ok, %{subscriptions: 0, log_start: 4, history_capacity: 2, history_count: 2}} =
               EntiaDB.info(db)
    end

    test "l'anello ruota per commit e le notifiche proseguono dopo il replay", ctx do
      db = open!(ctx, "ring.redb", history: 2)
      assert {:ok, %{history_count: 0, history_capacity: 2, log_start: 1}} = EntiaDB.info(db)
      {:ok, _, 1} = EntiaDB.execute(db, "CREATE item(1) WITH n = 0")

      for i <- 1..8 do
        {:ok, _, _} =
          EntiaDB.execute(db, ~s|ATOMIC SET item(1).n TO $n EMIT "tick" WITH n = $n END|, n: i)
      end

      assert {:ok, _, 9} = EntiaDB.execute(db, "SET item(1).n TO 8")
      assert {:ok, _, 9} = EntiaDB.execute(db, "SIMULATE SET item(1).n TO 10")

      assert {:error, %Error{}} =
               EntiaDB.execute(db, "ATOMIC SET item(1).n TO 10 REQUIRE false END")

      assert {:ok, %{log_start: 8, history_count: 2}} = EntiaDB.info(db)

      {:ok, old} = EntiaDB.subscribe(db, "WATCH item(1)", since: 6)
      assert_receive {:resync_required, id} when id == old.id
      {:ok, sub} = EntiaDB.subscribe(db, "WATCH item(1)", since: 7)
      id = sub.id
      assert_receive {:delta, ^id, 8, [{:change, _, %{"n" => 7}, []}]}
      assert_receive {:delta, ^id, 9, [{:change, _, %{"n" => 8}, []}]}
      {:ok, _, 10} = EntiaDB.execute(db, "INCREASE item(1).n BY 1")
      assert_receive {:delta, ^id, 10, [{:change, _, %{"n" => 9}, []}]}
      {:ok, events} = EntiaDB.subscribe(db, {:events, "tick"}, since: 8)
      assert_receive {:delta, eid, 9, [{:event, "tick", %{"n" => 8}}]} when eid == events.id
      assert {:ok, %{log_start: 9, history_count: 2}} = EntiaDB.info(db)
    end

    test "history a zero conserva snapshot e delta in diretta", ctx do
      db = open!(ctx, "live.redb", history: 0)
      {:ok, sub} = EntiaDB.subscribe(db, "WATCH item(1)")
      id = sub.id
      assert_receive {:snapshot, ^id, 0, []}
      {:ok, _, 1} = EntiaDB.execute(db, "CREATE item(1) WITH n = 1")
      assert_receive {:delta, ^id, 1, [{:enter, _, %{"n" => 1}}]}
      {:ok, old} = EntiaDB.subscribe(db, "WATCH item(1)", since: 0)
      assert_receive {:resync_required, sid} when sid == old.id
      {:ok, current} = EntiaDB.subscribe(db, "WATCH item(1)", since: 1)
      {:ok, _, 2} = EntiaDB.execute(db, "DELETE item(1)")
      assert_receive {:delta, sid, 2, [{:exit, _}]} when sid == current.id

      assert {:ok, %{history_capacity: 0, history_count: 0, log_start: 3, subscriptions: 2}} =
               EntiaDB.info(db)
    end

    test "rifiuta capacità ambigue o non valide", %{tmp_dir: dir} do
      path = Path.join(dir, "bad.redb")

      for opts <- [[history: -1], [history: 1.5], [history: 1, log_retention: 2]] do
        assert {:error, %Error{code: :invalid_param}} = EntiaDB.open(path, opts)
      end

      refute File.exists?(path)
    end

    test "unsubscribe, close e morte del sottoscrittore rilasciano le sottoscrizioni", ctx do
      db = open!(ctx)
      {:ok, sub} = EntiaDB.subscribe(db, "WATCH item(1)")
      assert {:ok, %{subscriptions: 1}} = EntiaDB.info(db)
      sub_id = sub.id

      assert {:ok, %{id: ^sub_id, closed: false}} =
               EntiaDB.Native.execute(sub.resource, :info, nil)

      :ok = EntiaDB.unsubscribe(sub)
      assert {:ok, %{closed: true}} = EntiaDB.Native.execute(sub.resource, :info, nil)
      :ok = EntiaDB.unsubscribe(sub)
      assert {:ok, %{subscriptions: 0}} = EntiaDB.info(db)

      parent = self()

      pid =
        spawn(fn ->
          {:ok, _} = EntiaDB.subscribe(db, "WATCH item(1)")
          send(parent, :subscribed)
          receive do: (:stop -> :ok)
        end)

      assert_receive :subscribed
      assert {:ok, %{subscriptions: 1}} = EntiaDB.info(db)
      ref = Process.monitor(pid)
      send(pid, :stop)
      assert_receive {:DOWN, ^ref, :process, ^pid, _}
      wait_until(fn -> match?({:ok, %{subscriptions: 0}}, EntiaDB.info(db)) end)

      {:ok, _} = EntiaDB.subscribe(db, "WATCH item(1)")
      :ok = EntiaDB.close(db)
      assert {:error, %Error{code: :closed}} = EntiaDB.subscribe(db, "WATCH item(1)")
      assert {:error, %Error{code: :closed}} = EntiaDB.info(db)
    end

    test "selettori non validi", ctx do
      db = open!(ctx)
      assert {:error, %Error{code: :invalid_selector}} = EntiaDB.subscribe(db, {:region, 1})
      assert {:error, %Error{code: :syntax_error}} = EntiaDB.subscribe(db, "WATCH")

      assert {:error, %Error{code: :invalid_selector}} =
               EntiaDB.subscribe(db, "WATCH item(1)", fields: [:a])

      assert {:error, %Error{code: :invalid_selector}} =
               EntiaDB.subscribe(db, "WATCH item(1)", delivery: :bogus)

      {:ok, _, _} = EntiaDB.execute(db, ~s|CREATE item(1) WITH n = 1, s = "x"|)
      {:ok, binary} = EntiaDB.subscribe(db, "WATCH item(1)", delivery: :binary)
      binary_id = binary.id
      assert_receive {:snapshot, ^binary_id, _, [{{:object, "item", 1}, etf}]}
      assert :erlang.binary_to_term(etf) == %{"n" => 1, "s" => "x"}

      assert {:error, %Error{code: :invalid_selector}} =
               EntiaDB.subscribe(db, {:events, "ping"}, fields: [:a])

      assert {:error, %Error{code: :invalid_selector}} =
               EntiaDB.subscribe(db, ~s|WATCH EVENTS "ping" WHERE a = 1|)
    end
  end

  describe "concorrenza" do
    test "32 processi con lo stesso riferimento: una sola scrittura riesce", ctx do
      db = open!(ctx)
      {:ok, _, _} = EntiaDB.execute(db, ~s|CREATE colony("A") WITH stock = 1000|)
      {:ok, ref} = EntiaDB.get(db, {:object, "colony", "A"}, ref: true)
      {:ok, plan} = EntiaDB.prepare(db, "DECREASE $c.stock BY 10")

      results =
        1..32
        |> Task.async_stream(fn _ -> EntiaDB.execute(db, plan, c: ref) end, max_concurrency: 32)
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.count(results, &match?({:ok, _, _}, &1)) == 1

      assert Enum.count(results, &match?({:error, %Error{code: :revision_conflict}}, &1)) == 31

      assert {:ok, %{"stock" => 990}} = EntiaDB.get(db, {:object, "colony", "A"})
    end

    test "100 aggiornamenti concorrenti: revisioni consecutive e delta in ordine", ctx do
      db = open!(ctx)
      {:ok, _, 1} = EntiaDB.execute(db, "CREATE fleet(1) WITH fuel = 0")
      {:ok, sub} = EntiaDB.subscribe(db, {:object, "fleet", 1}, fields: [:fuel])
      id = sub.id
      assert_receive {:snapshot, ^id, 1, _}

      revisions =
        1..100
        |> Task.async_stream(fn _ -> EntiaDB.execute(db, "INCREASE fleet(1).fuel BY 1") end,
          max_concurrency: 16
        )
        |> Enum.map(fn {:ok, {:ok, nil, rev}} -> rev end)

      assert Enum.sort(revisions) == Enum.to_list(2..101)

      received =
        for _ <- 1..100 do
          assert_receive {:delta, ^id, rev, [{:change, _, %{"fuel" => fuel}, []}]}
          {rev, fuel}
        end

      assert received == Enum.map(2..101, &{&1, &1 - 1})

      EntiaDB.close(db)
      db = open!(ctx)
      assert {:ok, %{"fuel" => 100}} = EntiaDB.get(db, {:object, "fleet", 1})
      assert {:ok, %{revision: 101}} = EntiaDB.info(db)
    end
  end

  test "un binary ottenuto da un riferimento sopravvive alla chiusura", ctx do
    db = open!(ctx)

    {:ok, _, _} =
      EntiaDB.execute(db, ~s|CREATE doc(1) WITH body = $body|,
        body: String.duplicate("a", 100_000)
      )

    {:ok, ref} = EntiaDB.get(db, {:object, "doc", 1}, ref: true)
    body = Ref.get(ref, :body)
    EntiaDB.close(db)
    :erlang.garbage_collect()
    assert byte_size(body) == 100_000
    assert Ref.get(ref, :body) == body
  end

  defp wait_until(fun, attempts \\ 50) do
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
