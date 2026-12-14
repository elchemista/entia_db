defmodule EntiaDB.DispatchTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Message}

  @moduletag :tmp_dir

  defp open(path) do
    {:ok, db} = DB.open(path, persistent_history: true)
    on_exit(fn -> DB.close(db) end)
    db
  end

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "dispatch.redb")
    db = open(path)

    {:ok, nil, _} =
      DB.execute(db, """
      ATOMIC
        CREATE van(1) WITH free = 4
        CREATE van(2) WITH free = 12
        CREATE van(3) WITH free = 2
        CREATE van(4) WITH free = 0
        JOIN van(1) TO group depot("Roma")
        JOIN van(2) TO group depot("Roma")
        JOIN van(3) TO group depot("Roma")
      END
      """)

    %{db: db, path: path}
  end

  defp next_command do
    assert_receive {:entia_db, %Message{} = msg}, 2_000
    msg
  end

  test "simulare un ritiro non accoda il comando e una partenza invalida il preventivo",
       %{db: db} do
    van = DB.object(:van, 1)

    {:ok, :ok, start} =
      DB.define_action(db, :pickup, """
      ATOMIC
        REQUIRE $van IN group depot("Roma")
        REQUIRE $van.free >= $boxes
        DECREASE $van.free BY $boxes
        SEND "pickup" TO $van WITH boxes = $boxes
        RETURN $van.free
      END
      """)

    {:ok, ref} = DB.get(db, van, ref: true, fields: [:free])

    assert {:ok, %{result: 1, changes: [%{object: ^van}]}, ^start} =
             DB.execute(db, "SIMULATE EXECUTE pickup", van: ref, boxes: 3)

    # Cambia solo l'appartenenza al deposito, fuori dalla proiezione.
    {:ok, nil, left} = DB.leave(db, van, {:depot, "Roma"})

    assert {:error, %Error{code: :revision_conflict}} =
             DB.execute(db, :pickup, van: ref, boxes: 3)

    assert {:error, %Error{code: :requirement_failed}} =
             DB.execute(db, :pickup, van: van, boxes: 3)

    assert {:ok, 4, ^left} = DB.execute(db, "RETURN van(1).free")

    {:ok, nil, _} = DB.join(db, van, {:depot, "Roma"})
    assert {:ok, 2, _} = DB.execute(db, :pickup, van: van, boxes: 2)
    {:ok, lease} = DB.claim(db, van)
    msg = next_command()
    assert %Message{lease: ^lease, name: "pickup", payload: %{"boxes" => 2}} = msg
    {:ok, nil, _} = DB.ack(msg)
    :ok = DB.release(lease)
  end

  test "lo slot scaduto libera la banchina e il nuovo titolare non riceve i vecchi comandi",
       %{db: db} do
    van = DB.object(:van, 1)
    slot = DB.object(:slot, 8)
    {:ok, :ok, _} = DB.index(db, :slot, :gate, unique: true)
    {:ok, nil, _} = DB.execute(db, ~s|CREATE slot(8) WITH gate = "B"|)
    {:ok, nil, _} = DB.link(db, van, :booked, slot)
    {:ok, _, _} = DB.send(db, slot, :admit, %{van: 1})
    {:ok, sub} = DB.subscribe_relations(db, van, outgoing: :booked)
    assert_receive {:snapshot, id, _, [{^slot, %{"gate" => "B"}}]} when id == sub.id
    {:ok, :ok, scheduled} = DB.ttl(db, slot, 30)
    assert_receive {:delta, id, expired, [{:exit, ^slot}]} when id == sub.id, 2_000
    assert expired == scheduled + 1
    assert {:error, %Error{code: :not_found}} = DB.get(db, slot)
    assert {:ok, []} = DB.related(db, van, :booked)
    assert {:ok, []} = DB.lookup(db, :slot, :gate, "B")

    {:ok, nil, _} = DB.execute(db, ~s|CREATE slot(8) WITH gate = "B"|)
    assert {:ok, []} = DB.incoming(db, slot, :booked)
    {:ok, command, _} = DB.send(db, slot, :admit, %{van: 2})
    {:ok, lease} = DB.claim(db, slot)
    msg = next_command()
    assert %Message{id: ^command, payload: %{"van" => 2}} = msg
    {:ok, nil, _} = DB.ack(msg)
    :ok = DB.release(lease)
  end

  test "un carico rifiutato resta in testa alla coda e il nuovo operatore lo conferma una volta",
       %{db: db} do
    van = DB.object(:van, 1)

    {:ok, :ok, _} =
      DB.on_message(db, :van, :load, """
      ATOMIC
        DECREASE $self.free BY $boxes
        REQUIRE $self.free >= 0
        EMIT "loaded" WITH van = $self.id, boxes = $boxes
        RETURN $self.free
      END
      """)

    # A parità di orario conta l'ordine di accodamento.
    at = System.system_time(:millisecond) - 1_000
    {:ok, first, _} = DB.send(db, van, :load, %{boxes: 7}, at: at)
    {:ok, second, start} = DB.send(db, van, :load, %{boxes: 3}, at: at)
    {:ok, events} = DB.subscribe(db, {:events, "loaded"})
    {:ok, lease} = DB.claim(db, van)
    assert {:error, %Error{code: :lease_busy}} = DB.claim(db, van)
    refused = next_command()
    assert %Message{id: ^first, lease: ^lease} = refused
    assert {:error, %Error{code: :requirement_failed}} = DB.handle(refused)
    assert {:ok, 4, ^start} = DB.execute(db, "RETURN van(1).free")
    refute_received {:delta, _, _, _}

    :ok = DB.release(lease)
    {:ok, replacement} = DB.claim(db, van)
    assert {:ok, ^replacement} = DB.renew(replacement)
    retry = next_command()
    assert %Message{id: ^first, lease: ^replacement} = retry
    assert {:error, %Error{code: :lease_expired}} = DB.ack(refused, update: %{free: 0})
    {:ok, nil, _} = DB.execute(replacement, "INCREASE van(1).free BY 6")
    assert {:ok, 3, rev} = DB.handle(retry)

    assert_receive {:delta, id, ^rev, [{:event, "loaded", %{"van" => 1, "boxes" => 7}}]}
                   when id == events.id

    last = next_command()
    assert %Message{id: ^second, lease: ^replacement} = last
    assert {:error, %Error{code: :not_ready}} = DB.handle(retry)
    assert {:ok, 0, done} = DB.handle(last)
    assert done == rev + 1

    assert_receive {:delta, id, ^done, [{:event, "loaded", %{"van" => 1, "boxes" => 3}}]}
                   when id == events.id

    refute_received {:delta, _, _, _}
    :ok = DB.release(replacement)
  end

  test "l'avviso ai furgoni quasi pieni conserva i destinatari iniziali anche dopo un riavvio",
       %{db: db, path: path} do
    assert {:ok, 2, _} =
             DB.send(db, {:depot, "Roma"}, :unload, %{gate: "B"}, where: {:lt, :free, 5})

    {:ok, nil, _} =
      DB.execute(db, """
      ATOMIC
        LEAVE van(1) FROM group depot("Roma")
        SET van(2).free TO 1
        SET van(3).free TO 10
        JOIN van(4) TO group depot("Roma")
      END
      """)

    :ok = DB.close(db)
    db = open(path)

    for id <- 1..4 do
      van = DB.object(:van, id)
      # Un comando successivo rende verificabile anche l'assenza dell'avviso.
      {:ok, end_id, _} = DB.send(db, van, :end_shift)
      {:ok, lease} = DB.claim(db, van)

      if id in [1, 3] do
        notice = next_command()
        assert %Message{lease: ^lease, name: "unload", payload: %{"gate" => "B"}} = notice
        assert {:ok, nil, _} = DB.ack(notice, update: %{gate: "B"})
      end

      msg = next_command()
      assert %Message{id: ^end_id, lease: ^lease, name: "end_shift"} = msg
      assert {:ok, nil, _} = DB.ack(msg)
      :ok = DB.release(lease)
    end
  end

  test "il palmare offline recupera riassegnazioni e campi rimossi e continua in diretta",
       %{db: db, path: path} do
    van = DB.object(:van, 1)
    first = DB.object(:parcel, 101)
    second = DB.object(:parcel, 102)
    manifest = {:relation, van, :carries, :outgoing}
    fields = [:street, :note]

    {:ok, nil, _} =
      DB.execute(db, """
      ATOMIC
        CREATE parcel(101) WITH street = "Via Po", note = "Citofono 4"
        CREATE parcel(102) WITH street = "Via Roma"
        LINK van(1) TO parcel(101) AS carries
        LINK van(2) TO parcel(102) AS carries
      END
      """)

    {:ok, [{^first, original}], cursor} = DB.snapshot(db, manifest, fields: fields)
    assert original == %{"street" => "Via Po", "note" => "Citofono 4"}
    {:ok, nil, _} = DB.execute(db, "SET parcel(101).weight TO 2")
    {:ok, nil, edit} = DB.execute(db, "REMOVE parcel(101).note")

    {:ok, nil, swap} =
      DB.execute(db, """
      ATOMIC
        UNLINK van(1) FROM parcel(101) AS carries
        UNLINK van(2) FROM parcel(102) AS carries
        LINK van(2) TO parcel(101) AS carries
        LINK van(1) TO parcel(102) AS carries
        SET parcel(102).street TO "Via Roma 9"
      END
      """)

    :ok = DB.close(db)
    db = open(path)
    {:ok, sub} = DB.subscribe(db, manifest, fields: fields, since: cursor)
    id = sub.id
    assert_receive {:delta, ^id, rev, changes}
    assert {rev, changes} == {edit, [{:change, first, %{}, ["note"]}]}
    assert_receive {:delta, ^id, revision, reassigned}
    assert revision == swap

    assert Enum.sort(reassigned) ==
             Enum.sort([{:exit, first}, {:enter, second, %{"street" => "Via Roma 9"}}])

    {:ok, nil, live} = DB.execute(db, ~s|SET parcel(102).note TO "Consegna al portiere"|)
    assert_receive {:delta, ^id, ^live, [{:change, ^second, patch, []}]}
    assert patch == %{"note" => "Consegna al portiere"}
    assert {:ok, [{^second, current}], ^live} = DB.snapshot(db, manifest, fields: fields)
    assert current == Map.put(patch, "street", "Via Roma 9")
    assert DB.incoming(db, first, :carries) == {:ok, [DB.object(:van, 2)]}
    refute_received {:snapshot, ^id, _, _}
    refute_received {:delta, ^id, _, _}
  end
end
