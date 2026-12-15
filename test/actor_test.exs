defmodule EntiaDB.ActorTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Lease}

  @moduletag :tmp_dir

  @plan """
  DEFINE GROUP account BY owner_id FOR order, item
  DEFINE ACTOR account OWNS GROUP account END
  """

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "actors.redb"))
    on_exit(fn -> DB.close(db) end)
    {:ok, _, _} = DB.execute(db, @plan)
    %{db: db}
  end

  defp order(n), do: DB.object(:order, n)

  test "an actor lease guards every object the instance owns", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, order(1), %{"owner_id" => 7}}])
    assert {:ok, {:actor, "account", 7}} = DB.owner(db, order(1))

    assert {:ok, %Lease{object: {:actor, :account, 7}, epoch: epoch} = lease} =
             DB.claim(db, {:actor, :account, 7})

    assert is_integer(epoch) and epoch > 0

    assert {:error, %Error{code: :lease_busy}} =
             DB.write(db, [{:patch, order(1), %{"total" => 1}}])

    assert {:ok, _} = DB.write(lease, [{:patch, order(1), %{"total" => 1}}])
    assert {:ok, _, _} = DB.execute(lease, "SET order(1).total TO 2")

    assert {:error, %Error{code: :owner_required}} =
             DB.write(lease, [{:put, order(2), %{"total" => 1}}])

    :ok = DB.release(lease)
    assert {:ok, _} = DB.write(db, [{:patch, order(1), %{"total" => 3}}])
  end

  test "moving an object to another owner needs both leases", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, order(1), %{"owner_id" => 7}}])
    {:ok, seven} = DB.claim(db, {:actor, :account, 7})
    {:ok, eight} = DB.claim(db, {:actor, :account, 8})
    assert eight.epoch > seven.epoch

    move = [{:patch, order(1), %{"owner_id" => 8}}]
    assert {:error, %Error{code: :lease_busy}} = DB.write(seven, move)
    assert {:ok, _} = DB.write([seven, eight], move)
    assert {:ok, {:actor, "account", 8}} = DB.owner(db, order(1))
  end

  test "an existing clock keeps advancing during an owner lease", %{db: db} do
    {:ok, _} = DB.write(db, [{:put, order(1), %{"owner_id" => 7}}])
    {:ok, :ok, _} = DB.ttl(db, order(1), 50)
    {:ok, lease} = DB.claim(db, {:actor, :account, 7})
    Process.sleep(70)
    assert {:error, %Error{code: :not_found}} = DB.get(db, order(1))
    :ok = DB.release(lease)
  end

  test "an undefined actor cannot be claimed", %{db: db} do
    assert {:error, %Error{code: :not_found}} = DB.claim(db, {:actor, :nobody, 1})
  end

  describe "mailbox" do
    setup %{db: db} do
      {:ok, _, _} =
        DB.execute(db, """
        DEFINE TYPE trip PERSIST BUFFERED 50 MS
        DEFINE ACTOR courier MAILBOX BUFFERED 50 MS END
        """)

      :ok
    end

    test "the message is sent in the same commit as the departure and acknowledged with its effects",
         %{db: db} do
      trip = DB.object(:trip, 1)
      courier = {:actor, :courier, 1}

      {:ok, _} =
        DB.write(db, [
          {:put, trip, %{"status" => "travelling"}},
          {:send, courier, :arrive, %{trip: 1}, after: 0}
        ])

      {:ok, lease} = DB.claim(db, courier)

      assert_receive {:entia_db, %EntiaDB.Message{name: "arrive", payload: payload} = message},
                     2_000

      assert payload["trip"] == 1

      assert {:ok, _} = DB.write(db, [{:patch, trip, %{"status" => "arrived"}}, {:ack, message}])
      assert {:ok, %{"status" => "arrived"}} = DB.get(db, trip)

      # Riconsegnato dopo un arresto o ripetuto per errore: non si applica due volte.
      assert {:error, %Error{code: :not_found}} =
               DB.write(db, [{:patch, trip, %{"status" => "again"}}, {:ack, message}])

      assert {:ok, %{"status" => "arrived"}} = DB.get(db, trip)
      refute_receive {:entia_db, %EntiaDB.Message{}}, 100
      :ok = DB.release(lease)
    end

    test "send/5 reaches an actor and an undefined actor is refused", %{db: db} do
      {:ok, lease} = DB.claim(db, {:actor, :courier, 2})
      assert {:ok, nil, _} = DB.send(db, {:actor, :courier, 2}, :ping, %{n: 1})
      assert_receive {:entia_db, %EntiaDB.Message{name: "ping"} = message}, 2_000
      assert {:ok, _} = DB.write(lease, [{:ack, message}])

      assert {:error, %Error{code: :not_found}} =
               DB.send(db, {:actor, :nobody, 1}, :ping, %{})
    end
  end
end
