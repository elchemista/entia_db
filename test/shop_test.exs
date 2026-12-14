defmodule EntiaDB.ShopTest do
  use ExUnit.Case, async: true

  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @moduletag :tmp_dir

  @basket """
  ATOMIC
    CREATE line(1) WITH cart = "A", sku = "caffè", qty = 4
    CREATE line(2) WITH cart = "A", sku = "latte", qty = $milk
  END
  """

  setup %{tmp_dir: dir} do
    {:ok, db} = DB.open(Path.join(dir, "shop.redb"))
    on_exit(fn -> DB.close(db) end)

    {:ok, nil, _} =
      DB.execute(db, """
      ATOMIC
        CREATE product("caffè") WITH stock = 6
        CREATE product("latte") WITH stock = 8
      END
      """)

    {:ok, :ok, _} = DB.index(db, :line, [:cart, :sku], unique: true)
    {:ok, :ok, _} = DB.group(db, :low, type: :product, where: {:lt, :stock, 3})
    {:ok, :ok, _} = DB.aggregate(db, :to_reorder, group: :low, count: true)

    {:ok, :ok, _} =
      DB.execute(db, """
      DEFINE RULE reserve ON line CREATE DO
        REQUIRE $self.qty > 0 AND product($self.sku).stock >= $self.qty
        DECREASE product($self.sku).stock BY $self.qty
        SET $self.reserved TO true
      END
      """)

    {:ok, :ok, rev} =
      DB.execute(db, """
      DEFINE RULE reorder ON product WHEN $self.stock < 3 DO
        EMIT "reorder" WITH sku = $self.id, remaining = $self.stock
      END
      """)

    {:ok, alerts} = DB.subscribe(db, {:events, "reorder"})
    assert_receive {:snapshot, id, ^rev, []} when id == alerts.id
    %{db: db, alerts: alerts, start: rev}
  end

  test "il preventivo simula le due prenotazioni e solo la conferma avvisa il magazzino",
       %{db: db, alerts: alerts, start: start} do
    alert = {:event, "reorder", %{"sku" => "caffè", "remaining" => 2}}

    assert {:ok, %{events: [^alert], changes: changes}, ^start} =
             DB.execute(db, "SIMULATE " <> @basket, milk: 3)

    assert length(changes) == 4
    assert {:ok, [], ^start} = DB.snapshot(db, {:type, :line})
    assert {:ok, 0} = DB.aggregate_value(db, :to_reorder)
    refute_received {:delta, _, _, _}

    assert {:ok, nil, rev} = DB.execute(db, @basket, milk: 3)
    assert rev == start + 1
    assert_receive {:delta, id, ^rev, [^alert]} when id == alerts.id
    assert {:ok, 1} = DB.aggregate_value(db, :to_reorder)
    assert DB.members(db, :low) == {:ok, [DB.object(:product, "caffè")]}

    for {line, sku, stock} <- [{1, "caffè", 2}, {2, "latte", 5}] do
      assert {:ok, %{"reserved" => true}} = DB.get(db, DB.object(:line, line))
      assert {:ok, %{"stock" => ^stock}} = DB.get(db, DB.object(:product, sku))
      assert DB.lookup(db, :line, [:cart, :sku], ["A", sku]) == {:ok, [DB.object(:line, line)]}
    end
  end

  test "se la seconda quantità non è valida annulla anche la prima e si può riprovare",
       %{db: db, start: start} do
    {:ok, stock, ^start} = DB.snapshot(db, {:type, :product})

    for qty <- [9, 0, -1], action <- ["SIMULATE " <> @basket, @basket] do
      assert {:error, %Error{code: :requirement_failed}} = DB.execute(db, action, milk: qty)
      assert {:ok, ^stock, ^start} = DB.snapshot(db, {:type, :product})
      assert {:ok, [], ^start} = DB.snapshot(db, {:type, :line})
      assert {:ok, []} = DB.lookup(db, :line, [:cart, :sku], ["A", "caffè"])
      assert {:ok, 0} = DB.aggregate_value(db, :to_reorder)
      refute_received {:delta, _, _, _}
    end

    assert {:ok, nil, rev} = DB.execute(db, @basket, milk: 8)
    assert rev == start + 1
    assert {:ok, 2} = DB.aggregate_value(db, :to_reorder)
    assert {:ok, %{"stock" => 0}} = DB.get(db, DB.object(:product, "latte"))
  end

  test "un doppio invio con un nuovo ID di riga non scala due volte le scorte", %{db: db} do
    sale = ~s|CREATE line($id) WITH cart = "B", sku = "latte", qty = 3|
    {:ok, nil, rev} = DB.execute(db, sale, id: 21)
    assert {:error, %Error{code: :unique_conflict}} = DB.execute(db, "SIMULATE " <> sale, id: 22)
    assert {:error, %Error{code: :unique_conflict}} = DB.execute(db, sale, id: 22)
    assert {:ok, 5, ^rev} = DB.execute(db, ~s|RETURN product("latte").stock|)
    assert {:error, %Error{code: :not_found}} = DB.get(db, DB.object(:line, 22))
    assert DB.lookup(db, :line, [:cart, :sku], ["B", "latte"]) == {:ok, [DB.object(:line, 21)]}
    assert {:ok, 0} = DB.aggregate_value(db, :to_reorder)
    refute_received {:delta, _, _, _}
  end

  test "24 clienti si contendono 6 confezioni e la soglia scatta una volta per rifornimento",
       %{db: db, start: start, alerts: alerts} do
    {:ok, plan} =
      DB.prepare(db, ~s|CREATE line($id) WITH cart = $id, sku = "caffè", qty = 1|)

    results =
      1..24
      |> Task.async_stream(fn id -> {id, DB.execute(db, plan, id: id)} end, max_concurrency: 12)
      |> Enum.map(fn {:ok, result} -> result end)

    accepted = for {id, {:ok, nil, rev}} <- results, do: {id, rev}
    rejected = for {id, {:error, %Error{code: :requirement_failed}}} <- results, do: id
    assert length(rejected) == 18
    assert Enum.sort(Enum.map(accepted, &elem(&1, 1))) == Enum.to_list((start + 1)..(start + 6))

    {:ok, rows, last} = DB.snapshot(db, {:type, :line}, fields: [:reserved])
    assert last == start + 6
    expected = for {id, _} <- accepted, do: {DB.object(:line, id), %{"reserved" => true}}
    assert Enum.sort(rows) == Enum.sort(expected)
    assert {:ok, 0, ^last} = DB.execute(db, ~s|RETURN product("caffè").stock|)

    first = start + 4

    assert_receive {:delta, id, ^first, [{:event, "reorder", %{"remaining" => 2}}]}
                   when id == alerts.id

    {:ok, nil, _} = DB.execute(db, ~s|INCREASE product("caffè").stock BY 3|)
    assert {:ok, 0} = DB.aggregate_value(db, :to_reorder)
    {:ok, nil, retry} = DB.execute(db, plan, id: hd(rejected))

    assert_receive {:delta, id, ^retry, [{:event, "reorder", %{"remaining" => 2}}]}
                   when id == alerts.id

    refute_received {:delta, _, _, _}
  end
end
