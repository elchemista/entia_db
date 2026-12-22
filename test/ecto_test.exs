defmodule EntiaDB.EctoTest do
  use ExUnit.Case, async: true

  alias EntiaDB.Ecto, as: Objects

  defmodule Line do
    use Ecto.Schema

    @primary_key false
    embedded_schema do
      field(:sku, :string)
      field(:qty, :integer)
    end
  end

  defmodule Order do
    use Ecto.Schema
    import Ecto.Changeset

    @primary_key {:id, :binary_id, autogenerate: false}
    schema "orders" do
      field(:customer_id, :binary_id)
      field(:status, Ecto.Enum, values: [:open, :paid], default: :open)
      field(:total, :decimal)
      field(:placed_at, :utc_datetime_usec)
      field(:due_on, :date)
      field(:tags, {:array, :string}, default: [])
      field(:meta, :map, default: %{})
      field(:digest, :binary)
      field(:active, :boolean, default: true)
      embeds_many(:lines, Line)
    end

    def changeset(order, attrs) do
      order
      |> cast(attrs, [:customer_id, :status, :total, :placed_at, :due_on, :tags, :meta, :digest])
      |> cast_embed(:lines, with: fn line, a -> cast(line, a, [:sku, :qty]) end)
      |> validate_required([:customer_id])
    end
  end

  defmodule Trip do
    use Ecto.Schema

    schema "trip" do
      field(:fleet, :integer)
      field(:trajectory, :map)
      field(:cargo, {:array, :map})
    end

    def __entia_etf_fields__, do: [:trajectory, :cargo]
  end

  defmodule Crate do
    use Ecto.Schema

    schema "crate" do
      field(:label, :string)
      field(:contents, :map, default: %{})
      field(:seals, {:array, :map})
      field(:packed_at, :utc_datetime_usec)
    end

    def __entia_maps__, do: :etf
  end

  # Same columns, stored as JSON.
  defmodule JsonCrate do
    use Ecto.Schema

    schema "crate" do
      field(:label, :string)
      field(:contents, :map, default: %{})
      field(:seals, {:array, :map})
      field(:packed_at, :utc_datetime_usec)
    end
  end

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = EntiaDB.open(Path.join(dir, "ecto.redb"))
    on_exit(fn -> EntiaDB.close(db) end)
    :ok = Objects.prepare(db, Order, indexes: [:customer_id, [:customer_id, :status]], unique: [])
    %{db: db}
  end

  defp attrs(customer),
    do: %{
      customer_id: customer,
      total: "12.50",
      placed_at: ~U[2026-12-14 10:00:00.123456Z],
      due_on: ~D[2026-12-20],
      tags: ["gift"],
      meta: %{"source" => "web", "note" => nil, "list" => [nil, 1]},
      lines: [%{sku: "A", qty: 2}],
      digest: <<0, 255, 10, 200>>
    }

  test "opt-in ETF and JSON rows share indexes and batch reads", %{db: db} do
    assert :ok = Objects.prepare(db, Trip, indexes: [:fleet])
    payload = %{path: [{0, 1}, {2, 3}], points: Enum.to_list(1..100), version: :first}
    trip = %Trip{id: 1, fleet: 7, trajectory: payload, cargo: [%{"stock" => 5}]}
    legacy = %Trip{id: 2, fleet: 7, trajectory: %{"x" => 123}, cargo: []}
    assert %{"fleet" => 7, "trajectory" => {:bytes, <<131, _::binary>>}} = Objects.dump(trip)
    assert Objects.load(Trip, Objects.dump(trip)).trajectory == payload
    assert {:ok, rev} = EntiaDB.write(db, [Objects.put_op(trip), Objects.put_op(legacy, etf: [])])

    assert {:ok, [{1, ^rev, first}, {2, ^rev, second}], ^rev} = EntiaDB.find(db, :trip, :fleet, 7)
    assert :erlang.binary_to_term(first["trajectory"], [:safe]) == payload
    assert :json.decode(second["trajectory"]) == %{"x" => 123}
    assert {:ok, [a, nil, b, a]} = Objects.get_many(db, Trip, [1, 3, 2, 1])
    assert a.trajectory == payload
    assert a.cargo == trip.cargo
    assert b.trajectory == legacy.trajectory
    assert_raise ArgumentError, fn -> Objects.dump(trip, etf: [:id]) end
    assert_raise ArgumentError, fn -> Objects.dump(trip, etf: [:typo]) end
  end

  test "binary maps give back exactly what JSON maps do", %{db: db} do
    at = ~U[2026-01-02 03:04:05.000006Z]

    contents = %{
      :gold => 3,
      "weight" => 1.0,
      7 => nil,
      day: ~D[2026-01-02],
      nested: %{state: :open, at: at, list: [1, nil, "è", %{ok: true}]}
    }

    fields = [id: 1, label: "a", contents: contents, seals: [%{by: :ann}], packed_at: at]
    dumped = Objects.dump(struct(Crate, fields))
    assert %{"contents" => {:bytes, _}, "seals" => {:bytes, _}, "label" => "a"} = dumped
    assert is_binary(Objects.dump(struct(JsonCrate, fields))["contents"])

    {:ok, _} = EntiaDB.write(db, [Objects.put_op(struct(Crate, fields))])
    binary = Objects.get(db, Crate, 1)
    # A row written before the option was enabled still loads.
    {:ok, _} = EntiaDB.write(db, [Objects.put_op(struct(JsonCrate, [{:id, 2} | tl(fields)]))])
    json = Objects.get(db, Crate, 2)
    assert %{binary | id: 2} == json
    assert binary.contents["nested"]["at"] == "2026-01-02T03:04:05.000006Z"
    assert %{"7" => nil, "gold" => 3, "day" => "2026-01-02"} = binary.contents
    assert Ecto.get_meta(binary, :state) == :loaded

    # A change keeps the encoding of the schema.
    {:ok, _} = EntiaDB.write(db, [Objects.change_op(%{json | contents: %{gold: 4}}, json)])
    assert Objects.get(db, Crate, 2).contents == %{"gold" => 4}
    assert {:ok, %{"contents" => <<131, _::binary>>}} = EntiaDB.get(db, EntiaDB.object(:crate, 2))
  end

  test "ETF changesets keep embedded structs and optimistic versions", %{db: db} do
    opts = [etf: [:lines, :tags, :meta, :digest]]
    changeset = Order.changeset(%Order{id: "raw"}, attrs("c1"))
    assert {:ok, order} = Objects.insert(db, changeset, opts)
    assert {:ok, [{loaded, version}]} = Objects.fetch(db, Order, ["raw"])
    assert loaded.lines == order.lines
    assert loaded.digest == order.digest
    assert loaded.meta == order.meta
    changes = Order.changeset(loaded, %{tags: ["changed"]})
    assert {:ok, _} = Objects.update(db, changes, version, opts)

    assert {:error, %EntiaDB.Error{code: :revision_conflict}} =
             Objects.update(db, changes, version, opts)

    assert Objects.get(db, Order, "raw").tags == ["changed"]
  end

  test "preparation reuses identical indexes without weakening constraints", %{db: db} do
    opts = [indexes: [:customer_id, [:customer_id, :status]], unique: [:due_on]]
    assert :ok = Objects.prepare(db, Order, opts)
    assert {:ok, %{revision: rev}} = EntiaDB.info(db)
    assert :ok = Objects.prepare(db, Order, opts)
    assert {:ok, %{revision: ^rev}} = EntiaDB.info(db)

    assert {:error, %EntiaDB.Error{code: :already_exists}} =
             Objects.prepare(db, Order, unique: [[:customer_id, :status]])

    assert {:error, %EntiaDB.Error{code: :already_exists}} =
             Objects.prepare(db, Order, indexes: [:due_on])

    assert {:error, %EntiaDB.Error{code: :already_exists}} =
             EntiaDB.index(db, :orders, :customer_id)
  end

  test "native creations keep the key when Ecto reads and updates the row", %{db: db} do
    assert {:ok, _, _} = EntiaDB.execute(db, ~s|CREATE orders("o3") WITH customer_id = "c3"|)
    assert {:ok, [{%Order{id: "o3"} = order, version}]} = Objects.fetch(db, Order, ["o3"])
    assert {:ok, _} = Objects.update(db, Order.changeset(order, %{status: :paid}), version)
    assert %Order{id: "o3", status: :paid} = Objects.get(db, Order, "o3")
  end

  test "false survives both conversion directions even with a true default", %{db: db} do
    order = %Order{id: "inactive", active: false}
    assert %{"active" => false} = Objects.dump(order)
    assert {:ok, _} = EntiaDB.write(db, [Objects.put_op(order)])
    assert %Order{active: false} = Objects.get(db, Order, order.id)
  end

  test "a schema struct round-trips through EntiaDB fields", %{db: db} do
    customer = Ecto.UUID.generate()
    {:ok, order} = Objects.insert(db, Order.changeset(%Order{id: "o1"}, attrs(customer)))

    fields = Objects.dump(order)
    assert fields["placed_at"] == 1_797_242_400_123_456
    assert fields["status"] == "open"
    assert is_binary(fields["lines"])

    loaded = Objects.get(db, Order, "o1")
    assert loaded.total == Decimal.new("12.50")
    assert loaded.placed_at == ~U[2026-12-14 10:00:00.123456Z]
    assert loaded.due_on == ~D[2026-12-20]
    assert loaded.status == :open
    assert loaded.meta == %{"source" => "web", "note" => nil, "list" => [nil, 1]}
    assert [%Line{sku: "A", qty: 2}] = loaded.lines
    assert loaded.digest == <<0, 255, 10, 200>>
    assert fields["digest"] == Base.encode64(<<0, 255, 10, 200>>)

    assert {:ok, [{%Order{id: "o1"}, _version}]} =
             Objects.find(db, Order, [:customer_id, :status], [customer, :open])
  end

  test "writes are checked against versions and changesets", %{db: db} do
    assert {:error, %Ecto.Changeset{}} = Objects.insert(db, Order.changeset(%Order{id: "x"}, %{}))

    {:ok, order} =
      Objects.insert(db, Order.changeset(%Order{id: "o2"}, attrs(Ecto.UUID.generate())))

    assert {:error, %EntiaDB.Error{code: :revision_conflict}} =
             Objects.insert(db, Order.changeset(%Order{id: "o2"}, attrs(order.customer_id)))

    {:ok, [{_, version}]} = Objects.fetch(db, Order, ["o2"])

    assert {:ok, %Order{status: :paid}} =
             Objects.update(db, Order.changeset(order, %{status: :paid}), version)

    assert {:error, %EntiaDB.Error{code: :revision_conflict}} =
             Objects.update(db, Order.changeset(order, %{status: :open}), version)

    assert :ok = Objects.delete(db, order)
    assert Objects.get(db, Order, "o2") == nil
  end
end
