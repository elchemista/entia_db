defmodule EntiaDB.TransactionTest do
  use ExUnit.Case, async: true
  import ExUnit.CaptureLog

  alias EntiaDB.Ecto, as: Records
  alias EntiaDB.{Error, Transaction}

  defmodule Item do
    use Ecto.Schema

    @primary_key {:id, :string, autogenerate: false}
    schema "items" do
      field(:owner, :string)
      field(:n, :integer)
      field(:note, :string)
      field(:meta, :map)
    end
  end

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = EntiaDB.open(Path.join(dir, "tx.redb"))
    on_exit(fn -> EntiaDB.close(db) end)
    :ok = Records.prepare(db, Item, indexes: [:owner, :n])
    %{db: db}
  end

  defp put(db, fields), do: {:ok, _} = EntiaDB.write(db, [Records.put_op(struct(Item, fields))])
  defp elsewhere(fun), do: fun |> Task.async() |> Task.await()
  defp insert(fields), do: Records.stage_record(struct(Item, fields), :insert)

  defp read!(db, id) do
    {:ok, [row]} = Records.read(db, Item, [id])
    row
  end

  describe "insert" do
    test "never replaces a stored record", %{db: db} do
      put(db, id: "a", owner: "bob")

      assert {:error, %Error{code: :revision_conflict}} =
               Transaction.run(db, fn -> insert(id: "a", owner: "eve") end)

      assert {:error, %Error{code: :already_exists}} =
               Transaction.run(db, fn ->
                 read!(db, "a")
                 insert(id: "a", owner: "eve")
               end)

      assert %{owner: "bob"} = Records.get(db, Item, "a")
    end

    test "a projection cannot turn an insert into an update", %{db: db} do
      put(db, id: "a", owner: "bob")
      opts = [projections: [{[Item], fn _ -> :ok end}]]

      assert {:error, %Error{code: :revision_conflict}} =
               Transaction.run(db, fn -> insert(id: "a", owner: "eve") end, opts)

      assert Records.get(db, Item, "a").owner == "bob"
      assert {:ok, _} = Transaction.run(db, fn -> insert(id: "b", owner: "eve") end, opts)

      # Deletion after the projection read cannot make that old read valid.
      delete = fn _ ->
        elsewhere(fn -> EntiaDB.write(db, [Records.delete_op({Item, "a"})]) end)
      end

      assert {:error, %Error{code: :revision_conflict}} =
               Transaction.run(db, fn -> insert(id: "a", owner: "eve") end,
                 projections: [{[Item], delete}]
               )

      assert Records.get(db, Item, "a") == nil
    end

    test "rejects a key staged twice and accepts one deleted first", %{db: db} do
      assert {:error, %Error{code: :already_exists}} =
               Transaction.run(db, fn ->
                 insert(id: "a")
                 insert(id: "a")
               end)

      put(db, id: "a", owner: "bob", note: "old")

      assert {:ok, _} =
               Transaction.run(db, fn ->
                 read!(db, "a")
                 Transaction.store({Item, "a"}, :deleted)
                 insert(id: "a", owner: "eve")
               end)

      assert %{owner: "eve", note: nil} = Records.get(db, Item, "a")
    end

    test "leaves no expectation behind a rolled back savepoint", %{db: db} do
      put(db, id: "a", owner: "bob")

      assert {:ok, "bob"} =
               Transaction.run(db, fn ->
                 {:error, :no} =
                   Transaction.savepoint(fn ->
                     insert(id: "a", owner: "eve")
                     Transaction.rollback(:no)
                   end)

                 insert(id: "b")
                 {row, _} = read!(db, "a")
                 row.owner
               end)

      assert %{} = Records.get(db, Item, "b")
    end
  end

  test "updates keep fields that the schema does not know", %{db: db} do
    object = {:object, "items", "a"}

    for {changes, expected} <- [
          {%{n: 2}, %{"owner" => "bob", "n" => 2, "note" => "x", "extra" => 42}},
          {%{note: nil}, %{"owner" => "bob", "n" => 1, "extra" => 42}},
          {%{note: nil, n: 3}, %{"owner" => "bob", "n" => 3, "extra" => 42}},
          {%{owner: nil}, %{"n" => 1, "note" => "x", "extra" => 42}}
        ] do
      fields = %{"owner" => "bob", "n" => 1, "note" => "x", "extra" => 42}
      {:ok, _} = EntiaDB.write(db, [{:put, object, fields}])

      assert {:ok, _} =
               Transaction.run(db, fn ->
                 {row, _} = read!(db, "a")
                 Records.stage_record(Map.merge(row, changes), :update)
               end)

      assert {:ok, ^expected} = EntiaDB.get(db, object)
    end

    # A removed field also leaves its index.
    assert {:ok, []} = Records.find(db, Item, :owner, "bob")
  end

  test "an update without changes keeps the record version", %{db: db} do
    put(db, id: "a", owner: "bob")
    {:ok, [{_, version}]} = Records.fetch(db, Item, ["a"])

    assert {:ok, _} =
             Transaction.run(db, fn ->
               {row, _} = read!(db, "a")
               Records.stage_record(row, :update)
             end)

    assert {:ok, [{_, ^version}]} = Records.fetch(db, Item, ["a"])
  end

  test "a patch refuses to set and remove the same field", %{db: db} do
    put(db, id: "a", n: 1)
    object = {:object, "items", "a"}

    assert {:error, %Error{code: :invalid_param}} =
             EntiaDB.write(db, [{:patch, object, %{n: 2}, remove: [:n]}])

    assert {:ok, _} = EntiaDB.write(db, [{:patch, object, %{note: "x"}, remove: [:n, :missing]}])
    assert {:ok, %{"note" => "x"} = fields} = EntiaDB.get(db, object)
    refute Map.has_key?(fields, "n")
  end

  test "a failing callback neither hides the commit nor stops the others", %{db: db} do
    me = self()

    log =
      capture_log(fn ->
        assert {:ok, :done} =
                 Transaction.run(
                   db,
                   fn ->
                     insert(id: "a")
                     Transaction.after_commit(fn -> raise "boom" end)
                     Transaction.after_commit(fn -> exit(:gone) end)
                     Transaction.after_commit(fn revision -> send(me, {:revision, revision}) end)
                     Transaction.after_commit(&send(me, {:batch, &1}), 1)
                     :done
                   end,
                   on_event: fn :commit, _ -> raise "metrics" end
                 )
      end)

    assert log =~ "boom" and log =~ "gone" and log =~ "metrics"
    assert_received {:revision, revision} when is_integer(revision)
    assert_received {:batch, [1]}
    assert %{} = Records.get(db, Item, "a")
  end

  test "a conflict retries the whole function", %{db: db} do
    put(db, id: "a", n: 0)
    attempts = :counters.new(1, [])

    increment = fn ->
      {row, _} = read!(db, "a")
      :counters.add(attempts, 1, 1)
      if :counters.get(attempts, 1) == 1, do: elsewhere(fn -> put(db, id: "a", n: 10) end)
      Records.stage_record(%{row | n: row.n + 1}, :update)
    end

    assert {:ok, _} = Transaction.run(db, increment, retries: 2)
    assert %{n: 11} = Records.get(db, Item, "a")
    assert :counters.get(attempts, 1) == 2
  end

  describe "stream_range" do
    test "conflicts, or skips stale entries when observed", %{db: db} do
      read = fn ->
        for n <- 1..4, do: put(db, id: "r#{n}", n: n)
        {:ok, rows} = Records.stream_range(db, Item, [:n], [1], [4])

        elsewhere(fn ->
          put(db, id: "r1", n: 50)
          {:ok, _} = EntiaDB.write(db, [Records.delete_op({Item, "r4"})])
        end)

        Enum.map(rows, fn {row, _} -> row.id end)
      end

      assert {:error, %Error{code: :revision_conflict}} = Transaction.run(db, read)
      assert {:ok, ["r2", "r3"]} = Transaction.run(db, fn -> Transaction.observe(read) end)
    end

    test "merges pending records in both directions", %{db: db} do
      for n <- [1, 3, 5], do: put(db, id: "r#{n}", n: n)

      for {order, expected} <- [asc: [2, 3, 4], desc: [4, 3, 2]] do
        assert {:error, ^expected} =
                 Transaction.run(db, fn ->
                   insert(id: "r2", n: 2)
                   {row, _} = read!(db, "r5")
                   Records.stage_record(%{row | n: 4}, :update)

                   {:ok, rows} =
                     Records.stream_range(db, Item, [:n], [1], [5],
                       order: order,
                       include_min: false,
                       page_size: 1
                     )

                   Transaction.rollback(Enum.map(rows, fn {row, _} -> row.n end))
                 end)
      end
    end
  end

  describe "isolation" do
    @conflict :revision_conflict

    # Runs `read`, lets another process write, then commits an unrelated row.
    defp interfered(db, read, write) do
      Transaction.run(db, fn ->
        read.()
        elsewhere(write)
        insert(id: "mine")
      end)
    end

    defp transfer(db, x, y) do
      {:ok, _} =
        EntiaDB.write(db, [
          Records.put_op(%Item{id: "x", owner: "bob", n: x}),
          Records.put_op(%Item{id: "y", owner: "ann", n: y})
        ])
    end

    test "a later query cannot validate a stale point read", %{db: db} do
      for query <- [
            fn -> Records.indexed(db, Item, owner: "bob") end,
            fn -> Records.records(db, Item) end,
            fn ->
              {:ok, rows} = Records.stream_range(db, Item, [:n], [0], [100])
              Enum.to_list(rows)
            end
          ],
          mode <- [:read, :write] do
        transfer(db, 100, 0)

        result =
          Transaction.run(db, fn ->
            {x, _} = read!(db, "x")
            elsewhere(fn -> transfer(db, 0, 100) end)
            query.()
            {y, _} = read!(db, "y")
            if mode == :write, do: Records.stage_record(%{x | n: x.n + 1}, :update)
            x.n + y.n
          end)

        assert {:error, %Error{code: @conflict}} = result
        assert Records.get(db, Item, "x").n == 0
      end
    end

    test "an observed query does not seed a checked index read", %{db: db} do
      transfer(db, 100, 0)

      assert {:ok, 100} =
               Transaction.run(db, fn ->
                 index = fn -> Records.indexed(db, Item, owner: "bob") end
                 assert {:ok, [{%{n: 100}, _}]} = Transaction.observe(index)
                 elsewhere(fn -> transfer(db, 0, 100) end)
                 {:ok, [{x, _}]} = index.()
                 {y, _} = read!(db, "y")
                 x.n + y.n
               end)
    end

    test "a second traversal cannot shorten a previous range check", %{db: db} do
      transfer(db, 100, 0)

      read = fn ->
        {:ok, rows} = Records.stream_range(db, Item, [:n], [0], [100], page_size: 1)
        assert [_, _] = Enum.to_list(rows)
        assert [_] = Enum.take(rows, 1)
      end

      assert {:error, %Error{code: @conflict}} =
               interfered(db, read, fn -> put(db, id: "x", n: 42) end)
    end

    test "a record that enters a previous read is a conflict", %{db: db} do
      for n <- 1..3, do: put(db, id: "r#{n}", owner: "bob", n: n)

      reads = [
        fn -> Records.indexed(db, Item, owner: "eve") end,
        fn -> Records.indexed(db, Item, owner: "bob") end,
        fn -> Records.indexed_many(db, Item, :owner, ["eve", "ann"]) end,
        fn -> Records.records(db, Item) end,
        fn -> Records.scan(db, Item, 100) end,
        fn -> db |> Records.stream_range(Item, [:n], [1], [9]) |> elem(1) |> Enum.to_list() end,
        fn -> Records.stream_range(db, Item, [:n], [5], [9]) end
      ]

      for {read, i} <- Enum.with_index(reads) do
        owner = if i == 1, do: "bob", else: "eve"
        write = fn -> put(db, id: "new", owner: owner, n: 7) end
        assert {:error, %Error{code: @conflict}} = interfered(db, read, write)
        {:ok, _} = EntiaDB.write(db, [Records.delete_op({Item, "new"})])
      end

      assert Records.get(db, Item, "mine") == nil
    end

    test "changes outside a read do not conflict", %{db: db} do
      for n <- 1..6, do: put(db, id: "r#{n}", owner: "bob", n: n)

      take = fn order ->
        fn ->
          {:ok, rows} = Records.stream_range(db, Item, [:n], [1], [9], order: order, page_size: 2)
          Enum.take(rows, 1)
        end
      end

      for {read, n} <- [
            {fn -> Records.indexed(db, Item, owner: "bob") end, 7},
            {fn -> Records.scan(db, Item, 2) end, 7},
            {take.(:asc), 8},
            {take.(:desc), 1},
            {fn -> Transaction.observe(fn -> Records.records(db, Item) end) end, 7}
          ] do
        write = fn -> put(db, id: "z", owner: "eve", n: n) end
        assert {:ok, _} = interfered(db, read, write)

        {:ok, _} =
          EntiaDB.write(db, [Records.delete_op({Item, "z"}), Records.delete_op({Item, "mine"})])
      end

      assert {:error, %Error{code: @conflict}} =
               interfered(db, take.(:desc), fn -> put(db, id: "z", owner: "eve", n: 8) end)
    end

    test "a swap that keeps the size of a read is a conflict", %{db: db} do
      reset = fn ->
        for n <- 1..6, do: put(db, id: "r#{n}", owner: "bob", n: n)
        put(db, id: "s", owner: "eve", n: 20)
      end

      prefix = fn order ->
        fn ->
          {:ok, rows} = Records.stream_range(db, Item, [:n], [1], [9], order: order, page_size: 3)
          Enum.take(rows, 1)
        end
      end

      swap = fn ->
        put(db, id: "r2", owner: "x", n: 20)
        put(db, id: "s", owner: "bob", n: 2)
      end

      drop = fn id -> fn -> {:ok, _} = EntiaDB.write(db, [Records.delete_op({Item, id})]) end end

      for {read, write} <- [
            {fn -> Records.indexed(db, Item, owner: "bob") end, swap},
            {fn -> Records.indexed_many(db, Item, :owner, ["bob", "zed"]) end, swap},
            {prefix.(:asc), swap},
            {prefix.(:asc), drop.("r2")},
            {prefix.(:asc), drop.("r3")},
            {prefix.(:desc), drop.("r5")},
            {fn -> Records.scan(db, Item, 3) end, drop.("r2")},
            {fn -> Records.records(db, Item) end, drop.("r2")}
          ] do
        reset.()
        assert {:error, %Error{code: @conflict}} = interfered(db, read, write)
      end

      reset.()
      assert {:ok, _} = interfered(db, prefix.(:asc), drop.("r5"))
    end

    test "a change between the first page and the rest of a range is a conflict", %{db: db} do
      for change <- [
            fn -> {:ok, _} = EntiaDB.write(db, [Records.delete_op({Item, "r1"})]) end,
            fn -> put(db, id: "r1", owner: "changed", n: 1) end,
            fn -> put(db, id: "r5", owner: "changed", n: 5) end
          ] do
        for n <- 1..6, do: put(db, id: "r#{n}", n: n)

        read = fn ->
          {:ok, rows} = Records.stream_range(db, Item, [:n], [1], [9], page_size: 2)

          for {row, i} <- Stream.with_index(rows) do
            if i == 0, do: elsewhere(change)
            elem(row, 0).id
          end
        end

        assert {:error, %Error{code: @conflict}} =
                 Transaction.run(db, fn ->
                   read.()
                   insert(id: "mine")
                 end)

        for n <- 1..6, do: put(db, id: "r#{n}", n: n)
        assert ["r1", "r2" | _] = read.()
      end
    end

    test "the end of a range that shrank while being read is checked too", %{db: db} do
      for n <- 1..3, do: put(db, id: "r#{n}", n: n)

      run = fn late ->
        Transaction.run(db, fn ->
          {:ok, rows} = Records.stream_range(db, Item, [:n], [1], [9], page_size: 2)

          for {_, i} <- Stream.with_index(rows), i == 0 do
            elsewhere(fn -> {:ok, _} = EntiaDB.write(db, [Records.delete_op({Item, "r3"})]) end)
          end

          elsewhere(late)
          insert(id: "mine")
        end)
      end

      assert {:error, %Error{code: @conflict}} = run.(fn -> put(db, id: "r4", n: 4) end)
      put(db, id: "r3", n: 3)
      {:ok, _} = EntiaDB.write(db, [Records.delete_op({Item, "r4"})])
      assert {:ok, _} = run.(fn -> :ok end)
    end

    test "a range is complete and ordered whatever the page size", %{db: db} do
      for n <- 1..7, do: put(db, id: "r#{n}", n: n)

      for size <- [1, 2, 6, 7, 8], order <- [:asc, :desc] do
        opts = [page_size: size, order: order]
        {:ok, rows} = Records.stream_range(db, Item, [:n], [1], [7], opts)
        assert Enum.map(rows, fn {row, _} -> row.n end) == Enum.sort(1..7, order)
      end

      assert {:ok, [{_, _, "r7"}, {_, _, "r6"}]} =
               EntiaDB.range(db, "items", :n, 1, 7, order: :desc, limit: 2)

      assert {:error, %Error{code: :invalid_param}} =
               EntiaDB.range(db, "items", :n, 1, 7, order: :up)
    end

    test "a stale custom loader is still checked record by record", %{db: db} do
      put(db, id: "a", n: 1)
      {:ok, stale} = Records.fetch(db, Item, ["a"])
      put(db, id: "a", n: 2)

      assert {:error, %Error{code: @conflict}} =
               Transaction.run(db, fn ->
                 opts = [loader: fn ["a"] -> {:ok, stale} end]
                 {:ok, rows} = Records.stream_range(db, Item, [:n], [1], [2], opts)
                 [{%{n: 1}, _}] = Enum.to_list(rows)
                 insert(id: "b")
               end)
    end

    test "an instrument that skips the load cannot serve stale rows", %{db: db} do
      put(db, id: "a", owner: "bob", n: 1)
      {:ok, stale} = Records.find(db, Item, :owner, "bob")
      put(db, id: "a", owner: "bob", n: 2)

      assert {:ok, [{%{n: 2}, _}]} =
               Records.indexed(db, Item, [owner: "bob"], fn _load -> {:ok, stale} end)
    end

    test "own writes do not conflict with earlier reads", %{db: db} do
      put(db, id: "a", owner: "bob", n: 1)

      assert {:ok, 2} =
               Transaction.run(db, fn ->
                 {:ok, [{row, _}]} = Records.indexed(db, Item, owner: "bob")
                 Records.stage_record(%{row | owner: "eve"}, :update)
                 insert(id: "b", owner: "bob", n: 2)
                 insert(id: "c", owner: "bob", n: 3)
                 {:ok, rows} = Records.indexed(db, Item, owner: "bob")
                 length(rows)
               end)
    end

    test "a read-only transaction sees one revision", %{db: db} do
      move = fn x, y ->
        {:ok, _} =
          EntiaDB.write(db, [
            Records.put_op(%Item{id: "x", n: x}),
            Records.put_op(%Item{id: "y", n: y})
          ])
      end

      move.(100, 0)
      attempts = :counters.new(1, [])

      sum = fn ->
        {x, _} = read!(db, "x")
        :counters.add(attempts, 1, 1)
        if :counters.get(attempts, 1) == 1, do: elsewhere(fn -> move.(0, 100) end)
        {y, _} = read!(db, "y")
        x.n + y.n
      end

      {:ok, before} = EntiaDB.info(db)
      assert {:ok, 100} = Transaction.run(db, sum, retries: 1)
      assert :counters.get(attempts, 1) == 2
      {:ok, info} = EntiaDB.info(db)
      # Only the concurrent write committed.
      assert info.revision == before.revision + 1
    end

    test "reads at one revision need no further check", %{db: db} do
      put(db, id: "x", n: 1)
      {:ok, before} = EntiaDB.metrics(db)
      run = fn -> Transaction.run(db, fn -> {read!(db, "x"), Records.records(db, Item)} end) end
      assert {:ok, {{%{n: 1}, _}, {:ok, [_]}}} = run.()
      {:ok, metrics} = EntiaDB.metrics(db)
      # The scan and the metrics call itself. A check would add one.
      assert metrics.executions - before.executions <= 2
    end

    test "concurrent claims of a limited set never exceed it", %{db: db} do
      claim = fn i ->
        Transaction.run(
          db,
          fn ->
            {:ok, taken} = Records.indexed(db, Item, owner: "room")
            if length(taken) < 5, do: insert(id: "seat#{i}", owner: "room", n: i)
            length(taken)
          end,
          retries: 100
        )
      end

      results = 1..40 |> Task.async_stream(claim, max_concurrency: 20, timeout: 30_000)
      assert Enum.all?(results, &match?({:ok, {:ok, _}}, &1))
      assert {:ok, rows} = Records.find(db, Item, :owner, "room")
      assert length(rows) == 5
    end
  end
end
