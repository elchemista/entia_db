defmodule EntiaDB.WatchTest do
  use ExUnit.Case, async: true
  alias EntiaDB.Watch

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    {:ok, db} = EntiaDB.open(Path.join(dir, "view.redb"))
    on_exit(fn -> EntiaDB.close(db) end)
    %{db: db, key: EntiaDB.object(:sector, "alpha")}
  end

  defp receive_watch(state) do
    receive do
      message when is_tuple(message) -> Watch.handle(message, state)
    after
      5_000 -> flunk("missing watch notification")
    end
  end

  test "a slow owner rebuilds from the latest commit after actual overflow", %{db: db, key: key} do
    watch =
      EntiaDB.watch(db, key, [:version], fn
        :reload, state ->
          {:ok, %{"version" => version}} = EntiaDB.get(db, key)
          %{state | version: version, reloaded: true}

        %{"version" => version}, state ->
          %{state | version: version}
      end)

    state = receive_watch(%{watch: watch, version: 0, reloaded: false})

    for version <- 1..40 do
      {:ok, _} = EntiaDB.write(db, [{:put, key, %{"version" => version}}])
    end

    state =
      Enum.reduce_while(1..41, state, fn _, state ->
        state = receive_watch(state)
        if state.reloaded, do: {:halt, state}, else: {:cont, state}
      end)

    assert state.version == 40
    assert state.reloaded
    assert state.watch.id != watch.id
    state = receive_watch(state)
    {:ok, _} = EntiaDB.write(db, [{:patch, key, %{"version" => 41}}])
    assert receive_watch(state).version == 41
    Watch.close(state.watch)
  end

  test "the owner follows a replacement database and reloads missed state", ctx do
    %{db: db, key: key, tmp_dir: dir} = ctx
    {:ok, replacement} = EntiaDB.open(Path.join(dir, "replacement.redb"))
    on_exit(fn -> EntiaDB.close(replacement) end)

    owner =
      spawn(fn ->
        receive do
          :stop -> :ok
        end
      end)

    Process.put(:source, {owner, db})

    watch =
      EntiaDB.watch(fn -> Process.get(:source) end, key, [:version], fn row, state ->
        %{state | value: row}
      end)

    state = receive_watch(%{watch: watch, value: nil})
    Process.delete(:source)
    send(owner, :stop)
    state = receive_watch(state)
    assert state.watch.id == nil
    Process.put(:source, {self(), replacement})
    state = receive_watch(state)
    assert state.value == :reload
    state = receive_watch(state)
    {:ok, _} = EntiaDB.write(replacement, [{:put, key, %{"version" => 7}}])
    assert receive_watch(state).value == %{"version" => 7}
    Watch.close(state.watch)
  end

  test "a zero-arity callback updates a protected table in its owner only after commit", ctx do
    %{key: key, db: db} = ctx
    table = :ets.new(:sector, [:protected])

    watch =
      EntiaDB.watch(db, key, [:version], fn ->
        {:ok, row} = EntiaDB.get(db, key)
        :ets.insert(table, {key, row, self()})
      end)

    state = receive_watch(%{watch: watch})
    assert :ets.lookup(table, key) == []
    assert {:error, _} = EntiaDB.write(db, [{:expect, key, 100}, {:put, key, %{"version" => 1}}])
    refute_receive {:delta, _, _, _}, 25
    {:ok, _} = EntiaDB.write(db, [{:put, key, %{"version" => 2}}])
    assert receive_watch(state) == state
    assert :ets.lookup(table, key) == [{key, %{"version" => 2}, self()}]
    Watch.close(watch)
    {:ok, _} = EntiaDB.write(db, [{:delete, key}])
    refute_receive {:delta, _, _, _}, 25
  end

  test "a callback receives selected fields, reloads after gaps and ignores old messages", ctx do
    %{key: key, db: db} = ctx

    watch =
      EntiaDB.watch(db, key, [:version], fn row, state ->
        %{state | seen: [row | state.seen]}
      end)

    state = receive_watch(%{watch: watch, seen: []})
    {:ok, _} = EntiaDB.write(db, [{:put, key, %{"version" => 4, "name" => "Alpha"}}])
    state = receive_watch(state)
    assert state.seen == [%{"version" => 4}]
    {:ok, _} = EntiaDB.write(db, [{:patch, key, %{"version" => 5}}])
    state = receive_watch(state)
    assert hd(state.seen) == %{"version" => 5}
    state = Watch.handle({:resync_required, watch.id}, state)
    assert state.watch.id != watch.id
    assert hd(state.seen) == :reload
    assert state == Watch.handle({:delta, watch.id, 100, []}, state)
    state = receive_watch(state)
    {:ok, _} = EntiaDB.write(db, [{:delete, key}])
    assert [:reload, :reload | _] = receive_watch(state).seen
    Watch.close(state.watch)
  end
end
