defmodule EntiaDB.CrashTest do
  # Un processo BEAM separato scrive in concorrenza e viene ucciso con
  # `kill -9` in momenti diversi: durante la preparazione dei lotti, durante
  # l'fsync, durante la pubblicazione. Alla riapertura ogni scrittura
  # confermata durevole deve esserci e nessun commit atomico può comparire a
  # metà. `mix test --only crash`.
  use ExUnit.Case, async: false
  alias EntiaDB, as: DB

  @moduletag :crash
  @moduletag :tmp_dir
  @moduletag timeout: 300_000

  @child ~S"""
  [path, policy, atomic, wal] = System.argv()
  {:ok, _} = Application.ensure_all_started(:entia_db)
  {:ok, db} = EntiaDB.open(path, wal: if(wal == "true", do: 8192, else: false))

  plan =
    case policy do
      "durable" -> "DEFINE TYPE a PERSIST DURABLE; DEFINE TYPE b PERSIST DURABLE"
      "buffered" -> "DEFINE TYPE a PERSIST BUFFERED 20 MS; DEFINE TYPE b PERSIST BUFFERED 20 MS"
      "memory" -> "DEFINE TYPE a PERSIST MEMORY; DEFINE TYPE b PERSIST MEMORY"
      # Un tipo durevole e uno buffered nello stesso commit.
      "mixed" -> "DEFINE TYPE a PERSIST DURABLE; DEFINE TYPE b PERSIST BUFFERED 20 MS"
    end

  {:ok, _, _} = EntiaDB.execute(db, plan)
  IO.puts("ready")
  atomic = atomic == "strongest"

  for w <- 1..16 do
    spawn(fn ->
      Stream.iterate(0, &(&1 + 1))
      |> Enum.each(fn k ->
        i = w * 1_000_000 + k
        ops = [{:put, EntiaDB.object(:a, i), %{"i" => i}}, {:put, EntiaDB.object(:b, i), %{"i" => i}}]
        {:ok, rev} = EntiaDB.write(db, ops, atomic: atomic)
        IO.puts("ack #{i} #{rev}")
      end)
    end)
  end

  Process.sleep(:infinity)
  """

  @migration_child ~S"""
  [path, dir, wal] = System.argv()
  {:ok, _} = Application.ensure_all_started(:entia_db)
  {:ok, db} = EntiaDB.open(path, wal: wal == "true")
  {:ok, _} = EntiaDB.write(db, [{:patch, EntiaDB.object(:player, 2), %{hp: 21}}])
  {:ok, 2, _} = EntiaDB.Migrator.run(db, dir)
  IO.puts("ready")
  Process.sleep(:infinity)
  """

  defp start_child(dir, source, args) do
    script = Path.join(dir, "child.exs")
    File.write!(script, source)
    elixir = System.find_executable("elixir")

    paths =
      Enum.flat_map(
        Path.wildcard(Path.join(Mix.Project.build_path(), "lib/*/ebin")),
        &["-pa", &1]
      )

    port =
      Port.open({:spawn_executable, elixir}, [
        :binary,
        :exit_status,
        {:line, 256},
        args: paths ++ [script | args]
      ])

    {:os_pid, os_pid} = Port.info(port, :os_pid)
    :ready = wait_ready(port)
    {port, os_pid}
  end

  defp run_and_kill(dir, policy, atomic, after_ms, wal \\ false) do
    path = Path.join(dir, "crash.redb")
    {port, os_pid} = start_child(dir, @child, [path, policy, atomic, to_string(wal)])
    deadline = System.monotonic_time(:millisecond) + after_ms
    acked = collect(port, deadline, [])
    {_, 0} = System.cmd("kill", ["-9", Integer.to_string(os_pid)])
    # Le righe già scritte prima del kill sono conferme valide.
    acked = drain(port, acked)
    {path, acked}
  end

  defp wait_ready(port) do
    receive do
      {^port, {:data, {:eol, "ready"}}} -> :ready
      {^port, {:data, _}} -> wait_ready(port)
      {^port, {:exit_status, s}} -> flunk("child exited with #{s}")
    after
      30_000 -> flunk("child not ready")
    end
  end

  defp collect(port, deadline, acc) do
    left = deadline - System.monotonic_time(:millisecond)

    if left <= 0 do
      acc
    else
      receive do
        {^port, {:data, {:eol, "ack " <> rest}}} -> collect(port, deadline, [parse(rest) | acc])
        {^port, {:data, _}} -> collect(port, deadline, acc)
      after
        left -> acc
      end
    end
  end

  defp drain(port, acc) do
    receive do
      {^port, {:data, {:eol, "ack " <> rest}}} -> drain(port, [parse(rest) | acc])
      {^port, {:data, _}} -> drain(port, acc)
      {^port, {:exit_status, _}} -> acc
    after
      5_000 -> acc
    end
  end

  defp parse(rest) do
    [i, rev] = String.split(rest)
    {String.to_integer(i), String.to_integer(rev)}
  end

  defp reopen(path) do
    {:ok, db} = DB.open(path)
    on_exit(fn -> DB.close(db) end)
    db
  end

  defp ids(db, type) do
    {:ok, rows, _} = DB.scan(db, type)
    MapSet.new(rows, fn {_, _, %{"i" => i}} -> i end)
  end

  for wal <- [false, true] do
    @tag :migration_crash
    test "a confirmed migration survives SIGKILL before close, wal=#{wal}", %{tmp_dir: dir} do
      path = Path.join(dir, "upgrade.redb")
      migrations = Path.join(dir, "migrations")
      File.mkdir_p!(migrations)
      backup = Path.join(__DIR__, "fixtures/b8e0438.redb.gz")
      {:ok, db} = DB.restore(backup, path)
      :ok = DB.close(db)

      File.write!(
        Path.join(migrations, "20261224090000_magic.exs"),
        "add_fields :player, mana: {:integer, 100}"
      )

      File.write!(
        Path.join(migrations, "20261224090100_ship.exs"),
        "add_fields :ship, title: {:string, nil}"
      )

      {port, os_pid} =
        start_child(dir, @migration_child, [path, migrations, to_string(unquote(wal))])

      {_, 0} = System.cmd("kill", ["-9", Integer.to_string(os_pid)])
      assert_receive {^port, {:exit_status, _}}, 5_000
      recovered = reopen(path)
      assert {:ok, 0, 6} = DB.Migrator.run(recovered, migrations)
      assert {:ok, %{"name" => "Aurora", "title" => nil}} = DB.get(recovered, {:actor, :pilot, 7})
      assert {:ok, [{1, 4, first}, {2, 5, second}], 6} = DB.scan(recovered, :player)
      assert first == %{"hp" => 10, "mana" => 100, "team" => "red", "payload" => <<0, 255, 1>>}
      assert second == %{"hp" => 21, "mana" => 100, "team" => "blue", "extra" => true}
    end
  end

  # Punti diversi del ciclo: appena partiti, a regime, con lotti grandi.
  @delays [40, 150, 400, 900]

  for policy <- ["durable", "mixed"], atomic <- ["strongest", "relaxed"], delay <- @delays do
    test "#{policy} #{atomic}: kill -9 dopo #{delay} ms", %{tmp_dir: dir} do
      {path, acked} = run_and_kill(dir, unquote(policy), unquote(atomic), unquote(delay))
      assert acked != [], "no write acknowledged before the kill"
      db = reopen(path)
      a = ids(db, "a")
      b = ids(db, "b")
      {:ok, %{revision: revision}} = DB.info(db)

      # Ogni conferma della parte durevole è su disco.
      for {i, _} <- acked, do: assert(MapSet.member?(a, i), "acked #{i} lost")
      assert revision >= acked |> Enum.map(&elem(&1, 1)) |> Enum.max()

      case {unquote(policy), unquote(atomic)} do
        # Tutto durevole o policy più forte: il commit compare intero.
        {"durable", _} -> assert a == b
        {"mixed", "strongest"} -> assert a == b
        # RELAXED: la parte buffered può mancare, mai il contrario.
        {"mixed", "relaxed"} -> assert MapSet.subset?(b, a)
      end
    end
  end

  for policy <- ["durable", "mixed", "buffered"] do
    test "WAL #{policy} keeps whole batches across SIGKILL and checkpoints", %{tmp_dir: dir} do
      {path, acked} = run_and_kill(dir, unquote(policy), "strongest", 400, true)
      assert acked != []
      assert File.exists?(path <> ".wal")
      db = reopen(path)
      a = ids(db, "a")
      assert a == ids(db, "b")
      {:ok, %{revision: revision}} = DB.info(db)
      assert revision >= acked |> Enum.map(&elem(&1, 1)) |> Enum.max()

      if unquote(policy) != "buffered" do
        for {i, _} <- acked, do: assert(MapSet.member?(a, i), "acked #{i} lost")
      end
    end
  end

  for delay <- @delays do
    test "buffered: kill -9 dopo #{delay} ms non lascia commit a metà", %{tmp_dir: dir} do
      {path, acked} = run_and_kill(dir, "buffered", "strongest", unquote(delay))
      assert acked != []
      db = reopen(path)
      assert ids(db, "a") == ids(db, "b")
    end
  end

  test "memory: dopo kill -9 nulla resta su disco", %{tmp_dir: dir} do
    {path, acked} = run_and_kill(dir, "memory", "strongest", 200)
    assert acked != []
    db = reopen(path)
    assert ids(db, "a") == MapSet.new()
    assert ids(db, "b") == MapSet.new()
  end
end
