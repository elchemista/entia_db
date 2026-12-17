# EntiaDB

**An embedded database for Elixir actors.**

Send a command to `{:actor, :asteroid, 42}` while no worker is running.
Start a worker when the command is due. It can subtract ore, queue a reply
to the ship and acknowledge the request **in one commit**. If the worker
dies before that commit, another process can pick up the request.

An **actor** has a stable address, state and a mailbox. A **worker** is the
Elixir process that temporarily claims it. One process can serve many
actors. An idle actor needs no PID of its own.

[Run the example](#an-actor-in-action) · [12 actor recipes](#actor-recipes) ·
[Benchmarks](#benchmarks) · [Guide](docs/guide.md) · [EAL syntax](docs/actions.md#p0-syntax)

## Installation

From a checkout of `master`, run `mix deps.get` and `iex -S mix`.
For a Mix application, add `{:entia_db, github: "elchemista/entia_db", branch: "master"}`
to `deps/0`. Building the Rust engine requires Elixir 1.17+ (1.x),
compatible OTP, Rust 1.91+, Cargo and a native linker.

## An actor in action

Two ships share an asteroid with **10 units of ore**. Ship 7 takes 4,
then ship 8 takes the last 6. We will restart the database mid-delivery
and watch the asteroid disappear from the map when it runs out.

Run the Elixir blocks in order in one IEx session. The pattern matches
check each result.

### 1. Give each actor an address

```elixir
alias EntiaDB, as: DB
alias EntiaDB.{Cache, World}

path = Path.join(System.tmp_dir!(), "mine-#{System.system_time(:nanosecond)}.redb")
{:ok, db} = DB.open(path, wal: true)

{:ok, _, _} = DB.execute(db, """
DEFINE WORLD space BY galaxy FOR ship, rock SPATIAL USING x, y CELL 32 END
DEFINE ACTOR ship STATE ship END
DEFINE ACTOR asteroid STATE rock EPHEMERAL UNTIL EVENT "depleted" BY rock_id END
""")

scout = {:actor, :ship, 7}
hauler = {:actor, :ship, 8}
asteroid = {:actor, :asteroid, 42}

{:ok, _} = DB.write(db, [
  {:put, scout,    %{galaxy: 1, x: 4, y: 8, cargo: 0}},
  {:put, hauler,   %{galaxy: 1, x: 5, y: 8, cargo: 0}},
  {:put, asteroid, %{galaxy: 1, x: 6, y: 8, ore: 10}}
])

{:ok, %{"ore" => 10}} = DB.get(db, asteroid)
nil = DB.lease_owner(db, asteroid)
```

`STATE rock` maps the actor address to the object `rock(42)`.
`WORLD` indexes all three objects by galaxy and cell. `EPHEMERAL` ties the
asteroid's lifetime to a matching event. All three exist without workers.

### 2. Teach the actors to talk

```text
Ship 7  ── mine(4) ──▶  Asteroid 42  ── load(4) ──▶  Ship 7
cargo 0                  ore 10 → 6                  cargo 4
```

Define each command once per family in Entia Action Language (EAL).
`$self` is the receiving actor's state. EntiaDB supplies `$actor_key` from
its address. The remaining parameters come from the message.

```elixir
{:ok, _, _} = DB.on_message(db, {:actor, :ship}, :extract, """
SEND "mine" TO ACTOR asteroid($target) WITH ship_id = $actor_key, units = $units
""")

{:ok, _, _} = DB.on_message(db, {:actor, :asteroid}, :mine, """
ATOMIC
  REQUIRE $units > 0 AND $self.ore >= $units
  DECREASE $self.ore BY $units
  SEND "load" TO ACTOR ship($ship_id) WITH units = $units
END
""")

{:ok, _, _} = DB.on_message(db, {:actor, :ship}, :load, """
ATOMIC
  INCREASE $self.cargo BY $units
  RETURN $self.cargo
END
""")
```

### 3. Run a worker for one message

Each task claims one actor. The lease routes mail to the task and protects
the actor's state from competing writes. `DB.handle/1` runs the registered
handler and acknowledges the message in the same transaction.

```elixir
run_one = fn db, address ->
  Task.async(fn ->
    {:ok, lease} = DB.claim(db, address)

    try do
      receive do
        {:entia_db, %DB.Message{lease: ^lease} = message} -> DB.handle(message)
      after
        2_000 -> raise "No command for #{inspect(address)}"
      end
    after
      DB.release(lease)
    end
  end)
  |> Task.await()
end

{:ok, _, _} = DB.send(db, scout, :extract, %{target: 42, units: 4})
{:ok, _, _} = run_one.(db, scout)
{:ok, _, _} = run_one.(db, asteroid)

{:ok, %{"ore" => 6}} = DB.get(db, asteroid)
{:ok, %{"cargo" => 0}} = DB.get(db, scout)
{:ok, %{queued_messages: 1}} = DB.metrics(db)
```

### 4. Restart between the request and the reply

The asteroid has already deducted 4 ore. The reply is waiting in the
ship's mailbox. Close the database before the ship receives it.

```elixir
:ok = DB.close(db)
{:ok, db} = DB.open(path, wal: true)

{:ok, 4, _} = run_one.(db, scout)
{:ok, %{"cargo" => 4}} = DB.get(db, scout)
{:ok, %{queued_messages: 0}} = DB.metrics(db)
```

The new worker used the saved handler and pending reply. Each arrow is a
separate transaction. A crash before acknowledgment can cause redelivery.
Use idempotency keys for external effects such as payments.

### 5. Let a rule retire the asteroid

The second ship uses the same address. When the ore reaches zero, a rule
emits the event that ends this asteroid's lifetime. Watch the cell in a
compressed ETS cache as the last load leaves.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE RULE exhausted ON rock WHEN $self.ore = 0 DO
  EMIT "depleted" WITH rock_id = $self.id
END
""")

{:ok, galaxy} = DB.world(db, :space, 1)
cell = World.cell(galaxy, 6, 8)
{:ok, radar} = DB.cache(db, cell, compressed: true)
rock = DB.object(:rock, 42)
{:ok, %{"ore" => 6}} = Cache.get(radar, rock)

{:ok, _, _} = DB.send(db, hauler, :extract, %{target: 42, units: 6})
{:ok, _, _} = run_one.(db, hauler)
{:ok, _, _} = run_one.(db, asteroid)
{:ok, 6, _} = run_one.(db, hauler)

{:ok, _} = Cache.sync(radar)
:error = Cache.get(radar, rock)
{:error, %DB.Error{code: :not_found}} = DB.get(db, asteroid)
{:ok, %{"cargo" => 6}} = DB.get(db, hauler)
:ok = DB.unsubscribe(radar)
```

The ships now hold all 10 units. Expiration removed the rock from the
world, cleared its mailbox and invalidated its lease. The reply already
belongs to the hauler.

## Actor recipes

Keep the session from step 5 open. Expand any example or run them all
in order.

[Workers and mailboxes](#workers-and-mailboxes) ·
[Worlds and buffering](#worlds-movement-and-persistence) ·
[Time, rules and simulation](#time-rules-and-simulation) · [Clean up](#clean-up)

### Workers and mailboxes

<details>
<summary><b>Wake a ship only when a delayed command is due</b> · <code>on_ready</code></summary>

Register one callback for the ship family. Here it tells the caller which
address to run. In an OTP application, the callback can look up a worker
in a Registry or start one under a DynamicSupervisor.

```elixir
{:ok, _, _} = DB.on_message(db, {:actor, :ship}, :report, "RETURN $self.cargo")
manager = self()
{:ok, _} = DB.on_ready(db, :ship, &send(manager, {:ready, &1}))
{:ok, _, _} = DB.send(db, scout, :report, %{}, after: 100)

receive do
  {:ready, address} -> {:ok, 4, _} = run_one.(db, address)
after
  2_000 -> raise "Ship did not wake up"
end

:ok = DB.off_ready(db, :ship)
```

[Readiness signals](docs/guide.md#activating-idle-actors) may repeat.
The callback gets an address. Only the lease holder receives the command.
Register the callback again when you reopen the database.

</details>

<details>
<summary><b>Handle a command in Elixir and reply to a live PID</b> · <code>ack</code>, <code>pid</code></summary>

Use Elixir for custom logic. Save the result and acknowledge the message
together, then send a best-effort reply to the local caller.

```elixir
{:ok, _, _} = DB.send(db, scout, :scan, %{reply_to: DB.pid(self()), range: 8})
{:ok, lease} = DB.claim(db, scout)

receive do
  {:entia_db, %DB.Message{lease: ^lease, name: "scan"} = msg} ->
    %{"reply_to" => token, "range" => radius} = msg.payload
    area = round(:math.pi() * radius * radius)
    {:ok, _, _} = DB.ack(msg, update: %{area: area})
    with {:ok, pid} <- DB.decode_pid(token), do: send(pid, {:scanned, area})
after
  2_000 -> raise "Missing scan"
end

:ok = DB.release(lease)
receive do
  {:scanned, 201} -> :ok
after
  2_000 -> raise "Missing reply"
end
{:ok, %{"area" => 201}} = DB.get(db, scout)
```

A [PID reference](docs/guide.md#local-process-references) expires with
the process or application session. Use an actor address for replies that
must survive a restart.

</details>

<details>
<summary><b>Protect every drone in a carrier with one lease</b> · <code>OWNS GROUP</code>, <code>AGGREGATE</code></summary>

The carrier owns drones by `carrier_id`. EntiaDB maintains a battery
total for each carrier as drones recharge or transfer.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE GROUP hangar BY carrier_id FOR drone
DEFINE ACTOR carrier OWNS GROUP hangar END
DEFINE AGGREGATE energy SUM battery OVER GROUP hangar(*)
""")

drone = DB.object(:drone, 1)
{:ok, _} = DB.write(db, [
  {:put, drone, %{carrier_id: 3, battery: 20}},
  {:put, DB.object(:drone, 2), %{carrier_id: 3, battery: 30}}
])

{:ok, 50} = DB.aggregate_value(db, :energy, 3)
{:ok, lease} = DB.claim(db, {:actor, :carrier, 3})
charge = [{:patch, drone, %{battery: 40}}]
{:error, %DB.Error{code: :lease_busy}} = DB.write(db, charge)
{:ok, _} = DB.write(lease, charge)
{:ok, 70} = DB.aggregate_value(db, :energy, 3)
:ok = DB.release(lease)
```

If both carriers hold leases, use `DB.write([from, to], ops)` for the
[transfer](docs/guide.md#actors-that-own-their-objects).

</details>

<details>
<summary><b>Hand unfinished work to another process</b> · <code>claim</code>, <code>release</code></summary>

The first worker receives an inspection request and gives up its lease
before acknowledging it. A new task can process the same request.

```elixir
{:ok, _, _} = DB.on_message(db, {:actor, :ship}, :inspect_hold, "RETURN $self.cargo")
{:ok, _, _} = DB.send(db, hauler, :inspect_hold)
{:ok, first} = DB.claim(db, hauler)

receive do
  {:entia_db, %DB.Message{lease: ^first, name: "inspect_hold"}} -> :ok
after
  2_000 -> raise "Missing inspection"
end

:ok = DB.release(first)
{:ok, 6, _} = run_one.(db, hauler)
```

The same redelivery mechanism applies when the owner dies or the lease
expires. A failed `REQUIRE` also leaves the command pending. Decide whether
to retry it or explicitly acknowledge a rejection.

</details>

### Worlds, movement and persistence

<details>
<summary><b>Watch ships enter one map cell</b> · <code>WORLD</code>, <code>subscribe</code></summary>

A cell is scoped to one galaxy. The observer asks for two fields of ships
in the destination cell. Moving the scout updates membership automatically.

```elixir
destination = World.cell(galaxy, 40, 8)
{:ok, sub} = DB.subscribe(db, World.of_type(destination, :ship), fields: [:x, :y])
id = sub.id

receive do
  {:snapshot, ^id, _, []} -> :ok
after
  2_000 -> raise "Missing snapshot"
end

{:ok, rev} = DB.write(db, [{:patch, scout, %{x: 40}}])
receive do
  {:delta, ^id, ^rev, [{:enter, {:object, "ship", 7}, %{"x" => 40, "y" => 8}}]} -> :ok
after
  2_000 -> raise "Missing arrival"
end
:ok = DB.unsubscribe(sub)
```

Use [replay](docs/guide.md#resume-from-a-snapshot) to catch up from a
retained revision. Rebuild the snapshot if the cursor is too old.

</details>

<details>
<summary><b>Give a coordinator a view of the galaxy</b> · <code>MEMBERS GROUP</code></summary>

The coordinator can discover every member. Each ship keeps its own
write authority.

```elixir
{:ok, _, _} = DB.execute(db, "DEFINE ACTOR control MEMBERS GROUP space END")
{:ok, ships} = DB.actor_members(db, {:actor, :control, 1})
[{:object, "ship", 7}, {:object, "ship", 8}] = Enum.sort(ships)
{:ok, {:actor, "ship", 7}} = DB.owner(db, DB.object(:ship, 7))
```

</details>

<details>
<summary><b>Buffer moving probes and keep trades durable</b> · <code>PERSIST BUFFERED</code>, <code>WAL</code></summary>

The survey world publishes movements in RAM. Probe mail follows the
same policy. An explicit type declaration keeps trades durable.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE WORLD survey BY zone FOR probe, trade
  SPATIAL USING x, y CELL 32
  PERSIST BUFFERED 50 MS
END
DEFINE ACTOR explorer STATE probe END
DEFINE TYPE trade PERSIST DURABLE
""")

probe = {:actor, :explorer, 9}
{:ok, _} = DB.write(db, [
  {:put, probe, %{zone: 1, x: 10, y: 8}},
  {:send, probe, :sample, %{}, after: 60_000}
])
{:ok, {:buffered, 50}} = DB.persistence(db, DB.object(:probe, 9))
{:ok, %{"x" => 10}} = DB.get(db, probe)

trade = DB.object(:trade, 1)
{:ok, _} = DB.write(db, [{:put, trade, %{zone: 1, price: 40}}])
{:ok, :durable} = DB.persistence(db, trade)
{:ok, _, _} = DB.flush(db)
```

**Buffered** publishes in RAM immediately. The 50 ms interval is a flush
target. A crash can lose pending writes. A durable commit includes earlier
pending changes. The default atomic mode applies the strongest policy
across a transaction.

**Durable** waits for disk sync. With `wal: true`, the engine appends to
the write-ahead log and OTP checkpoints it to redb at 4 MiB by default.
`DB.flush/1` forces both steps. Keep the `.wal` file with the database.
See [recovery and tuning](docs/guide.md#world-persistence-and-the-write-ahead-log).

</details>

### Time, rules and simulation

<details>
<summary><b>Recharge a shield while the ship is offline</b> · <code>temporal</code></summary>

Store a rate and a cap. Reads catch up from elapsed time. Backdate the
start by a minute to see the result immediately.

```elixir
{:ok, _, _} = DB.temporal(db, scout, :shield,
  initial: 10, rate: 2, unit: :second, max: 100,
  start_at: System.system_time(:millisecond) - 60_000
)
{:ok, %{"shield" => 100}} = DB.get(db, scout)
```

[Observed clocks](docs/guide.md#time-dependent-fields-and-expiration)
share a timer so subscribers can see changes without polling.

</details>

<details>
<summary><b>Expire a field on an event and an actor on a deadline</b> · <code>temporary</code>, <code>EPHEMERAL</code></summary>

A targeting lock lasts until a particular fight ends. A distress beacon
expires independently after two minutes.

```elixir
{:ok, _, _} = DB.temporary(db, scout, :locked, true, until: {:event, :truce, :fight, 21})
{:ok, %{"locked" => true}} = DB.get(db, scout)
{:ok, _} = DB.emit(db, :truce, fight: 21)
{:ok, fields} = DB.get(db, scout)
false = Map.has_key?(fields, "locked")

{:ok, _, _} = DB.execute(db, "DEFINE ACTOR sos STATE beacon EPHEMERAL 2 MINUTES END")
{:ok, _} = DB.write(db, [{:put, {:actor, :sos, 7}, %{channel: 3}}])
```

</details>

<details>
<summary><b>Plan a docking action and cancel it by key</b> · <code>schedule</code></summary>

Use a [scheduled action](docs/guide.md#scheduled-actions) when the engine
can finish the job itself. Use delayed mail when a worker must decide.

```elixir
{:ok, _, _} = DB.define_action(db, :dock, ~s|SET $self.status TO "docked"|)
{:ok, _} = DB.schedule(db, :dock, DB.object(:ship, 8), after: 60_000, key: "dock:8")
{:ok, _} = DB.cancel_schedule(db, "dock:8")
```

</details>

<details>
<summary><b>Preview a market rule and reject an oversell</b> · <code>RULE</code>, <code>SIMULATE</code></summary>

A purchase reserves stock automatically. The simulation shows the rule
that would fire. The real transaction checks the stock again.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE RULE reserve ON purchase CREATE DO
  REQUIRE $self.units > 0 AND item($self.sku).stock >= $self.units
  DECREASE item($self.sku).stock BY $self.units
END
""")

{:ok, _, _} = DB.execute(db, "CREATE item(5) WITH stock = 12")
buy = "CREATE purchase(1) WITH sku = 5, units = 8"
{:ok, %{fired: [%{rule: "reserve"}]}, _} = DB.execute(db, "SIMULATE " <> buy)
{:ok, 12, _} = DB.execute(db, "RETURN item(5).stock")
{:ok, _, _} = DB.execute(db, buy)
{:error, %DB.Error{code: :requirement_failed}} =
  DB.execute(db, "CREATE purchase(2) WITH sku = 5, units = 8")
{:ok, 4, _} = DB.execute(db, "RETURN item(5).stock")
```

</details>

<details>
<summary><b>Let an agent test a plan on an isolated copy</b> · <code>fork</code></summary>

A [fork](docs/guide.md#try-actions-on-a-fork) copies the current state
and catalog into RAM. Run multiple steps, inspect the outcome and discard
the copy. Plan enough memory for the copy.

```elixir
{:ok, trial} = DB.fork(db)
{:ok, _} = DB.write(trial, [{:patch, hauler, %{cargo: 0}}])
{:ok, %{"cargo" => 0}} = DB.get(trial, hauler)
{:ok, %{"cargo" => 6}} = DB.get(db, hauler)
:ok = DB.close(trial)
```

</details>

## Clean up

Remove the two temporary files created by the walkthrough.

```elixir
:ok = DB.close(db)
File.rm!(path)
File.rm!(path <> ".wal")
```

## Benchmarks

**50,000 actors, 500 moves, one subscriber.** Each move crosses a cell
boundary and queues a delayed command in the same write. The timer starts
at `DB.write/2` and stops when the subscriber receives the matching delta.

| Persistence | Median | p99 | Final flush for the run |
| --- | ---: | ---: | ---: |
| Durable · direct redb | 2,076 µs | 3,673 µs | 0.01 ms |
| Durable · WAL | 1,896 µs | 2,584 µs | 22.67 ms |
| Buffered 50 ms · direct redb | 28 µs | 363 µs | 11.33 ms |
| Buffered 50 ms · WAL | 33 µs | 281 µs | 20.14 ms |

**What the numbers mean.** Durable timings include disk sync. Buffered
timings measure visibility in RAM. A crash can lose changes awaiting flush.
The last column times one explicit `DB.flush/1` after all 500 moves,
including the WAL checkpoint where applicable.

- [Spatial lookup](bench/world.exs) took **13 µs median** to list 64 object
  IDs in a cell across 5,000 queries on 10 worlds with 50,000 objects total.
- [Actor reads](bench/actors.exs) took **0.76 µs per read** on an in-memory
  fork of 4,096 ships (median of five averages, 20,000 reads each).

These figures come from one local run per script at `0d7a259` on an Intel
Core Ultra 5 125H with NVMe/ext4, Elixir 1.20.4 and OTP 29. The
[move benchmark](bench/wal.exs) uses one sequential writer on a single node.

```sh
MIX_ENV=test mix run bench/wal.exs
MIX_ENV=test mix run bench/world.exs
MIX_ENV=test mix run bench/actors.exs
```

## Running EntiaDB

EntiaDB runs on **one Elixir node**. The Rust engine maintains the working
set in RAM. Size memory for your objects, indexes, subscriptions and any
ETS copies. The default uses durable redb writes. WAL is opt-in. Replication,
network access and authorization are application concerns.

- **Persistence** · [World defaults and WAL](docs/guide.md#world-persistence-and-the-write-ahead-log) · [Group commit](docs/guide.md#group-commit) · [Backups and restore](docs/guide.md#backup-and-restore)
- **Data modeling** · [Schemas and indexes](docs/guide.md#fields-schemas-and-indexes) · [Relationships](docs/guide.md#follow-a-relation-in-a-view) · [Rules](docs/rules.md)
- **Operations** · [Diagnostics](docs/guide.md#performance-diagnostics) · [Backpressure](docs/guide.md#delivery-and-back-pressure) · [Errors and limits](docs/guide.md#errors-and-limits)
- **Development** · [Elixir API](lib/entia_db.ex) · [Build and test](docs/guide.md#development) · [Changelog](CHANGELOG.md)

> [!WARNING]
> Opening a v1 database upgrades its format and removes its old disk replay
> log. Back up the closed database before opening it with this version.
