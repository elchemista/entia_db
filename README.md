# EntiaDB

[![CI](https://github.com/elchemista/entia_db/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/elchemista/entia_db/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![Elixir: 1.17+](https://img.shields.io/badge/Elixir-1.17%2B-4B275F?logo=elixir)](mix.exs)
[![Rust: 1.91+](https://img.shields.io/badge/Rust-1.91%2B-B7410E?logo=rust)](native/Cargo.toml)
[![Credo: strict](https://img.shields.io/badge/Credo-strict-4B275F)](docs/guide.md#development)
[![Dialyzer: type analysis](https://img.shields.io/badge/Dialyzer-type%20analysis-4B275F)](docs/guide.md#development)

![Glowing actor nodes linked to a copper database core on a spatial grid](docs/assets/entia-db-banner.webp)

**EntiaDB is a high-performance embedded actor database for Elixir,
built for multiplayer games and AI agents.** A Rust engine manages
transactions, in-memory state and spatial indexes. Elixir/OTP handles
message delivery and scheduling.

With **Entia Action Language (EAL)** an agent can discover the available
actions, page through objects, simulate a decision and check what changed
before committing it. A fork lets it keep experimenting across calls.

[Queries and pagination](#queries-and-pagination) ·
[Catalog for agents](#catalog-for-agents) ·
[Simulate and commit](#simulate-and-commit) ·
[Named forks](#named-forks) ·
[Actor walkthrough](#exchange-messages-between-actors) ·
[EAL reference for agents](llms.txt) · [Repository instructions](AGENTS.md)

In a [50,000-actor benchmark](#benchmarks), the median time from a move
to its notification was **33 µs** with buffered writes and **1.90 ms**
with durable writes. Both modes used the write-ahead log (WAL).

## Install from GitHub

Add this dependency to `deps/0` in `mix.exs`.

```elixir
{:entia_db, github: "elchemista/entia_db", branch: "master"}
```

Run `mix deps.get`, then `iex -S mix`. The [native build](docs/guide.md#installation)
requires Rust and Cargo.

## An actor in action

```elixir
alias EntiaDB, as: DB
alias EntiaDB.World

{:ok, db} = DB.open("data/arena.redb", wal: true)

{:ok, _, _} = DB.execute(db, """
DEFINE WORLD arena BY match_id FOR player
  SPATIAL USING x, y CELL 32
  PERSIST BUFFERED 50 MS
END
DEFINE ACTOR player STATE player END
""")

player = {:actor, :player, 7}
{:ok, _} = DB.write(db, [{:put, player, %{match_id: 1, x: 4, y: 8}}])
{:ok, %{"x" => 4, "y" => 8}} = DB.get(db, player)
```

`BUFFERED 50 MS` makes changes visible in RAM immediately. A crash can
lose writes awaiting flush. Use `DURABLE` for changes that must survive
a restart.

## Let an AI agent try a move

`DB.fork/1` creates an isolated copy of the database in RAM. The agent can
test a move and inspect the destination cell while the live player stays
in place.

```elixir
{:ok, arena} = DB.world(db, :arena, 1)
destination = World.cell(arena, 40, 8)
{:ok, trial} = DB.fork(db)

{:ok, _} = DB.write(trial, [{:patch, player, %{x: 40}}])
{:ok, [{:object, "player", 7}]} = DB.members(trial, destination)
{:ok, []} = DB.members(db, destination)

:ok = DB.close(trial)
:ok = DB.close(db)
```

## Queries and pagination

Run these examples through [Named forks](#named-forks) in one IEx session.
Start a temporary task queue and index tasks by state and priority.
`UPSERT` creates a missing object or updates the supplied fields on an
existing one.

```elixir
alias EntiaDB, as: DB

path = Path.join(System.tmp_dir!(), "tasks-#{System.system_time(:nanosecond)}.redb")
{:ok, db} = DB.open(path)
{:ok, :ok, _} = DB.index(db, :task, [:state, :priority])
{:ok, nil, _} = DB.execute(db, """
ATOMIC
  UPSERT task(1) WITH state = "open", priority = 10
  UPSERT task(2) WITH state = "open", priority = 30
  UPSERT task(3) WITH state = "open", priority = 20
END
""")

query = "GET task WHERE state = $state ORDER BY priority DESC FIELDS priority"
params = %{state: "open"}
{:ok, [%{"id" => 2, "priority" => 30}], _} = DB.execute(db, query <> " LIMIT 1", params)
total = "RETURN SUM task.priority WHERE state = $state AND priority > 0"
{:ok, 60, _} = DB.execute(db, total, params)
```

Use `LIMIT` for a single list. To continue from the last row, pass the
token from the first page as `$next`.

```text
GET task WHERE state = $state ORDER BY priority DESC PAGE 2
GET task WHERE state = $state ORDER BY priority DESC PAGE 2 AFTER $next
```

`DB.page` and `DB.stream` add those clauses to a `GET` query. Leave
`LIMIT`, `PAGE` and `AFTER` out of the query you pass to them.

```elixir
{:ok, %{rows: first, next: next}} = DB.page(db, query, params, size: 2)
[2, 3] = Enum.map(first, & &1["id"])
{:ok, %{rows: [%{"id" => 1}], next: nil}} = DB.page(db, query, params, size: 2, after: next)

[2, 3, 1] = db |> DB.stream(query, params, size: 2) |> Enum.map(& &1["id"])
```

Stop at `next: nil`. Reuse the token with the same filter, parameters and
order. Page sizes range from 1 to 4,096. Each page reads current data, so
page a fork if sort keys can change during an export. Ecto schemas can use
[`EntiaDB.Ecto.page/5` and `stream/5`](docs/guide.md#query-objects-with-eal).

The index above lets each page resume at the previous sort key and ID.
If you get `:index_required`, add a [suitable index](docs/actions.md#queries)
or explicitly allow a full scan with `SCAN`. A scan may sort the entire
result on each page. Long reads yield to writers.

## Catalog for agents

Give agents the [EAL reference](llms.txt) and let them ask the database
what it supports. Here a registered action emits a typed event. A rule
claims the task, and a description explains the worker's role. Each
declared event checks its payload. Enable [`DEFINE EVENTS STRICT`](docs/actions.md#declare-events)
to reject undeclared events too.

```elixir
{:ok, :ok, _} = DB.execute(db, "DEFINE EVENT task_taken WITH id integer, worker_id integer")
{:ok, :ok, _} = DB.execute(db, """
DEFINE RULE assign ON EVENT "task_taken" DO
  REQUIRE task($event.id).state = "open"
  UPDATE task($event.id) SET state = "taken", worker_id = $event.worker_id
END
""")
{:ok, :ok, _} = DB.execute(db, """
DEFINE ACTION queue.take AS EMIT "task_taken" WITH id = $id, worker_id = $worker
""")
{:ok, :ok, _} = DB.execute(db, """
DESCRIBE ACTOR worker "Processes tasks"
  RELATION handles MANY task BY worker_id
  ON task_taken EFFECT "claims an open task"
END
""")

for command <- ["SHOW TYPES", "SHOW ACTIONS", "SHOW ACTOR worker", "TRACE task_taken"] do
  {:ok, text, _} = DB.execute(db, command)
  IO.puts(text)
end
```

[`SHOW` and `TRACE`](docs/actions.md#describe-actors-and-follow-events)
return text. Try `SHOW task PAGE 2` for a guided search or `SHOW RULES` to
inspect the actual behavior. Descriptions only document it. For a smaller
set of commands, expose a [service dictionary](docs/guide.md#service-dictionaries)
and enforce permissions in your application.

## Simulate and commit

Check generated EAL offline. Then try a sequence where each step sees
earlier changes, including rules. The live task stays open.

```elixir
take = "EXECUTE queue.take WITH id = $id, worker = $worker"
args = %{id: 2, worker: 7}
:ok = DB.check_syntax(take)
:ok = DB.validate(take)
{:ok, %{params: %{"id" => :value, "worker" => :value}}, _} =
  DB.execute(db, "VALIDATE EXECUTE queue.take")

{:ok, sim, _} = DB.execute(db, """
SIMULATE DO
  EXECUTE queue.take WITH id = $id, worker = $worker
  UPDATE task SCAN WHERE state = "open" SET priority = priority + 1
  RETURN COUNT task SCAN WHERE state = "open"
END
""", args)
[%{fired: [%{rule: "assign"}]}, _, %{result: 2}] = sim.steps
{:ok, "open", _} = DB.execute(db, "RETURN task(2).state")
```

For **one transaction**, `SIMULATE` or `DB.explain/3` also returns a
`basis`. Inspect the proposed changes, then commit just the claim if
the state it read is still current.

```elixir
{:ok, preview} = DB.explain(db, take, args)
[%{fields: %{"state" => {"open", "taken"}}}] = preview.changes
{:ok, nil, _} = DB.execute(db, take, args, expect: preview.basis)
```

On `:stale_simulation`, preview again and reconsider the decision.
[`SIMULATE DO`](docs/actions.md#try-several-steps) reports each step's
changes, events, rules, messages and schedules. It discards the whole
sequence and has no shared commit token.

## Named forks

Keep a trial across calls. Delete the claimed task in the fork and compare
the two queues.

```elixir
{:ok, :ok, _} = DB.execute(db, "FORK trial")
{:ok, nil, _} = DB.execute(db, ~s|IN FORK trial DELETE task SCAN WHERE state = "taken"|)
{:ok, 2, _} = DB.execute(db, "IN FORK trial RETURN COUNT task SCAN")
{:ok, 3, _} = DB.execute(db, "RETURN COUNT task SCAN")
{:ok, :ok, _} = DB.execute(db, "DROP FORK trial")
:ok = DB.close(db)
File.rm!(path)
```

`SHOW FORKS` lists copies. `FORK trial PERSIST` keeps a copy across
restarts, excluding `MEMORY` objects. `DROP FORK` deletes the saved copy.
[`IN FORK trial DO … END`](docs/actions.md#work-on-a-fork) commits each
step separately in the fork. Use `IN FORK trial ATOMIC … END` for all
or nothing. Changes never flow back to the original automatically.

## Exchange messages between actors

Run the next five examples in one IEx session. Two orders request stock
from the same inventory actor. Restart the database between the reservation
and its confirmation.

### 1. Give each actor an address

```elixir
alias EntiaDB, as: DB
alias EntiaDB.{Cache, World}

path = Path.join(System.tmp_dir!(), "store-#{System.system_time(:nanosecond)}.redb")
{:ok, db} = DB.open(path, wal: true)

{:ok, _, _} = DB.execute(db, """
DEFINE WORLD shop BY store_id FOR order, product END
DEFINE ACTOR order STATE order END
DEFINE ACTOR inventory STATE product END
""")

order_a = {:actor, :order, 7}
order_b = {:actor, :order, 8}
stock = {:actor, :inventory, 42}

{:ok, _} = DB.write(db, [
  {:put, order_a, %{store_id: 1, sku: 42, units: 4, status: "new"}},
  {:put, order_b, %{store_id: 1, sku: 42, units: 6, status: "new"}},
  {:put, stock, %{store_id: 1, name: "Notebook", available: 10}}
])

{:ok, %{"available" => 10}} = DB.get(db, stock)
nil = DB.lease_owner(db, stock)
```

`STATE product` means that the inventory actor for product 42 reads and
writes `product(42)`. `WORLD shop BY store_id` groups orders and products
by store. All three actors exist before a worker starts.

### 2. Teach the actors to talk

```text
Order 7  ── reserve 4 ──▶  Inventory 42  ── confirm ──▶  Order 7
pending                     10 → 6 available             confirmed
```

Define each command once per family in Entia Action Language (EAL).
`$self` is the receiving actor's state. EntiaDB supplies `$actor_key`
from its address. The remaining parameters come from the message.

```elixir
{:ok, _, _} = DB.on_message(db, {:actor, :order}, :submit, """
ATOMIC
  REQUIRE $self.status = "new"
  SET $self.status TO "pending"
  SEND "reserve" TO ACTOR inventory($self.sku) WITH order_id = $actor_key, units = $self.units
END
""")

{:ok, _, _} = DB.on_message(db, {:actor, :inventory}, :reserve, """
ATOMIC
  REQUIRE $units > 0 AND $self.available >= $units
  DECREASE $self.available BY $units
  SEND "confirm" TO ACTOR order($order_id)
END
""")

{:ok, _, _} = DB.on_message(db, {:actor, :order}, :confirm, """
ATOMIC
  REQUIRE $self.status = "pending"
  SET $self.status TO "confirmed"
  RETURN $self.status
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

{:ok, _, _} = DB.send(db, order_a, :submit)
{:ok, _, _} = run_one.(db, order_a)
{:ok, _, _} = run_one.(db, stock)

{:ok, %{"available" => 6}} = DB.get(db, stock)
{:ok, %{"status" => "pending"}} = DB.get(db, order_a)
{:ok, %{queued_messages: 1}} = DB.metrics(db)
```

Each worker processes one command. If the stock check fails, the inventory
stays unchanged and the request remains pending. In a store you could
handle that case by sending a rejection or waiting for a restock.

### 4. Restart between the request and the reply

The warehouse has reserved 4 notebooks. Close the database while the
confirmation is still in the order's mailbox.

```elixir
:ok = DB.close(db)
{:ok, db} = DB.open(path, wal: true)

{:ok, "confirmed", _} = run_one.(db, order_a)
{:ok, %{"available" => 6}} = DB.get(db, stock)
{:ok, %{queued_messages: 0}} = DB.metrics(db)
```

The new worker used the saved handler and pending confirmation. Each
handler commits separately. A crash before acknowledgment can cause
redelivery. Use idempotency keys for external effects such as payments.

### 5. Remove a sold-out offer automatically

The store advertises the notebooks until they sell out. Give the offer
its own temporary actor with the product number as its key. A rule emits
`sold_out` when stock reaches zero. The matching offer expires, and the
product record stays available for restocking.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE ACTOR promotion STATE offer EPHEMERAL UNTIL EVENT "sold_out" BY sku END
""")
{:ok, _, _} = DB.execute(db, """
DEFINE RULE sold_out ON product WHEN $self.available = 0 DO
  EMIT "sold_out" WITH sku = $self.id
END
""")

offer = {:actor, :promotion, 42}
{:ok, _} = DB.write(db, [{:put, offer, %{label: "20% off"}}])

{:ok, store} = DB.world(db, :shop, 1)
{:ok, catalog} = DB.cache(db, World.of_type(store, :product), compressed: true)
product = DB.object(:product, 42)
{:ok, %{"available" => 6}} = Cache.get(catalog, product)

{:ok, _, _} = DB.send(db, order_b, :submit)
{:ok, _, _} = run_one.(db, order_b)
{:ok, _, _} = run_one.(db, stock)
{:ok, "confirmed", _} = run_one.(db, order_b)

{:ok, _} = Cache.sync(catalog)
{:ok, %{"available" => 0}} = Cache.get(catalog, product)
{:error, %DB.Error{code: :not_found}} = DB.get(db, offer)
:ok = DB.unsubscribe(catalog)
```

Both orders are confirmed. The store's compressed ETS cache now shows
zero available notebooks. `Cache.sync/1` waits for the cache to catch up
before the last read.

## Actor recipes

Keep the session from step 5 open. Expand any example or run them all
in order.

[Workers and mailboxes](#workers-and-mailboxes) ·
[Worlds and buffering](#worlds-movement-and-persistence) ·
[Time, rules and simulation](#time-rules-and-simulation) · [Clean up](#clean-up)

### Workers and mailboxes

<details>
<summary><b>Wake an order when a status check is due</b> · <code>on_ready</code></summary>

Register one callback for the order family. Here it tells the caller which
address to run. In an OTP application, the callback can look up a worker
in a Registry or start one under a DynamicSupervisor.

```elixir
{:ok, _, _} = DB.on_message(db, {:actor, :order}, :report, "RETURN $self.status")
manager = self()
{:ok, _} = DB.on_ready(db, :order, &send(manager, {:ready, &1}))
{:ok, _, _} = DB.send(db, order_a, :report, %{}, after: 100)

receive do
  {:ready, address} -> {:ok, "confirmed", _} = run_one.(db, address)
after
  2_000 -> raise "Order did not wake up"
end

:ok = DB.off_ready(db, :order)
```

[Readiness signals](docs/guide.md#activating-idle-actors) may repeat.
The callback gets an address. Only the lease holder receives the command.
Register the callback again when you reopen the database.

</details>

<details>
<summary><b>Handle a command in Elixir and reply to a live PID</b> · <code>ack</code>, <code>pid</code></summary>

Calculate an order total in cents, save the result and acknowledge the
request together. Then send a best-effort reply to the local caller.

```elixir
{:ok, _, _} = DB.send(db, order_a, :quote, %{reply_to: DB.pid(self()), unit_cents: 250})
{:ok, lease} = DB.claim(db, order_a)

receive do
  {:entia_db, %DB.Message{lease: ^lease, name: "quote"} = msg} ->
    %{"reply_to" => token, "unit_cents" => price} = msg.payload
    {:ok, %{"units" => units}} = DB.get(db, order_a)
    total = units * price
    {:ok, _, _} = DB.ack(msg, update: %{total_cents: total})
    with {:ok, pid} <- DB.decode_pid(token), do: send(pid, {:quoted, total})
after
  2_000 -> raise "Missing quote request"
end

:ok = DB.release(lease)
receive do
  {:quoted, 1000} -> :ok
after
  2_000 -> raise "Missing reply"
end
{:ok, %{"total_cents" => 1000}} = DB.get(db, order_a)
```

A [PID reference](docs/guide.md#local-process-references) expires with
the process or application session. Use an actor address for replies that
must survive a restart.

</details>

<details>
<summary><b>Protect all storage bins in a warehouse with one lease</b> · <code>OWNS GROUP</code>, <code>AGGREGATE</code></summary>

The `warehouse_id` field determines which warehouse owns a bin. EntiaDB
updates the total quantity whenever a bin changes or moves.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE GROUP bins BY warehouse_id FOR bin
DEFINE ACTOR warehouse OWNS GROUP bins END
DEFINE AGGREGATE units SUM quantity OVER GROUP bins(*)
""")

bin = DB.object(:bin, 1)
{:ok, _} = DB.write(db, [
  {:put, bin, %{warehouse_id: 3, quantity: 20}},
  {:put, DB.object(:bin, 2), %{warehouse_id: 3, quantity: 30}}
])

{:ok, 50} = DB.aggregate_value(db, :units, 3)
{:ok, lease} = DB.claim(db, {:actor, :warehouse, 3})
restock = [{:patch, bin, %{quantity: 40}}]
{:error, %DB.Error{code: :lease_busy}} = DB.write(db, restock)
{:ok, _} = DB.write(lease, restock)
{:ok, 70} = DB.aggregate_value(db, :units, 3)
:ok = DB.release(lease)
```

If both warehouses hold leases, use `DB.write([from, to], ops)` for the
[transfer](docs/guide.md#actors-that-own-their-objects).

</details>

<details>
<summary><b>Hand unfinished work to another process</b> · <code>claim</code>, <code>release</code></summary>

The first worker receives a status request and gives up its lease
before acknowledging it. A new task can process the same request.

```elixir
{:ok, _, _} = DB.on_message(db, {:actor, :order}, :check_status, "RETURN $self.status")
{:ok, _, _} = DB.send(db, order_b, :check_status)
{:ok, first} = DB.claim(db, order_b)

receive do
  {:entia_db, %DB.Message{lease: ^first, name: "check_status"}} -> :ok
after
  2_000 -> raise "Missing status request"
end

:ok = DB.release(first)
{:ok, "confirmed", _} = run_one.(db, order_b)
```

The same redelivery mechanism applies when the owner dies or the lease
expires. A failed `REQUIRE` also leaves the command pending. Decide whether
to retry it or explicitly acknowledge a rejection.

</details>

### Worlds, movement and persistence

<details>
<summary><b>Notify a local office when a courier enters its area</b> · <code>WORLD</code>, <code>subscribe</code></summary>

Each city has its own grid. The office subscribes to one cell and asks
for the courier's coordinates. The snapshot starts empty. Moving the
courier across the boundary produces an entry notification.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE WORLD delivery BY city_id FOR courier SPATIAL USING x, y CELL 32 END
DEFINE ACTOR courier STATE courier END
""")
courier = {:actor, :courier, 7}
{:ok, _} = DB.write(db, [{:put, courier, %{city_id: 1, x: 4, y: 8}}])
{:ok, city} = DB.world(db, :delivery, 1)
destination = World.cell(city, 40, 8)
{:ok, sub} = DB.subscribe(db, destination, fields: [:x, :y])
id = sub.id

receive do
  {:snapshot, ^id, _, []} -> :ok
after
  2_000 -> raise "Missing snapshot"
end

{:ok, rev} = DB.write(db, [{:patch, courier, %{x: 40}}])
receive do
  {:delta, ^id, ^rev, [{:enter, {:object, "courier", 7}, %{"x" => 40, "y" => 8}}]} -> :ok
after
  2_000 -> raise "Missing arrival"
end
:ok = DB.unsubscribe(sub)
```

Use [replay](docs/guide.md#resume-from-a-snapshot) to catch up from a
retained revision. Rebuild the snapshot if the cursor is too old.

</details>

<details>
<summary><b>List the orders and products in one store</b> · <code>MEMBERS GROUP</code></summary>

A store manager can see all members of its store. The inventory actor
keeps ownership of the product.

```elixir
{:ok, _, _} = DB.execute(db, "DEFINE ACTOR manager MEMBERS GROUP shop END")
{:ok, records} = DB.actor_members(db, {:actor, :manager, 1})
[{:object, "order", 7}, {:object, "order", 8}, {:object, "product", 42}] = Enum.sort(records)
{:ok, {:actor, "inventory", 42}} = DB.owner(db, product)
```

</details>

<details>
<summary><b>Buffer sensor updates and keep alarms durable</b> · <code>PERSIST BUFFERED</code>, <code>WAL</code></summary>

A building receives frequent temperature readings. The world buffers
those readings and the sensor's messages. A separate type declaration
makes each alarm wait for disk sync.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE WORLD building BY building_id FOR sensor, alarm PERSIST BUFFERED 50 MS END
DEFINE ACTOR sensor STATE sensor END
DEFINE TYPE alarm PERSIST DURABLE
""")

sensor = {:actor, :sensor, 9}
{:ok, _} = DB.write(db, [
  {:put, sensor, %{building_id: 1, celsius: 35}},
  {:send, sensor, :sample, %{}, after: 60_000}
])
{:ok, {:buffered, 50}} = DB.persistence(db, DB.object(:sensor, 9))
{:ok, %{"celsius" => 35}} = DB.get(db, sensor)

alarm = DB.object(:alarm, 1)
{:ok, _} = DB.write(db, [{:put, alarm, %{building_id: 1, sensor_id: 9, celsius: 35}}])
{:ok, :durable} = DB.persistence(db, alarm)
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
<summary><b>Refill an API quota while the client is offline</b> · <code>temporal</code></summary>

A client earns two requests per second, up to 100. Reads account for the
time since the last update. Backdate the start by a minute to see the
quota reach its limit immediately.

```elixir
{:ok, _, _} = DB.execute(db, "DEFINE ACTOR client STATE account END")
client = {:actor, :client, 1}
{:ok, _} = DB.write(db, [{:put, client, %{credits: 10}}])
{:ok, _, _} = DB.temporal(db, client, :credits,
  initial: 10, rate: 2, unit: :second, max: 100,
  start_at: System.system_time(:millisecond) - 60_000
)
{:ok, %{"credits" => 100}} = DB.get(db, client)
```

[Observed clocks](docs/guide.md#time-dependent-fields-and-expiration)
share a timer so subscribers can see changes without polling.

</details>

<details>
<summary><b>Expire a field on an event and an actor on a deadline</b> · <code>temporary</code>, <code>EPHEMERAL</code></summary>

An order needs a packing label until the warehouse marks it as packed.
A guest checkout session expires independently after two minutes.

```elixir
{:ok, _, _} = DB.temporary(db, order_a, :label, "A7", until: {:event, :packed, :order_id, 7})
{:ok, %{"label" => "A7"}} = DB.get(db, order_a)
{:ok, _} = DB.emit(db, :packed, order_id: 7)
{:ok, fields} = DB.get(db, order_a)
false = Map.has_key?(fields, "label")

{:ok, _, _} = DB.execute(db, "DEFINE ACTOR guest STATE session EPHEMERAL 2 MINUTES END")
{:ok, _} = DB.write(db, [{:put, {:actor, :guest, 7}, %{store_id: 1}}])
```

</details>

<details>
<summary><b>Schedule an order reminder and cancel it by key</b> · <code>schedule</code></summary>

A [scheduled action](docs/guide.md#scheduled-actions) can flag an order
for follow-up. If the customer responds first, cancel the action by key.

```elixir
{:ok, _, _} = DB.define_action(db, :flag, "SET $self.follow_up TO true")
{:ok, _} = DB.schedule(db, :flag, DB.object(:order, 8), after: 60_000, key: "reminder:8")
{:ok, _} = DB.cancel_schedule(db, "reminder:8")
```

</details>

<details>
<summary><b>Preview a booking and prevent overbooking</b> · <code>RULE</code>, <code>SIMULATE</code></summary>

A workshop has 12 seats. Preview a booking for 8, confirm it, then try
to book another 8. The rule checks capacity on every attempt.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE RULE reserve_seats ON booking CREATE DO
  REQUIRE $self.seats > 0 AND workshop($self.workshop_id).free >= $self.seats
  DECREASE workshop($self.workshop_id).free BY $self.seats
END
""")

{:ok, _, _} = DB.execute(db, "CREATE workshop(5) WITH free = 12")
book = "CREATE booking(1) WITH workshop_id = 5, seats = 8"
{:ok, %{fired: [%{rule: "reserve_seats"}]}, _} = DB.execute(db, "SIMULATE " <> book)
{:ok, 12, _} = DB.execute(db, "RETURN workshop(5).free")
{:ok, _, _} = DB.execute(db, book)
{:error, %DB.Error{code: :requirement_failed}} =
  DB.execute(db, "CREATE booking(2) WITH workshop_id = 5, seats = 8")
{:ok, 4, _} = DB.execute(db, "RETURN workshop(5).free")
```

</details>

<details>
<summary><b>Let an agent try a cancellation on an isolated copy</b> · <code>fork</code></summary>

A [fork](docs/guide.md#try-actions-on-a-fork) copies the current state
and catalog into RAM. Here an agent tries cancelling order 8 and
returning its six notebooks to stock. The original order stays confirmed.

```elixir
{:ok, trial} = DB.fork(db)
{:ok, _, _} = DB.execute(trial, """
ATOMIC
  REQUIRE order(8).status = "confirmed"
  SET order(8).status TO "cancelled"
  INCREASE product(42).available BY order(8).units
END
""")
{:ok, %{"available" => 6}} = DB.get(trial, stock)
{:ok, %{"available" => 0}} = DB.get(db, stock)
{:ok, %{"status" => "confirmed"}} = DB.get(db, order_b)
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
  fork with 4,096 records (median of five averages, 20,000 reads each).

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

Check [EAL offline](docs/actions.md#checking-eal-offline) with
`mix entia.doctor --eal queries/*.eal` or `EntiaDB.validate/1`. For syntax
alone, use `--syntax-only` or `EntiaDB.check_syntax/1`.

Run `mix entia.doctor` to validate migration files in memory. Before a catalog
migration, run `mix entia.doctor --backup /path/to/game.redb` to also rehearse
the plan on a private copy and compare every stored object.
Read the [production rollout and rollback steps](docs/migrations.md#production-rollout)
before applying changes. A migrated catalog requires a compatible engine.

- **Persistence** · [World defaults and WAL](docs/guide.md#world-persistence-and-the-write-ahead-log) · [Group commit](docs/guide.md#group-commit) · [Backups and restore](docs/guide.md#backup-and-restore)
- **Data modeling** · [Catalog migrations and Fly.io](docs/migrations.md) · [Schemas and indexes](docs/guide.md#fields-schemas-and-indexes) · [Relationships](docs/guide.md#follow-a-relation-in-a-view) · [Rules](docs/rules.md)
- **Operations** · [Diagnostics](docs/guide.md#performance-diagnostics) · [Backpressure](docs/guide.md#delivery-and-back-pressure) · [Errors and limits](docs/guide.md#errors-and-limits)
- **Development** · [Elixir API](lib/entia_db.ex) · [Build and test](docs/guide.md#development) · [Changelog](CHANGELOG.md)

> [!WARNING]
> Opening a v1 database upgrades its format and removes its old disk replay
> log. Back up the closed database before opening it with this version.

## License

EntiaDB is licensed under the [MIT License](LICENSE).
