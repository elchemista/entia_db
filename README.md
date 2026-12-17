# EntiaDB

**An embedded actor-model database for Elixir.** Give an actor a stable
identity, a mailbox and a set of objects it owns. Any Elixir process can
claim the actor, handle a command and save the result. The actor's durable
state and pending work survive the process that handled them.

Consider a fleet leaving a sector. You spend 20 fuel and queue its arrival.
What happens if the worker dies halfway through?

- **At departure**, EntiaDB saves the fuel deduction and the arrival command
  in one transaction. If the transaction fails, the fleet keeps its fuel.
- **While the fleet travels**, the command can wait on disk. You can close the
  database, reopen it and start a worker when you need one.
- **At arrival**, the worker moves the fleet and acknowledges the command in
  one transaction. The destination map receives the new row automatically.

[Install](#installation) · [Run this example](#an-actor-in-action) · [When to use it](#when-to-use-entiadb) ·
[More examples](#more-examples) · [Full guide](docs/guide.md) · [Elixir API](lib/entia_db.ex)

## How the actor model works

An **actor** has a stable address such as `{:actor, :empire, 7}`.
Send it a command with `DB.send(db, empire, :arrive, %{fleet_id: 42, dest: 13})`.
The sender only needs the address, even when the actor is offline.

A **worker** is the Elixir process currently handling that address. Your OTP
application decides when to start and supervise workers. A single worker
can claim several actors. An idle actor needs no running process.

```mermaid
flowchart LR
    Client["Elixir caller"] -->|Send command| Mail
    subgraph DB["EntiaDB · inside the BEAM"]
        Mail["Empire 7 mailbox"]
        State["Owned objects<br/>fleets and colonies"]
        Views["Sector views"]
        State -->|Committed changes| Views
    end
    Mail -->|One command at a time| Worker["Elixir worker"]
    Worker -->|Write with lease| State
    Worker -->|Acknowledge in same commit| Mail
    Views -->|Deltas| UI["LiveView or ETS"]
```

| Concept | What it means in practice |
| --- | --- |
| Object | `fleet(42)` has one identity and one set of fields. |
| Group | The same fleet belongs to empire 7 and sector 12. Changing `sector_id` updates its sector membership. |
| Ownership | Empire 7 owns the fleet. A sector can observe the fleet without owning it. |
| Lease | A temporary token protects the actor's objects and routes its commands to one worker. While it is active, competing application writes without the token fail. |
| Revision | A committed change has a number. Subscribers and ETS caches use it to identify which changes they have seen. |

## When to use EntiaDB

EntiaDB fits a **single Elixir node** where many independent entities receive
commands and many readers need a live view of the same state.

| If you currently use… | What EntiaDB brings together | When to keep your current approach |
| --- | --- | --- |
| GenServers with state in memory | An actor can outlive a worker. A replacement can claim its objects and resume pending commands. | The state is disposable or easy to reconstruct. |
| ETS plus application messages | Define a view once. EntiaDB maintains membership, projections and an optional ETS copy as transactions commit. | You only need fast local lookups in a table you already maintain. |
| A SQL database plus a job queue | Save an object change and enqueue work together. Commit the result and remove the command together. | You need SQL reporting, remote clients or a shared database across nodes. |

Elixir runs your algorithms and supervision. The Rust engine runs transactions,
maintains indexes and views, and stores durable data in a local redb file.
An [optional write-ahead log](docs/guide.md#world-persistence-and-the-write-ahead-log)
lets durable commits sync a sequential log and lets OTP checkpoint it to redb.
Use `PERSIST BUFFERED 50 MS` on a world for immediate publication in RAM
when losing pending changes after a crash is acceptable.
The working set lives in memory. Plan for it to fit in RAM. EntiaDB is in
development and has no built-in replication, network server or access control.

## Installation

From a checkout, use Elixir 1.17 or later in the 1.x series, a compatible
Erlang/OTP, Rust 1.91 or later, Cargo and a native linker.

```sh
mix deps.get
mix compile
iex -S mix
```

In another Mix project, add
`{:entia_db, github: "elchemista/entia_db", tag: "v0.1.0"}` to `deps/0`.
For a local checkout, use `{:entia_db, path: "../entia_db"}`.

> [!WARNING]
> Opening a v1 file upgrades it to v2 and removes the old disk replay log.
> Copy the closed file first if you need the old history or a rollback path.

## An actor in action

Paste the Elixir blocks in order into **one IEx session**. Each pattern match
checks a result. The example uses a fresh temporary database.

### 1. Give an empire ownership of its fleets

Entia Action Language (EAL) describes groups, actors and transactions.
Here `player_id` determines who owns a fleet. The field `sector_id`
determines which sector map includes it.

```elixir
alias EntiaDB, as: DB

path = Path.join(System.tmp_dir!(), "entia-#{System.system_time(:nanosecond)}.redb")
{:ok, db} = DB.open(path)
empire = {:actor, :empire, 7}
fleet = DB.object(:fleet, 42)

{:ok, :ok, _} =
  DB.execute(db, """
  DEFINE GROUP empire BY player_id FOR fleet
  DEFINE GROUP sector BY sector_id FOR fleet
  DEFINE ACTOR empire OWNS GROUP empire MAILBOX DURABLE END
  """)

{:ok, nil, _} =
  DB.execute(db, """
  CREATE fleet(42) WITH player_id = 7, sector_id = 12, fuel = 50, status = "docked"
  """)

{:ok, {:actor, "empire", 7}} = DB.owner(db, fleet)
{:ok, [^fleet]} = DB.members(db, {:sector, 12})
```

### 2. Spend fuel and queue work for an offline actor

The fleet has 50 fuel. Try a trip that costs 90, then one that costs 20.
`REQUIRE` rejects the first trip. Putting `SEND` inside `ATOMIC` ensures the
second trip spends fuel and queues the arrival in the same commit.

```elixir
depart = """
ATOMIC
  REQUIRE $fleet IS fleet
  REQUIRE $fleet.status = "docked"
  REQUIRE $cost > 0 AND $fleet.fuel >= $cost
  DECREASE $fleet.fuel BY $cost
  SET $fleet.status TO "travelling"
  SEND "arrive" TO ACTOR empire($fleet.player_id) WITH fleet_id = $fleet.id, dest = $to
  RETURN $fleet.fuel
END
"""

{:error, %DB.Error{code: :requirement_failed}} =
  DB.execute(db, depart, fleet: fleet, cost: 90, to: 13)

{:ok, 30, _} = DB.execute(db, depart, fleet: fleet, cost: 20, to: 13)
:ok = DB.close(db)
```

The example queues work immediately. To model travel time, add
`AFTER 5 SECONDS` to the `SEND` statement.

### 3. Reopen the file and watch the destination

The worker has yet to run. The fleet still belongs to sector 12, so the
ETS view of sector 13 starts empty.

```elixir
{:ok, db} = DB.open(path)
{:ok, %{"fuel" => 30, "status" => "travelling"}} = DB.get(db, fleet)
{:ok, sector13} = DB.cache(db, {:sector, 13}, fields: [:fuel, :status])
:error = DB.Cache.get(sector13, fleet)
```

### 4. Handle the command in a new Elixir process

`DB.claim/2` directs the mailbox to the calling process. This worker handles
one message and releases its lease. A long-running worker can renew the lease
with `DB.renew/2` before the default 30 seconds expire.

```elixir
worker =
  Task.async(fn ->
    {:ok, lease} = DB.claim(db, empire)

    try do
      receive do
        {:entia_db, %DB.Message{lease: ^lease, name: "arrive"} = message} ->
          %{"fleet_id" => id, "dest" => destination} = message.payload

          DB.write(lease, [
            {:patch, DB.object(:fleet, id), %{"sector_id" => destination, "status" => "docked"}},
            {:ack, message}
          ])
      after
        2_000 -> raise "No arrival command"
      end
    after
      DB.release(lease)
    end
  end)

{:ok, arrival} = Task.await(worker)
```

If the worker dies before this commit, a later owner can receive the command
again. Once it commits, the fleet has moved and the command is gone. For
external effects such as an email or a payment, use an idempotency key.
The transaction covers changes inside this database.

### 5. Read the updated map

The database updates group membership in the arrival commit. ETS follows
asynchronously. Use `sync/1` when a caller must see the latest update.

```elixir
{:ok, []} = DB.members(db, {:sector, 12})
{:ok, [^fleet]} = DB.members(db, {:sector, 13})
{:ok, ^arrival} = DB.Cache.sync(sector13)
{:ok, %{"fuel" => 30, "status" => "docked"}} = DB.Cache.get(sector13, fleet)
:ok = DB.unsubscribe(sector13)
```

The map needed no update call from the worker. The worker only changed
the fleet and acknowledged the message.

## More examples

Keep the database open after step 5. Try any of the examples below, then
[close the database](#clean-up-the-walkthrough) when you're done.

### Protect a fleet from conflicting writes

Ownership is a relationship stored in the database. A lease is temporary.
Without an active lease, ordinary writes can proceed. Claiming the empire
protects **all its fleets** with one token.

```elixir
{:ok, lease} = DB.claim(db, empire)

try do
  repair = [{:patch, fleet, %{"hull" => 100}}]
  {:error, %DB.Error{code: :lease_busy}} = DB.write(db, repair)
  {:ok, _} = DB.write(lease, repair)
after
  DB.release(lease)
end
```

If both the old and new owners are leased, a transfer needs both tokens.
Use `DB.write([old_lease, new_lease], ops)` to make that handoff atomic.

### Follow a commander from a fleet dashboard

A dashboard needs the commander's name alongside the fleet's fuel.
Change just the pilot and watch what the subscriber receives.

```elixir
{:ok, nil, _} =
  DB.execute(db, """
  ATOMIC
    CREATE pilot(9) WITH name = "Ada"
    LINK fleet(42) TO pilot(9) AS commander
  END
  """)

{:ok, dashboard} =
  DB.subscribe(db, {:sector, 13},
    related: [leader: {:commander, :outgoing, [:name]}],
    fields: ["fuel", "leader.name"]
  )

id = dashboard.id

receive do
  {:snapshot, ^id, _, [{^fleet, %{"fuel" => 30, "leader.name" => "Ada"}}]} -> :ok
after
  2_000 -> raise "Missing snapshot"
end

{:ok, nil, revision} = DB.execute(db, ~s|SET pilot(9).name TO "Vega"|)

receive do
  {:delta, ^id, ^revision, [{:change, ^fleet, %{"leader.name" => "Vega"}, []}]} -> :ok
after
  2_000 -> raise "Missing change"
end

:ok = DB.unsubscribe(dashboard)
```

The first message is a snapshot. The second contains just the changed
field. EntiaDB indexes which view rows follow each pilot. If one pilot
commands 20 fleets, changing that pilot can affect all 20 rows. Unrelated
pilots' dashboards need no recalculation for that relationship.

### Reserve stock and preview the result

An online shop can enforce stock limits for every order with a synchronous
rule. `SIMULATE` runs the action and its rules without committing anything.

```elixir
{:ok, :ok, _} =
  DB.execute(db, """
  DEFINE RULE reserve_stock ON order CREATE DO
    REQUIRE $self.quantity > 0
    REQUIRE item($self.sku).stock >= $self.quantity
    DECREASE item($self.sku).stock BY $self.quantity
    SET $self.status TO "reserved"
  END
  """)

{:ok, nil, _} = DB.execute(db, "CREATE item(5) WITH stock = 12")
place = "CREATE order(1001) WITH sku = 5, quantity = 8"

{:ok, %{fired: [%{rule: "reserve_stock"}]}, _} = DB.execute(db, "SIMULATE " <> place)
{:ok, 12, _} = DB.execute(db, "RETURN item(5).stock")

{:ok, nil, _} = DB.execute(db, place)
{:ok, 4, _} = DB.execute(db, "RETURN item(5).stock")
{:ok, %{"status" => "reserved"}} = DB.get(db, DB.object(:order, 1001))
```

A preview reserves nothing. The real transaction checks the stock again.
If another buyer took the last units, the whole order fails.

### Keep a running total for each warehouse

A keyed group collects bins by warehouse. Its aggregate follows both
quantity changes and transfers between warehouses.

```elixir
{:ok, :ok, _} =
  DB.execute(db, """
  DEFINE GROUP warehouse BY warehouse_id FOR bin
  DEFINE AGGREGATE units SUM quantity OVER GROUP warehouse(*)
  """)

{:ok, _} =
  DB.write(db, [
    {:put, DB.object(:bin, 1), %{"warehouse_id" => 7, "quantity" => 12}},
    {:put, DB.object(:bin, 2), %{"warehouse_id" => 7, "quantity" => 5}}
  ])

{:ok, 17} = DB.aggregate_value(db, :units, 7)
{:ok, nil, _} = DB.execute(db, "SET bin(2).warehouse_id TO 8")
{:ok, 12} = DB.aggregate_value(db, :units, 7)
{:ok, 5} = DB.aggregate_value(db, :units, 8)
```

### Clean up the walkthrough

```elixir
:ok = DB.close(db)
:ok = File.rm(path)
```

## Choosing how work gets done

| What you need | Use | What happens on failure |
| --- | --- | --- |
| Reject an order if stock is too low | `REQUIRE` or a synchronous [rule](docs/guide.md#rules) | The whole transaction rolls back. |
| Ask a worker to do something later | `SEND` or [`DB.send/5`](docs/guide.md#mailboxes-and-leases) | Durable work stays queued until acknowledged or its target is deleted. |
| Notify observers that something happened | `EMIT` and [subscriptions](docs/guide.md#subscriptions-and-replay) | Observers can replay retained revisions. If the cursor is too old, request a fresh snapshot. |
| Run a database action at a deadline | [`SCHEDULE ACTION`](docs/guide.md#scheduled-actions) | The database tracks the schedule across restarts and retries eligible failures. |
| Serve lots of local reads | [`DB.cache/3`](docs/guide.md#stream-a-view-into-ets) | A cache can rebuild its ETS table from the database after overflow. |

## Storage and performance

Objects and actor mailboxes default to **durable** storage. You can choose
[durability by type or group](docs/guide.md#choose-durability-by-type-and-group)
and [mailbox](docs/guide.md#actor-mailboxes). Use buffered writes when losing
recent changes after a crash is acceptable. Use memory for disposable state
such as online presence. A local file still needs [backups](docs/guide.md#backup-and-restore)
if the host or disk is lost.

Concurrent actions can share a [disk commit](docs/guide.md#group-commit),
even when they update the same object. Each successful action keeps its
own revision, result and events. During the disk write, ordinary reads see
the last published state. [Queue limits](docs/guide.md#delivery-and-back-pressure)
protect the engine under load. Handle `:overloaded` on writes and
`:resync_required` on subscriptions.

Run these [benchmarks](docs/guide.md#development) from the checkout to measure
disk writes and subscription routing separately.

```sh
MIX_ENV=test mix run bench/overlay.exs 16 40   # durable writes to one contended object
MIX_ENV=test mix run bench/related.exs        # up to 100,000 distinct relational views
```

The second benchmark uses in-memory objects. It checks that changing an
unfollowed pilot selects zero views and changing a pilot with one follower
selects one. It verifies the actual delta as well as the routing counters.

## Explore further

- [Full user guide](docs/guide.md) · [Elixir API](lib/entia_db.ex) · [EAL syntax](docs/actions.md#p0-syntax)
- [Worlds](docs/guide.md#worlds) · [Ephemeral actors](docs/guide.md#ephemeral-actors) · [Local PID references](docs/guide.md#local-process-references) · [Temporary fields](docs/guide.md#temporary-fields)
- [Actor ownership and mailboxes](docs/guide.md#mailboxes-and-leases) · [Groups as actors](docs/guide.md#groups-as-actors-holons) · [OTP runtime](docs/guide.md#the-runtime-timers-schedules-and-deliveries)
- [Indexes and schemas](docs/guide.md#fields-schemas-and-indexes) · [Spatial views](docs/guide.md#watch-a-region) · [Replay](docs/guide.md#resume-from-a-snapshot)
- [Diagnostics](docs/guide.md#performance-diagnostics) · [Limits](docs/guide.md#errors-and-limits) · [Development and tests](docs/guide.md#development) · [Changelog](CHANGELOG.md)
