# EntiaDB user guide

[Back to the README](../README.md) · [Actor walkthrough](../README.md#an-actor-in-action)

Use this guide to look up EAL syntax, Elixir APIs, delivery guarantees and
storage options. The quick start follows a vehicle between delivery hubs.
Later sections include independent examples. Run commands from the repository root.

[Quick start](#quick-start) · [Actions](#actions-and-transactions) ·
[Agent reference](../llms.txt) · [Pagination](#query-objects-with-eal) ·
[Simulations](#try-several-steps-in-memory) · [Forks](#try-actions-on-a-fork) ·
[Worlds](#worlds) · [Views](#groups-relations-and-views) · [Subscriptions](#subscriptions-and-replay) · [ETS](#stream-a-view-into-ets) ·
[Rules](#rules) · [Concurrency](#concurrency) · [Actors](#mailboxes-and-leases) · [Time](#time-dependent-fields-and-expiration) ·
[Dictionaries](#service-dictionaries) ·
[Storage](#persistence-and-memory) · [Backups](#backup-and-restore) ·
[Namespaces](#namespaces) · [Diagnostics](#performance-diagnostics) ·
[Limits](#errors-and-limits) · [Development](#development)

## Scope

EntiaDB stores entities and makes Elixir actors persistent, observable and
recoverable after a crash. The boundary:

| EntiaDB | Your Elixir application |
| --- | --- |
| objects, groups, relations, indexes | behaviour and decisions |
| ownership, leases, mailboxes, timers | simulations, algorithms, game or business rules |
| atomic transactions, persistence, history | coordination between processes (OTP) |
| ETS views, subscriptions, simple aggregates | computed views |

EAL declares data and simple reactions. It is not meant to replace Elixir.

## Installation

Use Elixir `~> 1.17` with a compatible Erlang/OTP installation, Rust 1.91 or later,
Cargo, and a native linker. Mix builds the NIF locally. This checkout has been
built with Elixir 1.20.4, OTP 29, and Rust 1.93.1.

From the directory containing `mix.exs`, run

```sh
mix deps.get
mix compile
iex -S mix
```

To use a local checkout from another Mix application, add
`{:entia_db, path: "../entia_db"}` to its dependencies, adjusting the path to
the checkout.

> [!WARNING]
> **Opening a v1 database upgrades it to v2 and removes its old disk replay log.**
> The migration keeps the objects, group memberships, database ID, and revision.
> Copy the closed file first if you need the old history or a rollback path.

## Quick start

Paste the Elixir blocks into **one IEx session, in order**. The first block
creates a fresh file in the system temporary directory. The examples share
`db`, `van`, and a small receive helper. If you stop early, run `DB.close(db)`.

### Create an object with two memberships

```elixir
alias EntiaDB, as: DB

path = Path.join(System.tmp_dir!(), "entia-#{System.system_time(:nanosecond)}.redb")
{:ok, db} = DB.open(path, history: 256)
van = DB.object(:vehicle, "V6")

{:ok, nil, created} =
  DB.execute(db, """
  ATOMIC
    CREATE vehicle("V6") WITH battery = 500, condition = 100, status = "idle",
                              model = "van", plate = "LARK", x = 10, y = 20
    JOIN vehicle("V6") TO group hub(12)
    JOIN vehicle("V6") TO group company("A")
  END
  """)

{:ok, [^van]} = DB.members(db, {:hub, 12})
{:ok, [^van]} = DB.members(db, {:company, "A"})
```

`DB.object/2` constructs the identity `{:object, "vehicle", "V6"}`. Only `CREATE`
writes the object. IDs and group keys can be integers or strings. The type is
part of the identity, so `vehicle(1)` and `order(1)` are distinct. Types,
fields, and groups need no declaration.

### Watch the destination

The subscribing process receives an initial snapshot, even when the result is
empty. Match on the subscription ID so messages for other views stay in the
mailbox.

```elixir
next = fn sub ->
  id = sub.id

  receive do
    {kind, ^id, revision, rows} when kind in [:snapshot, :delta] ->
      {kind, revision, rows}

    {:resync_required, ^id} ->
      :resync_required
  after
    2_000 -> raise "Timed out waiting for subscription #{id}"
  end
end

{:ok, arrivals} = DB.subscribe(db, "WATCH vehicle IN group hub(13) RETURN battery, status")
{:snapshot, ^created, []} = next.(arrivals)
```

### Move the vehicle in one transaction

```elixir
{:ok, travel} =
  DB.prepare(db, """
  ATOMIC
    REQUIRE $vehicle IS vehicle
    REQUIRE $cost > 0 AND $vehicle.battery >= $cost
    DECREASE $vehicle.battery BY $cost
    SET $vehicle.status TO "en_route"
    MOVE $vehicle FROM group hub($from) TO group hub($to)
    EMIT "vehicle_departed" WITH vehicle = $vehicle.id, destination = $to
    RETURN $vehicle.battery
  END
  """)

{:ok, 450, moved} =
  DB.execute(db, travel, vehicle: van, cost: 50, from: 12, to: 13)

{:delta, ^moved, [{:enter, ^van, %{"battery" => 450, "status" => "en_route"}}]} =
  next.(arrivals)

{:ok, []} = DB.members(db, {:hub, 12})
{:ok, [^van]} = DB.members(db, {:company, "A"})
:ok = DB.unsubscribe(arrivals)
```

The caller received one integer. The subscriber received the two fields it
requested. If the vehicle had lacked charge or belonged to the wrong source hub,
the entire move would have failed, including the deduction and the event.

## Actions and transactions

Entia Action Language (EAL) runs against the objects in Rust. Bind values with
`$parameters` using a keyword list or a map. Statements in an `ATOMIC` block see
earlier writes in that block. A successful `execute/3` returns
`{:ok, result, revision}`. Reads and actions with no effects return the current
revision. An action can produce one result through `GET` or `RETURN`.

| Use case | Input to `DB.execute/3` | Lifetime |
| --- | --- | --- |
| Ad hoc operation | EAL text | One call |
| Generated operation | Structured AST, optionally wrapped in `{:eal, 1, action}` | One call |
| Repeated operation | Plan returned by `DB.prepare/2` | The open instance |
| Shared named operation | Atom or `"EXECUTE name"` | Source stored in the database, plan rebuilt on open |

### Check EAL without opening a database

Use `DB.check_syntax/1` for text and `DB.validate/1` for syntax and static
checks. Both return `:ok` or `{:error, %EntiaDB.Error{}}`. The second also
accepts a structured action AST. To check a directory of EAL files in CI,
run [`mix entia.doctor --eal queries/*.eal`](actions.md#checking-eal-offline).

### Validate, simulate, then commit

Move 50 units of charge from a charging station to the vehicle. `VALIDATE` reports how the
action uses its parameters. `SIMULATE` evaluates the action and returns its
projected result, object changes, and explicit events. Neither commits the
action. Execution checks the preconditions again against current state.

```elixir
station = DB.object(:station, "north")
{:ok, nil, before_transfer} = DB.execute(db, ~s|CREATE station("north") WITH battery = 200|)

transfer = """
ATOMIC
  REQUIRE $amount > 0 AND $source.battery >= $amount
  DECREASE $source.battery BY $amount
  INCREASE $target.battery BY $amount
  RETURN $target.battery
END
"""

args = [source: station, target: van, amount: 50]

{:ok, %{params: %{"amount" => :value, "source" => :object, "target" => :object}}, _} =
  DB.execute(db, "VALIDATE " <> transfer)

{:ok, %{result: 500, changes: changes}, ^before_transfer} =
  DB.execute(db, "SIMULATE " <> transfer, args)

2 = length(changes)
{:ok, %{"battery" => 200}} = DB.get(db, station)
{:ok, 500, _} = DB.execute(db, transfer, args)
{:ok, %{"battery" => 150}} = DB.get(db, station)
```

For generated actions, build an AST directly. For a named action, register EAL
once and invoke it by name. The repair action below will be used later.

```elixir
battery = {:field, {:param, :vehicle}, :battery}
{:ok, 500, _} = DB.execute(db, {:return, [battery]}, vehicle: van)

{:ok, :ok, _} = DB.define_action(db, :repair, "SET $vehicle.condition TO 100")
{:ok, ["repair"]} = DB.actions(db)
```

The text forms `DEFINE ACTION repair AS SET $vehicle.condition TO 100`,
`VALIDATE EXECUTE repair`, `SIMULATE EXECUTE repair`, and `EXECUTE repair`
also work through `DB.execute/3`. Pass the arguments separately.

### Explain an action, then run it only if nothing changed

`DB.explain/3` simulates an action and lists its consequences in causal
order: the objects created, changed or deleted (with old and new field values
and the groups they enter or leave), the rules it fires, the events, the
messages it queues, and how many subscriptions would be notified. Its `basis`
runs the action later only if the state it read is still the same.

```elixir
{:ok, _, _} = DB.execute(db, "DEFINE GROUP sector BY sector_id FOR ship")
{:ok, _, _} = DB.execute(db, "CREATE ship(1) WITH fuel = 10, sector_id = 1")
action = "ATOMIC DECREASE ship(1).fuel BY 4 SET ship(1).sector_id TO 2 END"
{:ok, plan} = DB.explain(db, action)
[%{action: :update, fields: %{"fuel" => {10, 6}}, entered: [{:group, "sector", 2}]}] = plan.changes

case DB.execute(db, action, %{}, expect: plan.basis) do
  {:ok, _, _} -> :done
  {:error, %DB.Error{code: :stale_simulation}} -> :explain_again
end
```

### Try several steps in memory

```elixir
{:ok, sim, _} =
  DB.execute(db, """
  SIMULATE DO
    UPDATE order SCAN WHERE total >= 20 SET total = total + 5
    EMIT "ship_order" WITH id = 1
    GET order SCAN
  END
  """)

sim.steps    # result, changes, events, rules, mail and schedules of each step
sim.changes  # each object before the first and after the last step
sim.result   # result of the last step
```

Nothing is saved, only the touched objects take memory, and other processes keep
reading and writing. To continue over several calls use a [fork](actions.md#work-on-a-fork).
`DB.explain(db, "DO ... END")` returns the same steps in a more readable form. See
[Try several steps](actions.md#try-several-steps).

### Try actions on a fork

`DB.fork/1` returns an isolated copy of the current state, in RAM only, with
the same groups, indexes, rules, actions and actors. Actions on the fork never
touch the database; `close/1` discards it. Use it to try several strategies and
compare their outcomes before running one for real.

A named fork can also be used from EAL, and saved to disk:

```elixir
{:ok, :ok, _} = DB.execute(db, "FORK trial PERSIST")
{:ok, _, _} = DB.execute(db, "IN FORK trial DELETE order SCAN WHERE total < 25")
{:ok, [%{name: "trial", mode: :persistent}]} = DB.forks(db)
{:ok, :ok, _} = DB.execute(db, "DROP FORK trial")
```

### EAL at a glance

| Intent | Example |
| --- | --- |
| Read selected fields | `GET vehicle("V6") FIELDS battery, condition` |
| Read an immutable snapshot | `GET REF $vehicle FIELDS battery` |
| Find objects | `GET vehicle WHERE hub = 5 AND battery >= 100 ORDER BY battery DESC LIMIT 10` |
| Create or update | `UPSERT vehicle("V6") WITH status = "idle"` |
| Change or delete what a filter finds | `UPDATE vehicle WHERE hub = 5 SET status = "idle"` · `DELETE offer WHERE expired = true` |
| Change several fields | `UPDATE $vehicle SET status = "idle", battery = 500` |
| Remove a field | `REMOVE $vehicle.note` |
| Check membership | `REQUIRE $vehicle IN group company("A")` |
| Add or remove membership | `JOIN $vehicle TO group route(5)` · `LEAVE $vehicle FROM group route(5)` |
| Connect two objects | `LINK $vehicle TO $driver AS assigned_to` · `UNLINK $vehicle FROM $driver AS assigned_to` |
| Send a delayed command | `SEND "check" TO $vehicle WITH priority = 1 AFTER 30 SECONDS` |
| Return a calculation | `RETURN $vehicle.battery * 2 AS range` |
| Delete an object | `DELETE vehicle("V6")` |
| Visit the members of a group | `FOR EACH vehicle $v IN group company("A") DO SET $v.checked TO true END` |
| Compute over a group | `RETURN SUM vehicle.battery IN group company("A") AS charge, COUNT IN group company("A") AS fleet` |

### Query objects with EAL

`GET` followed by a type returns a list. Each row is a map of fields with the
object key under `"id"`. An empty result is `[]`.

```elixir
{:ok, :ok, _} = DB.index(db, :player, :guild)
{:ok, :ok, _} = DB.index(db, :player, [:guild, :gold])
{:ok, nil, _} = DB.execute(db, ~s|UPSERT player(2) WITH guild = 1, gold = 300, name = "Ada"|)

{:ok, [%{"id" => 2, "gold" => 300, "name" => "Ada"} | _], _} =
  DB.execute(db, """
  GET player WHERE guild = $guild AND gold >= 100
    ORDER BY gold DESC LIMIT 10 FIELDS name, gold
  """, guild: 1)

{:ok, total, _} = DB.execute(db, "RETURN SUM player.gold WHERE guild = 1 AND gold > 0")
```

A query must be served by an index, by `IN group g(k)`, by a condition on `id`,
or use an unfiltered `LIMIT` or `PAGE` in key or index order. Otherwise it fails with
`index_required`. Add `SCAN` to visit every object of the type:
`GET player SCAN WHERE name = "Ada"`. See
[Queries](actions.md#queries) for the rules on indexes, missing fields and limits.

A missing field, a `nil` parameter or a value of another type never matches, not
even with `!=`. Use `WHERE owner = null` to find objects without an owner. A
query that is certainly a mistake, such as `DELETE player SCAN WHERE 1 = 1`, is
rejected before it runs.

For long lists, read one page at a time. An ordered index lets the next page
start at the saved position. Extra filters can increase the work per page.

```elixir
query = "GET player WHERE guild = $guild ORDER BY gold DESC"
{:ok, %{rows: rows, next: next}} = DB.page(db, query, %{guild: 1}, size: 50)
if next != nil do
  DB.page(db, query, %{guild: 1}, size: 50, after: next)
end

# Or let a stream follow the pages.
db |> DB.stream(query, %{guild: 1}) |> Stream.map(& &1["name"]) |> Enum.take(200)

# Structs of an Ecto schema.
{:ok, page} = DB.Ecto.page(db, Player, "WHERE guild = $guild ORDER BY gold DESC", %{guild: 1})
```

Stop at `next: nil`. For a [two-page example](../README.md#queries-and-pagination),
see the README. The [index rules](actions.md#queries) explain why the queries
below use a separate index on `guild`.

Bulk `UPDATE` and `DELETE` accept `IN GROUP`, `SCAN`, `WHERE`, `ORDER BY` and
`LIMIT`. Bare names in `SET` read fields of the object being changed.

```elixir
{:ok, nil, _} = DB.execute(db, "UPDATE player WHERE guild = 1 SET gold = gold + 5")
{:ok, nil, _} = DB.execute(db, "DELETE player WHERE guild = 9")
{:ok, nil, _} = DB.execute(db, "UPSERT player(7) WITH gold = 100, guild = 1")
```

### Identity, version, and optimistic writes

Pass an **identity** to act on the current object. Pass a **reference** to
require the version you read. A reference is an immutable native snapshot.
It stays readable after a later write, deletion, or database close.

```elixir
{:ok, ref} = DB.get(db, van, ref: true, fields: [:battery, :condition])
{:ok, 500} = DB.Ref.fetch(ref, :battery)
%{identity: ^van, version: version} = DB.Ref.info(ref)

{:ok, nil, changed} = DB.execute(db, ~s|SET $vehicle.status TO "parked"|, vehicle: ref)
true = changed > version

{:error, %DB.Error{code: :revision_conflict}} =
  DB.execute(db, "DECREASE $vehicle.battery BY 1", vehicle: ref)

{:ok, 500} = DB.Ref.fetch(ref, :battery)
{:ok, %{"status" => "parked"}} = DB.get(db, DB.Ref.identity(ref), fields: [:status])
```

The version check covers the whole object, including membership changes, even
when the reference projects two fields. It also applies to read-only actions.
After a conflict, read again and reconsider the operation. `DB.Ref.to_map/1`
materializes the projection. `DB.Ref.fetch/2` distinguishes an absent field
(`:error`) from an excluded field (`:field_not_projected`).

### Read and write many objects

An application that keeps whole records in EntiaDB reads rows with their
version and commits a batch that checks those versions:

```elixir
order = DB.object(:order, "o1")
{:ok, :ok, _} = DB.index(db, :order, :customer)
{:ok, _rev} = DB.write(db, [{:expect, order, nil}, {:put, order, %{"customer" => "c1", "total" => 10}}])
{:ok, [{"o1", version, %{"total" => 10}}], _} = DB.fetch(db, [order])
{:ok, [{"o1", ^version, _}], _} = DB.find(db, :order, :customer, "c1")
{:ok, [{"o1", ^version, _}], _} = DB.find_many(db, :order, :customer, ["c1", "c2", "c1"])
{:ok, _rev} = DB.write(db, [{:expect, order, version}, {:patch, order, %{"total" => 11}}])
{:error, %DB.Error{code: :revision_conflict}} = DB.write(db, [{:expect, order, version}, {:delete, order}])
{:ok, [_], _} = DB.scan(db, :order)
```

For one type, pass the type once with `DB.fetch(db, :order, ["o1", "o2", "o1"])`.
Both forms of `fetch` preserve duplicates and return `nil` for missing rows.
With the optional Ecto dependency, `DB.Ecto.get_many(db, Order, ids)` returns
`{:ok, structs}` in the same order. Use `DB.Ecto.fetch/3` for versions.

`find_many/4` traverses simple or composite keys in request order and skips
repeated keys. Like `fetch/2`, `find/4` and `scan/2`, it holds one shared
read lock to capture the rows at one revision. Rust releases the lock
before encoding the result. A `write/2` batch is atomic. Its `:expect` checks run before the writes, and
`nil` means the object must not exist. `:put` replaces the fields and keeps
memberships. Omitted [lazy fields](migrations.md) also retain their values.
`:patch` changes some fields
(`remove: [name]` as a fourth element drops others), and `:delete` ignores a missing
object. A batch accepts up to 262,144 distinct writes. See
[mixed transactions](#mixed-transactions) for crash recovery guarantees.

### Opaque binary and ETF fields

Use `DB.bytes(binary)` for arbitrary bytes, including non-UTF-8 data.
`DB.etf(term)` wraps `:erlang.term_to_binary/1` for a field that the engine
can treat as opaque. Reads return the binary itself. Wrap it in `DB.bytes/1`
again when writing it back. Terms over 4 KiB are compressed, which
`binary_to_term` reads as they are. Keep fields used by EAL, indexes and aggregates
as ordinary scalars.

```elixir
trip = DB.object(:trip, 1)
path = %{points: [{1, 2}, {3, 5}]}
{:ok, _rev} = DB.write(db, [
  {:put, trip, %{"vehicle" => 12, "trajectory" => DB.etf(path), "digest" => DB.bytes(<<0, 255>>)}}
])
{:ok, %{"trajectory" => encoded, "digest" => <<0, 255>>}} = DB.get(db, trip)
^path = :erlang.binary_to_term(encoded, [:safe])
```

With `EntiaDB.Ecto`, pass `etf: [:trajectory, :cargo]` to `put_op/2`,
`insert/3` or `update/4`. For all writes of one schema define
`def __entia_etf_fields__, do: [:trajectory, :cargo]` in the schema module.
Choose fields that do not participate in indexes or rules. The default
keeps the existing JSON encoding. Readers accept both formats, so old rows
can be updated gradually. ETF preserves the original Elixir values, including
tuples and atom keys. Reading uses `[:safe]` and requires those atoms to
exist in the VM.

The NIF retains large, reference-counted binaries across reads and writes.
Inputs up to 64 bytes are copied into a compact native buffer. Reopened
native buffers are exposed as resource-backed binaries. Serialization to
disk, creating the ETF and decoding it in Elixir still cost work.

### Fields, schemas, and indexes

Fields hold `nil`, booleans, signed 64-bit integers, finite floats, UTF-8
strings or opaque bytes. Returned maps use string keys. A missing field differs from a field
set to `nil`. EAL exposes the identity key as `$vehicle.id`.

```elixir
{:ok, :ok, _} = DB.define_object(db, :vehicle, battery: :number, condition: :integer)
{:ok, :ok, _} = DB.index(db, :vehicle, :plate, unique: true)
{:ok, [^van]} = DB.lookup(db, :vehicle, :plate, "LARK")
```

Schemas are optional. Declared fields are required, additional fields are
allowed, and the supported types are `:integer`, `:float`, `:number`, `:string`,
`:boolean` and `:bytes`. Defining a schema or index checks existing objects. A unique
index checks the final state of the batch, so two objects can exchange values
in one transaction. Numerically equal values such as `1` and `1.0` share a key.

### Schema migrations and composite indexes

For versioned files, additive fields with lazy defaults, new actors and
deployment with Fly.io, see [Catalog migrations](migrations.md).

`DB.schema/2` returns the current schema version and field types. A type
without a schema starts at version 0. `DB.define_object/3` creates or
replaces a schema and increments its version. Use `DB.migrate_schema/5`
to change the existing records and the schema in one commit.

```elixir
{:ok, :ok, _} = DB.define_object(db, :parcel, code: :string)
{:ok, nil, _} = DB.execute(db, ~s|CREATE parcel(1) WITH code = "42", legacy = true|)
{:ok, %{version: version}} = DB.schema(db, :parcel)
{:ok, 2, _} =
  DB.migrate_schema(db, :parcel, version, [number: :integer, depot: :string],
    rename: [code: :number], drop: [:legacy], defaults: [depot: "north"], convert: [:number])

keys = [:depot, :number]
{:ok, :ok, _} = DB.index(db, :parcel, keys, unique: true)
{:ok, [parcel]} = DB.lookup(db, :parcel, keys, ["north", 42])
{:ok, [^parcel]} = DB.range(db, :parcel, keys, ["north", 40], ["north", 50])
{:ok, [^van]} = DB.range(db, :vehicle, :plate, "L", "M", include_max: false)
```

Renames read the original fields. Defaults fill missing fields. Only names
listed under `convert` are converted to the declared type. Strings can become
numbers or booleans. Numeric and boolean values can become strings. Integer
and float conversions must preserve the value. Conflicting renames, invalid
data, active leases on changed objects, and constraint violations abort the
batch. A stale version returns `:revision_conflict`. Run migrations on durable
types. They scan the type under the write lock and publish ordinary deltas.
Renaming fields leaves existing index definitions and rule source unchanged.
Create indexes for the new names and update dependent rules as needed.

Composite indexes skip rows missing any key field. Pass one value per
field in declaration order. Range queries use lexicographic key order,
then identity order for ties. Both bounds are inclusive unless you pass
`include_min: false` or `include_max: false`. A single-field index supports
the same range options.

## Groups, relations, and views

Use `DB.members/2` for identities in one group, `DB.snapshot/3` for a one-time
projection with its revision, and `DB.subscribe/3` to keep a view up to date.

| View | Selector |
| --- | --- |
| One object | `van` or `{:object, "vehicle", "V6"}` |
| All objects of a type | `{:type, :vehicle}` |
| Explicit group | `{:hub, 13}` or `{:group, :hub, 13}` |
| Group restricted to one type | `{:group, :hub, 13, :vehicle}` |
| Named dynamic group | `:needs_service` or `{:dynamic, :needs_service}` |
| Intersection | `{:intersection, [{:hub, 13}, {:company, "A"}, :needs_service]}` |
| Related objects | `{:relation, driver, :assigned_to, :incoming}` |
| Aggregate | `{:aggregate, :service_count}` |
| Circular region | `{:region, [type: :vehicle, center: {10, 20}, radius: 5]}` |
| Explicit events | `{:events, "vehicle_departed"}` or `{:events, nil}` for all events |

`DB.join/3` and `DB.leave/3` change explicit membership. A **keyed group**
follows a field: the engine keeps every object of the listed types in
`family(<field value>)`, in the same commit as the write.

```elixir
{:ok, _, _} = DB.execute(db, "DEFINE GROUP company BY company_id FOR vehicle, driver")
{:ok, _} = DB.write(db, [{:put, van, %{"company_id" => "A"}}])
{:ok, [^van]} = DB.members(db, {:company, "A"})
```

Changing the field moves the object and deleting it leaves the group.
`WITHIN type` nests groups: `DEFINE GROUP fleet BY fleet_id FOR ship WITHIN fleet`
puts a ship in every keyed group of its fleet (its empire, for instance), and
the engine moves the ships when the fleet changes empire, in the same commit. Objects
without the field, or with a value that is not an integer or string, join no
group. Existing objects enter in the commit that defines the group, and a
redefinition with another field or type list moves them in one commit. `JOIN`,
`LEAVE` and `MOVE` on a keyed family return `:keyed_group` for the listed
types. Keyed groups work everywhere explicit groups do: selectors, caches,
aggregates, `ENTER`/`EXIT` rules and `DEFINE GROUP … PERSIST`. A **dynamic group**
derives its membership from one field predicate. For a one-off filter, pass
`where: {:status, "parked"}` or `where: {:lt, :condition, 30}` to a structured view.
Comparison operators are `:eq`, `:ne`, `:lt`, `:le`, `:gt`, and `:ge`.

### Trees of one type

A type can nest in itself. Here a moon orbits a planet that orbits a star,
and every body belongs to its star's system:

```elixir
{:ok, _, _} =
  DB.execute(db, """
  DEFINE GROUP orbit BY parent_id FOR body WITHIN body
  DEFINE GROUP system BY system_id FOR body
  """)

star = DB.object(:body, "sun")

{:ok, _} =
  DB.write(db, [
    {:put, star, %{"system_id" => "sun"}},
    {:put, DB.object(:body, "earth"), %{"parent_id" => "sun"}},
    {:put, DB.object(:body, "moon"), %{"parent_id" => "earth"}}
  ])

{:ok, [_, _, _]} = DB.members(db, {:system, "sun"})
```

A body receives from its container every family it does not hold by itself:
a direct family whose field is empty (`system_id` here), or a `WITHIN` family
whose path finds nothing. A body with its own key keeps it. The nesting
family itself (`orbit`) is only the direct link and is not inherited.
Changing `parent_id` moves the whole subtree in the same commit, parents
before children. A commit that would make an object contain itself fails
with `:cyclic_containment`. Nesting deeper than 32 levels fails with
`:limit_exceeded`.

### Watch a threshold and a running total

Count every vehicle that needs service, but show individual vehicles only in
hub 13. One write changes both views. The two deltas below must have the same
revision.

```elixir
{:ok, :ok, _} = DB.group(db, :needs_service, type: :vehicle, where: {:lt, :condition, 30})
{:ok, :ok, _} = DB.aggregate(db, :service_count, group: :needs_service, count: true)

local = {:intersection, [{:hub, 13}, :needs_service]}
{:ok, detail} = DB.subscribe(db, local, fields: [:condition])
{:ok, total} = DB.subscribe(db, {:aggregate, :service_count})

{:snapshot, _, []} = next.(detail)
{:snapshot, _, [{{:aggregate, "service_count"}, %{"value" => 0}}]} = next.(total)

{:ok, nil, worn_rev} = DB.execute(db, "SET $vehicle.condition TO 25", vehicle: van)
{:delta, ^worn_rev, [{:enter, ^van, %{"condition" => 25}}]} = next.(detail)
{:delta, ^worn_rev, [{:change, _, %{"value" => 1}, []}]} = next.(total)

{:ok, nil, repair_rev} = DB.execute(db, :repair, vehicle: van)
{:delta, ^repair_rev, [{:exit, ^van}]} = next.(detail)
{:delta, ^repair_rev, [{:change, _, %{"value" => 0}, []}]} = next.(total)
{:ok, 0} = DB.aggregate_value(db, :service_count)

:ok = DB.unsubscribe(detail)
:ok = DB.unsubscribe(total)
```

Aggregates update incrementally as objects enter, leave, or change values.
Choose one operation per definition. `count: true` counts members, `count: :battery`
counts members that have the field, and `sum`, `min`, `max`, and `avg` use numeric
values. Empty ungrouped counts and sums return zero. Empty minima, maxima, and
averages return `nil`.

```elixir
{:ok, :ok, _} =
  DB.aggregate(db, :charge_by_model, group: {:company, "A"}, sum: :battery, group_by: :model)

{:ok, %{"van" => 500}} = DB.aggregate_value(db, :charge_by_model)
```

`group_by` uses integer or string bucket keys. A grouped subscription identifies
each bucket as `{:aggregate, name, key}`. Index, dynamic group, and aggregate
definitions survive reopening. Register each once. Duplicate definitions return
`:already_exists`.

### Follow a relationship in either direction

```elixir
driver = DB.object(:driver, "Ada")
{:ok, nil, _} = DB.execute(db, ~s|CREATE driver("Ada")|)
{:ok, assigned} = DB.subscribe_relations(db, driver, incoming: :assigned_to, fields: [:plate])
{:snapshot, _, []} = next.(assigned)

{:ok, nil, linked} = DB.link(db, van, :assigned_to, driver)
{:ok, [^driver]} = DB.related(db, van, :assigned_to)
{:ok, [^van]} = DB.incoming(db, driver, :assigned_to)
{:delta, ^linked, [{:enter, ^van, %{"plate" => "LARK"}}]} = next.(assigned)

{:ok, nil, _} = DB.unlink(db, van, :assigned_to, driver)
{:delta, _, [{:exit, ^van}]} = next.(assigned)
:ok = DB.unsubscribe(assigned)
```

Both endpoints must exist. Deleting either endpoint removes the link. A
relationship subscription follows the connected objects, so it can also
report changes to their projected fields.

### Watch a region

```elixir
{:ok, area} =
  DB.subscribe_region(db, type: :vehicle, center: {10, 20}, radius: 5, fields: [:x, :y])

{:snapshot, _, [{^van, %{"x" => 10, "y" => 20}}]} = next.(area)
{:ok, nil, _} = DB.execute(db, "SET $vehicle.x TO 16", vehicle: van)
{:delta, _, [{:exit, ^van}]} = next.(area)
:ok = DB.unsubscribe(area)
```

Regions use Euclidean distance and include the boundary. Set
`coordinates: {:east, :north}` to use different numeric fields. An index on
the horizontal coordinate can narrow the initial candidate set.

### Spatial groups

```text
DEFINE SPATIAL GROUP nearby FOR ship USING x, y CELL 500
```

Every ship is in `nearby("cx:cy")`, the square cell of side 500 that contains
its coordinates. `DB.spatial_cell(x, y, 500)` computes that key, and
`DB.spatial_cells(x, y, radius, 500)` lists the cells a circle can touch, to
subscribe to their groups and filter by distance. Moving to another cell is an exit and an enter in the same
commit, so subscriptions, caches, rules and aggregates follow proximity like
any other group. Objects without numeric coordinates are in no cell, and the
membership cannot be changed with `JOIN`/`LEAVE`.

### Worlds

A world names a family of instances. All records of the listed types must
provide a valid integer or string key in the `BY` field. The same instance
can contain different types. Use `SPATIAL` when the world also needs cells.

```elixir
alias EntiaDB.World

{:ok, _, _} = DB.execute(db, """
DEFINE WORLD universe BY world_id FOR fleet, market
  SPATIAL USING x, y CELL 32
END
DEFINE ACTOR observer MEMBERS GROUP universe END
""")

fleet = DB.object(:fleet, "ship-a")
{:ok, _} = DB.write(db, [{:put, fleet, %{world_id: 7, x: 31, y: -1}}])
{:ok, world} = DB.world(db, :universe, 7)
{:ok, [^fleet]} = DB.members(db, world)
{:ok, [^fleet]} = DB.actor_members(db, {:actor, :observer, 7})

cell = World.cell(world, 31, -1)
{:ok, sub} = DB.subscribe(db, World.of_type(cell, :fleet), fields: [:x, :y])
{:snapshot, _, [{^fleet, _}]} = next.(sub)

{:ok, _, revision} = DB.execute(db, """
ATOMIC
  REQUIRE $fleet IN group universe($instance)
  SET $fleet.x TO 32
END
""", fleet: fleet, instance: 7)

{:delta, ^revision, [{:exit, ^fleet}]} = next.(sub)
:ok = DB.unsubscribe(sub)
{:ok, [^fleet]} = DB.members(db, World.cell(world, 32, -1))
{:ok, cells} = World.cells(world, 32, -1, 16, 9)
```

`DB.world/3` reads the declaration once. The handle can select an empty
instance and contains no member list. Use a world or cell with `members`,
`snapshot`, `subscribe` or `cache`. `World.of_type(selector, type)` restricts
the result. Membership reads and initial snapshots can seek to the type's
range in the ordered group index. `World.cells/5` checks the final argument
as a bound before allocating the candidate cells. It returns
`{:error, :too_many_cells}` on overflow or `{:error, :no_grid}` for a world
declared without `SPATIAL`. Use `World.cell/3` only on spatial worlds.
For precise visibility, apply the geometry and permission rules of the
application to the candidates.

Membership is direct. A record without numeric coordinates still belongs
to its world. Changing the key or position, removing coordinates and
deleting records update the indexes in the same commit. Cells are scoped by
definition and typed key, so instance `7` is distinct from `"7"`. The public
group `universe(7)` can be used in EAL. Manual membership changes are
rejected. World names share a namespace with explicit and spatial groups.
Redeclaring a world reindexes the affected types, including existing records.
Reopen handles and subscriptions after changing the grid.

A world describes membership, independently of `OWNS GROUP` or `STATE`.
Object IDs, actor addresses and write authority retain their existing scope.
Use distinct object IDs across instances of the same type. Check membership
and caller permissions on writes. Use separate database namespaces when
storage isolation is required.

## Subscriptions and replay

A live subscription captures the initial snapshot and registers for later
commits under the same database lock. Delivery workers encode and send
messages in revision order for each subscription. Subscriptions with the same selector, projection,
filter, and delivery mode share one computed payload per commit, and distinct
views are computed in parallel. See [Concurrency](#concurrency). The tables below show the raw messages before the
quick-start helper removes the subscription ID.

| Message | Meaning |
| --- | --- |
| `{:snapshot, id, revision, rows}` | Initial list of `{identity, payload}` pairs |
| `{:delta, id, revision, changes}` | Visible effects of one commit |
| `{:resync_required, id}` | The stream is inactive. Discard its cursor and subscribe again for a fresh snapshot. |

| Change inside a delta | How to apply it |
| --- | --- |
| `{:enter, identity, payload}` | Insert the projected row. |
| `{:change, identity, payload, removed}` | In delta mode, drop the removed keys and merge the patch. In other modes, replace the projection. |
| `{:exit, identity}` | Remove the row from this view. The object may still exist. |
| `{:event, name, fields}` | Handle an explicit `EMIT` event. |

A field outside the projection can trigger entry or exit when it changes the
predicate. If the object stays in the view and its projected fields are
unchanged, the subscriber receives nothing. **Gaps between visible revisions
are normal.**

Use `on: [:enter, :exit]` when only membership matters. For text subscriptions,
put `WHERE`, `RETURN`, and `ON` inside the `WATCH` statement. Event subscriptions
accept a name filter and start with an empty snapshot. They reject field
projections, `WHERE`, and `ON`.

### Follow a relation in a view

A view can follow a relation (`LINK`) and read fields of the related object.
When that object changes, the rows linked to it receive a delta even though
they were not written.

```elixir
{:ok, view} =
  DB.subscribe(db, {:fleet, 12},
    related: [commander: {:commander, :outgoing, [:name, :status]}],
    where: {"commander.status", "active"},
    fields: ["energy", "commander.name"]
  )
```

`:outgoing` follows `LINK row TO other AS commander`, `:incoming` the other
direction. Related fields are named `alias.field` and work in `where:` and
`fields:`. A replay with `since:` reads related objects at their current state.

For live updates, EntiaDB indexes each related object by the views and rows
that read it. Changing a commander rechecks only the ships that follow that
commander through this index. A ship hidden by the status filter stays in
the index so it can enter the view when the commander becomes active.
Identical views with the same delivery mode share the index entries until
the last listener leaves. Each published revision updates the links, even
when several revisions share one disk write.

### Resume from a snapshot

```elixir
{:ok, [{^van, row}], cursor} = DB.snapshot(db, van, fields: [:status])
{:ok, nil, updated} = DB.execute(db, ~s|SET $vehicle.status TO "ready"|, vehicle: van)

{:ok, stream} = DB.subscribe(db, van, fields: [:status], since: cursor, max_pending: 8)
{:delta, ^updated, [{:change, ^van, patch, removed}]} = next.(stream)
%{"status" => "ready"} = row |> Map.drop(removed) |> Map.merge(patch)

{:ok, 0} = DB.demand(stream)
{:ok, %{"status" => "parked"}} = DB.at(db, van, cursor)
:ok = DB.unsubscribe(stream)
```

With `since: cursor` the stream starts with matching changes **after** that
revision and continues live. There is no initial snapshot. Save the last
applied revision together with the database ID, selector, projection, and
local state. A future cursor, expired history, or a cursor that predates a
named view can require a resync.

`max_pending` bounds the number of unacknowledged messages, including the
initial snapshot. Call `DB.demand(sub, count)` after processing them. The
default count is one and the return value is the remaining unacknowledged
count. If another delivery would exceed the window, EntiaDB sends
`resync_required` and unregisters the stream. Set a window explicitly for
slow consumers. Direct subscriptions have no default window.

### Choose how much data crosses the NIF

| `delivery` | Payload | Typical use |
| --- | --- | --- |
| `:delta` | Full projection on entry, changed fields and removed keys afterwards | Maintain a client view. Default for subscriptions. |
| `:materialized` | Full projected map each time | Read a small row. Default for `get` and `snapshot`. |
| `:reference` | Immutable native snapshot read through `DB.Ref` | Inspect selected fields later or check a version. |
| `:binary` | Projected map encoded in Erlang External Term Format (ETF) | Keep or forward the encoded payload. |

```elixir
{:ok, etf} = DB.get(db, van, fields: [:battery], delivery: :binary)
%{"battery" => 500} = :erlang.binary_to_term(etf, [:safe])

{:ok, cached} = DB.subscribe(db, {:hub, 13}, fields: [:battery, :condition], cache: :ets)
{:ok, %{"battery" => 500, "condition" => 100}} = DB.Cache.get(cached, van)
true = DB.Cache.revision(cached) >= updated
:ok = DB.unsubscribe(cached)
```

Rust encodes the projection and exposes the finished buffer as a resource-backed
BEAM binary without another payload copy. At 512 bytes and above, the encoder
tries compression and keeps it only if smaller. `DB.Ref.binary(ref)` gives the
ETF representation of an existing reference.

### Stream a view into ETS

ETS is opt-in. You can start a shared view when you open the database and
add narrower views on demand. A name is local to one open instance.

```elixir
{:ok, db} = DB.open("world.redb",
  caches: [universe: [selector: {:type, :sector}, async: true, batch_size: 256]])
{:ok, universe} = DB.Cache.fetch(db, :universe)
{:ok, _rev} = DB.Cache.sync(universe, 10_000)

{:ok, sector} = DB.cache(db, {:sector, 12},
  name: {:sector, 12}, fields: [:x, :y], compressed: false, batch_size: 64)
{:ok, positions, rev} = DB.Cache.get_many(sector, [DB.object(:fleet, 1), DB.object(:fleet, 2)])
first_ten = sector |> DB.Cache.stream(64) |> Enum.take(10)
:ok = DB.unsubscribe(sector)
:ok = DB.close(db)
```

`DB.cache/3` is shorthand for `DB.subscribe/3` with `cache: :ets`. You can
also pass `cache: {:ets, [compressed: false, batch_size: 128, async: true]}`.
Each worker owns one protected ETS table with concurrent reads. The defaults
are compression on, 256 candidates per page and a complete view on return.
With `async: true`, `Cache.get/2` can see rows as they arrive. A miss may
mean the row is still loading. Check `Cache.status/1` for state, page count,
revision and reloads.

The worker registers for deltas first and pulls one page at a time from the
ordered keys in Rust. Each page is applied in commit order, including when
objects enter or leave during loading. There is no full snapshot message
and no dependency on replay history. The default `max_pending` is 1,024
delta messages. On overflow, the last published generation stays readable
while a replacement loads. Allow space for both generations during recovery.
Use complete row subscriptions and omit `since`, `on` and other delivery modes.

Writes always go to Rust. Direct ETS reads can lag a commit. Call
`Cache.sync/2` after a write to wait for the corresponding revision, even
if the write only touched another view. `Cache.get_many/2` reads one
revision and preserves missing rows as `nil`. `Cache.stream/2` enumerates
live rows lazily and can span revisions. Closing the database, unsubscribing
or exiting the process that opened the view releases it. Caches are rebuilt
from the selected rows on each configured open.

Pass `notify: true` to build a projection of your own on top of a view. The
process that opened it gets `{:cache_changed, pid, revision, identities}`
once the rows of a commit are readable, and `{:cache_reloaded, pid, revision}`
after an overflow, when any row may differ. There is no second subscription
to keep aligned: when `Cache.sync/2` returns, the messages of every earlier
commit are already in the mailbox.

### Update an existing ETS view with a callback

Use `EntiaDB.watch/4` inside the GenServer that owns a protected ETS table.
Register before the first read. EntiaDB sends changes after a successful commit
and the owner runs the callback in its own mailbox, outside the database lock.

```elixir
def init({db, sector}) do
  table = :ets.new(:sectors, [:set, :protected, read_concurrency: true])
  refresh = fn ->
    case EntiaDB.get(db, sector) do
      {:ok, row} -> :ets.insert(table, {sector, row})
      {:error, %EntiaDB.Error{code: :not_found}} -> :ets.delete(table, sector)
      {:error, error} -> raise error
    end
  end

  watch = EntiaDB.watch(db, sector, [:version], refresh)
  refresh.()
  {:ok, %{watch: watch, table: table}}
end

def handle_info(message, state) do
  {:noreply, EntiaDB.Watch.handle(message, state)}
end
```

For computed views pass `fn change, state -> ... end` and return the new
GenServer state. The change is a map of selected fields or `:reload` after
deletion, overflow or reconnection. Make the callback safe to repeat and
keep gameplay effects in the transaction. A commit can return before ETS
has caught up. Use `EntiaDB.Watch.close/1` when retiring a view. Exiting the
owner also releases the subscription.

## Rules

A rule tells the database what to do when something happens. By default it runs in the
same transaction and revision as the action that triggered it, so derived state
stays consistent without a round trip through Elixir. Rules are not tied to the
delivery example: here an order reserves stock, and low stock raises a restock
signal.

```elixir
{:ok, :ok, _} =
  DB.execute(db, """
  DEFINE RULE reserve_stock
    ON order CREATE
    DO
      REQUIRE item($self.sku).stock >= $self.quantity
      DECREASE item($self.sku).stock BY $self.quantity
      SET $self.status TO "reserved"
  END
  """)

{:ok, :ok, _} =
  DB.execute(db, """
  DEFINE RULE flag_restock
    ON item WHEN $self.stock < $self.reorder_at
    DO
      SET $self.restock TO true
      EMIT "restock_needed" WITH sku = $self.id, stock = $self.stock
  END
  """)

{:ok, nil, _} = DB.execute(db, ~s|CREATE item("SKU-1") WITH stock = 12, reorder_at = 5|)
{:ok, restock} = DB.subscribe(db, {:events, "restock_needed"})
{:snapshot, _, []} = next.(restock)

place = ~s|CREATE order(1001) WITH sku = "SKU-1", quantity = 8|
{:ok, %{fired: fired}, _} = DB.execute(db, "SIMULATE " <> place)
["reserve_stock", "flag_restock"] = Enum.map(fired, & &1.rule)

{:ok, nil, placed} = DB.execute(db, place)
{:delta, ^placed, [{:event, "restock_needed", %{"sku" => "SKU-1", "stock" => 4}}]} =
  next.(restock)

{:ok, %{"stock" => 4, "restock" => true}} =
  DB.get(db, DB.object(:item, "SKU-1"), fields: [:stock, :restock])

{:error, %DB.Error{code: :requirement_failed}} =
  DB.execute(db, ~s|CREATE order(1002) WITH sku = "SKU-1", quantity = 50|)

{:error, %DB.Error{code: :not_found}} = DB.get(db, DB.object(:order, 1002))
:ok = DB.unsubscribe(restock)
```

The application only creates the order. The reservation, the status change,
the restock flag, and the event share one revision. The second order asks for
more than the stock, so the rule's `REQUIRE` rolls back the whole transaction
and order 1002 is never created.

Triggers cover events (`ON EVENT`), object creation and deletion, field
changes (`CHANGE`), conditions that become true (`WHEN`), group entry and
exit (including dynamic groups), moves between groups (`MOVE`), and relations
(`LINK`, `UNLINK`). `WHERE` skips a rule without failing. Rules cascade up to
8 levels and are stored in the catalog, so they survive reopening.
`DROP RULE name` removes one, and `DB.rules(db)` lists them. See
[EAL rules](rules.md) for every trigger, binding, and limit.

### Asynchronous rules

```elixir
{:ok, :ok, _} =
  DB.execute(db, """
  DEFINE RULE record_scan ON EVENT "parcel_scanned" AS $scan
    AFTER COMMIT DO
      SET parcel($scan.parcel_id).scanned TO true
  END
  """)

{:ok, nil, trigger_revision} = DB.execute(db, ~s|EMIT "parcel_scanned" WITH parcel_id = 1|)
{:ok, pending_or_failed} = DB.after_commit_jobs(db)
```

The triggering transaction evaluates the filter and saves the rule source
and bindings in its durable queue. Simulation and rollback enqueue nothing.
The OTP worker runs the body in a later revision, so the caller may see
the effects later. Event fields and `$old`/`$new` are captured. Object
identities such as `$self` resolve against the state at execution time.
Dropping or redefining the rule leaves queued work intact.

A successful commit removes the job atomically with its effects. Pending
jobs resume on reopen, independently of history retention. Each job has
a `{revision, ordinal}` ID and an originating revision. After a body error
the worker retries after 200 ms and 400 ms. After three failed attempts
the job remains visible with `failed: true` and its last error. Storage
errors leave the job pending. Cascades are bounded to eight levels with
a shared budget of 1,024 jobs per triggering transaction. Queue writes
require durable transactions. Restoring a backup can run jobs that were
still pending when the copy was taken.

## Mailboxes and leases

Choose `EMIT` for an observation and `SEND` for work that needs confirmation.
An emitted event reaches current subscribers and can be replayed while its
commit remains in the retained history. A durable command survives reopening until it is
acknowledged or its target is deleted. Actor mailboxes can also use buffered
or memory storage.

### Register behavior

This handler reads `$amount` from the message payload. A synchronous reaction
sets an alarm and emits an event whenever a write changes `condition` to a value
below 20.

```elixir
{:ok, :ok, _} =
  DB.on_message(db, :vehicle, :wear, """
  ATOMIC
    REQUIRE $amount > 0
    DECREASE $self.condition BY $amount
    RETURN $self.condition
  END
  """)

{:ok, :ok, _} =
  DB.when_changed(db, :low_condition,
    type: :vehicle,
    where: {:lt, :condition, 20},
    do: """
    ATOMIC
      SET $self.alarm TO true
      EMIT "critical" WITH vehicle = $self.id
    END
    """
  )

{:ok, alarms} = DB.subscribe(db, {:events, "critical"})
{:snapshot, _, []} = next.(alarms)
```

`$self` is the receiving object. A reaction can use only `$self` as a parameter
and cannot return a result. It runs inside the triggering action. If it fails,
the transaction rolls back. Each rule can fire once per object per transaction,
with a shared budget of 256 reaction statements. The alarm in this example
stays set until another action clears it.

### Process a command

Claiming an object gives a process a temporary lease and delivers one command
at a time. The owner chooses how to process each message.

- `DB.handle(message)` runs the registered EAL handler.
- `DB.ack(message, update: fields)` applies a patch computed by Elixir.

Both paths commit the state change and message removal atomically. The command
stays queued if that commit fails.

```elixir
{:ok, message_id, _} = DB.send(db, van, :wear, %{amount: 85})
{:ok, lease} = DB.claim(db, van, self(), ttl: 30_000)

try do
  receive do
    {:entia_db, %DB.Message{id: ^message_id, name: "wear"} = message} ->
      {:ok, 15, rev} = DB.handle(message)
      {:delta, ^rev, [{:event, "critical", %{"vehicle" => "V6"}}]} = next.(alarms)
  after
    2_000 -> raise "Wear command was not delivered"
  end
after
  DB.release(lease)
end

{:ok, %{"condition" => 15, "alarm" => true}} = DB.get(db, van)
:ok = DB.unsubscribe(alarms)
```

The default lease lasts 30 seconds. Use `DB.renew(lease, ms)` to extend it
and `DB.execute(lease, action, params)` for a protected write. A competing
write fails with `:lease_busy`. An expired or replaced token fails with
`:lease_expired`. A later owner can receive unacknowledged work again. Make
external side effects safe to retry.

### Schedule work for a group

```elixir
{:ok, 1, _} =
  DB.send(db, {:company, "A"}, :inspect, %{},
    where: {:lt, :condition, 30}, after: 50, every: 60_000
  )

{:ok, inspector} = DB.claim(db, van)

try do
  receive do
    {:entia_db, %DB.Message{name: "inspect"} = message} ->
      {:ok, _, _} = DB.ack(message, update: %{inspected: true}, repeat: false)
  after
    2_000 -> raise "Inspection command was not delivered"
  end
after
  DB.release(inspector)
end
```

A direct send returns a message ID. A group send returns the recipient count
and selects members at enqueue time. Each recipient processes its own command
independently. `after:` and `every:` use milliseconds. `at:` accepts Unix time
in milliseconds. The next interval starts when the previous command is
acknowledged. `repeat: false` stops that series.

### Actors that own their objects

An actor instance owns every object in its keyed group. While the lease
is active, application writes to those objects must present its token.
Existing clocks and expiration can still advance. Treat the token as a
capability and release it when processing finishes.

```elixir
{:ok, _, _} =
  DB.execute(db, """
  DEFINE GROUP account BY owner_id FOR order, item
  DEFINE ACTOR account OWNS GROUP account END
  """)

{:ok, lease} = DB.claim(db, {:actor, :account, 7})
{:ok, _} = DB.write(lease, [{:put, DB.object(:order, 1), %{"owner_id" => 7}}])
{:ok, {:actor, "account", 7}} = DB.owner(db, DB.object(:order, 1))
{:error, %DB.Error{code: :lease_busy}} = DB.write(db, [{:patch, DB.object(:order, 1), %{"n" => 1}}])
:ok = DB.release(lease)
```

- Every object of an owned type needs a valid owner key. Without one, the write
  fails with `:owner_required`. Defining the actor fails the same way while
  existing objects lack the key.
- An instance without an active lease accepts ordinary optimistic writes.
- Changing the key moves the object to another owner. When both instances
  are leased, the write must present both leases: `DB.write([from, to], ops)`.
  `DB.execute/3` also accepts a list of leases.
- `lease.epoch` grows with every new lease of the database, including across
  reopens. The token check runs on every commit, and reopening invalidates every
  lease. An external side effect can compare epochs to discard a superseded
  owner.

Three ways to read inside a command, with `DB.write/3`:

| Read | How | Checked at commit |
| --- | --- | --- |
| owned | objects of the instance you hold the lease of | application writes require the active lease |
| observe | another owner's objects, a snapshot | no: they may change, the commit still succeeds |
| consistent | another owner's object your decision depends on | yes: add `{:expect, object, version}` |

### Groups as actors (holons)

A group can be an actor that coordinates its members without owning them.
Every member stays with its own owner and joins or leaves by changing its
own field. The group owns only its own state and reads its members.

```elixir
{:ok, _, _} =
  DB.execute(db, """
  DEFINE GROUP empire BY player_id FOR fleet
  DEFINE GROUP union BY union_id FOR fleet
  DEFINE ACTOR empire OWNS GROUP empire MAILBOX BUFFERED 50 MS END
  DEFINE ACTOR union STATE alliance MEMBERS GROUP union END
  DEFINE AGGREGATE union_speed MIN speed OVER GROUP union(*)
  DEFINE AGGREGATE union_damage SUM damage BY player_id OVER GROUP union(*)
  """)

{:ok, _} =
  DB.write(db, [
    {:put, DB.object(:fleet, 1), %{"player_id" => 1, "union_id" => 77, "speed" => 3, "damage" => 60}},
    {:put, DB.object(:fleet, 2), %{"player_id" => 2, "union_id" => 77, "speed" => 5, "damage" => 30}}
  ])

{:ok, 3} = DB.aggregate_value(db, "union_speed", 77)      # the slowest member
{:ok, %{1 => 60, 2 => 30}} = DB.aggregate_value(db, "union_damage", 77)
{:ok, [_, _]} = DB.actor_members(db, {:actor, :union, 77})
```

A rule can then share a reward among the members, as game rules that you
change in EAL:

```text
DEFINE RULE share_loot ON EVENT "won" DO
  FOR EACH fleet $f IN group union($event.union) DO
    SEND "loot" TO ACTOR empire($f.player_id)
      WITH amount = $event.loot * $f.damage / SUM fleet.damage IN group union($event.union)
  END
END
```

### Actor mailboxes

An actor instance `{:actor, name, key}` has its own mailbox. `MAILBOX` sets
message persistence to `DURABLE`, `BUFFERED n MS` or `MEMORY`.
Omitting it uses the [world default](#world-persistence-and-the-write-ahead-log)
when available and `DURABLE` otherwise. A buffered message reaches the disk in the same flush as the
buffered rows of the commit that sent it, so a crash loses both or neither.

```elixir
{:ok, _, _} =
  DB.execute(db, """
  DEFINE TYPE trip PERSIST BUFFERED 50 MS
  DEFINE ACTOR courier MAILBOX BUFFERED 50 MS END
  """)

trip = DB.object(:trip, 1)

# Save the departure and its arrival message together.
{:ok, _} =
  DB.write(db, [
    {:put, trip, %{"status" => "travelling"}},
    {:send, {:actor, :courier, 1}, :arrive, %{trip: 1}, after: 5_000}
  ])

{:ok, lease} = DB.claim(db, {:actor, :courier, 1})

try do
  receive do
    {:entia_db, %DB.Message{lease: ^lease, name: "arrive"} = message} ->
      {:ok, _} = DB.write(lease, [{:patch, trip, %{"status" => "arrived"}}, {:ack, message}])
  after
    10_000 -> raise "Arrival command was not delivered"
  end
after
  DB.release(lease)
end
```

`{:ack, message}` removes the message in the same commit as the other
operations and presents the message's lease. Repeating the same acknowledgement
under a valid lease fails with `:not_found` and rolls back the accompanying writes.
If the worker dies before committing, its successor can receive the command.
External effects still need an idempotency key.

### Activating idle actors

Register a short activation callback for a declared actor family. It runs
on a supervised worker outside the database lock. For example, forward the
address to the process responsible for starting workers.

```elixir
manager = self()
{:ok, _worker} = DB.on_ready(db, :courier, fn address ->
  send(manager, {:activate, address})
end)

{:ok, _, _} = DB.send(db, {:actor, :courier, 87}, :arrive, %{}, after: 100)
receive do
  {:activate, {:actor, :courier, 87} = target} ->
    {:ok, lease} = DB.claim(db, target)
    receive do
      {:entia_db, %DB.Message{lease: ^lease} = msg} ->
        {:ok, _} = DB.write(lease, [{:ack, msg}])
    end
    :ok = DB.release(lease)
end

:ok = DB.off_ready(db, :courier)
```

One registration per family is local to the open database. Register again
after reopening. Registration examines existing queues once. Subsequent
changes update an in-memory deadline index for the watched families. The
shared coordinator timer wakes a family worker only when a mailbox without
a lease has due mail. Each pass takes at most the runtime batch size, capped
at 1,024 addresses. Callbacks run sequentially within a family.

The signal is a hint. It may be stale or repeated, including after a worker
failure. A mailbox that remains unclaimed is signalled again after about one
second. Start or locate the worker idempotently and let it claim the actor.
A notification never consumes mail. Only the lease holder receives the
payload and acknowledges it. Releasing a lease, losing its owner or letting
it expire makes unacknowledged work eligible again. Stopping observation
leaves the messages in the database.

### Ephemeral actors

Use `EPHEMERAL` for an instance that ends on a specific event or after
a fixed duration. Both definitions survive reopening the database.

#### Ending on an event

An event can finish a job, remove a marker from the world and release a
temporary field on a different record in one transaction.

```elixir
{:ok, _, _} = DB.execute(db, """
DEFINE ACTOR job STATE task EPHEMERAL UNTIL EVENT "completed" BY job_id END
""")

job = {:actor, :job, 42}
device = DB.object(:device, 9)
marker = DB.object(:marker, 42)
{:ok, _} = DB.write(db, [
  {:put, job, %{status: "active"}},
  {:put, marker, %{x: 2, y: 1}},
  {:put, device, %{count: 0}}
])
{:ok, _, _} = DB.temporary(db, device, :busy, true, until: {:event, :completed, :job_id, 42})
{:ok, _, _} = DB.ttl(db, marker, until: {:event, :completed, :job_id})

{:ok, revision} = DB.write(db, [
  {:patch, device, %{count: 1}},
  {:emit, :completed, %{job_id: 42}}
])
{:ok, %{"count" => 1}} = DB.get(db, device)
```

`DB.emit(db, :completed, job_id: 42)` and EAL
`EMIT "completed" WITH job_id = 42` trigger the same cleanup. A rule or
message handler may emit the event. In a handler, `$actor_key` identifies
the recipient. Use `DB.emit(lease, ...)` or pass the required leases to
`DB.write/2` when the affected records have active owners. A failed
constraint or missing lease rolls back the event and all its effects.

When several completions are already available and should succeed or fail
together, pass them to one `DB.write/2`. Subscribers see one revision.
Keep independent requests separate so each can fail on its own. Concurrent
writers can still share a physical commit.

```elixir
ops = for key <- [43, 44, 45], do: {:emit, :completed, %{job_id: key}}
{:ok, revision} = DB.write(db, ops)
```

`BY job_id` matches the event payload against the actor key. Integers
and strings are distinct. An unrelated event, missing key or absent target
has no effect on that lifetime. Use a fresh key for each run if old events
can be emitted again. The event matches the current instance at that key.
The family shares one declaration and needs no per-instance timer. An
instance remains until a matching event or explicit deletion. An optional
`DB.ttl(db, job, ms)` can add a time limit as well.

#### Ending after a duration

```elixir
{:ok, _, _} =
  DB.execute(db, """
  DEFINE ACTOR signal STATE beacon EPHEMERAL 30 SECONDS END
  """)

signal = {:actor, :signal, 7}
{:ok, :ok, _} =
  DB.on_message(db, {:actor, :signal}, :use,
    "ATOMIC DECREASE $self.power BY $amount SET $self.seen TO $actor_key RETURN $self.power END")

{:ok, _} = DB.write(db, [
  {:expect, signal, nil},
  {:put, signal, %{power: 12}},
  {:send, signal, :use, %{amount: 3}}
])

{:ok, lease} = DB.claim(db, signal)
receive do
  {:entia_db, %DB.Message{lease: ^lease} = msg} ->
    {:ok, 9, _} = DB.handle(msg)
after
  2_000 -> raise "missing message"
end
{:ok, %{"power" => 9, "seen" => 7}} = DB.get(db, signal)
:ok = DB.release(lease)
```

An actor with one `STATE` maps `get`, `expect`, `put`, `patch`, `delete`,
timers and `ack(update: ...)` to that record. Here it is `beacon(7)`.
Subscriptions to the record use `DB.object(:beacon, 7)`. An actor handler
uses `$self` for this record and receives the destination key as
`$actor_key`. The payload cannot override it. The handler and acknowledgment
commit together. Use explicit object identities for actors with multiple
state records.

Declare the ephemeral family before creating any instances. It requires
one persistent state type. A buffered world can supply both state and
mailbox persistence. An explicit mailbox must be `DURABLE`. It may read `MEMBERS`.
`OWNS GROUP` is excluded to avoid implicit deletion of other records.
The duration is a positive integer in `MILLISECONDS`, `SECONDS` or `MINUTES`.
Creating the state records the deadline in the same commit. Updates and lease
renewals preserve it. `DB.ttl(lease, signal, ms)` explicitly sets a new
positive lifetime. Cancelling it with `nil` fails.

Expiration and explicit deletion remove the state, its memberships, field
timers, mailbox and schedules targeting the state. They invalidate the
lease. Claims and sends fail with `:not_found` until the state is created
again. Deliveries already sent to a PID can still arrive. The expired token
cannot commit their effects. The application controls the lifetime of that
PID, which can also serve other actors.

### Local process references

`DB.lease_owner(db, signal)` looks up the current lease holder without
activating the actor. It returns a PID or `nil`. Use the actor address with
`DB.send` when work must survive a process restart.

```elixir
token = DB.encode_pid(self())
{:ok, pid} = DB.decode_pid(token)
true = pid == self()
```

`DB.pid(pid)` wraps the encoded bytes for fields and message payloads.
`DB.decode_pid/1` checks the application session and local process liveness.
A database reopen in the same application preserves a live reference.
A dead process or application restart makes it stale. Decoding can return
`{:error, :stale_pid}` or `{:error, :invalid_pid}`. A PID may disappear
immediately after lookup. A PID grants no authority to write.

### Scheduled actions

The engine can run a registered action at a deadline, with `$self` set to the
target object, without any process waiting for it. `SCHEDULE` is an ordinary
statement: inside `ATOMIC`, in a rule, with parameters and expressions, and
committed together with the rest of the action.

```text
ATOMIC
  SET $ship.status TO "travelling"
  SCHEDULE ACTION arrive FOR $ship AFTER $seconds SECONDS WITH port = $to
    REQUIRE $self.status = "travelling" KEY $key
    EXPIRES AFTER 60 SECONDS PRIORITY 1
END

CANCEL SCHEDULE "journey:42"
```

`WITH` binds the action's parameters; `REQUIRE` is checked when the action
runs, with `$self` and the `WITH` parameters.

```elixir
DB.schedule(db, :arrive, ship, after: 30_000, key: "journey:42", params: %{port: 7})
DB.write(db, [{:patch, ship, %{"status" => "travelling"}}, {:schedule, :arrive, ship, after: 30_000}])
```

The same key replaces a pending schedule (without `key:`, one per action and
object). The entry is removed in the same commit as the action's effects, so
the action never runs twice. A false `REQUIRE` or an expired schedule is dropped
without effects. While another process holds a lease on the target, the action
waits for its release. Other failures retry with a growing delay, three times.
Schedules are stored in the catalog and survive reopening.

## Time-dependent fields and expiration

A temporal field stores a starting value, a rate, and a time step. A tank
filling at two units per second reaches 1,240 units after 120 seconds. Backdate
the start and cap the result to see it immediately.

```elixir
tank = DB.object(:tank, "t1")
{:ok, nil, _} = DB.execute(db, ~s|CREATE tank("t1")|)

{:ok, :ok, _} =
  DB.temporal(db, tank, :level,
    initial: 1_000, rate: 2, unit: :second, max: 1_240,
    start_at: System.system_time(:millisecond) - 120_000
  )

{:ok, %{"level" => 1_240}} = DB.get(db, tank)
{:ok, :ok, _} = DB.ttl(db, tank, 60_000)
{:ok, :ok, _} = DB.ttl(db, tank, nil)
```

The engine advances by whole steps. Units are `:millisecond`, `:second`,
`:minute`, `:hour`, or a positive number of milliseconds. Optional `min` and
`max` bounds clamp the result. Reads catch up to elapsed time. With active
subscriptions, an OTP timer wakes the engine so views can change without
application writes. The open option `temporal_interval: 100` sets the default
minimum interval between background samples to 100 ms. Explicit reads still
catch up immediately. The engine can reserve revision numbers in blocks while
keeping intermediate samples in memory.

An explicit change to the field replaces its clock. A declared temporal field
must use type `:number` and cannot have a unique index. A TTL deletes the
whole object when it expires. Passing `nil` cancels the deadline for ordinary objects.

### Temporary fields

Use `DB.temporary/5` to write an optional field and remove just that field
after a positive duration in milliseconds or on a matching event. For both
`temporary/5` and `ttl/3`, `until: {:event, name, field}` compares the
event field to the object's key. A fourth element supplies a different
key. Each example uses the same durable tank created above.

```elixir
{:ok, :ok, _} = DB.temporary(db, tank, :reply_to, DB.pid(self()), 10_000)
{:ok, :ok, _} = DB.temporary(db, tank, :label, "busy", until: {:event, :filled, :tank})
{:ok, _} = DB.emit(db, :filled, tank: "t1")
```

The value and deadline share one commit. Repeating the call resets the
deadline. Changing the value by an ordinary write cancels removal. A field
has one timer, so setting a linear clock replaces a removal deadline and
vice versa. Temporary fields cannot be required by a schema, used in a
unique index, or act as group or world keys. Field expiry survives reopening,
updates projections and publishes the removed field to subscribers.
`temporal`, `temporary` and `ttl` accept a database or the required leases.
Already authorized clocks and deadlines advance while the state is leased.

The timer process for an instance exists only while it has work: pending
deadlines, observed temporal fields, queued rules, buffered writes, or active leases. When
none remain it exits, so it does not keep an abandoned database alive. The
next scheduled write starts a new one.

## Service dictionaries

Give an application or agent a small command vocabulary through one call to
`DB.dictionary/2`. A service maps phrases and typed slots to prepared actions.
The application supplies context such as the selected vehicle and its current
hub. No external agent framework is required.

```elixir
{:ok, 1} =
  DB.define_service(db, :navigation, [
    %{
      id: "navigation.move",
      action: "MOVE $vehicle FROM group hub($from) TO group hub($to)",
      phrases: ["SEND VEHICLE TO HUB {id}"],
      slots: %{id: {:to, :integer}},
      context: [:vehicle, :from],
      examples: ["SEND VEHICLE TO HUB 14"]
    }
  ])

{:ok, dictionary} = DB.dictionary(db, :navigation)
# %{action_ids: ["navigation.move"], keywords: ["SEND", "VEHICLE", "TO", "HUB"],
#   slots: ["id"], examples: ["SEND VEHICLE TO HUB 14"]}

{:ok, request} = DB.Service.resolve(db, :navigation, hd(dictionary.examples))
{:ok, ^request} = DB.Service.resolve(db, :navigation, {"navigation.move", %{id: 14}})
{:ok, nil, _} = DB.Service.execute(db, :navigation, request, vehicle: van, from: 13)
{:ok, [^van]} = DB.members(db, {:hub, 14})
```

Both inputs resolve to the same request. The word `SEND` here belongs to the
service phrase. The prepared action executes `MOVE` directly.

Slots support `:integer`, `:float`, and `:string`. Each phrase must use every
declared slot once. Slots and context together must cover the action parameters.
Each action needs an example that resolves to it. Redefining a service
increments its version and invalidates earlier requests. By default a
service lives for one open instance. Use `DB.define_service(db, name,
actions, persist: true)` to store its definition and version in the catalog.
EntiaDB rebuilds the dictionary and prepares its actions on open and restore.
Later redefinitions stay persistent. An explicit downgrade to `persist: false`
is rejected.
Keep authorization in the application and execute only requests it resolved.

## Concurrency

Actions on one database run in parallel. Each action executes under a shared
read lock against the committed state and records the objects it read with
their versions. Read-only actions, `VALIDATE`, and `SIMULATE` finish there and
never wait for each other. An action with effects then takes the exclusive
lock: if none of the objects it read changed, and no rule, index, view, or
policy was redefined meanwhile, its result commits as computed. Otherwise the
engine executes it again on the current state while holding the lock. The
outcome is always the same as running the actions one at a time, and no update
is lost.

| Stage | Runs in parallel? |
| --- | --- |
| Parsing and validation (`prepare`, EAL text) | Yes |
| Executing actions and rules, read-only queries, `SIMULATE`, `VALIDATE` | Yes |
| Computing deltas for many distinct views, projecting large snapshots | Yes, on a Rayon thread pool |
| Identical subscriptions | Computed once per revision and shared |
| Encoding and sending notifications | In a worker pool, in order within each subscription |
| Durable commit | Grouped: concurrent commits share one transaction and one fsync, written outside the lock |

Measured on 18 cores with Elixir callers (best of five runs, noisy machine):
EAL reads reached about 369,000 operations per second with 16 processes,
compared with about 175,000 when every action ran under the exclusive lock.
A commit watched by 2,000 identical `:binary` subscriptions on a 64 KiB field
dropped from 5.3 s to 7 ms because the payload is compressed once. Separate
database files are fully independent.

### Group commit

When a write is already in progress, concurrent callers join a FIFO queue.
A queued caller releases its scheduler while waiting. The leader takes
the next batch without an artificial delay. A lone request starts immediately.

Each successful request adds its changes to a private overlay. The leader
checks the objects, group members and catalog version read by each prepared
action. It reuses valid proposals and reruns stale actions against the
successful prefix. Three concurrent increments can return 1, 2 and 3 at
three successive revisions with one physical commit. A failed requirement
or unique constraint rejects just that request. Each revision keeps its
own result, events, jobs, messages, aggregate changes and history entry.
`write/3` also joins the batch, including `:append` with a revision key.

For durable batches the storage backend writes outside the database lock, including
aggregates with persistent history. Point reads, snapshots, aggregate values, group and index lookups, history
queries and proposals see the last published revision during that write. The leader publishes the
successful revisions in order under one exclusive lock, then releases the
results. Buffered and memory data retain their [durability policies](#mixed-transactions).

A **definite abort** discards the batch. If the backend cannot confirm whether a
commit reached disk, the instance returns `:storage_uncertain` on subsequent
data operations. Close and reopen the database to recover the committed state.
Check the recovered state before retrying an operation such as an increment.

A lease transfer for a modified object, its previous or new owner, or an
affected mailbox waits for publication or rollback, even if the old lease
expires during the write. A reset waits for affected leases in its partition.
Renewal keeps the same token. Independent owners can proceed while reserved
lease epochs remain available.

The default admission and delivery settings are configurable per instance.

```elixir
{:ok, db} = EntiaDB.open(path,
  commit: [
    max_batch_size: 128, max_batch_bytes: 8_388_608,
    max_queue_size: 8192, max_queue_bytes: 67_108_864
  ],
  delivery: [
    workers: 4, max_queue_bytes: 67_108_864,
    max_lane_batch: 256, max_lane_bytes: 4_194_304
  ]
)
```

All limits must be positive integers. The delivery pool accepts 1–64 workers.
Commit queue limits cover waiting requests. The in-flight batch has its own
limits. A full queue or a single request larger than either byte budget
returns `{:error, %EntiaDB.Error{code: :overloaded}}` before admission.
The byte budgets estimate retained data. Allow separate memory for proposal
execution, history, transient projections and BEAM mailboxes.

Catalog changes, explicit flushes, forks, backup setup and runtime work
such as TTL expiry, scheduled execution and temporal sampling still serialize
with publication. A read that must advance a due timer can wait too.
A durable writer may wait for a previous buffered flush during staging.
The core still selects subscribers and computes row changes under the
publication lock. The [delivery pool](#delivery-and-back-pressure) handles
binary encoding, compression and sending.

`MIX_ENV=test mix run bench/overlay.exs 16 40` compares batch limits 1 and
128 on one contended object with a keyed group, persistent history, an
aggregate, a synchronous rule, durable mail and a binary subscription.
It checks each result and delta, the final aggregate and the mailbox count.
A concurrent reader checks the aggregate against its snapshot revision
and reports the p99 read latency in microseconds.

Local results for the scenario above, with 16 writers and 640 logical
commits per run. Each column reports the median of three runs of the same
build with different batch limits. The reader samples approximately every
2 ms and checks that every aggregate equals its snapshot revision minus the
starting revision.

| Measurement | Batch limit 1 | Batch limit 128 |
| --- | ---: | ---: |
| Physical commit writes | 640 | 80 |
| Logical commits per second | 439 | 1,842 |
| Caller latency p99 | 61.916 ms | 15.987 ms |
| Aggregate read latency p99 | 0.312 ms | 0.458 ms |

The larger batches improved write throughput by 4.2× in this workload.
The read p99 increased by 0.146 ms. These short runs include 144–187
aggregate samples per run at the higher throughput. Rerun on the target
storage and workload before choosing production limits.

Historical baseline from `14e5800` before the overlay, measured with
`bench/commit.exs` on 18 cores and NVMe using distinct `DURABLE` objects.

| Writers | Before (ops/s, p99) | Group commit (ops/s, p99) | fsync per commit |
| --- | --- | --- | --- |
| 1 | 476, 6.7 ms | 504, 6.3 ms | 1 |
| 4 | 478, 18.9 ms | 995, 12.7 ms | 0.5 |
| 16 | 493, 243 ms | 2,961, 14.0 ms | 0.125 |
| 64 | 510, 246 ms | 7,792, 16.3 ms | 0.031 |

Point reads during 16 durable writers went from 56 per second with a 3 s
maximum (they waited for the fsync) to about 1,040,000 per second, p99 1 µs,
maximum 0.9 ms in that run.

### Actor and mailbox costs

`MIX_ENV=test mix run bench/actors.exs` uses a memory fork with four
runtime workers. It moves the same 500 ships twice per cycle, first with
one declared actor type and then with 128 additional unused types. The
mail test acquires the leases before timing the sends and acknowledgments.
One consumer receives all the messages. Each set of acknowledgments is
one atomic write.

These local timings compare `25372b9` with the indexed ownership and
lease lookup implementation. Each column gives the median of three runs
on the same four CPU cores of a Core Ultra 5 125H. To repeat the comparison,
run the same benchmark file from each checkout using its own release NIF.

| Operation | `25372b9` | Indexed implementation |
| --- | ---: | ---: |
| Get one ship by object ID | 0.55 µs | 0.47 µs |
| Get the same ship by actor address | unavailable | 0.59 µs |
| Read 64 IDs in a spatial group | 8.50 µs | 8.24 µs |
| Move 500 ships with 1 declared actor type | 2.42 ms | 1.64 ms |
| Move 500 ships with 129 declared actor types | 3.10 ms | 1.74 ms |
| Patch a ship and receive the live delta | 13.20 µs | 11.31 µs |
| Acknowledge 500 messages | 2.51 ms | 1.74 ms |
| Acknowledge 5,000 messages | 66.02 ms | 21.79 ms |

Small differences can fall within run-to-run variation. For example, the
three cell-read measurements in the indexed build ranged from 7.90 to
12.02 µs. A live game also pays for network traffic, actor activation,
application logic and any durable writes.

Use `bench/lifetime.exs` to include disk latency. In the 5,000-actor case
on local NVMe, the first 100 event-driven removals used 100 durable
commits. They took 208 ms in total, including 200 ms inside storage.
The remaining 4,900 removals used 49 commits and took 173 ms in total.
Median time to the subscriber delta was 1.98 ms for one removal and
2.92 ms for a whole batch of 100. All 100 changes in a batch share a
revision and rollback together.

## Persistence and memory

### Namespaces

```elixir
{:ok, east} = DB.open(path, namespace: "east", persistent_history: true)
{:ok, west} = DB.open(path, namespace: "west")
{:ok, nil, _} = DB.execute(east, "CREATE parcel(1) WITH n = 5")
{:ok, %{namespace: "west", objects: 0}} = DB.info(west)
:ok = DB.close(east)
:ok = DB.close(west)
```

Each namespace has its own file under `<path>.namespaces/`. The name
is encoded as hex from 1–96 UTF-8 bytes. Names are case-sensitive and
the default database continues to use `path` itself. Each handle scopes
objects, groups, indexes, rules, subscriptions, services, queues, history
and backups to that file. Object IDs are relative to the handle. Plans
and references are bound to an instance. An action cannot span namespaces.
Applications still control who can open each path.

### World persistence and the write-ahead log

```elixir
{:ok, db} = DB.open("data/sim.redb", wal: true)
{:ok, _, _} = DB.execute(db, """
DEFINE WORLD scene BY map FOR fleet, trade
  SPATIAL USING x, y CELL 32
  PERSIST BUFFERED 50 MS
END
DEFINE ACTOR pilot STATE fleet END
DEFINE TYPE trade PERSIST DURABLE
""")
pilot = {:actor, :pilot, 7}
{:ok, _} = DB.write(db, [
  {:put, pilot, %{map: 1, x: 4, y: 8}},
  {:send, pilot, :arrive, %{}, after: 60_000}
])
{:ok, :ok, _} = DB.flush(db)
:ok = DB.close(db)
```

EAL validates the action and all synchronous rules first. The engine
publishes the new revision, spatial memberships, messages and subscription
deltas together. Persistence determines when publication may proceed.

- **Buffered** publishes in RAM and wakes the existing OTP persister. The
  shortest interval sets the flush target. A slow disk or a busy worker
  can delay the flush. **A crash can lose every change still in RAM.**
  Reserving revision numbers occasionally requires a synchronous write.
- **Durable** waits for the storage sync, including the pending prefix.
  With `wal: true` each physical commit appends one checksummed frame to
  `<database>.wal`. The frame contains the final values, deletions, catalog
  edits and revision metadata. Without WAL the commit goes directly to redb.
- **Checkpoint** applies the log to redb and records the last applied
  sequence in the same transaction. Only then can that space be reused.
  The persister checkpoints outside the engine lock at 4 MiB by default.
  Pass a positive byte threshold such as `wal: 1048576` to override it.
  At twice the threshold a writer can checkpoint before appending, which
  also bounds growth for standalone Rust users without an OTP worker.

A world accepts `DURABLE` or `BUFFERED n MS`. The strongest explicit world
default wins for types in multiple worlds. A type declaration takes
precedence and the existing group rules apply afterwards. An actor with
no explicit `MAILBOX` inherits from its world-backed state types, using
the strongest policy across them. `MEMBERS GROUP` can supply a world
default too. Old catalog entries retain their saved mailbox policy.
Object mail, TTLs, temporal fields and scheduled actions follow the
target's policy. Changing a schedule's target respects both policies.
Schema changes, lease reservations and `AFTER COMMIT` jobs remain durable.

`DB.flush/1`, clean close and backup flush outstanding writes and checkpoint
the WAL. Keep both database files together, including after a clean close.
The active file uses format 3 so older readers cannot bypass recovery.
Opening without `wal: true` recovers the log before returning to direct
redb writes (format 2). The empty journal header can remain on disk.
Use `DB.backup/2` for a standalone copy. Recovery skips frames already
checkpointed and rejects foreign logs, missing active journals and a
damaged frame followed by another one. A damaged final frame counts as an
append interrupted by a power loss: recovery discards it, logs a warning and
reports `wal_discarded_bytes` in `DB.metrics/1`. It applies the recorded
values without running EAL or emitting the original notifications again.

`DB.metrics/1` reports logical `wal_bytes` since checkpoint and
`wal_checkpoints` for this instance. The journal reserves space in 256 KiB
blocks. The file length includes unused space. Run `MIX_ENV=test mix run
bench/wal.exs` to compare time from a movement and delayed message to the
subscriber delta, with a separate final flush time.

### Choose durability by type and group

Install a plan at startup with one call. EntiaDB validates the declarations
together, saves them in the catalog and reloads them on reopen. Repeating
the same plan leaves the revision unchanged.

```elixir
{:ok, :ok, _} = DB.execute(db, """
DEFINE TYPE fleet PERSIST DURABLE
DEFINE TYPE journey PERSIST BUFFERED 50 MS
DEFINE TYPE presence PERSIST MEMORY
DEFINE GROUP fleet PERSIST BUFFERED 50 MS OVERRIDE
DEFINE GROUP payments PERSIST DURABLE AT LEAST
""")

{:ok, nil, _} = DB.execute(db, """
ATOMIC
  CREATE fleet(42) WITH status = "docked"
  JOIN fleet(42) TO group fleet(42)
END
""")

{:ok, {:buffered, 50}} = DB.persistence(db, DB.object(:fleet, 42))
```

A type without a world default starts as `DURABLE`. A group declaration applies to all keys of
an explicit or keyed family, such as `fleet(42)` and `fleet(77)`. Dynamic groups
have no effect. Membership at the end of the action counts, so the example
above buffers the new fleet immediately. Deletes use the previous membership.

1. If any `OVERRIDE` groups match, the strongest of them replaces the type policy.
2. Every other group sets a minimum (`AT LEAST`, the default). Joining
   `payments(9)` makes the example fleet durable even while it belongs to
   `fleet(42)`. Membership order makes no difference.

| Policy, strongest first | Elixir | When the policy governs the commit |
| --- | --- | --- |
| `DURABLE` | `:durable` | Sync the WAL or commit to redb before returning, including earlier buffered writes. |
| `BUFFERED 50 MS` | `{:buffered, 50}` | Return after updating RAM and schedule a flush. A shorter interval wins. |
| `MEMORY` | `:memory` | Keep the current row in RAM only. It never reaches the disk. |

The runtime takes pending rows under the lock and writes them in a
background flush after releasing it. A durable commit waits for a flush
already in progress to preserve commit order. A definite flush failure
returns its rows to the queue for retry. A flush also reserves revision
numbers for future buffered commits. After a crash the numbering resumes
past the reserved range so lost revisions cannot be reused.

#### Mixed transactions

**`ATOMIC` defaults to `ATOMIC STRONGEST`.** The strongest policy among
all changed objects, including synchronous rule effects, applies to the
entire commit. A durable catalog edit such as enqueuing an `AFTER COMMIT`
job also makes the commit durable. A crash can lose pending buffered
commits, never one in the middle. `MEMORY` rows stay in RAM even inside a
durable commit: they do not survive a restart anyway, so saving them would
add no atomicity.

```sql
ATOMIC STRONGEST
  CREATE journey(1) WITH status = "started"
  CREATE presence(1) WITH online = true
END

ATOMIC RELAXED
  CREATE journey(2) WITH status = "started"
  CREATE presence(2) WITH online = true
END
```

After a flush and reopen, both journeys survive and neither presence does.
`RELAXED` uses each object's own policy. The command still succeeds or
fails as a unit in RAM, with one revision. **Recovery can contain only
part of a relaxed command.** The same choice is available through
`DB.write(db, ops)` and `DB.write(db, ops, atomic: false)`, respectively.

An explicit `JOIN` or `LEAVE` that makes a stored object `MEMORY` removes
its saved copy. Object mail, temporal fields and TTLs require an effective
`DURABLE` or `BUFFERED` policy.

#### Changing a plan

Changing a declaration applies to existing objects. EntiaDB saves newly
persistent rows and removes rows that become volatile without changing
their live versions. Demoting existing rows to `MEMORY` requires explicit
confirmation on the declaration, for example
`DEFINE TYPE session PERSIST MEMORY FORCE` or
`DEFINE GROUP scratch PERSIST MEMORY OVERRIDE FORCE`.

The Elixir helpers use the same catalog. You can also set type policies
with `DB.open(path, persistence: [session: :memory, probe: {:buffered, 100}])`.

```elixir
{:ok, :ok, _} = DB.persistence(db, {:group, :fleet}, {:buffered, 50}, mode: :override)
{:ok, :ok, _} = DB.persistence(db, :session, :memory)
{:ok, :ok, _} = DB.persistence(db, :probe, {:buffered, 100})
{:ok, nil, _} = DB.execute(db, "CREATE session(1) WITH online = true")
{:ok, nil, _} = DB.execute(db, "CREATE probe(1) WITH reading = 42")
{:ok, :ok, _} = DB.flush(db)

:ok = DB.close(db)
{:ok, reopened} = DB.open(path)
{:error, %DB.Error{code: :not_found}} = DB.get(reopened, DB.object(:session, 1))
{:ok, %{"reading" => 42}} = DB.get(reopened, DB.object(:probe, 1))
{:ok, ["repair"]} = DB.actions(reopened)
{:ok, [^van]} = DB.members(reopened, {:hub, 14})
{:ok, %{history_count: 0}} = DB.info(reopened)
:ok = DB.close(reopened)
```

Buffered writes coalesce by identity. `DB.flush/1`, `DB.backup/2` and a
successful `DB.close/1` save pending changes. Even with volatile objects,
the engine may persist catalog entries and revision metadata.

### Backup and restore

Use `DB.backup/2` to save the persistent state of an **open** database at
one revision. The call flushes pending buffered writes, captures a redb
read transaction and releases the commit lock. Other callers can keep
writing while the file is being saved. The call returns the saved revision.
`DB.close/1` waits for backups in progress before releasing the file.

The following example reopens the file from the previous section. It saves
a compressed backup, checks it, changes the live reading and recovers
the earlier reading in a separate database.

```elixir
{:ok, live} = DB.open(path)
backup_path = path <> ".backup"
restored_path = path <> ".restored"
{:ok, saved_revision} = DB.backup(live, backup_path, compression: :gzip)
{:ok, %{revision: ^saved_revision, compressed: true}} = DB.verify_backup(backup_path)

{:ok, nil, _} = DB.execute(live, "SET probe(1).reading TO 99")
{:ok, restored} = DB.restore(backup_path, restored_path, history: 64)
{:ok, %{"reading" => 42}} = DB.get(restored, DB.object(:probe, 1))
{:ok, %{"reading" => 99}} = DB.get(live, DB.object(:probe, 1))

:ok = DB.close(restored)
:ok = DB.close(live)
```

Both operations create missing parent directories and require a **new
destination file**. An existing path returns `:already_exists`. Use a
different name for each backup. To recover to the original path, close the
database and move the old file aside first.

`DB.verify_backup/1` checks the redb page checksums, format, object records
and catalog without opening a writable instance. It reports `db_id`,
`revision`, `objects`, `history_count` and `compressed`. Both verification
and restore detect gzip by content. Compression uses a temporary raw copy
beside the destination. Reading gzip requires temporary disk space for
the uncompressed database. The default `compression: :none` produces a
regular EntiaDB v2 file.

`DB.restore/2` reads the backup without changing it and returns an open
database. The optional third argument accepts `:namespace`, `:history`
(or `:log_retention`), `:persistent_history` and `:temporal_interval`.
Restore only trusted backups, as they contain executable EAL definitions.

- The copy preserves the database ID, revision, durable and flushed objects,
  memberships, relations, catalog and any persisted history, services and
  queued rules. Indexes and views rebuild on restore. Timers keep their
  original deadlines and unacknowledged messages can be delivered again.
- As on reopen, `:memory` objects are absent. RAM-only history, subscriptions, leases,
  prepared plans and instance-local services are absent. Due timers or jobs
  may advance the revision. Start fresh subscriptions after restoring an
  older backup to avoid following cursors from a divergent timeline.

### Size the history ring

The replay window lives in RAM and can also persist on disk.\n`history: 256` is the default. `history: 0` disables retention while
keeping live snapshots and deltas. `log_retention` is a compatibility alias.
Choose one option.

One commit takes one slot regardless of the number of changed objects. An
event-only commit also takes a slot. The oldest entry is evicted when the ring
fills. `DB.info/1` reports `revision`, `history_capacity`, `history_count`,
`log_start`, `db_id`, `instance`, `objects`, and `subscriptions`.

| Example with `history: 3` and current revision 8 | Result |
| --- | --- |
| Retained commits | 6, 7, 8 |
| `since: 5` | Replay matching changes at 6, 7, and 8, then continue live |
| `since: 4` | Receive `{:resync_required, id}` |
| `DB.at(db, van, 5)` | Reconstruct the fields at revision 5 if the object existed |

For an existing view, the oldest possible cursor is `log_start - 1`.
New files default to memory-only replay. Enable `persistent_history: true`
on open to store subsequent changes and `EMIT` events with the same redb
commit as the data. The file remembers this flag. The capacity comes from
`history` on each open. Reducing it evicts older disk entries permanently.
Opening with `persistent_history: false` removes the stored window.

```elixir
log_path = path <> ".replay"
{:ok, log} = DB.open(log_path, persistent_history: true, history: 256)
{:ok, nil, cursor} = DB.execute(log, "CREATE item(1) WITH n = 1")
{:ok, nil, changed} = DB.execute(log, "SET item(1).n TO 2")
:ok = DB.close(log)
{:ok, log} = DB.open(log_path)
{:ok, stream} = DB.subscribe(log, DB.object(:item, 1), since: cursor)
{:delta, ^changed, _} = next.(stream)
:ok = DB.close(log)
```

Only a contiguous suffix ending at the stored revision can be replayed.
A missing revision requires a fresh snapshot. Buffered entries persist at
flush and before a following durable commit. A crash can lose buffered
changes. For a relaxed commit with both durable and buffered writes,
the replay entry is saved only when the buffered writes reach disk.
A `:memory` type or group override invalidates cursors on reopen, even when
persistent history is enabled. Keep volatile types in a separate namespace
if replay across restarts is required. With disk history off, buffered
policies also invalidate cursors on reopen. Persisted replay increases
write volume and saves historical field values, including deleted records
until eviction. Time-dependent samples also become durable in this mode.

### Performance diagnostics

`DB.metrics(db)` returns `{:ok, map}` with counters for the current instance.
`executions`, `execution_errors` and `execute_us` cover EAL, AST, prepared
and registered action calls. `commits`, `changes`, `notifications`,
`retries`, `commit_us` and `persistence_us` track committed work and
optimistic retries. Timings are cumulative microseconds. Commit time
includes storage and delta calculation. The native adapter sends messages
after that measurement. `p50_commit_us`, `p95_commit_us` and `p99_commit_us`
are approximate upper bounds from power-of-two histogram buckets, capped at
`max_commit_us`.

Measure two snapshots of `DB.metrics/1` around a workload. The increase
in `storage_us` measures time inside storage commits, including group
commits, background flushes and reservation writes. It includes backend
encoding, page updates and synchronization. `physical_writes` counts
successful backend commits. A fork uses a memory backend. `persistence_us`
covers the logical persistence step, including staging a batch, and can
exclude the actual write outside the lock. The counters overlap. Under
concurrency multiple logical commits can share one physical write.

| Metrics | Meaning |
| --- | --- |
| `physical_writes`, `storage_us` | Successful backend commits and cumulative time in backend commit calls |
| `batches`, `batched_commits`, `max_batch`, `max_batch_bytes` | Batch count, logical commits in batches, largest batch count and estimated bytes |
| `related_objects`, `related_dependencies` | Current number of followed objects and distinct links from those objects to view rows |
| `related_candidates`, `related_rows` | Cumulative relational views and rows evaluated for live updates, counted once per revision before listener delivery |
| `commit_queue`, `commit_queue_bytes`, `commit_queue_peak_bytes`, `commit_overloaded` | Waiting requests, current and peak estimated bytes, admission rejections |
| `publish_us`, `pipeline_waits`, `pipeline_wait_us`, `due_advances` | Publication time, waits and time on the batch condition variable, requests that detected due timers |
| `delivery_workers`, `delivery_lanes`, `delivery_backlog`, `delivery_bytes`, `delivery_peak_bytes`, `resyncs` | Workers started, lanes with work, messages and estimated bytes including active sends, peak bytes, subscriptions closed for resync |

`DB.diagnostics(db)` combines `info`, `metrics` and `jobs`. It includes counts
of indexes, groups, schemas, rules, leases, queued messages, buffered objects
and pending or failed jobs. These are successive reads and can reflect
different revisions under concurrent load. Counters restart at zero on open.

### What consumes memory?

The working set, indexes, and views live in Rust memory. Opening the file loads
objects and rebuilds indexes and derived views. Type, field, and group names
are interned, and short strings in values and group keys (up to 32 bytes) are
shared. Fields and memberships use sorted vectors with exact capacity instead
of B-trees, and string values are reference-counted, so a version kept in the
history ring shares text with the current one. The on-disk format does not
depend on these choices. A retained reference can keep data alive after the
ring evicts a commit. ETS projections and queued subscriber messages also use
memory.

| Measurement (`--example memory`) | Before | Now |
| --- | --- | --- |
| 100,000 objects, five fields and two groups each | 1,730 B per object | 732 B per object |
| Full history ring next to a 64 KiB field | 16.3 MiB | 0.19 MiB |
| ETS cache, 10,000 rows, with `:compressed` | 4,771 KiB | 2,429 KiB |

A regression test in `native/entia_db_core/tests/memory.rs` fails if the cost
per object rises above 900 bytes.

An object has **no fixed 64 KiB allocation**. The 64 KiB limit applies to EAL
source text. The memory example below separately uses a large field to measure
the cost of retaining versions. History capacity limits commits, so the byte
cost depends on the fields and objects changed. File size also depends on the
pages redb has allocated.

### Delivery and back-pressure

Notifications enter one ordered lane per subscription. The pool starts
on the first subscription. A worker yields a busy lane after `max_lane_batch`
messages or `max_lane_bytes` estimated bytes. One larger message can run
alone. Only one worker sends from a lane at a time. Identical binary
projections share the first worker's encoded ETF. A cache page marker follows
the deltas already queued for the subscription.

The instance-wide `delivery.max_queue_bytes` budget covers queued messages
and active sends. A small reservation per subscription allows the final
`{:resync_required, id}` signal even at capacity. Overflow ends that
subscription and preserves the commit. If no reservation is available,
a new subscription fails with `:overloaded`.

Separately, `open(path, max_pending: n)` sets a default window of
unconfirmed messages. Call `demand/2` to acknowledge them. With a window,
`max_pending_bytes` defaults to 64 MiB per subscription. The first pending
message may exceed this individual byte window. `max_pending: :infinity`
disables the individual window. The global budget always applies. Byte
estimates account for retained fields before compression. Caches and watches
set their own individual windows.

### The runtime: timers, schedules and deliveries

Rust stores every deadline (scheduled actions, AFTER COMMIT jobs, TTLs,
temporal fields, delayed messages) and keeps an index of the mailboxes with
work: a lease, nothing in flight, and a message in the queue. Elixir runs a
small process group per database, started on demand and stopped after a
second without work or leases:

| Process | Job |
| --- | --- |
| Coordinator | one BEAM timer on the nearest deadline; asks Rust what is due and signals the workers; coalesces wake-ups |
| Partitions (N) | leases whose identity hashes there (`:erlang.phash2/2`): claim, renew, release, owner monitors, and delivery of a batch of due messages per call |
| Executor | due scheduled actions, AFTER COMMIT jobs, TTLs and temporal fields, one commit each |
| Persister | flushes buffered writes outside the database lock |

```elixir
{:ok, db} = DB.open("world.redb", runtime: [workers: 8, batch_size: 256])
```

The ready index lets Rust dispatch due messages without scanning idle leases (5 messages among 100,000 idle leases
are delivered in about 16 ms). A partition that crashes restarts and releases
its leases, since their owners are no longer monitored; their messages,
including those in flight, wait for the next owner. Commits stay serialized by
the database: the pool spreads delivery and work, not commits.

## Errors and limits

A failed database operation returns `{:error, %EntiaDB.Error{}}`. Inspect
`code` and `phase` for handling, `message` for context, and `position` or `path`
for the location in EAL text or a structured action.

| Code | What to check |
| --- | --- |
| `:requirement_failed` | A business precondition was false. Read the current inputs. |
| `:revision_conflict` | A supplied reference is stale. Fetch the object again. |
| `:unique_conflict` | Two objects would share a unique value. |
| `:lease_busy` / `:lease_expired` | Check the current owner and lease lifetime. |
| `:foreign_plan` / `:foreign_reference` | Prepare or read again on the current instance. |
| `:not_found` | Check the identity, named definition, or retained revision. |
| `:limit_exceeded` | A limit was reached, for example a rule cascade deeper than 8 levels. The message names the rules still firing. |
| `:invalid_param` / `:invalid_selector` | An API argument has the wrong shape, such as a missing `:where` option or an unknown selector. |

Errors raised inside a rule name the rule and the object or event that
triggered it, for example ``rule `reserve_stock` on order(1002): REQUIRE
condition is false``.

The [engine limits](../native/entia_db_core/src/value.rs) include 64 KiB of EAL
text, 256 statements, 32 nested levels, 256 nested operators per expression, 256 explicit events, 4,096 modified objects per action,
1,024 fields per object, 255 bytes per name or string key, and 1 MiB per string
or byte field. Bind large values as parameters.

## Development

Run these commands from the repository root.

| Command | Purpose |
| --- | --- |
| `mix test` | Run the Elixir API and Rustler integration tests. |
| `MIX_ENV=test mix run bench/reads.exs` | Compare point reads, batches, JSON, ETF and ETS loading with in-memory synthetic data. |
| `MIX_ENV=test mix run bench/actors.exs` | Compare state reads, spatial queries, 500 moves with 1 or 129 declared actor types, live patches and 500 or 5,000 mailboxes on a memory fork. |
| `MIX_ENV=test mix run bench/lifetime.exs` | Measure durable event-to-delta latency and storage time for individual deletions and batches of 100, then check timed expiry with delayed mail. |
| `MIX_ENV=test mix run bench/world.exs` | Validate 50,000 objects across ten overlapping worlds, measure cell reads and durable moves, and deliver 500 unclaimed actor messages to one consumer. |
| `MIX_ENV=test mix run bench/overlay.exs` | Compare one-request and adaptive batches on a shared counter with rules, groups, history, delivery and mail. |
| `MIX_ENV=test mix run bench/related.exs` | Check routing and measure in-memory writes with 1, 1,000 and 100,000 distinct relational subscriptions. |
| `MIX_ENV=test mix run bench/commit.exs` | Measure concurrent durable and buffered writes, contention, reads during fsync and delivery (files under `tmp/`, not tmpfs). |
| `mix test --only crash` | Kill a separate BEAM with `kill -9` while it writes and check durability and atomicity on reopen. |
| `mix test --only load` | Deliver messages among 100,000 idle leases. |
| `(cd native && cargo test --workspace)` | Exercise the Rust core, storage, and recovery. |
| `mix credo --strict` | Check Elixir source, tests and benchmarks with all priority levels enabled. |
| `mix dialyzer` | Analyze compiled Elixir code. The first run builds a local type lookup table. |
| `mix check` | Check formatting, run Clippy, both test suites, Credo in strict mode and Dialyzer. |
| `(cd native && cargo run --release -p entia_db_core --example memory)` | Measure live Rust allocations with 100,000 objects and a separate history workload. |
| `mix compile --force` | Rebuild the NIF after changing the native workspace. |

### Source map

| Path | Responsibility |
| --- | --- |
| [Elixir API](../lib/entia_db.ex) | Public functions, selectors, action dispatch, and options |
| [OTP runtime](../lib/entia_db/runtime.ex) and [ETS cache](../lib/entia_db/cache.ex) | Timers, actor delivery, process monitoring, and local projections |
| [Services](../lib/entia_db/service.ex) | Command dictionaries, typed slots, and prepared service actions |
| [Rustler adapter](../native/entia_db_nif/src/lib.rs) | `open`, `prepare`, `execute`, `subscribe`, `unsubscribe`, and `close` |
| [Parser](../native/entia_db_core/src/parser.rs) and [AST decoder](../native/entia_db_core/src/decode.rs) | Text and structured input to the same execution engine |
| [Database](../native/entia_db_core/src/db.rs) and [engine modules](../native/entia_db_core/src/db/) | Commits, views, catalog, queues, and time |
| [Rules](../native/entia_db_core/src/db/rules.rs) | `DEFINE RULE` compilation, trigger detection, and the fixed-point loop |
| [Compact types](../native/entia_db_core/src/compact.rs) | Interned names, shared text, and sorted-vector fields and groups |
| [Storage](../native/entia_db_core/src/store.rs) | redb tables, atomic writes, file migration, [backup and restore](../native/entia_db_core/src/store/backup.rs) |
| [Elixir examples](../test/features_test.exs) and [Rust tests](../native/entia_db_core/tests/) | Executable examples and edge cases |

Additional project notes: see the [changelog](../CHANGELOG.md),
[EAL design](actions.md),
[service dictionaries](actions.md#service-dictionaries),
[rules](rules.md), and
[reference and delivery design](references.md). The design documents
also discuss planned features.
