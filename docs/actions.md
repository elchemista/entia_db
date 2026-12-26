# Entia Action Language

**First version** · Entia Action Language (EAL) is the working name of
EntiaDB's language. The minimal P0 contract is implemented in
[`entia_db_core`](../native/entia_db_core/src/). The
[P0 syntax](#p0-syntax) section describes the form accepted today. The parts
marked P1 and P2 are still proposals.

## Moving a fleet with one call

Atlas prepares this parametric action once. On every trip it sends the plan
reference, a reference to F6, the two sectors, and the fuel cost.

```text
ATOMIC
    REQUIRE $ship IS fleet
    REQUIRE $cost > 0
    REQUIRE $ship.fuel >= $cost
    DECREASE $ship.fuel BY $cost
    SET $ship.status TO "moving"
    MOVE $ship FROM group sector($from) TO group sector($to)
    EMIT "fleet_departed" WITH fleet = $ship.id, destination = $to
    RETURN $ship.fuel
END
```

With 500 units, a cost of 50, and a move from sector 12 to 13, Elixir receives
the value 450 and the commit revision. The engine checks that F6 belongs to
the source sector and that the destination is different. If `MOVE` fails
after the decrement, it also discards the new fuel, the status, and every
event. [Reference semantics](references.md) protect against writes based on
an outdated version.

A second process can watch only the fleets that are moving.

```text
WATCH fleet IN group sector(13)
    WHERE status = "moving"
    RETURN id, health
    ON ENTER, CHANGE, EXIT
```

F6 enters with its ID and health. A fuel change stays invisible. When the
status goes back to `"idle"`, F6 leaves the view even though it still belongs
to sector 13. The plan therefore also watches `status`, a field used by the
filter but absent from the result. `WATCH` opens a subscription separate from
the write block.

## Three inputs, one executor

| Input | Engine work |
| --- | --- |
| UTF-8 text | The lexer and parser produce a syntax tree (AST) with positions for diagnostics. |
| Structured AST | The SDK sends typed nodes and parameters with a format version. The engine checks structure, limits, and allowed operators. |
| Prepared action | The client passes back a local reference to the already verified plan and the new parameters. The engine checks plan validity, types, and current permissions. |

Text and structured actions share a validator. `EntiaDB.prepare/2` returns
a reusable plan tied to the open instance. Each execution binds the
parameters and checks the preconditions against current data.

## Checking EAL offline

Use `EntiaDB.check_syntax/1` to parse a complete UTF-8 input. Use
`EntiaDB.validate/1` to include static checks such as parameter usage,
incompatible query clauses, literal page sizes, cursor format and rule
bindings. Both work without a database and have no side effects.

```elixir
query = "GET task\n  PAGE 0"
:ok = EntiaDB.check_syntax(query)
{:error, %EntiaDB.Error{phase: :validate, position: {2, 3}}} = EntiaDB.validate(query)

:ok = EntiaDB.validate("GET task WHERE state = $state PAGE 20 AFTER $next")
:ok = EntiaDB.validate({:get, {:query, :task, page: 20}})
```

A text error identifies a one-based line and column when available. An AST
error uses `path` inside the versioned action. An offline check cannot tell
whether an index or a registered action exists, whether a supplied cursor
belongs to the current query, or whether the data meets a precondition.
For repeated execution, call `prepare/2` directly. It includes the static
checks and keeps the plan for reuse.

### Checking files in CI

```sh
mix entia.doctor --eal queries/*.eal
mix entia.doctor --eal actions/transfer.eal --syntax-only
echo 'GET task WHERE done = $done PAGE 10' | mix entia.doctor --eal -
```

Each file or standard input holds one complete EAL command, including an
`ATOMIC … END` block, `SIMULATE DO … END`, a catalog declaration, `WATCH`,
`SHOW`, or a fork command. Use separate files for independent commands.
The doctor checks all inputs, prints the first error per failed input and
exits with a nonzero status if any check fails.

```text
queries/tasks.eal:2:3: validate type_error: PAGE needs an integer from 1 to 4096
  PAGE 0
  ^
```

Without `--eal`, the doctor checks [migrations](migrations.md).

## Language capabilities

The seven verbs describe the engine's capabilities. Each verb groups
concrete statements that can share the same plan.

| Capability | Planned statements |
| --- | --- |
| `EXIST` · Identity | `CREATE`, `GET`, `DELETE` |
| `CHANGE` · State | `UPDATE`, `SET`, `INCREASE`, `DECREASE`, `REMOVE` |
| `BELONG` · Membership | `JOIN`, `LEAVE`, `MOVE` |
| `RELATE` · Relations | `LINK`, `UNLINK`, `GET … RELATED TO` |
| `OBSERVE` · Observation | `WATCH` on objects, groups, and later relations, aggregates, and regions |
| `REACT` · Reactions | `DEFINE RULE … ON … DO … END`, `ON MESSAGE`, `EMIT`. See [EAL rules](rules.md). |
| `SEND` · Communication | `SEND` to an object or to the members of a group |

## Minimal P0 contract

| Operations | Semantics |
| --- | --- |
| `CREATE`, `GET`, `UPDATE`, `DELETE` | Identity by type and ID. `RETURN` limits the result. A read can ask for a reference to the projection. |
| `SET`, `REMOVE`, `INCREASE`, `DECREASE` | Targeted changes. Missing numeric fields, wrong types, and overflow abort the action. |
| `JOIN`, `LEAVE`, `MOVE` | Multiple memberships. `JOIN` and `LEAVE` are idempotent. `MOVE` checks the source. |
| `ATOMIC`, `REQUIRE`, `EMIT`, `RETURN` | Statements see the earlier writes of the block. An error discards the whole block. The result is delivered only after success. |
| `WATCH`, `WHERE`, `RETURN`, `ON` | Selection by identity or group, equality filter on one field, projection, and event kinds. |
| `VALIDATE`, `SIMULATE` | Plan check and preview without commit. |

Keywords are case-insensitive. Type and field names are case-sensitive.
Strings use double quotes and preserve spaces and punctuation. `$name`
denotes a parameter. `sector(12)` after `group` identifies the name and key
pair. The parser must consume the whole input and reject duplicate
arguments, unknown operators, and incomplete statements. An error identifies
the phase, the code, and the position in the text or the path of the AST
node. The first version uses a hand-written recursive descent parser with no
dependencies. A comparison with `chumsky` and `winnow` on the same cases is
still to be done.

For P0, execution allows finite blocks with limits on bytes, depth,
statements, objects touched, events, and result size. Actions may use only
internal data. Network calls, arbitrary code, loops, recursion, and
application callbacks are excluded from the commit.

## P0 syntax

An action is an `ATOMIC … END` block or a single statement, which is also
atomic. `VALIDATE` or `SIMULATE` at the start changes the mode. The `;`
between statements is optional and `--` starts a comment.

Use a separate catalog command to declare policies. Multiple declarations
can share one call to `EntiaDB.execute/2`. Each target can occur once.

```text
DEFINE TYPE <type> PERSIST <policy> [FORCE]
DEFINE GROUP <family> PERSIST <policy> [AT LEAST | OVERRIDE] [FORCE]
DEFINE GROUP <family> BY <field> FOR <type>, … [WITHIN <type>] [PERSIST <policy> [AT LEAST | OVERRIDE] [FORCE]]
DEFINE WORLD <name> BY <field> FOR <type>, … [SPATIAL USING <x>, <y> CELL <size>] [PERSIST <world_policy>] END
DEFINE ACTOR <name> [OWNS GROUP <keyed family>] [STATE <type>, …] [MEMBERS GROUP <family>] [MAILBOX <policy>] END
DEFINE ACTOR <name> STATE <type> [MEMBERS GROUP <family>] EPHEMERAL <positive integer> <unit> END
DEFINE ACTOR <name> STATE <type> [MEMBERS GROUP <family>] EPHEMERAL UNTIL EVENT "<event>" BY <field> END
<unit> = MILLISECONDS | SECONDS | MINUTES
DEFINE EVENT <name> [WITH <field> <value type> [OPTIONAL], …]
DEFINE EVENTS STRICT | OPEN
DEFINE AGGREGATE <name> COUNT | SUM | MIN | MAX | AVG [<field>] [BY <field>] OVER GROUP <family>(<key> | *)
<world_policy> = DURABLE | BUFFERED <positive integer> MS
<policy> = <world_policy> | MEMORY
```

`FORCE` is valid only for `MEMORY` and is required when a declaration
makes existing persistent objects volatile. A group family covers all
explicit keys. The strongest `OVERRIDE` replaces the type default, then
the `AT LEAST` groups set the minimum. The default group mode is `AT LEAST`.

`BY <field> FOR <types>` declares a keyed group: each object of those types
belongs to `<family>(<field value>)` and the engine keeps that membership
in step with the field in every commit. Explicit `JOIN`, `LEAVE` and `MOVE`
on that family fail with `keyed_group` for those types. A repeated identical
declaration does nothing. A different field or type list redefines the
group: existing objects move, join or leave in the same commit. Policy
declarations in the same call apply first.

`WITHIN <type>` nests groups: the group `<family>(<key>)` lives inside the
object `<type>(<key>)`, and its members inherit that object's keyed groups,
over several levels. When the container changes group, the engine moves its
members in the same commit; nothing is copied into the members. Inherited
memberships cannot be changed with `JOIN`/`LEAVE` (`keyed_group`).
Within an `ATOMIC` block, membership checks, loops and reductions already
see earlier changes to ancestors. The catalog rejects cycles and ambiguous
paths to the same family. A transfer uses the current descendants at commit,
preserving concurrent edits to their fields.

```text
DEFINE GROUP empire BY player_id FOR fleet
DEFINE GROUP fleet  BY fleet_id  FOR ship, journey WITHIN fleet
DEFINE ACTOR empire OWNS GROUP empire END
-- ship(1) with fleet_id = 1 is in empire(7) while fleet(1).player_id = 7,
-- and owned by {:actor, "empire", 7}; SET fleet(1).player_id TO 8 moves it.
```

`DEFINE WORLD` derives membership from a required integer or string key.
The optional grid maintains spatial cells within each world instance.
`PERSIST` supplies a default for the listed types and their actor mailboxes.
Explicit type and mailbox policies take precedence. See
[World persistence](guide.md#world-persistence-and-the-write-ahead-log).
An actor can read a world through `MEMBERS GROUP`. Write ownership and
object identities stay independent of the world key. See [Worlds](guide.md#worlds).

`DEFINE ACTOR <name> OWNS GROUP <family> END` makes the instance
`<name>(<key>)` the owner of every object in `<family>(<key>)`. The family
must be a keyed group, owned by one actor only. Owned objects need a valid
key, own or inherited (`owner_required`). While an instance is leased (`{:actor, name, key}`),
writes to its objects must present the lease. Moving an object between two
leased owners needs both leases. `MAILBOX` sets the persistence of the
messages sent to `{:actor, name, key}` (world default or `DURABLE`). A buffered
message is written in the same flush as the buffered rows of its commit. A
`MEMORY` message never reaches the disk.

`STATE <type>` makes `<type>(<key>)` the actor's own state: only the holder
of the lease on `<name>(<key>)` writes it. `MEMBERS GROUP <family>` names
the actor's parts, `<family>(<key>)`: the actor reads them but does not own
them. Each part joins or leaves by changing its own field, with its own
owner's lease. A group is an actor that does not take its members (a holon).

`EPHEMERAL` attaches a lifetime to creation of a single persistent `STATE`.
The mailbox can inherit buffered world persistence or use explicit `DURABLE`.
An ordinary update preserves the lifetime.
`EPHEMERAL UNTIL EVENT "done" BY job` removes instance `42` in the
transaction that emits `EMIT "done" WITH job = 42`. Event fields can
include `id`. Object identities remain immutable. After expiration,
further messages require a new instance. See
[Ephemeral actors](guide.md#ephemeral-actors) for the Elixir API and cleanup rules.

`DEFINE AGGREGATE … OVER GROUP <family>(*)` keeps one aggregate for every
group of the family, updated in the commit that changes a member. Each row
carries `group` (the group key), `value` and, with `BY`, `key`. A fixed group
(`OVER GROUP sector(12)`) is the same as `DB.aggregate/3`.

`ATOMIC [STRONGEST | RELAXED] … END` selects persistence for one command.
The default `STRONGEST` saves all persistent changes with the strongest
policy among them; `MEMORY` rows always stay in RAM. `RELAXED` saves each object according
to its own policy, so a crash can leave only part of the command on disk.
Both modes validate and publish one revision in memory. The Elixir AST
accepts `{:atomic, statements}`, `{:atomic, :strongest, statements}` and
`{:atomic, :relaxed, statements}`. See the
[recovery example](guide.md#mixed-transactions).

| Statement | Form |
| --- | --- |
| Identity | `CREATE fleet("F6") WITH fuel = 500, status = "idle"` · `DELETE $ship` |
| Read | `GET fleet("F6")` · `GET fleet("F6") FIELDS fuel, health` · `GET REF $ship FIELDS fuel` |
| Query | `GET fleet WHERE status = "idle" AND fuel > $min ORDER BY fuel DESC LIMIT 10 FIELDS fuel` |
| Bulk change | `UPDATE fleet WHERE status = "idle" SET fuel = fuel + 1` · `DELETE fleet WHERE fuel = 0` |
| Create or update | `UPSERT fleet("F6") WITH fuel = 500` |
| State | `UPDATE $ship SET fuel = 1, status = "idle"` · `SET $ship.status TO "moving"` · `REMOVE $ship.note` · `INCREASE $ship.fuel BY 10` · `DECREASE $ship.fuel BY $cost` |
| Membership | `JOIN $ship TO group sector(12)` · `LEAVE $ship FROM group sector(12)` · `MOVE $ship FROM group sector($from) TO group sector($to)` |
| Control | `REQUIRE expression` · `EMIT "name" WITH field = expression` |
| Result | `RETURN $ship.fuel` · `RETURN $ship.fuel, $ship.id, $cost * 2 AS double` · `RETURN REF $ship FIELDS fuel` |
| Iteration | `FOR EACH fleet $f IN group union($u) DO SET $f.status TO "regrouped" END` |
| Message | `SEND "loot" TO ACTOR empire($f.player_id) WITH amount = 10 AFTER 5 SECONDS` |
| Registered action | `EXECUTE restock WITH item = item(1), n = 4` |
| Schedule | `SCHEDULE ACTION arrive FOR $ship AFTER $t SECONDS WITH port = $to REQUIRE $self.status = "travelling"` · `CANCEL SCHEDULE $key` |

An object is given by a parameter (`$ship`, holding an identity or an
`ObjectRef`) or by a literal identity `type(id)`. The ID is an integer or a
string. `$ship.id` returns the ID and is reserved: `id` cannot be a field.
Expressions accept literals (`null`, `true`, `false`, 64-bit integers, floats,
strings), parameters, fields, `+ - * /`, comparisons `= != < <= > >=`, `AND`,
`OR`, `NOT`, `$x IS type`, `EXISTS type(id)`, `$x IN group name(key)`, and
reductions over the members of a group: `COUNT [type] IN group g(k)`,
`SUM [type.]field IN group g(k)`, and likewise `MIN`, `MAX`, `AVG`.
`COUNT` and `SUM` of an empty group are 0, the others `null`.

`FOR EACH [type] $x IN group g(k) DO … END` runs its statements for every
member, in identity order, inside the same transaction. `$x` is an object;
`GET` and `RETURN` are not allowed inside. Members are the committed ones
plus the action's own writes, with keyed and dynamic groups already
recomputed (also for `IN group`). The membership read is validated like the
objects read: if a member joins or leaves before the commit, the action runs
again on the current state. One action visits at most 4,096 members in all.
`ACTOR name(key)` is a recipient for `SEND`.

### Queries

```text
GET    <type> [clauses] [FIELDS <field>, …]
UPDATE <type> [clauses] SET <field> = <expression>, …
DELETE <type> [clauses]
COUNT  <type> [IN group g(k)] [SCAN] WHERE …       SUM | MIN | MAX | AVG <type>.<field> …
clauses = IN group g(k) | SCAN | WHERE <condition> | ORDER BY <field> [ASC | DESC] | LIMIT <n>
          | PAGE <n> [AFTER <next>]          (GET and SHOW)
```

Clauses can appear in any order, each at most once. `COUNT` and the other
reductions are expressions and take only `IN`, `SCAN` and `WHERE`. A type
followed by `(` is still a single object: `GET fleet("F6")`.

**Fields.** Inside `WHERE` and `SET` a bare name is a field of the object being
examined and `id` is its key. Queries also use the key for projections, ordering
and reductions such as `SUM player.id`. A payload field named `id` written via
`DB.write` remains available through `DB.get`. EAL ignores secondary indexes that
contain that field. In `SET` a missing field is an error.

**Unknown comparisons.** `WHERE` uses the three-valued logic of SQL. A comparison
is *unknown* when a field is missing or `null`, when a parameter is `null`, or
when the two values have different types. `NOT` keeps it unknown, and an object
is selected only if the condition is true. So `status != "idle"` leaves out
objects without `status`, and a misspelled field or a missing pair of quotes
selects nothing, even in `DELETE … WHERE NOT …`. To test for absence write the
literal: `status = null` or `status != null`.

**Checks before running.** The engine rejects queries that cannot mean what they
say: a `WHERE` that reads no field, a constant condition (`1 + 1 = 2`, `OR true`), a
value compared with itself, `> null`, a number compared with a quoted string,
`SET a = true AND b = 5` instead of a comma, or an invalid `LIMIT`. For a type
with a schema, a value that does not match the declared type of a field is a
`type_error`. Syntax errors suggest the EAL form for common SQL habits.

**Indexes.** The engine reads the top-level `AND` terms that compare a field
with a value, then picks the index with the most equalities, then a range, then
the requested order. The whole filter is checked on every candidate, so the
index never changes the result. A composite index leaves out objects that lack
one of its fields. It is used only when the query constrains or sorts by all of
them: an index on `[guild, gold]` serves `guild = 1 AND gold > 5`, not
`guild = 1`. `OR`, `NOT`, `!=` and `= null` do not use an index. Without an index, a
group, a condition on `id`, or a `LIMIT` in key or index order, the query fails
with `index_required` unless it says `SCAN`.

**Order.** The default order is by key. `ORDER BY field` returns only the
objects that have the field, as an index does. Equal values follow the key, in
the same direction.

**Limits.** A query returns or changes at most 4,096 objects, and `IN group`
visits at most 4,096 members. A larger result is an error, never a truncated
list. A `LIMIT` in index order stops reading as soon as it is satisfied. Every
visited object counts toward the work budget below.

**Pages.** `PAGE <n>` in place of `LIMIT` returns `rows` and `next`, a
string that marks where the page ended. `AFTER` continues from there, and `next`
is `nil` on the last page.

```text
GET task WHERE state = "open" ORDER BY priority DESC PAGE 50
GET task WHERE state = "open" ORDER BY priority DESC PAGE 50 AFTER $next
```

The engine can resume directly at the marked position in an ordered index.
A filter on other fields can still require visiting many candidates. The rows
must be in key order or in the order of an index on the fields compared with
`=` followed by the `ORDER BY` field, here `(state, priority)`. When the order
field is fixed by equality, the key breaks ties in the requested direction.
Without a suitable index the query fails with
`index_required` and names the index, or `SCAN` sorts everything for every page.
`IN group g(k)` is paged by `id` without an index, whatever its size.

`next` encodes the sort value and key. Its length depends on their size.
The server stores no cursor state. The token survives a restart and works with
the same type, group, filter, parameter values and order. The page size may change.
Use a parameter for a large token so it stays outside the EAL text limit.
After upgrading from unversioned tokens, start again with the first page.

Rows created or deleted between two pages never repeat others, but a row whose `ORDER BY` field
changes can appear twice or be missed. Page a fork when the list must stand still.

`SHOW … PAGE n` includes the command for the next page when one exists.
If the command exceeds the text limit, use `GET … PAGE n AFTER $next` instead.
From Elixir use `DB.page/4` and `DB.stream/4`, or `EntiaDB.Ecto.page/5` and `EntiaDB.Ecto.stream/5`
for structs.

**Long reads.** A read that may visit many objects, such as `SCAN` or a `COUNT`
over an index, sees the state from when it started, pauses every half
millisecond and lets waiting writers go first.

**Transactions.** A query sees the earlier writes of its block. `UPDATE`
computes all the new values before writing. At commit the engine checks that
the part of the index or type that was read is unchanged. If an object entered,
left or changed there, the action runs again on the current state. Queries
cannot be nested. Joins and grouping belong to groups, relations and
`DEFINE AGGREGATE`.

EAL describes data and simple reactions. Behaviour, simulations and
algorithms belong in the application (Elixir): iteration and reductions are
for small, bounded operations.
Integer division truncates. An ordering comparison between different types
produces `type_error`.

An action produces at most one result, with `GET` or `RETURN`. A single
unnamed `RETURN` returns the value. Several values, or a value with `AS`,
return a map. `RETURN REF` and `GET REF` return an `ObjectRef` with the state
and version at commit. In `SIMULATE` they return the field map, because a
version that was never committed must not become a valid reference.

```text
WATCH fleet("F6") RETURN health ON CHANGE
WATCH fleet IN group sector(13) WHERE status = "moving" RETURN id, health
WATCH IN group empire("A") RETURN fuel
WATCH EVENTS "fleet_departed"
```

`WATCH` accepts only literals. `WHERE` compares a field with a value.
`RETURN` chooses the delivered fields, while `id` is always part of the row.
`ON` limits the event kinds.

In the structured AST a query is `{:query, type, clauses}`, with the clauses
`where:`, `in:`, `order: {name, :asc | :desc}`, `limit:` and `scan: true`, and
`{:field, name}` is a field of the examined object. For example
`{:get, {:query, "fleet", where: {:==, {:field, "status"}, "idle"}}, fields: ["fuel"]}`,
`{:delete, query}`, `{:count, query}` or `{:sum, query, "fuel"}`.

The structured AST uses tuples with string or atom names, inside the
envelope `{:eal, 1, action}`. The full grammar is in
[`decode.rs`](../native/entia_db_core/src/decode.rs).

```elixir
{:atomic, [
  {:require, {:>=, {:field, {:param, "ship"}, "fuel"}, {:param, "cost"}}},
  {:decrease, {:field, {:param, "ship"}, "fuel"}, {:param, "cost"}},
  {:move, {:param, "ship"}, {:group, "sector", {:param, "from"}}, {:group, "sector", {:param, "to"}}},
  {:return, [{:field, {:param, "ship"}, "fuel"}]}
]}
```

### Try several steps

`SIMULATE` tries one action, which can be an `ATOMIC` block (one transaction,
all or nothing). `SIMULATE DO … END` tries a sequence. Each statement or
`ATOMIC` block is a separate step with its own transaction. A step sees the
state left by the previous ones, including the effects of rules and of
`AFTER COMMIT` rules, which run at once.

```text
SIMULATE DO
  UPDATE order SCAN WHERE total >= 20 SET total = total + 5
  EMIT "ship_order" WITH id = 1
  GET order SCAN
END
```

The answer holds the `result`, `changes`, `events`, fired rules, `mail` and
`schedules` of every step, the `failed` asynchronous rules, and the net
`changes` of the whole sequence. Then everything is discarded: no revision, file write, notification, message or
job remains. An error names its step.

The returned revision identifies the snapshot at the start of the sequence.
Each step includes the events, rules, messages and schedules produced by
successful `AFTER COMMIT` jobs.

The simulation is a *virtual fork*. It keeps in memory only the objects it
changes and reads the others from the database. Other processes keep reading and
committing: a long query pauses every half millisecond, lets waiting writers go
first and resumes where it stopped. When a commit replaces an object, open forks receive its previous
value, so a fork always sees the database as it was when it started. Rules,
indexes, registered actions and leases are those of the live database.

Messages are listed but no handler processes them, and scheduled actions do not
run. Definitions are not allowed in a sequence: try them in a fork.

### Work on a fork

```text
FORK trial                  -- a snapshot in RAM
FORK archive PERSIST        -- a snapshot saved on disk
IN FORK trial DELETE order SCAN WHERE total < 25
IN FORK trial DEFINE RULE audit ON order DELETE DO CREATE log($self.id) END
IN FORK trial DO
  EMIT "ship_order" WITH id = 3
  GET order SCAN
END
SHOW FORKS
DROP FORK trial
```

A fork is a separate database that starts from a snapshot, with its own lock and
its own Elixir processes. After the snapshot the two share nothing: changes on
one never reach the other, and work on one does not slow the other's
transactions. Commits continue while the snapshot is taken.

| Mode | Where | Lasts until |
| --- | --- | --- |
| `MEMORY` (default) | RAM | `DROP FORK` or the database closes |
| `PERSIST` | `PATH.forks/name.redb` | `DROP FORK`, also across restarts |

`IN FORK name` accepts any EAL text and returns what the same text returns on a
database. With `DO … END` it runs the steps for real, each in its own
transaction, and returns the result and changes of each like `SIMULATE DO`. If a
step fails, the ones before it stay in the fork. `AFTER COMMIT` rules, timers and
scheduled actions run in the fork on their own, as in any database. Handlers and
callbacks registered from Elixir are not copied.

A persistent fork does not include `MEMORY` objects. From Elixir use
`DB.fork/3`, `DB.get_fork/2`, `DB.forks/1` and `DB.drop_fork/2`. Closing a
named fork discards an in-memory copy. A saved copy reopens on first use.
Drop persistent children before dropping their parent.

A database opened with a namespace stores its forks under
`PATH.forks/ns-<hex-encoded namespace>/`. Older builds could save forks in
the shared directory when the namespace option used a string key. The engine
leaves these files in place. Verify their origin before moving a database
and its companion WAL together while the databases are closed.

### Call a registered action

`EXECUTE name WITH parameter = value, …` runs an action registered with
`DEFINE ACTION` inside the same transaction, also in `FOR EACH` and in rules.
Dotted names such as `shop.add` work directly. Use double quotes for names
containing spaces or punctuation, as in `EXECUTE "add-item"`.
Pass `type(id)` for an object and an expression for a value. `$name` alone is
passed as it is. The action receives only the listed parameters. The last result
of a block is its result. Calls nest up to 8 levels.

### Declare events

`DEFINE EVENT ship_order WITH id integer, note string OPTIONAL` declares the
fields of an event. Every `EMIT` of that name, from EAL, rules or Elixir, must
match. Value types are `integer`, `float`, `number`, `string`, `boolean` and
`bytes`. Other events stay allowed until `DEFINE EVENTS STRICT`, which rejects
undeclared names with `unknown_event`. `DEFINE EVENTS OPEN` lifts it and
`DROP EVENT name` removes a declaration.

### Describe actors and follow events

A description tells who an actor is, who it is related to, which events it
answers and with what effect. It says nothing about how, so it also fits
behaviour written in Elixir.

```text
DESCRIBE ACTOR company "Receives orders and organises the work"
  RELATION employs MANY worker BY company_id
  ON order_received EFFECT "creates a task and assigns it" THEN task_assigned TO worker
  ON task_done EFFECT "closes the order"
END

DESCRIBE ACTOR worker "Prepares orders in the warehouse"
  RELATION works_for ONE company BY company_id
  ON task_assigned EFFECT "prepares the goods" THEN task_done TO company
END
```

- `RELATION verb ONE | MANY other [BY field]`. With `ONE` the field is in this
  actor, with `MANY` in the other. Without `BY` the relation is a
  `LINK … AS verb`.
- `ON event EFFECT "…" [THEN event [TO actor], …]`. `THEN` names the events that
  follow, and joins one actor to the next.

Descriptions document the system and are saved with it. They do not run anything.
A new `DESCRIBE ACTOR` replaces the old one and `DROP DESCRIPTION name` removes
it.

The answers are EAL too. A list is made of commands that open the next level, and
a comment tells what each one is.

| Command | Answer |
| --- | --- |
| `SHOW ACTORS` | one `SHOW ACTOR name` per actor |
| `SHOW ACTOR worker` | its `DESCRIBE ACTOR … END`, ready to edit and send back. Comments add what other actors say: who causes each event, their relations with it, and events nobody answers |
| `SHOW worker(7)` | what that object is related to, and what can happen to it |
| `SHOW task WHERE …` | the same for everything a search finds |
| `TRACE order_received` | every answer in order, from actor to actor |
| `SHOW EVENTS` | `DEFINE EVENT` or `EMIT`, with who answers |
| `SHOW ACTIONS` | how to call each registered action |
| `SHOW TYPES` | how to read each type, with fields and indexes |
| `SHOW RULES`, `SHOW GROUPS` | their definitions |

```text
> TRACE order_received
ACTOR company ON order_received EFFECT "creates a task and assigns it" THEN task_assigned TO worker
ACTOR worker ON task_assigned EFFECT "prepares the goods" THEN task_done TO company
ACTOR company ON task_done EFFECT "closes the order"
```

`SHOW` accepts a type with the clauses of `GET`. `GET` returns the data, `SHOW`
explains them: who is related to the objects found, grouped, and the events those
actors answer.

```text
> SHOW task WHERE state = "late"
-- 3 task found
GET task(10)
GET task(20)
GET task(30)

-- related
SHOW ACTOR worker(7)  -- performs task(20)
SHOW ACTOR worker(8)  -- performs task(10), task(30)

-- what can happen
ACTOR worker ON task_assigned EFFECT "prepares the goods" THEN task_done TO company
```

It follows one level of relations. Run one of the lines to go further. Relations
come from the descriptions, in both directions, so `task` needs none of its own.
Each part lists up to 20 lines, then a count or the query that reads them all. Fields of a type without a schema are deduced from its first 100
objects.

**Budgets.** Besides the limits below, one action (with the rules it fires)
does at most 1,000,000 units of work (statements, evaluated expressions,
visited group members) and produces at most 64 MiB of strings and binaries in
its expressions. Past either budget it fails with `limit_exceeded`.

`SCHEDULE ACTION <action> FOR <object> AFTER <expression> SECONDS | MINUTES |
MILLISECONDS [WITH name = expression, …] [REQUIRE <expression>] [KEY
<expression>] [EXPIRES AFTER <expression> <unit>] [PRIORITY <expression>]` and
`CANCEL SCHEDULE <expression>` are statements: they can appear in `ATOMIC`
blocks and rule bodies and commit with the action. The registered action runs
at the deadline with `$self` set to the object (see the README). `DEFINE SPATIAL GROUP <name> FOR <types> USING <x>,
<y> CELL <size>` keeps objects in the group of their cell, `<name>("cx:cy")`.

**P0 limits.** 64 KB of text, 256 statements, depth 32 (including nested
`FOR EACH`), 256 nested binary operators per expression (long
`AND` and `OR` chains are balanced and do not count), names up to
255 bytes, strings up to 1 MB, 1,024 fields per object, 4,096 modified
objects, and 256 events per action.

## Execution and tools for agents

| Request | Result and guarantees |
| --- | --- |
| `VALIDATE` | Prepares an action on an open database, checks any supplied arguments and reports the expected parameters without executing the action. |
| `SIMULATE` | Uses the same executor on an isolated view at revision R. Returns allowed differences, objects involved, and expected events. Leaves data, in-memory history, revisions, mailboxes, and streams untouched. |
| `EXECUTE` | Re-evaluates permissions, versions, and preconditions in the real transaction. An earlier simulation does not reserve resources. |
| Actor dictionary | The service provides, in one call, the available actions, keywords, parameters, and examples. |

A concurrency test simulates a transfer of 500 resources, then spends part
of the balance from another transaction. The actual execution must fail if
the remaining balance is insufficient. No simulated event may reach an
observer.

## Registered actions and behavior

`DEFINE ACTION inventory.add AS INCREASE $item.qty BY $n` stores the
action source in the catalog. The engine rebuilds the plan on reopening.
Call it with `EXECUTE inventory.add` and supply the parameters separately.
Use double quotes for names with spaces or punctuation, as in
`DEFINE ACTION "add-item" AS RETURN $n + 1` and `EXECUTE "add-item"`.
The same parser handles definitions, calls and offline checks.

**P1 · Messages and reactions.** `DEFINE OBJECT` describes fields and
indexes. `SEND` enqueues a message under its destination policy. A declarative `ON MESSAGE`
handler or an OTP process holding the lease processes each message with an
atomic update and acknowledgment. For a group, pin the recipients to a
revision and track delivery to each one separately. An error on one fleet
does not undo the work already committed by the others.

Synchronous rules use the transaction's budget and rollback.
[`AFTER COMMIT` rules](rules.md#asynchronous-rules) use a durable queue
separate from the replay history.

**P2 · Time.** `AFTER`, `AT`, and `EVERY` record persistent deadlines, the
action identity, and the version. Verify recovery after restart, deduplicate
by occurrence, and define a policy for missed recurrences.

## Integration with Kinetic

The comparison with `spectre_kinetic` at revision `632b76b` covers
`SpectreKinetic.Parser` and its parsing tests. We adopt the leading verb,
named arguments, and the duplicate key check. Kinetic can also interpret free
arguments and prepare application proposals. EntiaDB requires exact
identifiers and a closed grammar for every write. An external adapter can
convert an approved proposal into an action name and parameters. Spectre,
Kinetic, GAM, and GIP remain optional.

## Service dictionaries

**Implemented for Atlas and GIP.** The service knows the actions available to
the actor. A single function returns the complete dictionary for that
context, examples included. The actor can also receive it directly at
creation and reuse it until the next catalog or permission change. The API is
described in [Definition and use](#definition-and-use).

With Kinetic, the adapter can build the dictionary with
`SpectreKinetic.dictionary/1` or pass a ready-made structure to
`SpectreKinetic.render_al_prompt/2`. For a selected fleet, Atlas could return
this value.

```elixir
%SpectreKinetic.Dictionary{
  action_ids: ["atlas.move_fleet"],
  keywords: ["SEND", "FLEET", "TO"],
  slots: ["id"],
  examples: ["SEND FLEET TO 13", "SEND FLEET TO 42"]
}
```

The dictionary and the execution plan derive from the same service
definition. The actor receives the examples. The service keeps the binding
rule, the selected fleet, and the prepared plan.

| Service | Phrase | Action | Values supplied by the service |
| --- | --- | --- | --- |
| Atlas | `SEND FLEET TO {id}` | `atlas.move_fleet` | Reference to the selected fleet and source sector |
| Atlas | `INVIA FLOTTA AL SETTORE {id}` (Italian) | `atlas.move_fleet` | Same context |
| Inventory | `PUT {id}` | `inventory.put` | Active inventory and authorized quantity |

With `SEND FLEET TO 13`, the Atlas dictionary recognizes the whole phrase and
converts `id` to an integer. The service checks permissions on the selected
fleet and binds the `to` parameter to the value 13. The command uses a
prepared plan with the APIs already available. This example moves an
existing fleet from sector 12 to 13.

```elixir
{:ok, move} =
  EntiaDB.prepare(db, """
  ATOMIC
      REQUIRE $ship IS fleet
      MOVE $ship FROM group sector($from) TO group sector($to)
  END
  """)

{:ok, ship} = EntiaDB.get(db, EntiaDB.object("fleet", "F6"), ref: true)
{:ok, nil, revision} = EntiaDB.execute(db, move, ship: ship, from: 12, to: 13)
```

The service reuses `move` for several commands while the instance stays
open. The user's text supplies only the declared parameters. Reject
ambiguous phrases, values of the wrong type, extra text, and missing
context. A service might call its own operation `put`. In EAL today, moving
between groups is `MOVE`.

GIP can use the identifier and parameters of the same action directly. The
phrase and the structured call produce the same request. Authorization and
execution stay separate from text recognition. The dictionary lives in the
service adapter, and external operations stay outside the Rust transaction.

### Definition and use

`EntiaDB.define_service/3` receives the service's actions. Each action
declares the EAL text or AST, the phrases with `{name}` slots, the parameter
and type of each slot, the parameters supplied by the service, and examples.
EntiaDB prepares the plan and matches the required parameters against slots
and context. It also checks that every example selects its own action. A
definition that fails the checks is not registered.

```elixir
{:ok, 1} =
  EntiaDB.define_service(db, :atlas, [
    %{
      id: "atlas.move_fleet",
      action: """
      ATOMIC
          REQUIRE $ship IS fleet
          MOVE $ship FROM group sector($from) TO group sector($to)
      END
      """,
      phrases: ["SEND FLEET TO {id}", "INVIA FLOTTA AL SETTORE {id}"],
      slots: %{id: {:to, :integer}},
      context: [:ship, :from],
      examples: ["SEND FLEET TO 13"]
    }
  ])

{:ok, dictionary} = EntiaDB.dictionary(db, :atlas)
# %{action_ids: ["atlas.move_fleet"],
#   keywords: ["SEND", "FLEET", "TO", "INVIA", "FLOTTA", "AL", "SETTORE"],
#   slots: ["id"], examples: ["SEND FLEET TO 13"]}

{:ok, request} = EntiaDB.Service.resolve(db, :atlas, "SEND FLEET TO 13")
{:ok, ^request} = EntiaDB.Service.resolve(db, :atlas, {"atlas.move_fleet", %{id: 13}})
{:ok, nil, revision} = EntiaDB.Service.execute(db, :atlas, request, ship: ship, from: 12)
```

The dictionary has the same keys as `SpectreKinetic.Dictionary`. Keywords
and slots follow their order of appearance in the phrases.
`struct!(SpectreKinetic.Dictionary, dictionary)` produces the structure
expected by `SpectreKinetic.render_al_prompt/2`. EntiaDB does not depend on
Kinetic.

| Rule | Behavior |
| --- | --- |
| Keywords | Compared case-insensitively. A value in double quotes does not count as a keyword. |
| Slots | 64-bit `:integer`, `:float`, and `:string`. Strings with spaces are written in double quotes. |
| Phrases | Each phrase contains all declared slots and at least one keyword. Two phrases with the same words and the same slot types in the same positions are rejected. |
| Rejections | `:unknown_command` with no match or with extra text, `:ambiguous_command` for several actions, `:invalid_slot` for a value of the wrong type, `:missing_context` for missing context. |
| Versions | Every redefinition increments the version. A request resolved against an earlier version gets `:stale_request`. |

Services use one ETS table per open instance. To keep them in the catalog,
use `EntiaDB.define_service(db, :atlas, actions, persist: true)`. The engine
stores the definition and version. On reopening and restore, Elixir rebuilds
the plans and the dictionary. Later redefinitions are persistent too.
Permission management stays with the application.

[Back to the README](../README.md)
