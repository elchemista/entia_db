# EAL rules

**Implemented (R1)** · A rule describes in EAL "when X happens, do Y". The
database propagates reservations, transfers, and derived state on its own,
by default in the same transaction as the action that causes them. Elixir
does not intervene. Rules are domain-neutral: here an order reserves stock
and a low stock level flags a reorder.

```text
DEFINE RULE reserve_stock
  ON order CREATE
  DO
    REQUIRE item($self.sku).stock >= $self.quantity
    DECREASE item($self.sku).stock BY $self.quantity
    SET $self.status TO "reserved"
END

DEFINE RULE flag_restock
  ON item WHEN $self.stock < $self.reorder_at
  DO
    SET $self.restock TO true
    EMIT "restock_needed" WITH sku = $self.id, stock = $self.stock
END
```

The application only creates the order. The reservation, the order status,
the restock flag, and the event produce **a single revision**: observers
receive the deltas together, and `SIMULATE` shows the full effect in
advance. If there is not enough stock, the rule's `REQUIRE` also undoes the
creation of the order.

The same pattern applies to other domains: a vehicle that uses battery when
it changes hub (`ON vehicle MOVE FROM group hub(*) TO group hub(*)`), a
device that raises an alarm when the temperature crosses a threshold
(`ON sensor WHEN $self.temperature > 80`), a task that closes when its last
subtask is done (`ON EVENT "subtask_done"`).

## Definition

| Statement | Effect |
| --- | --- |
| `DEFINE RULE name ON … [AS $alias] [WHERE filter] DO … END` | Checks and installs the rule. Redefining the same name replaces it. |
| `DROP RULE name` | Removes the rule. |
| `EntiaDB.rules(db)` | Lists the installed rules. |

The statements are sent with `EntiaDB.execute/3` as text, without
parameters. The definition is stored in the catalog, in the same commit, and
recompiled on reopening.

## Triggers and bindings

| Trigger | Fires when | Bindings |
| --- | --- | --- |
| `ON EVENT "name"` | an `EMIT` in the transaction | `$event` (payload, record) |
| `ON type CREATE` | the object is created | `$self` |
| `ON type DELETE` | the object is deleted | `$self` (identity only), `$old` |
| `ON type CHANGE field` | the field's value changes | `$self`, `$old`, `$new` |
| `ON type WHEN condition` | the condition **becomes** true | `$self` |
| `ON type ENTER group g(*)` · `EXIT` | entry into or exit from a group | `$self`, `$group` (`name`, `key`) |
| `ON type ENTER name` · `EXIT` | entry into or exit from a dynamic group | `$self`, `$group` |
| `ON type MOVE FROM group g(*) TO group h(*)` | exit and entry in the same transaction | `$self`, `$jump` (`from`, `to`) |
| `ON type LINK relation` · `UNLINK` | the object creates or removes an edge | `$self`, `$other` (object) |

`g(*)` accepts any key, `g(12)` only the given one. Keyed groups (`DEFINE GROUP g BY field FOR type`) fire
`ENTER`, `EXIT` and `MOVE` when the field changes. `AS $name` renames the
binding in parentheses: `$event`, `$group`, `$jump`, or `$other`.

Records (`$event`, `$old`, `$new`, `$group`, `$jump`) are read-only and are
read with `$name.field`. They can appear in expressions and in identities,
as in `item($self.sku)` or `warehouse($e.site)`. A rule does not see the
parameters of the action that triggered it.

A `WHEN` condition is also evaluated against the object's previous state,
so it can read only fields of `$self` and literals. A missing field makes it
false.

## Semantics

1. The action runs its own body.
2. The engine compares the transaction state with the state seen on the
   previous pass: created and deleted objects, changed fields, groups
   (including dynamic ones), edges, new events.
3. Matching rules fire in deterministic order: by identity, then by rule
   name; events in emission order. Each rule fires at most once per trigger
   instance in the same transaction.
4. The rules' effects produce a new delta, until a fixed point is reached.
5. The commit follows, with persistence, indexes, aggregates, and
   notifications.

`WHERE` **filters**: if it is false the rule does not fire and the action
continues. An error in the body, including a false `REQUIRE`, **aborts the
whole transaction**. The error message names the rule and the object or
event that triggered it.

| Limit | Value | Error |
| --- | --- | --- |
| Cascade depth | 8 levels | `limit_exceeded`, with the rules still active |
| Activations per transaction | 1,024 | `limit_exceeded` |
| Rule statements per transaction | 8,192 | `limit_exceeded` |

`SIMULATE` also returns `fired`, the list of rules that would fire:

```elixir
{:ok, %{fired: [%{rule: "reserve_stock", object: {:object, "order", 1001}, depth: 1},
                %{rule: "flag_restock", object: {:object, "item", "SKU-1"}, depth: 2}]}, _} =
  EntiaDB.execute(db, ~s|SIMULATE CREATE order(1001) WITH sku = "SKU-1", quantity = 8|)
```

## Event lifetimes

Rules can end an [ephemeral actor](guide.md#ending-on-an-event).
Given `DEFINE ACTOR batch STATE work EPHEMERAL UNTIL EVENT "empty" BY batch END`,
the following rule retires the actor whose key matches the depleted bin.

```text
DEFINE RULE empty_bin ON bin WHEN $self.quantity <= 0
  DO EMIT "empty" WITH batch = $self.id
END
```

Synchronous rules process each wave of events before matching lifetimes
are removed. The resulting deletions and field changes can fire further
rules in the same commit. `SIMULATE` includes those effects. A time-based
sample alone does not run the rule.

## Asynchronous rules

```text
DEFINE RULE audit ON item CHANGE stock
  WHERE $new.stock < $old.stock
  AFTER COMMIT DO
    EMIT "reduced" WITH sku = $self.id, previous = $old.stock, current = $new.stock
END
```

The filter is evaluated in the originating transaction. That transaction
stores the source and the job's parameters in the catalog, identified by the
pair `{revision, sequence}`. The body uses the saved trigger records and
reads objects by identity at execution time. Changing or removing the rule
does not alter jobs already queued. `SIMULATE` reports the activations
without queuing them.

The OTP process resumes the queue on reopening. Each successful run commits
its effects and the job's removal together. An error in the body leaves the
original commit intact. The two further attempts happen after 200 and
400 ms. `EntiaDB.after_commit_jobs/1` shows pending jobs and those that
failed permanently. A persistence error leaves the job in the queue. The
asynchronous cascade has at most 8 levels and a budget of 1,024 activations
per origin, shared among child jobs. Queue edits are durable. With the
default `ATOMIC STRONGEST` policy they make the entire commit durable,
including synchronous rule effects. With `ATOMIC RELAXED` the job may
survive a crash even if some of the data that triggered it is lost.

## Current limits and next steps

- Rules fire on EAL actions and message handlers. They do not fire on the
  timer's internal commits: temporal field sampling, TTL expiry, and catalog
  commands.
- Reactions registered with `EntiaDB.when_changed/3` remain active and
  alternate with rules until the fixed point. Converting them into EAL rules
  is the next step.
- Text only: the structured AST form of `DEFINE RULE` does not exist yet.
- **R2.** `START $self.battery RATE -2 PER SECOND MIN 0` and
  `STOP $self.battery` in rule bodies, to tie temporal fields to group entry
  and exit.

[Back to the README](../README.md)
