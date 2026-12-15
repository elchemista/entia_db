# References and data delivery

**Proposal for the Rustler boundary.** Rust holds the authoritative state.
Elixir chooses whether to receive a value, a projection, a reference, or a
binary. To update ten objects, a single action can be sent with ten
identities and the parameters. The number of objects the engine reads stays
distinct from the number of terms transferred to the BEAM.

## Native operations

| Proposed operation | Task |
| --- | --- |
| `open(path, options)` | Opens an instance and returns a database resource. |
| `prepare(db, action)` | Accepts text or AST and returns a plan reusable within the instance. |
| `execute(target, action, params)` | On the database, runs text, AST, a prepared plan, or a registered action. On a snapshot, reads the included fields. On a subscription, manages credits. |
| `try_read(target, op, type, key)` | Attempts a bounded point read without waiting on the normal scheduler. |
| `subscribe(db, selector, options)` | Accepts `WATCH` or an equivalent selector. Returns a subscription resource and starts the stream. |
| `unsubscribe(subscription)` | Stops deliveries and releases the cursor. |
| `close(db)` | Closes the instance, ends subscriptions, and invalidates local plans. |

The Elixir helpers for single reads, projection, materialization, and
batches build requests for `execute`. Consumption acknowledgments go through
the same entry point as control operations on a subscription. Public APIs
can have optional arguments without multiplying the NIFs. The
[language](actions.md) and the executor belong to the Rust core. Only the
adapter knows about Rustler resources and BEAM terms.

### State of the first version

The [`entia_db_nif`](../native/entia_db_nif/src/lib.rs) adapter uses these
forms of `execute`.

| `execute` target | Action | Response |
| --- | --- | --- |
| Database | Text, AST, or plan, with parameters as a map or keyword list | `{:ok, result, revision}` |
| Database | `:info` | Persistent identity, instance, revision, `history_capacity`, `history_count`, `log_start`, objects, and subscriptions |
| Database | `:instance` | Identity of the open instance, read without waiting for the lock |
| Database | `:metrics` | Instance counters, timings, and percentiles |
| Backup path | `:verify_backup` | Identity, revision, number of objects and commits, compression |
| Database | `:backup` with path and compression option | `{:ok, revision}` after the file is saved |
| Prepared plan | `:info` | Required parameters with their use, and the plan's mode |
| `ObjectRef` | `:fetch`, `:fields`, `:info` | Field, projection map, or identity, revision, version, and projection |
| Subscription | `:info` | ID and state |

Restore uses `open({:restore, backup, destination}, options)`. It returns the
new instance's resource after verifying and copying the backup.

Errors arrive as `{:error, {code, phase, message, position, path}}`.
`EntiaDB` turns them into `%EntiaDB.Error{}`. `execute` and `subscribe` run on
dirty I/O schedulers because a commit can wait for disk sync. Plain
`get`, single-object `fetch` and small reference reads first call
`try_read` on a normal scheduler. It bounds work to 64 fields and 16 KiB
of text, uses nonblocking locks, and returns `:retry` if a timer is due,
a lock is busy, or a request needs the full path. The Elixir wrapper then
calls `execute`. `unsubscribe` and `close` also run on dirty schedulers. `prepare` does not acquire the
database lock. When a subscriber dies, the `down` callback removes the
subscription only if the lock is free. Otherwise the removal happens at the
next acquisition: a normal scheduler never waits for a commit in progress.

Actions run in parallel under a read lock: each one records the objects it
read along with their version (`Database::propose`). Actions without
effects, `VALIDATE`, and `SIMULATE` end there. The others take the write lock
(`Database::finish`): if the objects read and the catalog are unchanged the
proposal is committed, otherwise the action runs again on the current state
under the lock. The result is always equivalent to a serial execution. The
write lock covers the durable commit and delivery accounting (`max_pending`
windows, closing on overflow), kept in a separate `Mutex` so that `demand`
does not wait for commits. Term encoding and sending happen after release,
in one lane per subscription: messages stay in revision order within a
subscription, different subscriptions are sent in parallel, and the next
commit proceeds while the previous one delivers. With 2,000 `:materialized`
subscriptions on a 64 KB field, an `execute` takes about 46 ms for
delivery, while a concurrent `info` responds in 24 µs median, with a maximum
of 5 ms caused by the commit. Durable commits are grouped and their fsync
happens outside the lock, so reads no longer wait for it (see Group commit
in the README).

Not yet present at the time: `:binary` mode, delivery credits and
per-observer memory limits, the ETS cache, and measurement of the native
memory freed after the last reference.

## Two ways to refer to F6

| Parameter | Read | Write |
| --- | --- | --- |
| Logical identity `fleet("F6")` | Reads the current version in the transaction. | Applies the action to the current version, with any explicit preconditions. |
| `ObjectRef` returned at revision R | Read directly, returns the immutable snapshot. Passed to an action, it asserts its version: if the object has changed, the action fails with `revision_conflict`. | Uses the identity as the target and automatically checks the object's expected version. |

If Atlas already knows the ID and wants to consume fuel based on the current
balance, it can pass the ID straight to the action. Taking a snapshot first
only to hand it back to Rust would add a read. The reference is useful when
you want to reuse a view already received or act on the observed version.

A reference contains the identity of the open instance, the type, the ID,
the view revision, the object version, and access to the permitted immutable
data. The view revision orders commits. The object version changes with
changes to its state or memberships. A commit on another fleet can advance
the former while leaving the latter unchanged.

**Example.** At revision 42, F6 has 450 units of fuel. The process keeps the
reference. At 43 another action brings F6 to 400. Reading the reference still
returns 450. A new read by identity returns 400. A write based on reference
42 fails with `revision_conflict`. Deleting and recreating the same ID must
also invalidate the old preconditions.

A reference therefore always denotes the same state, whether read directly
or through EAL. To read the current state, pass the identity, for example
with `EntiaDB.Ref.identity/1`. An explicit distinction between `ObjectRef`
(identity with expected version) and `SnapshotRef` (view at a revision) is
still to be evaluated.

Within the transaction, the engine checks the instance and the versions
against the initial state before executing. Several statements on the same
fleet see the earlier changes of the block. Two incompatible versions of the
same object in the same request cause a conflict. Using a reference as a
parameter does not grant write permissions.

## Lifetime and memory cost

- **Local resources.** The adapter represents database, plan, subscription,
  and snapshot as opaque resources. [Rustler `ResourceArc`](https://docs.rs/rustler/latest/rustler/struct.ResourceArc.html)
  shares the native allocation through reference counting. Releasing the
  last BEAM copy depends on the garbage collector. Close databases and
  streams explicitly and monitor subscriber death.
- **Standalone snapshots.** Keep immutable blocks whose lifetime is
  independent of the read transaction. Avoid holding locks, mutable pages,
  or the whole database. After `close`, only data already delivered stays
  readable. Reopening the same path creates a new instance. Reject plans and
  references from the old instance as parameters of new actions.
- **Binaries.** Use [`ResourceArc::make_binary`](https://docs.rs/rustler/latest/rustler/struct.ResourceArc.html#method.make_binary)
  on stable bytes owned by the resource for the binary's whole lifetime.
  [Erlang/OTP ties the binary to the resource](https://www.erlang.org/doc/apps/erts/erl_nif.html#enif_make_resource_binary).
  The handoff can avoid copying an already built buffer. Reading from disk,
  decompression, projection, and building the buffer may still cost copies.
- **Limits.** Account separately for queued bytes and native bytes still
  alive after delivery. A consumption acknowledgment does not free a binary
  that the client keeps. At the limit, suspend new deliveries, signal loss of
  continuity if needed, and reject new allocations beyond quota. No reference
  already delivered may change its content to free memory.
- **Persistence and network.** Use identities, versions, and portable data
  for logs, schedulers, and remote clients. Native references are local to
  the VM.

For a single field, deferred access decodes the requested value. For several
fields, a bulk projection avoids one call per property. Materializing a view
returns only the authorized fields included in the snapshot. An excluded
field produces `field_not_projected`, distinct from absent and null. A very
small projection can be copied into a compact block so that a single field
does not keep a 64 KB object alive.

For the binary format, consider a header with version, schema, and length,
fixed fields, and checked offsets for variable ones. Compare with FlatBuffers
and Cap'n Proto before stabilizing the format. The delivery format can evolve
independently of the on-disk format.

## Subscriptions

The protocol keeps the same `snapshot`, `delta`, and `resync_required`
messages in every mode. `subscription_id` is an integer unique within the
VM, returned by `EntiaDB.subscribe/3` in `%EntiaDB.Subscription{id: …}`. The
rows of a delta are `{:enter, identity, payload}`,
`{:change, identity, payload, removed}`, `{:exit, identity}`, and
`{:event, name, fields}`. The identity has the form `{:object, type, id}`.
A commit's notifications are sent while the database lock is still held:
every observer receives them in revision order. The choice of `delivery`
affects the content of the rows, leaving identity, revision, and event kind
unchanged. An exit carries only the identity.

| Mode | Initial snapshot and entry | Visible change |
| --- | --- | --- |
| `:delta`, default | Requested fields | Only changed values and names of removed fields |
| `:reference` | `ObjectRef` to the view | New immutable `ObjectRef` at the event's revision |
| `:binary` | Binary projection | Binary projection updated to the event's revision |
| `:materialized` | Elixir map of the projection | Updated map of all requested fields |

The replay ring keeps in RAM the versions before and after each commit and
their events. Immutable field maps are shared through `Arc`. Replay rebuilds
the projection at the original revision, including for `:reference`. A
reference already delivered stays readable after the commit is evicted. If
the version needed for a new replay is missing, the engine requests another
snapshot.

With `persistent_history: true`, the window is also kept in the catalog. On
reopening, only the contiguous revisions up to the last recorded one are
recovered. The [history capacity](../README.md#size-the-history-ring) limits
the instance's commits. Resources kept by clients and messages already sent
to the BEAM have an independent lifecycle.

**[Optional ETS cache](../README.md#stream-a-view-into-ets).** The worker
subscribes at the current revision and scans ordered candidates up to an
initial upper bound, resuming after the last key on each page. It holds
one page at a time. Rust enqueues a marker under the delivery lock and
encodes the captured rows after releasing the read lock. The worker applies
the page when it sees that marker. Earlier patches for rows it has yet to
visit are already reflected in that page. A sync marker follows the same
ordering and carries the current revision. On overflow the worker builds
a new generation, publishes it and then deletes the old rows. All writes
go through the Rust core.

[Back to the README](../README.md)
