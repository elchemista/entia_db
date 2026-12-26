# Changelog

## Unreleased

- **[Pages](docs/actions.md#queries).** `GET … PAGE n AFTER $next` walks a list of any
  length at the same cost per page, without state in the database. `DB.page/4`,
  `DB.stream/4`, `EntiaDB.Ecto.page/5` and `EntiaDB.Ecto.stream/5` use it.
- **Long reads.** `SCAN` and other long queries no longer stop writers.
- **[Actor descriptions](docs/actions.md#describe-actors-and-follow-events).**
  `DESCRIBE ACTOR` states who an actor is, its relations, the events it answers
  and their effects. `SHOW ACTOR` and `TRACE event` let an agent walk from one to
  the next.
- **[Simulated sequences](docs/actions.md#try-several-steps).** `SIMULATE DO … END`
  runs several steps in memory, with rules and events, and returns the result and
  changes of each. It is a virtual fork: it stores only touched objects, sees the
  state from when it started and does not stop writers.
- **[Named forks](docs/actions.md#work-on-a-fork).** `FORK name` takes a snapshot
  into a separate database with its own processes, in RAM or saved with
  `PERSIST`. Use it with `IN FORK name …`, list with `SHOW FORKS` or `DB.forks/1`,
  remove with `DROP FORK name`. Snapshots no longer stop writers.
  `SIMULATE` and `DB.explain/3` also list `schedules`.
- **Catalog for agents.** `DEFINE EVENT` declares and checks event fields, and
  `DEFINE EVENTS STRICT` rejects unknown names. `SHOW` lists types, events,
  actions, rules, actors and groups as EAL text. `EXECUTE name WITH …` calls a registered
  action inside a block, a loop or a rule. A database that uses `DEFINE EVENT`
  cannot be opened by earlier versions.
- **[Queries in EAL](docs/actions.md#queries).** `GET player WHERE guild = 1 AND
  gold >= 100 ORDER BY gold DESC LIMIT 10` returns a list. `COUNT`, `SUM`, `MIN`,
  `MAX` and `AVG` accept `WHERE`. `UPSERT`, `UPDATE … WHERE … SET` and
  `DELETE … WHERE` write. A query uses the best index and fails with
  `index_required` when none applies, unless it says `SCAN`. Commits detect
  objects that entered or left a result. A missing field or a value of another
  type never matches, and conditions that select everything by mistake are
  rejected.
- **[Catalog migrations](docs/migrations.md).** Generate, apply and inspect
  versioned files with Mix or use `EntiaDB.Migrator` on an open database.
  New fields can have constant lazy defaults. Pending files commit together
  without rewriting objects. Validate a plan in memory with `mix entia.doctor`
  and add `--backup PATH` to rehearse it against saved data. Deploy a compatible engine
  before migrating and keep it when rolling back application code.

- **Memory.** The storage page cache is limited to 8 MiB. Objects already live
  in memory, so the previous 1 GiB default kept a second copy of the file: 73 MiB
  less for a 104 MiB database. `DB.memory/1` estimates where the rest goes, by
  object type.
- **Lighter sets.** Groups, indexes and type lists with up to 64 members are
  exact vectors instead of trees, which reserved room for eleven. Equal strings
  up to 40 bytes, so also UUIDs, exist once. A 233 MiB game database takes
  305 MiB instead of 398. `DB.etf/1` compresses terms over 4 KiB.
- **Typed records.** Loading a record is about twice as fast. Schemas that
  define `__entia_maps__/0` as `:etf` store their maps in binary form instead
  of JSON, with the same values on read. Old rows still load.
- **Cache notices.** `notify: true` on a cache tells its owner which rows
  changed once they are readable, so a derived projection needs no second
  subscription. `DB.mark/2` asks a subscription to confirm that every earlier
  commit has been delivered.
- **Bounded EAL recursion.** A long operator chain or nested `FOR EACH` could
  exhaust the native stack and stop the Erlang VM. Expressions now accept 256
  nested operators and `FOR EACH` counts toward the depth limit of 32. Long
  `AND` and `OR` chains are balanced.
- **WAL recovery.** A final frame whose pages reached the disk out of order no
  longer prevents opening. It is discarded with a warning and counted in
  `wal_discarded_bytes`. Damage before another frame is still an error.
- **EAL fixes.** `MIN` and `MAX` skip `NULL`. `EMIT` in `FOR EACH` respects the
  limit of 256 events. Float `SUM` and `AVG` aggregates keep small values when
  a large one leaves and recover after exceeding the largest float. Errors at the end of the text point there.
- **Schedules.** Scheduled actions and `AFTER COMMIT` jobs wait for an active
  lease instead of failing after three attempts. `SCHEDULE` and `CANCEL
  SCHEDULE` on one key follow statement order. `SIMULATE` checks schedules.
- **Failure isolation.** A native panic during a commit returns
  `:storage_uncertain` to every waiting caller instead of blocking them.
- **Declarations.** A rejected `DEFINE AGGREGATE` or `DEFINE SPATIAL` no longer
  leaves the groups declared before it applied without notifying subscribers.
- **Transactions.** `EntiaDB.Transaction` groups record changes, claims and
  mail in one optimistic commit. It is serializable: a record that
  enters or leaves an earlier index read, range or scan is a conflict. One
  fixed-size check per query replaces a check per record.
- **Ranges.** `range/6` accepts `limit:` and `order: :desc`. Typed range
  streams read the first page of keys and the rest only when needed. `{:patch, id, fields, remove: names}` removes
  fields in a write.

- **Write-ahead log.** `DB.open(path, wal: true)` syncs each durable batch
  to a checksummed log. OTP checkpoints it to redb. Reopening recovers
  outstanding batches even when switching back to direct redb writes.
  Backups remain self-contained. Metrics include `wal_bytes` and `wal_checkpoints`.
- **World persistence.** `DEFINE WORLD scene BY map FOR ship PERSIST BUFFERED 50 MS END`
  sets the default for state and inherited actor mailboxes. Buffered
  objects can carry clocks, expiry, messages and scheduled work. Explicit
  type and mailbox policies still apply. Forks include pending catalog edits.

- **Actor performance.** Point reads resolve a single state in the native
  read path. The catalog indexes owners by type. Patches retain unchanged
  index entries and group memberships. Large acknowledgments index lease
  tokens and wake the runtime once per batch when mail remains.
- **Storage diagnostics.** `storage_us` includes backend commits outside
  the engine lock. `physical_writes` also counts successful background
  flushes and reservations.

- **Event lifetimes.** `EPHEMERAL UNTIL EVENT "done" BY job` ends an
  actor on a matching event. `temporary/5` and `ttl/3` also accept event
  selectors. `emit/3` and `{:emit, name, fields}` in a write share the
  transaction with the resulting updates and deletions.
- **Ephemeral actors.** `DEFINE ACTOR signal STATE beacon EPHEMERAL 30 SECONDS END`
  persists the deadline alongside the new state. Expiration clears mail,
  schedules targeting that state, field clocks, memberships and leases.
- **Single-state addresses.** Use an actor address for reads, batch mutations,
  clocks and acknowledgment updates. Register EAL handlers with
  `on_message(db, {:actor, family}, name, eal)` using `$self` and `$actor_key`.
- **Temporary fields.** `temporary/5` writes an optional field with a
  persistent removal deadline. Clock and TTL changes check owner leases.
- **Process references.** `pid/1`, `encode_pid/1` and `decode_pid/1` carry
  local references. `lease_owner/2` resolves the current lease holder.
  Renewals preserve the process monitor and both atom and string family
  names route to the same partition.

- **Worlds.** `DEFINE WORLD … BY … FOR … [SPATIAL USING … CELL …] END`
  maintains instance and optional cell membership in the same commit.
  `EntiaDB.world/3` and `EntiaDB.World` expose typed selectors, bounded
  cell enumeration and live observation without a process per world.
- **Actor activation.** `on_ready/3` and `off_ready/2` signal unclaimed
  actor mailboxes through the existing timer. Due work survives a worker
  exit or a database restart according to the mailbox persistence policy.
  Releasing an expired token now clears its stale lease without disturbing
  a replacement owner.

- **Trees of one type.** `DEFINE GROUP orbit BY parent_id FOR body WITHIN
  body` nests a type in itself. A body inherits from its container the
  families it does not hold by itself (an empty key field, or a `WITHIN`
  path that finds nothing); the nesting family stays direct. Reparenting
  moves the subtree in the same commit, parents first. Cycles between
  instances fail with `:cyclic_containment`; more than 32 levels with
  `:limit_exceeded`. Transactional group reads follow the same rule.
- **Relational subscriptions.** A reverse index routes live changes to the
  affected view rows. Identical subscriptions share dependencies. New
  metrics expose index size and the number of views and rows evaluated.
- **Transactional overlay.** Dependent EAL actions and native writes,
  including append, can share one redb transaction. Each keeps its own
  revision, results, side effects and replay entries. Aggregate rows follow
  each staged revision, including reversals. Failed changes roll back only
  touched contributions. Persistent aggregate history supports detached I/O.
- **Recovery and leases.** Uncertain storage outcomes require reopening.
  Lease transfers and partition resets wait for affected in-flight owners.
- **Backpressure.** Configurable commit queue and batch limits reject excess
  work with `:overloaded`. A bounded delivery pool preserves per-subscription
  order, shares binary compression and requests resync on overflow.
- **Concurrent reads.** Snapshot, aggregate, membership, index and history
  reads use the published revision during durable batch writes.
- **Rust core API.** `WriteOp::Append` assigns its key at staging time.
  `Staging::Deferred` is removed. `Database::reset_partition` returns a
  result so callers can handle `lease_busy`. `Payload::Binary` holds a
  shared lazy projection. Use `.bytes()` for its encoded ETF.
- **Diagnostics.** Queue sizes, high-water marks, overloads, delivery workers
  and waits for publication are available via `metrics/1`.
- **Verification.** Added deterministic storage failures before and after the
  physical commit, lease and aggregate regressions, and `bench/overlay.exs`.
  `mix test --include load --include crash` also exercises forced BEAM
  termination and actor load.
- **Delivery outside the database lock.** Notifications are queued in
  revision order during the commit and sent afterwards without holding the
  database lock: a slow delivery no longer blocks the next commit.
  `open(…, max_pending: n)` sets a window for direct subscriptions without
  their own (`max_pending: :infinity` opts out).
- **Partitioned runtime.** Rust keeps an index of the mailboxes with work per
  partition; `take_ready` returns a batch of due messages already marked in
  flight, in proportion to the messages taken, not to the leases. Elixir runs,
  per database and on demand, a coordinator (one timer, coalesced wake-ups),
  N partitions (claim, renew, release, monitors, batch delivery), an executor
  (scheduled actions, AFTER COMMIT jobs, TTLs) and a persister (flush).
  `open(…, runtime: [workers: n, batch_size: b])`. A crashed partition
  releases its leases; their messages wait for the next owner.
- **Action budgets.** At most 1,000,000 units of work and 64 MiB of
  temporary strings and binaries per action, rules included.
- **Spatial groups.** `DEFINE SPATIAL GROUP nearby FOR ship USING x, y CELL
  500` keeps objects in the group of their cell. `DB.spatial_cell/3` and
  `DB.spatial_cells/4` compute the keys to subscribe to.
- **Scheduled actions.** `SCHEDULE ACTION … FOR … AFTER …` with `WITH`,
  `REQUIRE`, `KEY`, `EXPIRES AFTER`, `PRIORITY`, and `CANCEL SCHEDULE`, as
  EAL statements in actions and rules (expressions and parameters allowed);
  `DB.schedule/4`, `DB.cancel_schedule/2` and `{:schedule, …}` in `write/3`.
  Removed in the same commit as the effects: never runs twice.
- **Explain.** `DB.explain/3`: changes with field and group differences,
  rules, events, messages and notified subscriptions, plus a `basis` for
  `execute(db, action, params, expect: basis)`, which fails with
  `:stale_simulation` if the state read has changed.
- **Fork.** `DB.fork/1`: an isolated, RAM-only copy to try actions on.
- **Views that follow relations.** `subscribe(…, related: [alias: {relation,
  :outgoing | :incoming, fields}])` adds `alias.field` to rows and sends
  deltas when the related object changes.

- **Nested groups.** `DEFINE GROUP fleet BY fleet_id FOR ship WITHIN fleet`:
  members inherit the keyed groups of their container object, over several
  levels, and follow it in the same commit when it changes group. Ownership
  reads own and inherited groups, so a ship is owned by its fleet's empire
  without copying the empire into the ship.

- **Groups as actors (holons).** `DEFINE ACTOR union STATE alliance MEMBERS
  GROUP union END`: `STATE` types are the actor's own state, written only
  under its lease; `MEMBERS` names its parts, which stay with their own
  owners and join or leave by themselves. `DB.actor_members/2`.
- **Aggregates per group of a family.** `DEFINE AGGREGATE name MIN speed OVER
  GROUP union(*)` (also from `DB.aggregate/3` with `group: {:union, :*}`)
  keeps one row per group, updated in the commit. `DB.aggregate_value/3`.
  EAL `DEFINE AGGREGATE` also accepts a fixed group.
- **EAL iteration and reductions.** `FOR EACH [type] $x IN group g(k) DO …
  END`; `COUNT`, `SUM`, `MIN`, `MAX`, `AVG` `… IN group g(k)` in
  expressions; `SEND "name" TO ACTOR name(key)`.

- **Actors own their objects.** `DEFINE ACTOR name OWNS GROUP family END`
  over a keyed group. `DB.claim(db, {:actor, name, key})` leases an
  instance; while leased, only its holder writes the instance's objects.
  Owned objects need a valid key (`:owner_required`). A transfer between
  two leased owners needs both leases: `DB.write/3` and `DB.execute/3`
  accept a lease or a list of leases. Leases carry an `epoch` that grows
  across reopens. New `DB.owner/2`. Rust: `Grants` replaces the single
  optional lease in `run`, `propose`, `finish` and `write_with`.

- **Actor mailboxes with their own persistence.** `DEFINE ACTOR name
  MAILBOX BUFFERED 50 MS END` (also `DURABLE`, the default, and `MEMORY`);
  `OWNS GROUP` is optional. A buffered message is flushed together with the
  buffered rows of the commit that sent it. `DB.write/3` accepts
  `{:send, target, name, payload, after: ms}` and `{:ack, message}`, so a
  departure and its arrival message, or a message's effects and its
  acknowledgement, commit together. An acknowledged message is gone: a
  redelivered duplicate fails with `:not_found`. Rust: `WriteOp::Send` and
  `WriteOp::Ack`.

- **Keyed groups.** `DEFINE GROUP empire BY player_id FOR fleet, colony`
  keeps each object in `empire(<player_id>)` in the same commit as the
  write, including `write/2` batches. Existing objects enter when the group
  is defined or redefined. Explicit `JOIN`/`LEAVE`/`MOVE` on the family fail with
  `:keyed_group`. A `PERSIST` clause can follow the declaration.

- **Background flush and fewer fsyncs.** The runtime worker writes
  buffered rows outside the database lock, so reads and buffered commits no
  longer stall behind a disk sync. A durable commit writes earlier buffered
  rows in its own transaction (one fsync instead of two). Each flush reserves
  revision numbers in a separate `reserved` meta key, so later buffered
  commits stay off the disk. A failed flush requeues its rows. A database
  resource collected without `close/1` still flushes. Commits with only
  events skip the disk when their revision is already reserved.

- **Persistence in EAL.** `DEFINE TYPE` and `DEFINE GROUP` persist
  type defaults and explicit group policies in the catalog. Existing
  rows can change policy. A downgrade to memory requires `FORCE`.
  Mixed writes now default to `ATOMIC STRONGEST`: persistent rows take
  the strongest policy, `MEMORY` rows never reach the disk. Use `ATOMIC RELAXED` or
  `write/3` with `atomic: false` for per-object durability and possible
  partial recovery. Rust callers constructing an `Action` directly
  should set `relaxed: false` for the default.

- **Streaming ETS views.** `cache/3` and `open/2` with `caches:` load one
  page at a time alongside ordered deltas. Views support names, async
  loading, optional compression, consistent multi-row reads and a sync
  barrier. Existing `cache: :ets` subscriptions keep their defaults.
- **Opaque bytes and ETF.** `bytes/1` and `etf/1` store opaque fields.
  Ecto supports per-field ETF encoding and still reads JSON rows. Files
  containing byte values require a version that supports the new type.
- **Read performance.** Bounded point and reference reads try the normal
  scheduler. Field maps are built in one operation. Batches reuse encoded
  field names. `fetch/3` and `EntiaDB.Ecto.get_many/3` read many keys of
  one type in order.

- **Post-commit callbacks.** `EntiaDB.watch/4` and `EntiaDB.Watch.handle/3`
  let a GenServer update its own protected ETS view. A lost delivery window
  triggers a fresh subscription and a reload.

- **Batch index lookups.** `find_many/4` reads multiple simple or composite
  keys from a single revision, skipping duplicate keys and missing rows.

- **Reopening existing schemas.** `index/4` accepts `if_not_exists: true`
  to reuse an identical definition. `EntiaDB.Ecto.prepare/3` uses it and
  still reports a uniqueness mismatch. Ecto reads also recover the primary
  key of objects created by EAL.

- **Ecto schemas as objects.** `EntiaDB.Ecto` (requires the optional `ecto`
  dependency) maps a schema struct to an EntiaDB object and back: type =
  source, key = primary key, one field per schema field. Timestamps are
  stored as integer microseconds; maps, arrays and embeds as JSON; nil fields
  are omitted. `insert/2` and `update/3` validate changesets and check
  versions; `fetch`, `find` and `all` return structs with their versions;
  `put_op/1`, `delete_op/1` and `expect/2` build `write/2` batches. It does
  not run Ecto queries.
- **Bulk reads and optimistic batch writes.** `fetch/2`, `find/4` and
  `scan/2` return `{key, version, fields}` rows under a read lock, so they
  run in parallel. `write/2` applies `:put`, `:patch` and `:delete`
  operations in one commit, after `{:expect, identity, version}` checks on
  the committed state. It accepts up to 4,096 modified objects, with no
  statement limit. Rules, indexes and subscriptions react as for
  `execute/3`. In Rust: `Database::write` with `WriteOp`.
- **Persistent history.** `persistent_history: true` keeps the window of
  commits, events, and view deltas in redb. `since` and `at/3` resume from
  the contiguous window even after a restart. The default mode stays RAM.
- **Schemas and indexes.** `schema/2` and `migrate_schema/5` handle versions,
  renames, removals, default values, and conversion with atomic rollback.
  `index` and `lookup` accept composite keys. `range/6` queries ordered
  indexes with inclusive or exclusive bounds.
- **AFTER COMMIT rules.** A persistent queue keeps the trigger bindings and
  the source. The OTP worker runs the job in a later commit.
  `after_commit_jobs/1` also exposes failures after three attempts.
- **Performance.** `metrics/1` and `diagnostics/1` report the instance's
  counters, timings, percentiles, and queues.
- **Dictionaries and isolation.** `define_service/4` accepts `persist: true`.
  `open/2` and `restore/3` isolate each `namespace` in its own file.
- **Verification and compression.** `verify_backup/1` checks a backup
  without restoring it. `backup/3` supports `compression: :gzip`, detected
  automatically on verification and restore.
- **Compatibility.** To build `Options` in Rust, use `..Options::default()`
  for the new fields. A file that uses the new catalog definitions requires
  an engine version that knows them.

- **Backup and restore.** `EntiaDB.backup/2` makes buffered writes durable,
  pins a revision, and copies objects and catalog into a new redb file while
  commits continue. `EntiaDB.restore/2` and `restore/3` verify the backup
  read-only and open an independent copy. Both operations refuse existing
  destinations. The Rust core provides `Database::backup`,
  `Database::begin_backup`, and `Database::restore`.
- **Parallel execution.** Actions on the same database run in parallel
  under a read `RwLock`, with optimistic control: `Database::propose` records
  the objects read along with their version, and `Database::finish` commits
  or reruns under the write lock if the objects read or the catalog have
  changed. No lost updates, and the result is always equivalent to a serial
  execution. Read-only actions, `VALIDATE`, and `SIMULATE` never take the
  write lock. With 16 Elixir processes, EAL reads go from about 175,000 to
  369,000 op/s; writes remain serial at commit.
- **Parallel and shared listeners.** Subscriptions with the same
  specification and mode receive a single payload computed per commit;
  distinct views are computed in parallel with Rayon, and so are projections
  of large snapshots. A commit observed by 2,000 identical `:binary`
  subscriptions on a 64 KiB field goes from 5.3 s to 7 ms.
- **Rust API.** `Storage` requires `Send + Sync`; new `Database::propose`,
  `Database::finish`, `Database::needs_advance`, and the `Proposal` and
  `PendingCommit` types.

- **EAL rules.** `DEFINE RULE name ON trigger [AS $alias] [WHERE filter]
  DO … END` and `DROP RULE name`, sent with `EntiaDB.execute/3`. Available
  triggers: `EVENT`, `CREATE`, `DELETE`, `CHANGE`, `WHEN` (edge),
  `ENTER`/`EXIT` on groups and dynamic groups, `MOVE`, `LINK`/`UNLINK`.
  Rules fire in the same transaction and the same revision as the action,
  until a fixed point. `WHERE` filters; an error or a false `REQUIRE` in the
  body undoes everything. Cascades are limited to 8 levels. Rules are stored
  in the catalog and recompiled on reopening. `SIMULATE` returns `fired`;
  `EntiaDB.rules/1` lists them. Details in `docs/rules.md`.
- **Rust API.** `Output::Simulation` has the `fired` field, `Param` the
  `Record` variant, and `Database` the `catalog_text` and `rules` methods.

- **Temporal fields without a commit stream.** The background timer samples
  temporal fields at most every `temporal_interval` milliseconds (an
  `EntiaDB.open/2` option, default 100) and groups all due fields into one
  commit. With a 1 ms step and one observer, commits drop from 251 to 5 in
  500 ms, and sampling no longer consumes the in-memory history. Explicit
  operations still sample the exact instant, even right after reopening.
- **Short-lived timer process.** `EntiaDB.Runtime` stops when it has no
  leases or deadlines, so it does not keep an abandoned instance alive.
  Later work starts a new process. A call that hits the process while it is
  stopping is retried once.
- **Delivery outside the database lock.** Encoding and sending notifications
  happen after the lock is released, with a delivery lock that preserves
  revision order (`Session` in the NIF). Even on error, messages already
  queued go out when the operation ends.
- **Rust API.** `Options` has the `temporal_interval` field: code that builds
  the options explicitly adds `..Options::default()`.

- **Compact resident memory.** Type, field, and group names are interned
  (`entia_db_core::compact::Name`). Short strings in values and group keys,
  up to 32 bytes, are shared. Fields are a sorted vector (`Fields`) and
  memberships another (`Groups`), replacing `BTreeMap` and `BTreeSet`.
  `Value::Str` and `Key::Str` hold `Arc<str>`. With 100,000 objects
  (5 fields, 2 groups), memory drops from 1,730 to 732 bytes per object. A
  full history next to a 64 KB field drops from 16.3 MiB to 0.19 MiB, because
  entries no longer copy the text. The on-disk format does not change.
  Reproducible measurement with
  `cargo run --release -p entia_db_core --example memory`, regression test in
  `tests/memory.rs`.
- **Compressed ETF.** `:binary` projections above 512 bytes use the
  compressed format of `term_to_binary(term, [:compressed])`, decoded
  transparently by `binary_to_term/1`. The compressed version is used only
  when it is smaller.
- **ETS `:compressed`.** The subscription cache and the service registry use
  compressed tables: −49 % on 10,000 cache rows.
- **Fixes.** Invalid arguments to `subscribe`, `members`, `group`,
  `aggregate`, `snapshot`, `temporal`, `send`, `when_changed`,
  `subscribe_relations`, `join`, and `leave` return
  `{:error, %EntiaDB.Error{}}` instead of raising. The ETS cache reloads the
  view instead of crashing when it receives a change for a missing row, and
  no longer waits for the snapshot without a timeout.
- **Tests.** `test/features_test.exs` covers every extension: indexes and
  uniqueness, dynamic groups, intersections, aggregates, relations, regions,
  TTL, temporal fields, time travel, mailboxes and leases, reactions,
  registered actions, ETF, cache, backpressure, and persistence modes.
  `tests/compact.rs` checks the compact types against the standard
  collections, byte for byte. `tests/history.rs` now expects the `catalog`
  table.

- **Service dictionaries.** `EntiaDB.define_service/3` registers a
  service's actions. Each action has EAL text or AST, phrases with slots,
  context parameters, and examples. The same definition yields the prepared
  plan and the dictionary returned by `EntiaDB.dictionary/2`, with the keys
  of `SpectreKinetic.Dictionary`. `EntiaDB.Service.resolve/3` converts a text
  command or a structured `{action_id, slots}` request into the same
  `EntiaDB.Service.Request`. `EntiaDB.Service.execute/4` runs it with the
  service's context. Services belong to the open instance and are not
  persistent.

- **In-memory ring history.** `EntiaDB.open/2` accepts `history: N`, with
  256 commits by default and zero to disable replay. `log_retention` remains
  an alias. `EntiaDB.info/1` exposes `history_capacity` and `history_count`.
  Cursors that ask for data that has expired or was lost on close receive
  `resync_required`.
- **redb format v2.** On the first opening of a v1 file, a transaction
  removes the `log` table and the `log_start` metadata while keeping objects,
  memberships, revision, and identity. Format v2 requires the new engine
  version. Make a copy before migrating if you need to keep the old log or
  go back to format v1.
- **Rust backend.** `Storage::commit` receives the revision and the changes.
  `Storage::read_log` and `Loaded::log_start` are removed. Backends store
  only the final state and the revision.

## 0.1.1

Consistency fixes that came out of the 0.1.0 review.

- **Recreation in the same transaction.** `DELETE` followed by `CREATE` of
  the same ID in the same block always produces a commit and a new version,
  even with identical data. Previously an old reference could still write to
  the recreated object.
- **Reference semantics in EAL.** Every `ObjectRef` passed to an action
  asserts the observed version, even when only read. Previously
  `RETURN $s.fuel` with an outdated reference read the current state. Now it
  fails with `revision_conflict`. For the current state, pass the identity
  with `EntiaDB.Ref.identity/1`.
- **`WATCH EVENTS`.** `WHERE`, `RETURN`/`fields`, and `ON` are rejected with
  `invalid_selector`. Previously they were accepted and then ignored.
- **Integer and float comparisons.** The comparison is exact even beyond
  2^53: `9007199254740993 = 9007199254740992.0` is now false.
- **`SIMULATE`.** `before` and `after` are maps with `fields`, `groups`, and
  `version`. Previously group memberships were lost.
- **Scheduler.** `prepare` does not acquire the database lock. `unsubscribe`
  runs on a dirty scheduler. The subscriber death callback does not wait for
  a commit in progress.
- **Minimum Rust version: 1.91.** The previously declared 1.82 did not
  compile the dependencies.
- New regression tests for each point and two concurrency tests: 32
  processes on the same reference, and 100 concurrent updates with deltas in
  order.

## 0.1.0

First version: the EAL language as text, AST, and prepared plan, atomic
transactions, redb persistence, multiple groups, immutable references, and
subscriptions with snapshot, delta, and resume from the log.
