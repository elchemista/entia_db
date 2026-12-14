# Changelog

## Unreleased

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
