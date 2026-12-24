# Catalog migrations

Use catalog migrations to introduce fields, object types and actors while
players keep updating the same database. All pending files are validated and
published in **one durable catalog commit**. A failed validation leaves the
catalog, objects and applied versions unchanged. Opening a database never
automatically applies migration files.

**Rollback boundary.** Deploy the compatible engine first. Keep a build of
the previous application code with this engine. Once a migration commits,
engines predating catalog migrations cannot decode the new catalog, even
when no object has been rewritten. See [production rollout](#production-rollout).

## Write a migration

Run this in the application that owns the database.

```sh
mix entia.gen.migration add_magic
```

Edit the generated file in `priv/entia/migrations`, for example
`20261224090000_add_magic.exs`.

```elixir
add_fields :player, mana: {:integer, 0}, spell: {:string, nil}
create_object :spell, cost: :integer
create_actor :wizard, state: :spell
```

The loader parses declarations and literal arguments. It never evaluates
the file. Keep every applied file in source control, including its original
filename and contents. Versions are positive 14-digit numbers in ascending
order. A missing file, a changed SHA-256 checksum, a duplicate version or
a new file inserted before an applied version stops the migration.

| Declaration | Effect |
| --- | --- |
| `add_fields :player, mana: {:integer, 0}` | Adds a typed field with a constant default to a type, including a type without a schema. |
| `add_fields :player, spell: {:string, nil}` | Accepts a string or `nil`. A `nil` default explicitly allows nulls. |
| `create_object :spell, cost: :integer` | Defines required fields for a new, empty type. |
| `create_actor :wizard, state: :spell` | Creates an actor with a single, unpopulated state type. Existing ownership cannot be replaced. |

Supported field types are `:integer`, `:float`, `:number`, `:boolean`,
`:string` and `:bytes`. Use a binary literal such as `""` for a bytes
default. Each schema declaration increments that type's schema version.
File versions are independent of schema versions.

For example, the following defaults apply to existing players and to new
players whose writes omit these fields. A new player created with `mana: 20`
keeps 20. A later write by an older client that omits `mana` keeps 20 too.

```elixir
add_fields :game_players,
  mana: {:integer, 100},
  premium: {:boolean, false},
  title: {:string, "Recluta"},
  guild_id: {:integer, nil}
```

Defaults are constants. Computing a value from another field, calling a
function or using the current time falls outside the migration language.
For a new type, use `create_object` for required fields, then `add_fields`
for fields that need defaults. Use a fresh name for each addition.

With `EntiaDB.Ecto`, match the stored representation. An Ecto `:binary`
uses a Base64 string by default, while the engine's `:bytes` stores raw
bytes. The adapter omits `nil` fields on replacement and uses the Ecto
struct's default when loading a null. Align struct and catalog defaults.
Use an explicit `:patch` to clear a nullable lazy field. Re-read a saved
struct to see defaults supplied by the engine.

## Validate migration files

Run the doctor from the application that owns the migration files. The
default directory is `priv/entia/migrations`.

```sh
mix entia.doctor
mix entia.doctor priv/entia/migrations/20261224090000_add_magic.exs
mix entia.doctor --dir path/to/migrations
```

Passing a file, also supported with `--file PATH`, checks that file together
with previous versions in the same directory. It catches duplicate versions
and clashes with earlier declarations while allowing later files to be
unfinished. Check the entire directory in CI before deployment.

The doctor parses declarations without evaluating Elixir code. It runs the
engine's catalog checks in RAM, including field types, defaults, duplicate
names and actor ownership. It opens no database file. An empty directory,
missing file or invalid plan makes the task exit with a nonzero status.
The release API for an in-memory check is `EntiaDB.Migrator.validate/1`.

An in-memory check starts with an empty catalog. Add `--backup` to check
the plan against existing data and applied checksums as well.

```sh
mix entia.doctor --backup /backups/game.redb.gz
```

## Rehearse on a backup

Take a standalone backup on the database owner. Use a fresh path and retain
the original. For a live WAL database, copying just the main file can miss
committed writes. `backup/3` includes pending buffered writes and omits
volatile `:memory` objects.

```elixir
{:ok, rev} = EntiaDB.backup(db, backup_path, compression: :gzip)
{:ok, %{revision: ^rev}} = EntiaDB.verify_backup(backup_path)
```

Use the candidate release's complete migration directory. Run this on a
separate machine with enough RAM to open the database and temporary space
for an uncompressed copy, plus decompression space for gzip. Extract the
database member from any surrounding ZIP archive first.

```sh
mix entia.migrations.check --backup /backups/game.redb.gz --dir priv/entia/migrations
```

This rehearsal is also the second step of `mix entia.doctor --backup PATH`.
The equivalent release API for the rehearsal is
`{:ok, pending, objects} = EntiaDB.Migrator.check(backup_path, :my_app)`.
The check opens its input read-only. It verifies checksums and decoding,
applies the plan to a temporary copy, reopens it and retries the plan.
The retry must apply zero files. The check validates rows against their
schemas and compares every stored object key and value byte for byte,
including versions and group memberships. Existing catalog entries must
match, allowing additive schemas, schema version increases and normal
rotation of replay history. The temporary copy is removed on success or
error. Application workers, scheduled jobs and delivery are never started
on the copy.

The task exits with an error on an invalid backup, conflicting declaration,
changed history or failed comparison. Check the reported number of pending
files against the release. Zero can mean the plan is already applied or the
directory is empty. The rehearsal only covers that snapshot. Live validation
still runs under the commit lock and can reject a new conflict.

## Apply and inspect

For a closed development database, use the Mix tasks. Both accept `--dir PATH`
to select a different migration directory. The migrate task can create a new
database. The status task requires an existing file.

```sh
mix entia.migrate --db data/game.redb
mix entia.migrations --db data/game.redb
```

Both offline commands open the file through the storage engine. Opening
can recover a WAL, rotate history or advance the database revision for
volatile policies. Use `entia.migrations.check` for a read-only input.
Double-check the path before using `entia.migrate` on a closed database.

For a running application, use the existing handle on the database owner.
The atom names the OTP application containing `priv/entia/migrations`.
A directory path also works.

```elixir
alias EntiaDB.Migrator

{:ok, pending_and_applied} = Migrator.status(db, :my_app)
{:ok, applied_count, revision} = Migrator.run(db, :my_app)
{:ok, history} = EntiaDB.migrations(db)
{:ok, %{defaults: %{"mana" => 0}}} = EntiaDB.schema(db, :player)
```

The engine checks the applied prefix under the commit lock. Concurrent
attempts with the same plan are safe. A retry applies zero files if the
first attempt committed. The result on failure is `{:error, %EntiaDB.Error{}}`.

## What players observe

A player with only `hp` immediately reads `mana` as 0. No row is rewritten
during migration and the player's object version stays the same. The next
real write materializes the values. EAL can run `INCREASE player(42).mana BY 5`
on an old row. A subsequent `:put` from an older client that sends only
`hp` preserves the 5. This exception to replacement applies only to lazy
fields. Use an explicit value to reset one. Old immutable references retain
their snapshot. `EntiaDB.at/3` observes defaults as of the requested revision.

Adding a field cannot silently override an existing extra field, reclassify
rows for an existing index or view, or exceed the field limit. To check for
collisions without scanning players during migration, the engine keeps counts
of field names and record widths per type in RAM. It rebuilds these counts on
open. Validation and persistence hold the ordinary commit lock. There is no
second copy of the database or journal of concurrent writes.

A subscription whose result could change gets
`{:resync_required, subscription_id}`. Subscribe again for a fresh snapshot.
ETS caches reload automatically. Replaying a cursor from before the relevant
catalog change also requests resynchronization.

Renaming, converting and removing fields, building indexes and transferring
actor ownership are outside this migration format. The existing
[`migrate_schema/5`](guide.md#schema-migrations-and-composite-indexes)
scans objects. It cannot drop a lazy field or change its declared type.

## Production rollout

1. Make and verify a recovery backup. Deploy the new engine and the owner
   callback with the existing application logic. Keep pending migrations
   out of the startup path. Restart this build on a copy and exercise real
   reads, writes and application initialization. Check any calls to
   `define_object/3` at boot. An old schema that omits an added lazy field
   will be rejected. Use `schema/2` to detect an existing definition.
2. Keep that compatible build available for rollback. Rehearse the full
   candidate plan on a recent backup. Test both application builds with the
   migrated catalog, including subscriptions, actor handlers and old writers.
3. Run the exact plan once on the current owner. On rejection leave the
   running release in service. If the caller times out, check `status/2`
   and retry the identical plan. Resolve uncertain storage errors by
   reopening with the compatible engine and checking the durable history.
4. Confirm the expected versions are `:up`, check defaults with `schema/2`
   and read an existing record before enabling new code. Keep monitoring
   write failures, memory and latency. The catalog commit can briefly
   serialize writers. The rehearsal scans all data off the serving node.

If the new application fails after commit, roll back **application code**
using the compatible build from step 1. Keep the new engine, database and
full migration history. There is no automatic down migration. An older
engine can report `corrupt data: catalog key` when it sees the new format.
Avoid overwriting a live file. Restoring a pre-migration backup into a
separate path is disaster recovery and excludes all subsequent writes.
Reconcile those writes before any cutover.

## Fly.io releases

Ship the migration directory in the application release. The
[Fly release command](https://fly.io/docs/reference/configuration/#run-one-off-commands-before-releasing-a-deployment)
runs on a temporary Machine without the app volume. Send the **new release's
plan** over your application's authenticated management connection to the
Machine that already has the database open. Never open a second database
on the temporary Machine.

First deploy the compatible engine and owner callback without pending
migrations. The owner callback in your application can be as small as this.

```elixir
def apply_migrations(plan) do
  EntiaDB.Migrator.run(MyApp.Store.db(), plan)
end
```

For example, if you already use connected Erlang nodes, the release command
can run the following function after establishing the trusted connection.
`owner_node` is the current database owner. The application supplies the
connection, node discovery, and the callback above on `MyApp.Store`.

```elixir
def migrate!(owner_node) do
  {:ok, _} = Application.ensure_all_started(:crypto)
  {:ok, plan} = EntiaDB.Migrator.load(:my_app)
  {:ok, count, revision} =
    :erpc.call(owner_node, MyApp.Store, :apply_migrations, [plan], 60_000)

  IO.puts("Applied #{count} migrations at revision #{revision}")
end
```

In the consuming application's `fly.toml`, point Fly at your own release
script. For example, `/app/bin/entia_migrate` can start a release client,
connect to the owner and invoke the function above. This library does
not supply a server, credentials or a network listener.

```toml
[deploy]
  release_command = "/app/bin/entia_migrate"
```

Make your release script exit nonzero if the owner is unreachable or
validation fails. This stops rollout before Fly replaces the running
Machine. A timeout can occur after commit. Retry the identical plan.
Keep both application versions compatible with the new catalog, even
when rolling the application back. Older engines that predate these new
catalog entries cannot open a migrated file. Keep a verified backup before
upgrading. A [single Machine with a volume](https://fly.io/docs/volumes/overview/)
still has downtime during replacement.

## Regression tests

```sh
mix check
mix test test/crash_test.exs --only migration_crash
mix test --include load --include crash
```

The normal suite exercises both storage modes, the Mix tasks, rejection
and retry, backup integrity, cache refresh, old writers and concurrent
commits. The migration crash tests kill an isolated BEAM after a confirmed
commit and before close. CI runs both the normal suite and these crash tests.

`test/fixtures/v0.1.0.redb.gz` and `test/fixtures/b8e0438.redb.gz` contain
synthetic records produced with the respective historical engines. To
reproduce either fixture, run the following in a separate checkout at that
revision with its dependencies installed. Supply a new empty directory.

```sh
MIX_ENV=test mix run /path/to/current/scripts/legacy_backup.exs /tmp/empty-dir
```

The result is `legacy.redb.gz`. Database IDs are generated afresh. Keep
the historical files pinned so that rebuilding with the current engine
cannot hide a compatibility regression.
