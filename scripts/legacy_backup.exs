# Run inside the historical checkout, never against a production database.
# See docs/migrations.md for the two pinned revisions and test instructions.
alias EntiaDB, as: DB
[dir] = System.argv()
{:ok, db} = DB.open(Path.join(dir, "source.redb"), persistent_history: true)
{:ok, :ok, _} = DB.define_object(db, :player, hp: :integer)
{:ok, :ok, _} = DB.index(db, :player, :team)
{:ok, _, _} = DB.execute(db, "DEFINE ACTOR pilot STATE ship END")

{:ok, rev} =
  DB.write(db, [
    {:put, DB.object(:player, 1), %{hp: 10, team: "red", payload: DB.bytes(<<0, 255, 1>>)}},
    {:put, DB.object(:player, 2), %{hp: 20, team: "blue", extra: true}},
    {:put, DB.object(:ship, 7), %{name: "Aurora"}}
  ])

{:ok, %{"name" => "Aurora"}} = DB.get(db, DB.object(:ship, 7))
{:ok, ^rev} = DB.backup(db, Path.join(dir, "legacy.redb.gz"), compression: :gzip)
:ok = DB.close(db)
