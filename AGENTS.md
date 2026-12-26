# Working with EntiaDB

Read [llms.txt](llms.txt) for the EAL grammar, runtime constraints and runnable
examples. The [README walkthrough](README.md#queries-and-pagination) shows how
to use the Elixir API to page, discover actions, simulate and work on a fork.

## When generating EAL

- Inspect the target catalog with `SHOW TYPES`, `SHOW ACTIONS`, `SHOW EVENTS`
  and `SHOW RULES`. Use `SHOW ACTORS` and `TRACE` for documented behavior.
- Bind values with `$parameters`. Check generated commands with
  `EntiaDB.validate/1` or `mix entia.doctor --eal file.eal`.
- Preview writes with `SIMULATE` or `EntiaDB.explain/3`. Use a disposable
  fork to try catalog changes. Keep application permissions in effect.

## When changing the language

- The Rust engine lives in [native/entia_db_core/src](native/entia_db_core/src).
  Check `lexer.rs` and `parser.rs` for text, `decode.rs` for the structured AST,
  `plan.rs` and `lint.rs` for validation, and `exec.rs` and `db/` for execution.
  The public Elixir API starts in [lib/entia_db.ex](lib/entia_db.ex).
- Keep [llms.txt](llms.txt), [the language guide](docs/actions.md) and relevant
  README examples aligned with supported syntax. Add regression cases under
  [test](test) for changed behavior.
- Run `mix deps.get` for a fresh checkout. Run `mix check` for formatting,
  Rust and Elixir tests, Clippy, Credo and Dialyzer. See the [development
  guide](docs/guide.md#development) for benchmarks and crash or load tests.
