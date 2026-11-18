# SpelaionDB's DuckDB plugin — rules for agents

DuckDB for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engine's driver, and a
small program that serves it to SpelaionDB over its plugin protocol. Apache-2.0.

**The rules of SpelaionDB's repository apply here** (its `AGENTS.md`: all the code is written
by an agent, the compiler, the tests and CI are the only reviewer; everything in English;
sign-off; one task, one short branch; commit subjects that read well in a changelog). This file
says only what is different in this repository.

## What this is
- `src/`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005). `duckdb` (bundled) in one thread per connection, one open per file
  shared by clones (ADR-016 there). Arrow from DuckDB is converted in `exec.rs`; nested types
  are written as DuckDB's text in `format.rs`; the explorer's objects are in `objects.rs` and
  `introspect.rs`.
  `describe_tables` (SpelaionDB's SDB-220) is every table of a schema in the catalog queries of
  one: both go through `introspect::describe`, with or without the table's name, so the two
  cannot differ (`tests/duckdb.rs` compares them, and so does SpelaionDB's conformance set).
  `details.rs` reads a relation's properties and dependencies (SpelaionDB's SDB-393): DuckDB
  records foreign keys only, so views and macros are named as untracked, never an empty list.
- `src/dbf.rs` and `src/read_dbf.rs`: `read_dbf(path)`, dBase and FoxPro tables (`.dbf`, with
  their `.dbt` or `.fpt` memos) as rows, for SpelaionDB's folders of files (SDB-323). Registered
  on in-memory connections only. **The files are untrusted input**: `dbf.rs` checks every count
  and length against the file's size and fixed limits before it allocates or reads, and each
  check has a test with a hostile file written byte by byte. **Values are exact** (`N` and `Y`
  are decimals, never floats). **It reads only what DuckDB would**: the file is read through
  Rust, so `read_dbf` applies DuckDB's `enable_external_access` and `allowed_directories` itself,
  after resolving the path. `tests/dbf.rs` reads the dbf gem's fixtures, written by real dBase
  and FoxPro tools, against that gem's own summaries and records (`tests/fixtures/dbf/README.md`).
- `src/bin/spelaiondb-plugin-duckdb.rs`: the program. It hands the driver to
  `spelaion_plugin_sdk::run` and nothing else.
- `tests/duckdb.rs`: the type zoo. Every type is compared with `CAST(… AS VARCHAR)`. A new
  type is added there first. It needs nothing external.
- `tests/conformance.rs`: SpelaionDB's conformance set against this program, and `plugin.toml`
  checked against what the program says of itself.
- `plugin.toml`: the protocol version, the engines and the lowest SpelaionDB of this plugin.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). This plugin connects, runs what it is sent, cancels,
introspects and loads rows. So, and these are not negotiable
(`docs/plugin-protocol.md` in SpelaionDB's repository, "What a plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time.
- **The password arrives in `connect` and is written nowhere**: not to a log, an error, a
  file or the environment.
- **It runs what it is sent.** It never decides whether a statement is a read, and never
  changes one.
- **Nothing is run again** after a connection is lost.
- **It ends when its standard input closes** (the SDK does this), and **never before every
  file is closed**: the SDK drops the sessions, then the driver's `shutdown` waits until the
  last connection to each file has closed it, writing what DuckDB holds into it
  (`tests/shutdown.rs`). A program ended earlier can leave the file corrupt.
- It reads no configuration file, keychain or store of SpelaionDB's.

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-dialect`, `spelaion-plugin-sdk` and, for the tests,
`spelaion-plugin-host` are git dependencies on a tag of SpelaionDB's repository
(`plugin-sdk-vX.Y.Z`), all four on the same tag. They are not on crates.io.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs `.github/workflows/release.yml`: the
four platforms, each archive with its SHA-256, and release notes that carry the pin in the
form SpelaionDB's `plugins.toml` wants. **Nothing is signed and no secret lives here**: a
release reaches users only when SpelaionDB's repository pins its hashes in a pull request of
its own, whose CI runs SpelaionDB's tests through that exact build (ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for
an owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`, `cargo test`.
- `cargo deny check` if dependencies change.
- A change to how values are written is checked against SpelaionDB too: build this program and
  run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_DUCKDB=<this program>` with a
  development build there).
- If something could not be tested, say so.
