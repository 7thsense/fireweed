# Fireweed

Fireweed is the data plane for Snorri and Cayce: queues and tables for
short-lived, scale-out workflow data, changed through a small typed DSL and
run as plain SQL.

A consumer describes its data in a **schema** document: queues, tables,
typed fields, indexes and named reads. It changes that data with
**programs**: lists of typed statements (`insert`, `claim`, `settle`,
`renew`, `update`, `delete`, `assert`, `select`, `read`, `pause`,
`resume`) that run as one transaction. Both are YAML or JSON.

An executor creates real tables and indexes from the schema and runs each
statement as one SQL statement over them. The database chooses rows by
index, orders writers with row locks and decides with its clock when work
is due. The executor keeps nothing in the process between calls.

- [ADR-027](docs/helix/02-design/adr/ADR-027-data-plane-interface-is-the-implementation-boundary.md):
  the decision and the owner's rulings.
- [API-008](docs/helix/02-design/contracts/API-008-data-plane-dsl.md): the
  DSL reference and the PostgreSQL executor's rules.

## Crates

| Crate | What it is |
|-------|------------|
| `fireweed-dsl` | Schema and program documents, the checker that resolves a program against a schema, and the `Executor` trait every backend implements. |
| `fireweed-postgres` | The PostgreSQL 18 executor: `PgExecutor` implements `Executor` by borrowing a connection for each call from a pool the host lends, or from a small pool Fireweed keeps when opened by address; the same operations are functions over one connection. |
| `fireweed-umf` | Space schemas as UMF core 0.10 documents with the `fireweed.space` extension (API-009), plus qualified UMF transactional actions lowered to API-008 programs (`fireweed_umf::actions`, ADR-028, API-010). |
| `fireweed-turso` | The Turso executor: one database per space on local disk, with the log optionally shipped to S3 (feature `s3`); `TursoExecutor` implements `Executor`. |
| `fireweed` | Opens an executor from a config (`backend: postgres` or `turso`, with its log shipped to a directory or S3) as `Arc<dyn Executor>`, for the binary that starts one. |

All five are on crates.io (`fireweed-postgres` and `fireweed-turso` were `fireweed-dsl-postgres` and `fireweed-dsl-local` before 0.38.0):

```toml
[dependencies]
fireweed-dsl = "0.46"
fireweed-postgres = "0.46"
fireweed-umf = "0.46"   # only for UMF schema documents
fireweed-turso = "0.46"   # only for the in-process Turso executor
fireweed = "0.46"   # only in the binary that opens an executor from a config
```

Runtime tracing is optional: enable the `telemetry` feature on `fireweed`,
`fireweed-postgres`, or `fireweed-turso` and install a tracing subscriber in
the host. See the [telemetry setup and event schema](docs/site/api/rust.html#telemetry).

Application code depends on `fireweed-dsl` alone and takes an
`Arc<dyn fireweed_dsl::Executor>`; only the binary that starts it names a
backend, in a config it gives to `fireweed::open`:

```yaml
backend: turso              # or: backend: postgres, url: postgres://…
dir: /var/lib/fireweed
ship:
  s3: {bucket: fireweed-log}   # feature `s3`; or dir: /path for tests
```

```rust
let config = fireweed::Config::from_yaml(&std::fs::read_to_string(path)?)?;
let backend = fireweed::open(&config)?;
let exec = backend.executor();    // Arc<dyn fireweed_dsl::Executor>
// … run, then at shutdown:
backend.close()?;                 // Turso: ship what is left
```

A host that already has a PostgreSQL pool lends it instead of a URL. Fireweed then opens no connection. The host owes connections with no open transaction and no session setting that changes how names or values are read. `release` and `close` leave that pool open.

```rust
let backend = fireweed::open_postgres_pool(pool, None, None);
```

`None` uses the database clock and the limit of 512 spaces. Opening by address, with `open` and `open_with_clock`, stays for a process that has no pool of its own.

Releases are cut by pushing a tag `vX.Y.Z` from `main`; see
[CHANGELOG.md](CHANGELOG.md) and `.github/workflows/release.yml`.

## Example

A schema:

```yaml
version: 1
queues:
  work:
    max_attempts: 5
    fields:
      campaign: {type: text, index: true}
```

A program that enqueues two items, and one that claims them:

```yaml
request_id: enqueue-1
issued_at: 2026-11-16T09:30:00Z
statements:
  - insert: {into: work, rows: [{key: a, campaign: c1}, {key: b, campaign: c1}]}
```

```yaml
request_id: claim-1
issued_at: 2026-11-16T09:30:05Z
statements:
  - claim: {from: work, where: {eq: [campaign, c1]}, limit: 10, lease: 30s, worker: w1}
```

The claim returns each item's `id` and lease `token`. A later program
settles them:

```yaml
request_id: settle-1
issued_at: 2026-11-16T09:30:09Z
statements:
  - settle: {queue: work, outcome: complete, items: [{id: 1, token: "<token>"}]}
```

From Rust:

```rust
use fireweed_dsl::Executor;

let engine = fireweed_postgres::PgExecutor::new(url.parse()?);
let schema: fireweed_dsl::Schema = fireweed_dsl::from_yaml(SCHEMA)?;
engine.apply_schema("tenant", "space", &schema, None).await?;
let program: fireweed_dsl::Program = fireweed_dsl::from_yaml(ENQUEUE)?;
let response = engine.execute("tenant", "space", &program).await?;
```

## Development

Prerequisites: [rustup](https://rustup.rs/) (the repository selects Rust
1.99.0) and PostgreSQL 18. `docker compose up -d postgres` starts one on
port 55432.

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
FIREWEED_PG_TEST_URL=postgres://fireweed:fireweed@127.0.0.1:55432/fireweed cargo test --workspace
cargo deny check
```

Without `FIREWEED_PG_TEST_URL` the executor's tests skip.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option. Contributions are issues only; see
[CONTRIBUTING.md](CONTRIBUTING.md).
