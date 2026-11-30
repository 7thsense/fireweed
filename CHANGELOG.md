# Changelog

Releases are cut by pushing a tag `vX.Y.Z` from `main`; `.github/workflows/release.yml`
tests the crates against PostgreSQL 18, publishes `fireweed-dsl`, `fireweed-dsl-postgres`
and `fireweed-umf` to crates.io with Trusted Publishing, and creates the GitHub Release. All three share one
version.

## [0.33.0] - 2026-11-30

First release of the data-plane DSL (ADR-027, API-008).

- `fireweed-dsl`: schema and program documents in YAML or JSON, and the checker that
  resolves a program against a schema: name and type checks, the index rule, and limits.
- `fireweed-dsl-postgres`: the PostgreSQL 18 executor. `apply_schema` creates real tables
  and indexes; `execute` and `execute_batch` run programs as plain SQL in one transaction
  each, with request-id replay, a request horizon, token-fenced leases and versions that
  never repeat; `sweep` writes back expired leases and deletes what retention expired.
- `fireweed-umf`: space schemas as UMF core 0.10 documents with the `fireweed.space`
  extension (API-009), on UMF 0.10.15.
