# oxiscope

A single-binary, Rust-based open-source observability platform (logs, metrics,
traces — plus cloud **usage** as a first-class signal). OTLP-native ingest,
plain DuckDB-readable Parquet on object storage for years-cheap retention,
SQL + PromQL queries, and an agent-native surface (MCP + CLI + API) alongside
the web GUI.

**Status: pre-MVP design phase.** Start with [PLAN.md](PLAN.md), then the RFCs:

- [RFC 0001 — canonical Arrow schemas](docs/rfcs/0001-canonical-schemas.md) (draft, not frozen)
- [RFC 0002 — segment format, catalog, crash consistency](docs/rfcs/0002-segment-format.md) (draft, not frozen)

License: Apache-2.0, with a public no-relicense commitment.
