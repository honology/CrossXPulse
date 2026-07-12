# crossx-pulse

`crossx-pulse` is the observability collector for CrossXCloud: a single small
binary (`pulse-collector`) that ingests metrics over OTLP/gRPC from
`crossx-agent` daemons (or any OTel-compatible emitter), stores them in an
owned SQLite-backed time-series engine (delta-encoded, zstd-compressed
chunks), and serves them back over a bespoke `pulse.v1` gRPC query API
consumed by CrossXClient's Monitor widget. The same binary runs in three
homes — spawned locally by CrossXClient, self-hosted, or CrossXCloud-managed.
Design spec: `docs/design/2026-07-12-pulse-observability-pipeline-design.md`.

Build and test (workspace root):

```powershell
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
```
