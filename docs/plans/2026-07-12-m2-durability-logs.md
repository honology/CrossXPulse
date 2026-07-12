# M2 — Durability & Shape (agent WAL/backfill, rollups, retention, logs)

Spec: `docs/design/2026-07-12-pulse-observability-pipeline-design.md` §4, §5, §10 (M2).
Builds on M0/M1 (complete). Repos: `P:` = crossx-pulse, `A:` = crossx-agent (paths as in the M0 plan).
Gates per task: `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo fmt --check`. Conventional commits with the session trailers.

## Interaction contract that shapes everything (READ FIRST)

The collector drops points with `ts <= last_sealed_ms` per series. Backfill therefore
only works if replay order is strictly oldest-first and live data does not overtake
it. Two locked rules:

1. **Agent strict FIFO**: while the WAL has pending entries, every new batch is
   appended to the WAL and export always drains the WAL head. Live batches never
   bypass pending backfill.
2. **Collector tail dedup**: `SqliteStorage` dedups same-timestamp points within a
   series tail (keep the last-written value) so at-least-once replay can't
   double-store.

## M2.A — Agent WAL + backfill (`A:` crates/crossx-agent)

New module `crossx-agent/src/wal.rs` (bin crate — transport concern).

```rust
pub struct Wal { /* dir, segments, active file, cursor */ }
pub struct WalEntry { pub segment: u64, pub offset: u64, pub payload: Vec<u8> } // payload = encoded ExportMetricsServiceRequest or ExportLogsServiceRequest
impl Wal {
    pub fn open(dir: &std::path::Path, max_bytes: u64) -> anyhow::Result<Self>;
    pub fn append(&mut self, payload: &[u8]) -> anyhow::Result<()>;
    pub fn next(&mut self) -> anyhow::Result<Option<WalEntry>>; // oldest unacked; skips corrupt records with a warn
    pub fn ack(&mut self, entry: &WalEntry) -> anyhow::Result<()>; // durable cursor; deletes fully-acked segments
    pub fn pending(&self) -> u64; // unacked record count
}
```

- Format: append-only segment files `wal-<seq>.log`, records = `[len u32 LE][crc32 u32 LE][payload]`;
  active segment rolls at 4 MiB; total cap `wal_max_bytes` (config, default 64 MiB) — evict oldest
  segment with `tracing::warn!` when exceeded. Cursor persisted in `cursor` file (segment seq + offset),
  written on `ack` (write-temp + rename for atomicity).
- Two independent instances: `<state_dir>/wal/metrics/`, `<state_dir>/wal/logs/` (no head-of-line
  blocking across signals). `state_dir` config default: platform data dir via `directories` crate,
  `crossx-agent` subdir; overridable in TOML.
- Export loop change (`export.rs`): per tick — if `pending() > 0`, append the fresh batch, then drain
  up to 32 WAL entries (each exported then acked; stop draining on first failure). If `pending() == 0`,
  try direct export; on final-retry failure append to WAL instead of dropping (the M0 "log warn and
  drop" path is deleted).
- Config additions (TOML + `CROSSX_AGENT_` env): `state_dir`, `wal_max_bytes`.
- Tests (crossx-agent): wal round-trip + reopen persistence; ack-cursor durability across reopen;
  cap eviction (oldest lost, count right); CRC-corrupt record skipped not fatal; export-loop FIFO
  integration against a flaky in-test OTLP mock (reject N requests, then accept; assert all points
  arrive, ordered, none lost, duplicates allowed); kill-between-export-and-ack replays the entry
  (duplicate delivery is fine per tail dedup).

## M2.B — Rollups + retention (`P:` pulse-storage, pulse-query, pulse-collector)

- New table:
```sql
CREATE TABLE IF NOT EXISTS rollups (
  series_id INTEGER NOT NULL,
  tier INTEGER NOT NULL,           -- 1 = 60_000ms, 2 = 900_000ms, 3 = 3_600_000ms
  start_ms INTEGER NOT NULL,       -- bucket start, aligned to tier width
  sum REAL NOT NULL, count INTEGER NOT NULL, min REAL NOT NULL, max REAL NOT NULL,
  first REAL NOT NULL, last REAL NOT NULL,
  delta_sum REAL NOT NULL,         -- cumulative series: sum of positive deltas in-bucket (reset-aware); 0 for gauges
  PRIMARY KEY (series_id, tier, start_ms)
);
CREATE TABLE IF NOT EXISTS rollup_hwm (series_id INTEGER NOT NULL, tier INTEGER NOT NULL, hwm_ms INTEGER NOT NULL, PRIMARY KEY(series_id, tier));
```
- `Storage` trait additions (additive only):
```rust
fn materialize_rollups(&self, now_ms: i64) -> Result<(), StorageError>; // roll every series/tier forward over SEALED data only (buckets fully <= last_sealed_ms), idempotent via rollup_hwm
fn purge(&self, now_ms: i64, policy: &RetentionPolicy) -> Result<PurgeStats, StorageError>;
pub struct RetentionPolicy { pub raw_ttl_ms: i64, pub tier1_ttl_ms: i64, pub tier2_ttl_ms: i64, pub tier3_ttl_ms: i64, pub logs_ttl_ms: i64 }
```
- Query planner (`range_query`, transparent — API unchanged): when `step_ms >= 2 * tier_width` for
  some tier, answer buckets ending `<= hwm` from rollups (avg = sum/count; rate uses `delta_sum` for
  in-bucket plus boundary delta `max(0, first - prev.last)` credited per the M0 cross-bucket rule) and
  the remainder `(hwm, end)` from raw chunks + tail with the existing path; merge. Otherwise raw path
  as today. Property that MUST hold and be tested: for gauge avg/min/max/sum and cumulative rate, a
  rollup-answered query equals the raw-answered query on tier-aligned windows (± f64 epsilon).
- Collector background jobs (tokio tasks in `serve`): materialize every 60s; purge hourly +
  `PRAGMA incremental_vacuum`. New TOML section with defaults:
```toml
[retention]
raw = "7d"        # humantime strings
tier_1m = "30d"
tier_15m = "90d"
tier_1h = "365d"
logs = "14d"
```
- Tail dedup by timestamp (Interaction contract rule 2) in `SqliteStorage::write`.
- Tests (pulse-storage): rollup==raw equivalence property (seeded generator, gauges + cumulative with
  resets); hwm idempotency (double materialize = no change); hybrid rollup+raw boundary bucket
  correctness; purge deletes right rows per tier and keeps newer; tail same-ts dedup keeps last value.

## M2.C — Logs, agent side (`A:` agent-telemetry + crossx-agent)

- `agent-telemetry/src/logs.rs`:
```rust
pub struct LogRecordSample { pub ts_ms: i64, pub severity: i32 /* OTLP SeverityNumber, 0 = unspecified */, pub body: String, pub attrs: Vec<(String, String)> }
pub struct FileTailer { /* per-file: path, checkpoint (byte offset + file signature), reader */ }
impl FileTailer {
    pub fn new(path: std::path::PathBuf, checkpoint_dir: &std::path::Path) -> anyhow::Result<Self>;
    pub fn poll(&mut self) -> anyhow::Result<Vec<LogRecordSample>>; // new complete lines since checkpoint; handles rotation (shrunk size or changed signature -> restart at 0) and truncation
    pub fn persist_checkpoint(&mut self) -> anyhow::Result<()>;    // called AFTER successful export/WAL append
}
pub fn parse_journald_line(json_line: &str) -> Option<LogRecordSample>; // pure: __REALTIME_TIMESTAMP (us -> ms), PRIORITY -> severity map, MESSAGE, _SYSTEMD_UNIT attr
pub fn build_logs_export_request(node_id: &str, host_name: &str, records: &[LogRecordSample]) -> ExportLogsServiceRequest; // resource attrs identical to metrics; scope "crossx-agent"; attr "log.source" = file path or "journald"
```
- journald follower (unix only, `#[cfg(unix)]` in crossx-agent): spawn
  `journalctl --follow --output=json --after-cursor <cursor>` (no cursor on first run:
  `--since now`), parse lines via `parse_journald_line`, checkpoint `__CURSOR` after export.
- Config:
```toml
[logs]
enabled = false            # default off in v1
files = ["/var/log/syslog"] # glob-free explicit paths v1
journald = false
```
- Export: `LogsServiceClient` OTLP/gRPC, same endpoint/auth/retry/timeout policy as metrics, own WAL
  instance (M2.A), same strict-FIFO rule.
- Tests: FileTailer partial-line handling, rotation (recreate smaller file), checkpoint resume across
  new instance; journald parser fixtures (priority mapping, missing fields); logs export request
  builder (pure); flaky-mock logs FIFO integration.

## M2.D — Logs, collector side (`P:` proto, ingest, storage, query)

- Proto additions to `pulse.v1` (additive; Go stubs NOT regenerated this milestone — CrossXClient
  doesn't consume logs yet):
```proto
message LogQueryRequest { string node_id = 1; int64 start_ms = 2; int64 end_ms = 3; int32 min_severity = 4; string contains = 5; uint32 limit = 6; } // limit 0 -> 500, hard cap 5000
message LogRecord { int64 ts_ms = 1; int32 severity = 2; string body = 3; map<string,string> attrs = 4; }
message LogQueryResponse { repeated LogRecord records = 1; } // newest-first
service PulseQuery { ... rpc LogQuery(LogQueryRequest) returns (LogQueryResponse); }
```
- Ingest: implement OTLP `LogsService` (tonic) in pulse-ingest: require `crossx.node.id` resource
  attr (whole-request reject otherwise), map LogRecord (time_unix_nano -> ts_ms, severity_number,
  body AnyValue string coercion, attrs stringified same rules as metrics), all severities accepted.
- Storage (pulse-storage, additive):
```rust
pub struct LogRow { pub ts_ms: i64, pub severity: i32, pub body: String, pub attrs_json: String }
fn write_logs(&self, node_id: &str, rows: Vec<LogRow>) -> Result<(), StorageError>;
fn query_logs(&self, node_id: &str, start_ms: i64, end_ms: i64, min_severity: i32, contains: &str, limit: usize) -> Result<Vec<LogRow>, StorageError>;
```
  Table `log_chunks(node_id TEXT, start_ms INTEGER, end_ms INTEGER, n_records INTEGER, data BLOB, PRIMARY KEY(node_id, start_ms))`,
  data = zstd(JSONL of LogRow); in-memory per-node tail seals at 512 records or 60s age (sealed by the
  materialize/purge background tick — no extra timer); `flush()` seals log tails too. Query = scan
  overlapping chunks newest-first + tail, filter severity >= min, case-insensitive substring
  `contains`, stop at limit.
- Retention: `logs` TTL in `purge` (M2.B policy).
- Tests: ingest->query round-trip via gRPC; severity + contains filters; newest-first + limit; seal +
  reopen persistence; purge.

## Execution notes

- Repo-parallel: (M2.A then M2.C) in `A:`; (M2.B then M2.D) in `P:`. Cross-repo E2E extension after
  both: extend `P:\scripts\e2e-local.ps1` with a logs round-trip (agent tails a temp file with
  `logs.enabled=true`) and a kill-collector/backfill leg (start agent, kill collector for 20s,
  restart, assert no gap in a raw query). 
- Do NOT regenerate Go stubs or touch CrossXClient this milestone.
- Windows/macOS parity note: file tailing + WAL are cross-platform and tested on Windows; journald is
  `#[cfg(unix)]` with parser-level tests everywhere.
