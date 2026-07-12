# crossx-pulse M0 + M1 (Monitor Pipeline) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Real telemetry flowing end to end: `crossx-agent` (host metrics via OTLP/gRPC) → `pulse-collector` (SQLite-backed TSDB, gRPC query API) → CrossXClient Go bridge → Monitor widget sparklines.

**Architecture:** Two new Rust repos (`crossx-pulse` collector workspace; `crossx-agent` VM daemon) sharing no crates — OTLP + the `crossx.node.id` resource attribute is the whole contract. CrossXClient consumes the collector's bespoke gRPC query API via a Go service + webui bridge controller, and supervises the collector as a child process in the local home. Spec: `crossx-pulse/docs/design/2026-07-12-pulse-observability-pipeline-design.md`.

**Tech Stack:** Rust 1.94 (edition 2024), tokio, tonic 0.14 (+tonic-prost), opentelemetry-proto 0.32 (`gen-tonic`), protox (pure-Rust proto compiler — NO system protoc), rusqlite (bundled, WAL), zstd, sysinfo 0.39; Go 1.26 + google.golang.org/grpc + buf-generated stubs; React 19/TS via existing webui bridge patterns.

## Global Constraints

- Windows is the dev machine: all commands must run in PowerShell; no docker, no system protoc (use `protox` in build.rs; use `go install`ed `buf` for Go stubs).
- OTLP scope v1 (spec §4): **gauges + monotonic cumulative sums only**; anything else rejects the whole request with `INVALID_ARGUMENT` (spec §8: never partial-write).
- Metric naming: OTel semantic conventions `system.*` (spec §5) — exact names in Task B2.
- Join key: resource attribute **`crossx.node.id`** (spec §6).
- Collector binds default to `127.0.0.1` (local home). Optional `--auth-token` (Bearer) on both ingest and query.
- Timestamps: OTLP nanos → **milliseconds i64** everywhere internally and on the query API.
- Values: f64 everywhere.
- No shared crates between the two Rust repos.
- Logs, WAL/backfill, rollups, relay transport, Prometheus APIs: **NOT in this plan** (M2+).
- Rust: `cargo fmt` + `cargo clippy --all-targets -- -D warnings` clean per task; Go: `go build ./... && go vet ./... && go test ./...`; frontend: `npm run build`.
- Conventional commits; commit at the end of every task.
- Rust API drift note: crate minor versions move fast. If a signature in this plan doesn't compile, consult current docs (context7 MCP) and adapt **without changing any interface named in an "Interfaces: Produces" block** (those are cross-task contracts).

## Repo/Path Map

- `P:` = `C:\Users\maik\Documents\Projects\CrossXCloud\crossx-pulse`
- `A:` = `C:\Users\maik\Documents\Projects\CrossXCloud\crossx-agent`
- `C:` = `C:\Users\maik\Documents\Projects\CrossXCloud\CrossXClient`

---

# Phase A — pulse-collector core (M0)

### Task A1: Workspace scaffold

**Files:**
- Create: `P:\Cargo.toml`, `P:\rust-toolchain.toml`, `P:\.gitignore`, `P:\README.md`
- Create: `P:\crates\pulse-model\Cargo.toml`, `P:\crates\pulse-model\src\lib.rs` (empty modules)
- Create: `P:\crates\pulse-storage\Cargo.toml`, `P:\crates\pulse-storage\src\lib.rs`
- Create: `P:\crates\pulse-proto\Cargo.toml`, `P:\crates\pulse-proto\src\lib.rs`
- Create: `P:\crates\pulse-ingest\Cargo.toml`, `P:\crates\pulse-ingest\src\lib.rs`
- Create: `P:\crates\pulse-query\Cargo.toml`, `P:\crates\pulse-query\src\lib.rs`
- Create: `P:\crates\pulse-collector\Cargo.toml`, `P:\crates\pulse-collector\src\main.rs`

**Interfaces:**
- Produces: cargo workspace `pulse` with 6 member crates compiling empty.

- [ ] **Step 1: Root workspace files**

`P:\Cargo.toml`:
```toml
[workspace]
resolver = "2"
members = [
    "crates/pulse-model",
    "crates/pulse-storage",
    "crates/pulse-proto",
    "crates/pulse-ingest",
    "crates/pulse-query",
    "crates/pulse-collector",
]

[workspace.package]
version = "0.1.0"
edition = "2024"
license = "MIT"
repository = "https://github.com/honology/crossx-pulse"

[workspace.dependencies]
pulse-model = { path = "crates/pulse-model" }
pulse-storage = { path = "crates/pulse-storage" }
pulse-proto = { path = "crates/pulse-proto" }
pulse-ingest = { path = "crates/pulse-ingest" }
pulse-query = { path = "crates/pulse-query" }
thiserror = "2"
anyhow = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["rt-multi-thread", "macros", "signal", "net", "time", "sync"] }
tonic = "0.14"
tonic-prost = "0.14"
prost = "0.14"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
rusqlite = { version = "0.38", features = ["bundled"] }
zstd = "0.13"
xxhash-rust = { version = "0.8", features = ["xxh3"] }
tempfile = "3"
```
(If `cargo update`-resolved versions differ, take latest compatible; prost/tonic major pair must match — check with `cargo tree -p tonic` after A4.)

Each member `Cargo.toml` follows this shape (adjust name/deps per later tasks; start deps empty):
```toml
[package]
name = "pulse-model"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
```
`pulse-collector` is `[[bin]]` by default via `src/main.rs` with `fn main() {}` placeholder. Every lib crate `src/lib.rs` starts empty. `.gitignore`: `/target`, `*.sqlite*`, `/pulse-data`. `rust-toolchain.toml`:
```toml
[toolchain]
channel = "stable"
```
`README.md`: two paragraphs — what pulse is (collector for CrossXCloud observability, OTLP in / gRPC out, spec link) and build/test commands.

- [ ] **Step 2: Verify build**

Run: `cargo build --workspace` (in `P:`)
Expected: compiles, 6 crates.

- [ ] **Step 3: Commit**

```powershell
git add -A; git commit -m "chore: cargo workspace scaffold (6 crates)"
```

### Task A2: pulse-model — series identity, points, chunk codec

**Files:**
- Create: `P:\crates\pulse-model\src\lib.rs`, `...\src\series.rs`, `...\src\codec.rs`
- Modify: `P:\crates\pulse-model\Cargo.toml` (deps: serde, serde_json, thiserror, zstd, xxhash-rust)

**Interfaces:**
- Produces (cross-task contract):
```rust
// series.rs
pub type Labels = std::collections::BTreeMap<String, String>;
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SeriesKey { pub metric: String, pub labels: Labels }
impl SeriesKey {
    pub fn canonical_labels_json(&self) -> String; // sorted-key JSON (BTreeMap gives this for free via serde_json)
    pub fn id(&self) -> u64;                       // xxh3_64 over "metric\0labels_json"
}
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Point { pub ts_ms: i64, pub value: f64 }
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeriesType { Gauge, CumulativeSum }
#[derive(Debug, Clone)]
pub struct SeriesPoints { pub key: SeriesKey, pub r#type: SeriesType, pub points: Vec<Point> }

// codec.rs
pub const CODEC_V1: u8 = 1;
pub fn encode_chunk(points: &[Point]) -> Vec<u8>;                       // [version u8][zstd(varint n, first_ts i64le, zigzag-varint ts deltas, f64le values)]
pub fn decode_chunk(data: &[u8]) -> Result<Vec<Point>, CodecError>;     // thiserror enum: BadVersion(u8), Corrupt(String)
```
- Points passed to `encode_chunk` are assumed sorted ascending by `ts_ms` (storage guarantees it).

- [ ] **Step 1: Write failing tests** (`P:\crates\pulse-model\src\codec.rs` `#[cfg(test)]` + `series.rs` tests)

```rust
#[test]
fn series_id_is_stable_and_label_order_independent() {
    let mut l1 = Labels::new();
    l1.insert("b".into(), "2".into()); l1.insert("a".into(), "1".into());
    let k1 = SeriesKey { metric: "m".into(), labels: l1 };
    let mut l2 = Labels::new();
    l2.insert("a".into(), "1".into()); l2.insert("b".into(), "2".into());
    let k2 = SeriesKey { metric: "m".into(), labels: l2 };
    assert_eq!(k1.id(), k2.id());
    assert_ne!(k1.id(), SeriesKey { metric: "m2".into(), labels: k1.labels.clone() }.id());
}

#[test]
fn chunk_roundtrip_exact() {
    let pts: Vec<Point> = (0..240).map(|i| Point { ts_ms: 1_700_000_000_000 + i * 5_000, value: (i as f64) * 0.7 - 3.0 }).collect();
    let enc = encode_chunk(&pts);
    assert_eq!(enc[0], CODEC_V1);
    assert_eq!(decode_chunk(&enc).unwrap(), pts);
}

#[test]
fn chunk_roundtrip_randomized_seeded() {
    // simple LCG, no rand dep
    let mut s: u64 = 42;
    let mut next = move || { s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); s };
    for _ in 0..200 {
        let n = (next() % 500 + 1) as usize;
        let mut ts = (next() % 1_000_000_000) as i64;
        let pts: Vec<Point> = (0..n).map(|_| { ts += (next() % 60_000) as i64; Point { ts_ms: ts, value: f64::from_bits(next()).abs() % 1e12 } }).collect();
        // NaN-guard: replace non-finite with 0.0 in generator
        let pts: Vec<Point> = pts.into_iter().map(|p| Point { value: if p.value.is_finite() { p.value } else { 0.0 }, ..p }).collect();
        assert_eq!(decode_chunk(&encode_chunk(&pts)).unwrap(), pts);
    }
}

#[test]
fn decode_rejects_bad_version_and_garbage() {
    assert!(matches!(decode_chunk(&[9, 1, 2, 3]), Err(CodecError::BadVersion(9))));
    assert!(decode_chunk(&[CODEC_V1, 0xde, 0xad]).is_err());
    assert!(decode_chunk(&[]).is_err());
}
```

- [ ] **Step 2: Run to verify failure** — `cargo test -p pulse-model` → compile errors (types missing).
- [ ] **Step 3: Implement** `series.rs` and `codec.rs` per the Produces block. Codec inner encoding before zstd: `unsigned varint n`, `i64::to_le_bytes(first_ts)`, then for each subsequent point a zigzag varint of `ts[i]-ts[i-1]`, then all `n` values as consecutive `f64::to_le_bytes`. Write tiny local `fn write_uvarint(&mut Vec<u8>, u64)` / `read_uvarint` / zigzag helpers in codec.rs (no external varint dep). zstd level 3 (`zstd::encode_all(reader, 3)` / `zstd::decode_all`).
- [ ] **Step 4: Run** `cargo test -p pulse-model` → all pass. Then `cargo clippy -p pulse-model --all-targets -- -D warnings` and `cargo fmt`.
- [ ] **Step 5: Commit** — `feat(model): series identity + v1 chunk codec (delta+zstd)`

### Task A3: pulse-storage — Storage trait + SQLite engine

**Files:**
- Create: `P:\crates\pulse-storage\src\lib.rs`, `...\src\sqlite.rs`
- Modify: `P:\crates\pulse-storage\Cargo.toml` (deps: pulse-model, rusqlite, thiserror, serde_json, tracing)

**Interfaces:**
- Consumes: `pulse_model::{SeriesKey, SeriesPoints, Point, SeriesType, Labels, encode_chunk, decode_chunk}`
- Produces (cross-task contract):
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Agg { Raw, Avg, Min, Max, Sum, Rate }
#[derive(Debug, Clone)]
pub struct RangeParams {
    pub metric: String,
    pub label_matchers: pulse_model::Labels, // exact-match AND semantics; empty = all series of metric
    pub start_ms: i64, pub end_ms: i64,      // inclusive start, exclusive end
    pub step_ms: i64,                        // 0 => Raw required
    pub agg: Agg,
}
#[derive(Debug, Clone)]
pub struct SeriesData { pub key: pulse_model::SeriesKey, pub points: Vec<pulse_model::Point> }
#[derive(Debug, thiserror::Error)]
pub enum StorageError { /* Sqlite(#[from] rusqlite::Error), Codec(..), InvalidParams(String) */ }

pub trait Storage: Send + Sync + 'static {
    fn write(&self, batch: Vec<SeriesPoints>) -> Result<(), StorageError>;
    fn range_query(&self, q: &RangeParams) -> Result<Vec<SeriesData>, StorageError>;
    fn list_series(&self, matchers: &pulse_model::Labels) -> Result<Vec<pulse_model::SeriesKey>, StorageError>;
    fn flush(&self) -> Result<(), StorageError>;   // seal all tails to chunks
}

pub struct SqliteStorage { /* Mutex<rusqlite::Connection> + Mutex<HashMap<u64, Tail>> */ }
impl SqliteStorage { pub fn open(path: &std::path::Path) -> Result<Self, StorageError>; }
impl Storage for SqliteStorage { ... }
```
- Semantics (contract for pulse-query and tests):
  - Tail buffer: per-series in-memory Vec; **seal to a chunk row when tail reaches 240 points**; `flush()` seals all non-empty tails. `range_query` merges sealed chunks + live tail. Out-of-order points within a batch are sorted; points older than the last sealed timestamp for that series are dropped with a `tracing::warn!` (M0 simplification; WAL/backfill is M2).
  - Series type recorded on first write (`series.kind` column); later writes with a different type → `StorageError::InvalidParams`.
  - `Agg::Rate` valid only for `CumulativeSum` series and `step_ms > 0`: deltas are taken between consecutive samples **across the whole window** (seeded with the last sample before the window when one exists) and each delta is credited to the bucket containing the later sample; per bucket, delta sum ÷ bucket seconds (counter resets: negative delta contributes the raw new value). Buckets receiving no delta are omitted. *(Amended 2026-07-12 post-review: the original "deltas between consecutive samples in-bucket" wording returned 0 whenever `step_ms` equals the sampling cadence — the D6 Monitor query shape — because every bucket held ≤1 sample.)* Other aggs: fold over in-bucket samples; empty buckets are omitted (no NaN filling). Bucket timestamps = bucket start.
  - `Agg::Raw` requires `step_ms == 0`, returns samples in `[start_ms, end_ms)` ascending.

- [ ] **Step 1: Schema (inside sqlite.rs `open`)**

```sql
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS series (
  id INTEGER PRIMARY KEY,            -- SeriesKey::id() as i64 (u64 cast)
  metric TEXT NOT NULL,
  labels_json TEXT NOT NULL,
  kind INTEGER NOT NULL,             -- 0 gauge, 1 cumulative
  UNIQUE(metric, labels_json)
);
CREATE INDEX IF NOT EXISTS idx_series_metric ON series(metric);
CREATE TABLE IF NOT EXISTS chunks (
  series_id INTEGER NOT NULL,
  start_ms INTEGER NOT NULL,
  end_ms INTEGER NOT NULL,
  n_points INTEGER NOT NULL,
  data BLOB NOT NULL,
  PRIMARY KEY(series_id, start_ms)
);
```

- [ ] **Step 2: Write failing tests** (`P:\crates\pulse-storage\tests\sqlite_storage.rs`) — use `tempfile::tempdir()`:

```rust
fn key(node: &str, metric: &str) -> SeriesKey { /* labels: {"crossx.node.id": node} */ }
fn write_series(s: &SqliteStorage, node: &str, metric: &str, ty: SeriesType, pts: &[(i64, f64)]) { /* batch write helper */ }

#[test] fn write_then_raw_query_roundtrips_across_tail_and_sealed_chunks() {
    // write 500 points at 5s cadence (forces 2 seals of 240 + 20 in tail),
    // raw-query full window, assert exactly 500 ascending points.
}
#[test] fn range_is_start_inclusive_end_exclusive() { /* 3 points; query [t1, t3) -> t1, t2 */ }
#[test] fn label_matchers_filter_series() { /* two nodes same metric; matcher on node A returns only A's frame */ }
#[test] fn step_avg_buckets() {
    // gauge points (0,10),(5s,20),(10s,30),(15s,40); step 10s window [0,20s):
    // buckets: [0,10s)->avg 15 @ts 0, [10s,20s)->avg 35 @ts 10_000
}
#[test] fn rate_handles_counter_reset() {
    // cumulative: (0,100),(5s,150),(10s,30),(15s,90); step 20s:
    // deltas: +50, reset->+30, +60 => 140 bytes / 20s = 7.0
}
#[test] fn rate_on_gauge_is_invalid() { /* expect StorageError::InvalidParams */ }
#[test] fn type_conflict_rejected() { /* write gauge then cumulative same key -> InvalidParams */ }
#[test] fn flush_then_reopen_preserves_data() { /* write 10 pts, flush, drop, reopen, raw query -> 10 pts */ }
#[test] fn out_of_order_within_batch_sorted() { /* shuffled batch -> ascending result */ }
```

- [ ] **Step 3: Run** `cargo test -p pulse-storage` → fails (unimplemented).
- [ ] **Step 4: Implement** `sqlite.rs`. Concurrency model: `Mutex<Connection>` for SQL, `Mutex<HashMap<u64, TailState>>` for tails where `TailState { key: SeriesKey, kind: SeriesType, points: Vec<Point>, last_sealed_ms: i64 }`. `write`: upsert series row (INSERT OR IGNORE + verify kind), append+sort tail, seal full 240-blocks. Seal = `encode_chunk` + INSERT chunk + update last_sealed_ms. `range_query`: resolve matching series (`SELECT` by metric, filter labels in Rust by exact-match subset), read overlapping chunks (`start_ms < end AND end_ms >= start`), decode, append tail points, filter window, aggregate per contract. Keep aggregation in a pure `fn aggregate(points: &[Point], q: &RangeParams, kind: SeriesType) -> Result<Vec<Point>, StorageError>` unit-tested implicitly by the tests above.
- [ ] **Step 5: Run** tests → pass; clippy `-D warnings`; fmt.
- [ ] **Step 6: Commit** — `feat(storage): sqlite TSDB engine (tail buffers, sealed chunks, bucket aggs, rate)`

### Task A4: pulse-proto — query API proto + generated stubs

**Files:**
- Create: `P:\proto\pulse\v1\query.proto`
- Create: `P:\crates\pulse-proto\build.rs`
- Modify: `P:\crates\pulse-proto\Cargo.toml`, `...\src\lib.rs`

**Interfaces:**
- Produces: `pulse_proto::pulse::v1::{pulse_query_server::{PulseQuery, PulseQueryServer}, pulse_query_client::PulseQueryClient, RangeQueryRequest, RangeQueryResponse, ListSeriesRequest, ListSeriesResponse, SeriesFrame, SeriesInfo, Sample, Aggregation}`
- The `.proto` file is ALSO the source for Go stubs (Task D1) — never edit generated code, only this file.

- [ ] **Step 1: Write the proto** `P:\proto\pulse\v1\query.proto`:

```proto
syntax = "proto3";
package pulse.v1;
option go_package = "crossxclient-go/pkg/services/telemetry/pulsepb;pulsepb";

service PulseQuery {
  rpc RangeQuery(RangeQueryRequest) returns (RangeQueryResponse);
  rpc ListSeries(ListSeriesRequest) returns (ListSeriesResponse);
}

enum Aggregation {
  AGGREGATION_UNSPECIFIED = 0;
  AGGREGATION_AVG = 1;
  AGGREGATION_MIN = 2;
  AGGREGATION_MAX = 3;
  AGGREGATION_SUM = 4;
  AGGREGATION_RATE = 5; // cumulative sums only; value is per-second
}

message RangeQueryRequest {
  string metric = 1;                        // e.g. "system.cpu.utilization"
  map<string, string> label_matchers = 2;   // exact match, ANDed; {"crossx.node.id": "..."}
  int64 start_ms = 3;                       // inclusive
  int64 end_ms = 4;                         // exclusive
  int64 step_ms = 5;                        // 0 = raw samples
  Aggregation agg = 6;                      // required when step_ms > 0
}
message Sample { int64 ts_ms = 1; double value = 2; }
message SeriesFrame { string metric = 1; map<string, string> labels = 2; repeated Sample samples = 3; }
message RangeQueryResponse { repeated SeriesFrame frames = 1; }

message ListSeriesRequest { map<string, string> label_matchers = 1; }
message SeriesInfo { string metric = 1; map<string, string> labels = 2; string type = 3; } // "gauge" | "cumulative"
message ListSeriesResponse { repeated SeriesInfo series = 1; }
```

- [ ] **Step 2: build.rs with protox (no system protoc)**

`Cargo.toml` deps: `tonic`, `prost`, `tonic-prost`; build-deps: `tonic-prost-build`, `protox`.
```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let fds = protox::compile(["../../proto/pulse/v1/query.proto"], ["../../proto"])?;
    tonic_prost_build::configure().compile_fds(fds)?;
    Ok(())
}
```
`src/lib.rs`:
```rust
pub mod pulse {
    pub mod v1 { tonic::include_proto!("pulse.v1"); }
}
```
(If `tonic_prost_build`'s fds entrypoint is named differently in the resolved version, check its docs and adapt — the proto file and generated type names are the contract, not the build call.)

- [ ] **Step 3: Verify** `cargo build -p pulse-proto` compiles; add a smoke test asserting `Aggregation::AggregationRate as i32 == 5`.
- [ ] **Step 4: Commit** — `feat(proto): pulse.v1 PulseQuery API (RangeQuery, ListSeries)`

### Task A5: pulse-ingest — OTLP/gRPC receiver with scoped semantics

**Files:**
- Create: `P:\crates\pulse-ingest\src\lib.rs`, `...\src\map.rs`
- Modify: `P:\crates\pulse-ingest\Cargo.toml` (deps: pulse-model, pulse-storage, opentelemetry-proto = { version = "0.32", features = ["gen-tonic", "metrics"] }, tonic, tracing, thiserror)

**Interfaces:**
- Consumes: `pulse_storage::Storage`
- Produces:
```rust
pub struct OtlpMetricsService<S: Storage> { pub storage: std::sync::Arc<S> }
// implements opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::MetricsService
// pub fn map_request(req: &ExportMetricsServiceRequest) -> Result<Vec<pulse_model::SeriesPoints>, MapError>  // pure, unit-testable
```
- Mapping rules (the contract):
  - Resource attrs + data-point attrs → labels. Values: string kept; int/double/bool stringified; other kinds (arrays, kvlists, bytes) → reject `INVALID_ARGUMENT`.
  - `Gauge` → `SeriesType::Gauge`; `Sum` with `is_monotonic == true` and `aggregation_temporality == Cumulative` → `SeriesType::CumulativeSum`; **any other data type or temporality → whole request rejected** with `Status::invalid_argument` naming the offending metric (spec §8: never partial-write). NumberDataPoint value `as_int` → `as f64`.
  - `time_unix_nano / 1_000_000` → `ts_ms`.
  - Reject (INVALID_ARGUMENT) if any resulting series is missing label `crossx.node.id` — the join key is mandatory at this collector.

- [ ] **Step 1: Failing unit tests** for `map_request` (construct `ExportMetricsServiceRequest` protos in-code): gauge mapped w/ labels merged (resource+point attrs, point wins on key clash); cumulative monotonic sum mapped; delta sum rejected; histogram rejected; missing `crossx.node.id` rejected; int value converted.
- [ ] **Step 2: Run** `cargo test -p pulse-ingest` → fail.
- [ ] **Step 3: Implement** `map.rs` (pure) + `lib.rs` tonic service impl: `export()` calls `map_request`, then `tokio::task::spawn_blocking` → `storage.write(batch)`, map `StorageError::InvalidParams` → `invalid_argument`, others → `internal`. Return default `ExportMetricsServiceResponse`.
- [ ] **Step 4: Run tests** → pass; clippy; fmt.
- [ ] **Step 5: Commit** — `feat(ingest): scoped OTLP metrics receiver (gauges + cumulative sums)`

### Task A6: pulse-query — PulseQuery gRPC service

**Files:**
- Create: `P:\crates\pulse-query\src\lib.rs`
- Modify: `P:\crates\pulse-query\Cargo.toml` (deps: pulse-model, pulse-storage, pulse-proto, tonic, tokio, tracing)

**Interfaces:**
- Consumes: `pulse_storage::{Storage, RangeParams, Agg}`; `pulse_proto::pulse::v1::*`
- Produces: `pub struct PulseQueryService<S: Storage> { pub storage: std::sync::Arc<S> }` implementing `pulse_query_server::PulseQuery`.
- Translation: proto `Aggregation` → `Agg` (`UNSPECIFIED` + `step_ms == 0` → `Raw`; `UNSPECIFIED` + `step_ms > 0` → `invalid_argument`); `StorageError::InvalidParams` → `invalid_argument`, else `internal`. `end_ms <= start_ms` → `invalid_argument`. Storage calls via `spawn_blocking`.

- [ ] **Step 1: Failing integration test** (`P:\crates\pulse-query\tests\query_service.rs`): open `SqliteStorage` in tempdir, write one gauge series (via storage API), serve `PulseQueryServer` on `127.0.0.1:0` (get bound port from listener), dial with `PulseQueryClient`, assert RangeQuery raw returns the points and ListSeries returns the key with `type == "gauge"`.
- [ ] **Step 2: Run** → fail. **Step 3: Implement.** **Step 4: Tests pass; clippy; fmt.**
- [ ] **Step 5: Commit** — `feat(query): PulseQuery gRPC service over Storage trait`

### Task A7: pulse-collector binary — config, serve, auth, shutdown, debug query

**Files:**
- Create: `P:\crates\pulse-collector\src\main.rs`, `...\src\config.rs`, `...\src\auth.rs`
- Modify: `P:\crates\pulse-collector\Cargo.toml` (deps: all lib crates, opentelemetry-proto (server registration), tokio, tonic, tonic-prost, clap = { version = "4", features = ["derive"] }, serde, toml = "0.9", tracing, tracing-subscriber, anyhow, serde_json)

**Interfaces:**
- Produces (CLI contract used by Tasks C1 and D2):
  - `pulse-collector serve [--config <path>]` — flags/TOML/env (env prefix `PULSE_`, e.g. `PULSE_OTLP_BIND`): `otlp_bind` (default `127.0.0.1:4317`), `query_bind` (default `127.0.0.1:4600`), `data_dir` (default `./pulse-data`), `auth_token` (optional).
  - Logs the line `pulse-collector ready` on stdout/tracing once both listeners are bound (Go supervisor + E2E script watch for readiness via query-port dial, but the line aids debugging).
  - `pulse-collector query --addr 127.0.0.1:4600 --metric <m> --node <id> --last-secs 300 [--step-ms N --agg avg|min|max|sum|rate] [--auth-token T]` — dials PulseQuery, prints one JSON object `{"frames":[{"metric":..,"labels":{..},"samples":[[ts_ms,value],..]}]}` to stdout. Exit 0 with frames, exit 2 when frames empty (lets scripts assert data presence).
  - Graceful shutdown on Ctrl-C: stop accepting, `storage.flush()`, exit 0.
- Auth: when `auth_token` set, a tonic interceptor on BOTH servers requires metadata `authorization: Bearer <token>` else `unauthenticated`.

- [ ] **Step 1: Failing test** — config precedence unit test in `config.rs` (defaults < TOML < env < flag; test defaults + TOML parse only, env/flag covered by clap wiring), plus `auth.rs` interceptor unit test (missing header → Err(Status::unauthenticated), good header → Ok).
- [ ] **Step 2: Run** → fail. **Step 3: Implement** (single tokio runtime; two `tonic::transport::Server`s — one for OTLP on `otlp_bind` registering `MetricsServiceServer::new(OtlpMetricsService{..})`, one for query on `query_bind` registering `PulseQueryServer` — joined with `tokio::try_join!`; `tokio::signal::ctrl_c` triggers shutdown channels; flush before exit). The `query` subcommand builds `RangeQueryRequest` (label_matchers = `{"crossx.node.id": node}`), start = now-last_secs, end = now (use `std::time::SystemTime`), prints JSON via serde_json on a small local mirror struct.
- [ ] **Step 4: Manual smoke** — `cargo run -p pulse-collector -- serve` in one terminal; expect ready log; Ctrl-C exits 0. **Step 5: clippy; fmt; commit** — `feat(collector): serve binary (OTLP + query, bearer auth, graceful flush) and query subcommand`

### Task A8: In-process E2E — OTLP in, PulseQuery out

**Files:**
- Create: `P:\crates\pulse-collector\tests\e2e_ingest_query.rs`

**Interfaces:** Consumes everything above; produces the M0 acceptance test for the collector half.

- [ ] **Step 1: Write the test** — in tempdir: build `SqliteStorage`, serve both services on `127.0.0.1:0`; with `MetricsServiceClient` push 2 export requests (gauge `system.cpu.utilization` node `n1`, 3 points; cumulative `system.network.io` node `n1` direction=transmit, 4 increasing points); then `PulseQueryClient`:
  - raw RangeQuery cpu → 3 samples exact;
  - RATE RangeQuery network step 20s → expected positive per-second value (compute expected in-test);
  - ListSeries `{crossx.node.id: n1}` → 2 series;
  - push a delta-temporality sum → expect `invalid_argument` AND storage unchanged (ListSeries still 2);
  - with auth token configured on a second server pair: no-token call → `unauthenticated`.
- [ ] **Step 2: Run** `cargo test -p pulse-collector --test e2e_ingest_query` → pass (fix whatever surfaces).
- [ ] **Step 3: Full workspace gate** — `cargo test --workspace; cargo clippy --workspace --all-targets -- -D warnings; cargo fmt --check`
- [ ] **Step 4: Commit** — `test(e2e): OTLP ingest -> query round-trip incl. rejection + auth paths`

---

# Phase B — crossx-agent (M0, v0)

### Task B1: Agent repo scaffold

**Files:**
- Create: `A:\Cargo.toml` (workspace: `crates/agent-telemetry`, `crates/crossx-agent`), `A:\rust-toolchain.toml`, `A:\.gitignore`, `A:\README.md`, both crate manifests + empty lib/main.

Same shape as Task A1 (workspace deps: tokio, tonic, tonic-prost, prost, opentelemetry-proto `{version="0.32", features=["gen-tonic","metrics"]}`, sysinfo = "0.39", serde, toml, clap, thiserror, anyhow, tracing, tracing-subscriber, tempfile dev-dep). README: what crossx-agent is (unified VM daemon: telemetry now, relay ownership at M3 — link spec in crossx-pulse repo). **`git init -b main`** here — it's a NEW repo.

- [ ] **Step 1: Scaffold + `cargo build --workspace`** → compiles.
- [ ] **Step 2: Commit** — `chore: workspace scaffold (agent-telemetry, crossx-agent)`

### Task B2: agent-telemetry — host sampler (OTel system.* semconv)

**Files:**
- Create: `A:\crates\agent-telemetry\src\lib.rs`, `...\src\sampler.rs`, `...\src\otlp.rs`

**Interfaces:**
- Produces:
```rust
// sampler.rs
#[derive(Debug, Clone, PartialEq)]
pub struct MetricSample { pub name: &'static str, pub value: f64, pub attrs: Vec<(&'static str, String)>, pub kind: SampleKind }
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleKind { Gauge, CumulativeSum }
pub struct HostSampler { /* sysinfo::System + Networks + Disks, retained between ticks */ }
impl HostSampler {
    pub fn new() -> Self;
    pub fn sample(&mut self) -> Vec<MetricSample>;   // one tick
}
// otlp.rs
pub fn build_export_request(node_id: &str, host_name: &str, ts_ms: i64, samples: &[MetricSample])
    -> opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
```
- Exact metric set v0 (names are OTel semconv; the collector + widget rely on them):

| name | kind | attrs | value |
|---|---|---|---|
| `system.cpu.utilization` | Gauge | — | mean across cores, 0..1 |
| `system.memory.utilization` | Gauge | — | used/total, 0..1 |
| `system.memory.usage` | Gauge | `state=used` | bytes |
| `system.network.io` | CumulativeSum | `direction=receive` / `direction=transmit` | total bytes across non-loopback interfaces since agent start (sum of sysinfo `total_received/total_transmitted`) |
| `system.filesystem.utilization` | Gauge | — | 1 - (available/total) across the largest disk, 0..1 |
| `system.cpu.load_average.1m` | Gauge (unix only) | — | 1m load |

- `build_export_request`: one ResourceMetrics; resource attrs `crossx.node.id`, `host.name`; one ScopeMetrics (scope name `crossx-agent`); Gauge → gauge data point; CumulativeSum → Sum{is_monotonic:true, aggregation_temporality: Cumulative}; `time_unix_nano = ts_ms * 1_000_000`; `start_time_unix_nano` for sums = process start ts.

- [ ] **Step 1: Failing tests** — `sampler`: two ticks 250ms apart return the expected metric names/kinds, all gauges within [0,1] (usage in bytes > 0), network sums monotonically non-decreasing across ticks. `otlp`: build request from a fixed synthetic sample list; assert resource attrs present, sum flags correct, nano conversion right (pure, no sysinfo).
- [ ] **Step 2: Run** → fail. **Step 3: Implement** (sysinfo 0.39: keep `System`, call `refresh_cpu_usage()` + `refresh_memory()` per tick; `Networks::new_with_refreshed_list()` retained + `refresh()` per tick; note first-tick CPU reads 0 — call an initial warmup refresh in `new()`; API names may have drifted — verify against sysinfo docs, keep the MetricSample contract fixed).
- [ ] **Step 4: Tests pass; clippy; fmt. Step 5: Commit** — `feat(telemetry): host sampler (system.* semconv) + OTLP request builder`

### Task B3: crossx-agent binary — config, export loop, --once

**Files:**
- Create: `A:\crates\crossx-agent\src\main.rs`, `...\src\config.rs`, `...\src\export.rs`

**Interfaces:**
- Produces (CLI contract for Task C1 and the bootstrap snippet D4):
  - `crossx-agent run [--config <path>] [--once]` — TOML (+ env prefix `CROSSX_AGENT_`):
```toml
collector_endpoint = "http://127.0.0.1:4317"   # OTLP/gRPC
node_id = "node-dev"                            # -> crossx.node.id
auth_token = ""                                 # optional Bearer
interval_secs = 5
```
  - Loop: every `interval_secs`: sample → build request → export with 3 retries (0.5s/2s/8s + jitter); on final failure log warn and drop batch (WAL is M2). `--once`: single tick, exit 0 on export success / 1 on failure (used by E2E + smoke tests).
  - `host_name` from `sysinfo::System::host_name()` fallback `"unknown"`.
  - TODO comment block in main.rs (from spec §5): self-update via cron pinned to latest prod GitHub release — post-v1.
- [ ] **Step 1: Failing test** — `A:\crates\crossx-agent\tests\export_against_mock.rs`: spawn an in-test tonic `MetricsService` mock capturing requests into a channel on `127.0.0.1:0`; run the agent's export path (call the same function `main` uses: `pub async fn run_once(cfg: &AgentConfig) -> anyhow::Result<()>` exposed from a small `lib.rs`) against it; assert one request arrived with resource attr `crossx.node.id == "node-test"` and ≥5 metrics; assert failure exit when pointed at a dead port.
- [ ] **Step 2: Run** → fail. **Step 3: Implement** (`export.rs`: `MetricsServiceClient::connect(endpoint)`, optional `authorization` metadata via interceptor-on-channel; retries with `tokio::time::sleep`). **Step 4: Tests; clippy; fmt.**
- [ ] **Step 5: Commit** — `feat(agent): run loop + --once export against OTLP collector (retry, bearer)`

---

# Phase C — cross-repo M0 acceptance

### Task C1: Two-binary E2E script

**Files:**
- Create: `P:\scripts\e2e-local.ps1`

- [ ] **Step 1: Write script** (PowerShell): builds both repos (`cargo build --release` in `P:` and `A:`); starts `pulse-collector serve` (tempdir data_dir, default ports) as background process; waits for query-port TCP accept (up to 15s poll); runs `crossx-agent run --once` with a generated TOML (node_id `e2e-node`); then `pulse-collector query --metric system.cpu.utilization --node e2e-node --last-secs 120`; asserts exit 0 (frames non-empty by contract, exit 2 = fail); kills collector; prints `E2E OK`. Non-zero exit on any failure.
- [ ] **Step 2: Run it** — `powershell -File P:\scripts\e2e-local.ps1` → `E2E OK`.
- [ ] **Step 3: Commit** (pulse repo) — `test(e2e): two-binary local round-trip script`. **This is the M0 gate.**

---

# Phase D — CrossXClient integration (M1)

### Task D1: Go stubs for pulse.v1 (buf, vendored)

**Files:**
- Create: `P:\buf.gen.yaml`, `P:\buf.yaml`
- Create (generated, committed): `C:\pkg\services\telemetry\pulsepb\query.pb.go`, `...\query_grpc.pb.go`
- Modify: `C:\go.mod` (add `google.golang.org/grpc`, `google.golang.org/protobuf`)

- [ ] **Step 1: Install codegen tools** (once):
```powershell
go install github.com/bufbuild/buf/cmd/buf@latest
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```
- [ ] **Step 2: buf config in P:** — `buf.yaml` (`version: v2`, `modules: [{path: proto}]`); `buf.gen.yaml`:
```yaml
version: v2
plugins:
  - local: protoc-gen-go
    out: ../CrossXClient/pkg/services/telemetry
    opt: module=crossxclient-go/pkg/services/telemetry
  - local: protoc-gen-go-grpc
    out: ../CrossXClient/pkg/services/telemetry
    opt: module=crossxclient-go/pkg/services/telemetry
```
Run `buf generate` from `P:`. (go_package in query.proto already targets `crossxclient-go/pkg/services/telemetry/pulsepb`.)
- [ ] **Step 3: Verify** — `cd C:; go get google.golang.org/grpc google.golang.org/protobuf; go build ./...` → clean.
- [ ] **Step 4: Commit both repos** — P: `build(proto): buf config for Go stub generation`; C: `feat(telemetry): vendor pulse.v1 gRPC stubs`

### Task D2: Go telemetry service — collector supervision + query client

**Files:**
- Create: `C:\pkg\services\telemetry\service.go`, `...\telemetry\service_test.go`
- Modify: `C:\pkg\config\*` (add fields; follow existing config file pattern — read it first)

**Interfaces:**
- Consumes: `pulsepb.PulseQueryClient`
- Produces:
```go
package telemetry

type Config struct {
    Enabled       bool   // config default: true
    CollectorPath string // default: "pulse-collector.exe" next to the app executable, else PATH lookup
    QueryAddr     string // default "127.0.0.1:4600"
    OTLPAddr      string // default "127.0.0.1:4317"
    DataDir       string // default: filepath.Join(<app config dir>, "pulse-data")
}
func NewManager(cfg Config, log *logger.Logger) *Manager
func (m *Manager) Start() error   // no-op if !Enabled or binary missing (logs Info, Status()="disabled")
func (m *Manager) Stop()          // SIGKILL child after graceful wait; safe if never started
func (m *Manager) Status() StatusInfo // {Running bool, Disabled bool, LastError string}
func (m *Manager) QueryRange(ctx context.Context, nodeID, metric string, startMs, endMs, stepMs int64, agg pulsepb.Aggregation) ([]*pulsepb.SeriesFrame, error)
```
- Supervision: `exec.Command(path, "serve")` with env `PULSE_QUERY_BIND`, `PULSE_OTLP_BIND`, `PULSE_DATA_DIR`; restart with capped backoff (1s,2s,4s,…30s) in a goroutine; health = grpc dial state + a ListSeries ping on demand. gRPC: `grpc.NewClient(cfg.QueryAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))` (localhost only in M1).

- [ ] **Step 1: Failing tests** — `QueryRange` against an in-test `pulsepb.PulseQueryServer` fake on a bufconn/127.0.0.1 listener (assert request fields incl. label_matchers node key); Manager with missing binary → `Start()` nil error + `Status().Disabled == true`; supervision restart test using a fake "collector" (tiny Go test binary via `os.Args[0]` re-exec trick — or simpler: `cmd /c exit 1` and assert restart attempts counted ≥2 within 5s).
- [ ] **Step 2: Run** `go test ./pkg/services/telemetry/` → fail. **Step 3: Implement.** **Step 4: Tests pass; `go vet ./...`.**
- [ ] **Step 5: Commit** — `feat(telemetry): collector supervision + PulseQuery client service`

### Task D3: Telemetry controller + wiring

**Files:**
- Create: `C:\pkg\controllers\telemetry\telemetry_controller.go`, `C:\pkg\controllers\controller_telemetry.go`
- Modify: `C:\pkg\controllers\controller.go` (add `Telemetry *telemetry.Manager` to Deps), `C:\main.go` (construct Manager from config, Start/defer Stop, add to Deps)

**Interfaces:**
- Produces bridge binds (frontend contract for D5):
  - `telemetryStatus()` → `{"success":true,"running":bool,"disabled":bool,"message":string}`
  - `telemetryQueryRange({"nodeId","metric","startMs","endMs","stepMs","agg"})` → `{"success":bool,"message"?,"frames":[{"metric","labels":{},"samples":[[tsMs,value],...]}]}` — agg one of `"raw"|"avg"|"min"|"max"|"sum"|"rate"` mapped to `pulsepb.Aggregation` (raw → UNSPECIFIED + stepMs 0).
- Follow `analytics_controller.go` shape exactly (bridge.Bind, Response structs with Success/Message; register via `controller_telemetry.go` init()). Query timeout: `context.WithTimeout(2 * time.Second)`.

- [ ] **Step 1: Failing test** — controller-level unit test for the request→pulsepb translation function (factor `toPulseRequest(req BridgeRangeReq) (*pulsepb.RangeQueryRequest, error)` pure; invalid agg string → error).
- [ ] **Step 2: Run** → fail. **Step 3: Implement + wire main.go/Deps.** **Step 4: `go build ./... && go vet ./... && go test ./...` clean.**
- [ ] **Step 5: Commit** — `feat(telemetry): webui bridge controller (status, range query) + app wiring`

### Task D4: Bootstrap snippet generation (Go, bridge-exposed)

**Files:**
- Create: `C:\pkg\services\telemetry\bootstrap.go`, `...\bootstrap_test.go`
- Modify: `C:\pkg\controllers\telemetry\telemetry_controller.go` (add bind)

**Interfaces:**
- Produces:
```go
// BootstrapSnippet returns a cloud-init runcmd block installing crossx-agent,
// framed by marker comments so the frontend can insert/remove it idempotently.
const MarkerBegin = "# --- crossx-telemetry begin ---"
const MarkerEnd   = "# --- crossx-telemetry end ---"
func BootstrapSnippet(nodeID, otlpEndpoint, authToken, releaseBaseURL string) string
func UpsertSnippet(bootstrap, snippet string) string   // replaces existing marker block or appends
func RemoveSnippet(bootstrap string) string
```
  - Snippet body (linux cloud-init shell): download `crossx-agent` from `releaseBaseURL` (config `TelemetryAgentReleaseURL`, default GitHub releases latest URL placeholder — a real URL lands when the agent repo publishes releases; keep it a config value, NOT hardcoded), write `/etc/crossx-agent/config.toml` with `collector_endpoint`, `node_id`, `auth_token`, install a systemd unit `crossx-agent.service` (ExecStart `crossx-agent run --config /etc/crossx-agent/config.toml`, Restart=on-failure), enable+start.
- Bridge bind: `telemetryBootstrapSnippet({"nodeId","endpoint","authToken"})` → `{"success":true,"snippet":string,"markerBegin":string,"markerEnd":string}`.

- [ ] **Step 1: Failing tests** — snippet contains node_id + endpoint + both markers; `UpsertSnippet` is idempotent (double-upsert == single) and preserves user content around the block; `RemoveSnippet` removes only the block.
- [ ] **Step 2: Run** → fail. **Step 3: Implement. Step 4: Go gates clean. Step 5: Commit** — `feat(telemetry): cloud-init bootstrap snippet gen (marker-framed upsert/remove)`

### Task D5: Frontend telemetry service

**Files:**
- Create: `C:\src\services\telemetry-service.ts`

**Interfaces:**
- Consumes: `callWebUI` from `src/services/webui.ts`; bridge binds from D3/D4.
- Produces:
```ts
export type TelemetrySample = [tsMs: number, value: number];
export type TelemetryFrame = { metric: string; labels: Record<string, string>; samples: TelemetrySample[] };
export type TelemetryStatus = { running: boolean; disabled: boolean; message?: string };
export const telemetryService = {
  status(): Promise<TelemetryStatus>;                       // browser mode (no bridge) -> { running:false, disabled:true }
  queryRange(req: { nodeId: string; metric: string; startMs: number; endMs: number; stepMs: number; agg: "raw"|"avg"|"min"|"max"|"sum"|"rate" }): Promise<TelemetryFrame[]>;  // throws on {success:false}; browser mode -> []
  bootstrapSnippet(nodeId: string): Promise<{ snippet: string; markerBegin: string; markerEnd: string }>;
};
```
- Pattern: `callWebUI` in try/catch; "WebUI bridge unavailable" → placeholder values (matches existing services' browser-mode behavior).
- [ ] **Step 1: Implement** (no frontend test infra — `npm run build` is the gate).
- [ ] **Step 2: `npm run build`** clean. **Step 3: Commit** — `feat(telemetry): frontend bridge service`

### Task D6: Monitor widget on real data + compute-inspector agent toggle

**Files:**
- Create: `C:\src\pages\Editor\hooks\useTelemetrySeries.ts`
- Modify: `C:\src\pages\Editor\components\nodes\MonitorWidgetNode.tsx` (ComputeMetricsPanel data source)
- Modify: compute inspector (locate the compute properties panel under `C:\src\pages\Editor\components\inspectors\` and `useComputeNodeForm.ts`) — add "Telemetry agent" toggle writing the bootstrap block via D4/D5.

**Interfaces:**
- Produces:
```ts
// Polls telemetryQueryRange every 5s: window = last 120s.
// cpu:  metric system.cpu.utilization, stepMs 5000, agg "avg", scale *100 -> %
// ram:  metric system.memory.utilization, stepMs 5000, agg "avg", scale *100 -> %
// traffic: metric system.network.io, stepMs 5000, agg "rate", scale /1e6 -> MB/s (sum receive+transmit frames)
export function useTelemetrySeries(nodeId: string | undefined, kind: "cpu" | "ram" | "traffic"):
  { series: number[]; status: "live" | "stale" | "none" }
// status: "live" = newest sample < 15s old; "stale" = data exists but older; "none" = no frames/disabled.
```
- `MonitorWidgetNode` behavior: when `import.meta.env.VITE_SHOWREEL_MODE` is truthy keep the existing `useLiveSeries` mock path untouched; otherwise `ComputeMetricsPanel` uses `useTelemetrySeries(source.id, ...)` for the same three charts. `status !== "live"` renders the existing muted row style with `— no data` / `stale` caption instead of a chart value (reuse `NodeStatusDot` semantics: connected = live). **The join key is the canvas node id** — provisioned agents get `crossx.node.id = <canvas node id>` from the D4 snippet, so `sourceId` matches directly.
- Inspector toggle: checkbox "Install telemetry agent on provision"; on enable → `telemetryService.bootstrapSnippet(node.id)` then upsert into the node's `bootstrap` property (client-side string splice between markers — use returned markers); on disable → remove block (regex on markers). Update via the existing `updateComputeNode` store action.

- [ ] **Step 1: Implement hook + widget swap + toggle.**
- [ ] **Step 2: `npm run build`** clean; `go build ./...` still clean.
- [ ] **Step 3: Commit** — `feat(monitor): real telemetry sparklines + agent provisioning toggle (showreel mock preserved behind env gate)`

### Task D7: M1 acceptance — live round-trip + manual QA checklist

**Files:**
- Create: `P:\docs\testing\2026-07-XX-m1-manual-qa.md`

- [ ] **Step 1: Scripted check** — with `pulse-collector.exe` and `crossx-agent.exe` built (release), place collector beside the CrossXClient dev binary (or set config path), start CrossXClient dev mode, run `crossx-agent run` locally with `node_id` set to a real canvas compute node's id, confirm via `pulse-collector query` that series exist, and confirm `telemetryStatus` returns running (check via app logs at debug level).
- [ ] **Step 2: Write the manual QA checklist** for the user (his browser-QA convention): add compute node → connect monitor widget → expect "no data" state; start local agent with that node id → within ~10s sparklines go live; kill agent → stale indicator within 30s; showreel mode still shows mock; inspector toggle writes/removes bootstrap block idempotently (check bootstrap textarea).
- [ ] **Step 3: Commit + hand checklist to user.**

---

## Execution notes (for the orchestrator)

- Phases A and B are fully independent (separate repos) — run in parallel. C needs A+B. D is sequential after A (D1 needs the proto; D2+ need nothing from B until D7).
- Task-level review gates: after A2, A3 (codec/agg semantics are the correctness core), A8, B3, C1, D3, D6 — adversarial review pass before proceeding.
- Every Rust task ends with fmt+clippy clean; every Go task with build/vet/test clean; every frontend task with `npm run build` clean.
