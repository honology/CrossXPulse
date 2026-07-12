# M4 — Open-Standards Surface (Prometheus HTTP API, PromQL subset, remote-write, OTLP/HTTP)

Spec: `docs/design/2026-07-12-pulse-observability-pipeline-design.md` §4 (Ingest + Query), §10 (M4).
Repo: `P:` crossx-pulse only. Gates as M2. Builds on M2 (rollups transparent under range_query).

## Locked design decisions

1. **One HTTP server** (new crate `pulse-http`, axum): bind `http_bind` (TOML/env, default
   `127.0.0.1:4318`), carrying OTLP/HTTP ingest + Prometheus remote-write + the Prometheus query
   API. Bearer auth via the existing token (all routes) when configured.
2. **Prometheus API contract quirks** (get these EXACTLY right):
   - Timestamps in API responses are **seconds** (float), values are **strings** —
     `"values": [[1783860000.000, "0.65"], ...]`; request `start`/`end`/`step` are seconds
     (float or duration for step).
   - Response envelope `{"status":"success","data":{...}}`; errors
     `{"status":"error","errorType":"bad_data","error":"..."}` with proper HTTP codes (400 for
     bad_data, 422 for unsupported expression).
   - `resultType`: `matrix` for query_range, `vector`/`scalar` for instant query.
3. **UTF-8 names** (Prometheus 3): our metric/label names contain dots — PromQL expresses them via
   quoting: `{"system.cpu.utilization", "crossx.node.id"="node-1"}` and
   `rate({"system.network.io"}[1m])`. promql-parser (GreptimeTeam, tracks Prom v3 grammar) handles
   this. `/api/v1/status/buildinfo` reports `{"version":"3.0.0"}`-shaped data (plus
   `"application":"pulse-collector"`) so Grafana enables UTF-8 + modern behaviors.
4. **Remote-write ingest** (`POST /api/v1/write`, remote-write 1.0: snappy-block-compressed
   protobuf `prometheus.WriteRequest`):
   - Vendor a minimal `proto/prometheus/remote.proto` (WriteRequest, TimeSeries, Label, Sample
     only) compiled in pulse-proto's build.rs.
   - Label mapping: `__name__` → metric; label `crossx_node_id` (Prom charset has no dots) is
     REQUIRED and maps to internal `crossx.node.id`; all other labels pass through unchanged.
     Missing `crossx_node_id` → 400 bad_data, whole request rejected (never partial-write).
   - Kind heuristic (remote-write 1.0 carries no type): metric name ending `_total`, `_sum`, or
     `_count` → CumulativeSum; else Gauge. Document in README. Kind conflicts against existing
     series → 400 whole-request (existing storage check).
5. **OTLP/HTTP ingest** (deferred from M0): `POST /v1/metrics`, `POST /v1/logs`,
   `content-type: application/x-protobuf` only (415 otherwise; JSON encoding is out of scope v1).
   Reuses pulse-ingest's `map_request`/logs mapping verbatim — same scoping, same rejections
   (mapped to HTTP 400 + OTLP partial-success is NOT used; whole-request semantics preserved).
6. **PromQL subset** (new module `pulse-query/src/promql.rs`, shared by pulse-http):
   - Supported: instant + range evaluation; vector selectors with `=`, `!=`, `=~`, `!~` matchers
     (regex crate, fully anchored like Prometheus); range selectors; functions `rate`, `irate`,
     `avg_over_time`, `min_over_time`, `max_over_time`, `sum_over_time`; aggregation operators
     `sum`, `avg`, `min`, `max` with `by (...)` / `without (...)`; scalar literals.
   - Instant vector selection: 5m lookback (most recent sample within lookback per series).
   - `rate` over our cumulative series uses the same reset-aware semantics as the native path
     (delegate to storage rate where the window aligns; otherwise compute from raw samples
     fetched via range_query Raw — correctness over cleverness).
   - Everything else (binary ops, subqueries, histogram functions, `offset`, `@`) → clean
     "unsupported expression" error (422). NEVER silently wrong results.
7. **Endpoints** (GET and POST-form both, per Prometheus spec):
   `/api/v1/query` (params `query`, `time`), `/api/v1/query_range` (`query`,`start`,`end`,`step`),
   `/api/v1/series` (`match[]` repeated, `start`,`end`), `/api/v1/labels`,
   `/api/v1/label/{name}/values`, `/api/v1/metadata` (returns `{}` data — we keep no help text),
   `/api/v1/status/buildinfo`.
   `series`/`labels`/`label values` are answered from the series table (matchers applied in Rust;
   time params accepted but only loosely honored v1 — document).

## Structure

| Unit | Content |
|---|---|
| `P:\proto\prometheus\remote.proto` | minimal WriteRequest family, `package prometheus` |
| `pulse-proto` build.rs | compile it alongside pulse.v1 (module `pulse_proto::prometheus`) |
| `pulse-query/src/promql.rs` | `pub struct PromqlEngine<S: Storage>`; `pub fn instant(&self, query: &str, t_ms: i64) -> Result<PromValue, PromqlError>`; `pub fn range(&self, query: &str, start_ms: i64, end_ms: i64, step_ms: i64) -> Result<PromMatrix, PromqlError>`; `PromqlError::Unsupported(String) | Parse(String) | Storage(...)` |
| `pulse-http` (new crate) | axum router: otlp routes, remote-write route, prom API routes, auth layer, Prometheus JSON serialization (seconds/string quirks live ONLY here) |
| `pulse-collector` | config `http_bind`, spawn HTTP server alongside gRPC servers, joined shutdown/flush |

## Tests (the contract is conformance)

- promql module: table-driven over seeded storage — selector matching incl. regex anchoring and
  quoted UTF-8 names; rate equivalence vs native RangeQuery RATE on aligned windows; aggregation
  by/without label grouping; lookback edge (sample just inside/outside 5m); unsupported constructs
  each return Unsupported, never a value.
- pulse-http integration (axum + real SqliteStorage in tempdir): query_range JSON is
  byte-shape-correct (seconds as float, values as strings, matrix envelope); instant query vector;
  series/labels/label-values; buildinfo; 400/422/415 paths; bearer auth 401 on every route family.
- remote-write: snappy+proto request fixture → stored points verified via native query; missing
  `crossx_node_id` → 400 and storage unchanged; `_total` heuristic → RATE-able via PromQL `rate()`.
- OTLP/HTTP: protobuf-encoded ExportMetricsServiceRequest POST → same storage result as the gRPC
  path; delta-sum request → 400 + storage unchanged.
- Extend `scripts/e2e-local.ps1`: after the gRPC leg, curl (PowerShell Invoke-WebRequest) the
  Prometheus API for `{"system.cpu.utilization"}` query_range and assert a non-empty matrix.

## Execution notes

- Depends on M2.B landing first (rollups + purge share storage internals) — sequence after M2 in
  `P:`. No crossx-agent involvement. No Go stub regen (HTTP surface is not consumed by
  CrossXClient yet).
- Grafana live verification is manual QA (user) — API-level conformance tests are the gate here;
  note Grafana datasource type "Prometheus", URL = collector http_bind, in the QA doc.
