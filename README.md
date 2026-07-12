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

## HTTP surface (M4)

One HTTP server (`http_bind`, default `127.0.0.1:4318`; also
`PULSE_HTTP_BIND` / `--http-bind`) carries three front doors. When
`auth_token` is configured, every HTTP route requires
`Authorization: Bearer <token>`.

### OTLP/HTTP ingest

`POST /v1/metrics` and `POST /v1/logs` with
`content-type: application/x-protobuf` (any other content type is 415; OTLP
JSON encoding is out of scope in v1). Identical scoping and whole-request
rejection semantics as the gRPC receivers; OTLP partial-success is not used.

### Prometheus remote-write (`POST /api/v1/write`)

Remote-write 1.0: snappy block-compressed protobuf `prometheus.WriteRequest`.

- `__name__` becomes the metric name.
- The label `crossx_node_id` is **required** (the Prometheus label charset
  has no dots) and maps to the internal `crossx.node.id` join key; all other
  labels pass through unchanged. A missing `crossx_node_id` rejects the
  whole request with 400 — never a partial write.
- Kind heuristic (remote-write 1.0 carries no metric type): metric names
  ending in `_total`, `_sum`, or `_count` are stored as cumulative sums
  (RATE-able); everything else is stored as a gauge. A kind conflict with an
  already-registered series rejects the whole request with 400.

### Prometheus query API subset

`GET`/`POST` (form) `/api/v1/query` (`query`, `time`), `/api/v1/query_range`
(`query`, `start`, `end`, `step`), `/api/v1/series` (repeated `match[]`),
`/api/v1/labels`, `/api/v1/label/{name}/values`, `/api/v1/metadata` (always
`{}` — no help text is kept), and `/api/v1/status/buildinfo` (reports a
`3.0.0`-shaped version so Grafana enables UTF-8 names and modern behaviors).

Supported PromQL: vector selectors with `=`, `!=`, `=~`, `!~` (regexes fully
anchored), UTF-8 quoted names (`{"system.cpu.utilization",
"crossx.node.id"="node-1"}`), range selectors under `rate`, `irate`,
`avg_over_time`, `min_over_time`, `max_over_time`, `sum_over_time`,
aggregations `sum`/`avg`/`min`/`max` with `by (...)`/`without (...)`, and
scalar literals. Instant selectors use a 5-minute lookback; `rate` is
reset-aware with the same semantics as the native `pulse.v1` RATE path.

Everything else — binary operators, subqueries, histogram functions,
`offset`, `@`, other functions/aggregators — returns a clean
`422 {"status":"error","errorType":"unsupported",...}`; a query never
silently returns a wrong result. Malformed queries/parameters are
`400 bad_data`.

v1 caveats (documented, deliberate): `time`/`start`/`end` accept unix
seconds (float) only — RFC 3339 is not parsed; `series`/`labels`/`label
values` answer from the series table and accept but do not honor
`start`/`end`.

Grafana: add a datasource of type **Prometheus** with URL
`http://<http_bind>` (local default `http://127.0.0.1:4318`).
