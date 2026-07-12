# crossx-pulse — Observability Pipeline Design

- **Date**: 2026-07-12
- **Status**: Approved (design); implementation not started
- **Deliverables**: `pulse-agent`, `pulse-collector` (one Rust workspace, OSS)
- **First consumer**: CrossXClient's Monitor widget (`monitor.widget` node)

## 1. Problem & goals

The CrossXClient editor has a Monitor node that today renders **mock** metrics
(seeded random walk, `src/pages/Editor/mock/timeSeries.ts`). We want real
telemetry from provisioned VMs: per-compute-node time series (CPU, RAM,
network, disk, load) plus logs, fresh enough for the widget's 5s tick.

Product decisions fixed during brainstorming:

1. **On-VM agent** (not provider-API polling): real RAM (Hetzner's API has
   none), any resolution, provider-agnostic — AWS/Azure come free later.
2. **Full observability schema everywhere** — metrics *and* logs, full TSDB
   with downsampling in every deployment home. The rich local experience *is*
   the product; the paid tier sells convenience, not withheld features.
3. **Collector is a separate server** owning its TSDB, consumed over gRPC.
   Three homes, one binary: (a) user's machine (spawned by CrossXClient),
   (b) self-hosted, (c) CrossXCloud-managed (paywalled). The customer chooses
   where their telemetry lives.
4. **Open standards**: OTLP ingest (gRPC + HTTP) for metrics and logs;
   Prometheus HTTP API v1 subset on the query side (drop-in Grafana
   datasource). No lock-in in either direction: third-party OTel agents can
   feed our collector; our agent can feed any OTLP backend.
5. **Own the storage core** (decision record below).
6. **OSS**: the whole workspace is open source, like crossx-relay.

Non-goals (v1): traces, per-process metrics, alerting, arbitrary third-party
OTLP shapes (exotic histogram/delta-temporality inputs are rejected, not
mis-stored), full PromQL conformance.

## 2. Decision record: storage core

Research (4-agent web sweep, 2026-07-12) evaluated GreptimeDB, InfluxDB 3
Core, OpenObserve, VictoriaMetrics(+Logs), Quickwit, and the handroll path.

**Decision: handroll the TSDB inside the collector** on boring primitives
(SQLite + compressed chunks + SQL rollups). Rationale:

- **Scale reality**: tens of VMs × ~30 metrics at 5s ≈ **~180 points/sec per
  tenant** (~15M points/day) — 3-4 orders of magnitude below where a real
  TSDB engine earns its complexity.
- **The open-core trap is systematic**: every incumbent paywalls exactly our
  moat feature. InfluxDB 3 Core: no compactor, long retention = Enterprise.
  VictoriaMetrics: downsampling + retention filters = Enterprise. OpenObserve:
  metrics downsampling = Enterprise, and AGPL besides. Retention/downsampling
  semantics must be ours.
- **Nothing embeds**: none of them is a Rust library; all are applications.
  Best alternative was GreptimeDB (Apache-2.0, v1.0 GA 2026-04, OTLP
  metrics+logs, near-full PromQL) as a supervised subprocess — rejected for
  v1: ~170MB engine binary on desktops, tier-2 Windows, downsampling still
  DIY via its Flow engine, multi-tenant quotas still ours to build, and
  modest-funded vendor risk.
- **One small binary (~15MB), identical in all three homes**, no C++
  toolchain, per-tenant blast radius (one DB file per tenant).

**Escape hatch**: ingest and query layers are storage-agnostic traits. If
scale assumptions break (managed home growing 100×), the SQLite core can be
swapped for GreptimeDB-standalone or a DataFusion/Parquet engine without
touching the agent or CrossXClient.

## 3. Architecture

```
┌─ VM (Hetzner/GCP/…) ─────────┐      ┌─ Collector home (a|b|c) ─────────────┐
│  pulse-agent (Rust, ~5MB)    │      │  pulse-collector (Rust, ~15MB)       │
│  • host metrics (sysinfo/    │ OTLP │  • OTLP receiver (gRPC 4317,         │
│    procfs/PDH, OTel system.*)│─────▶│    HTTP 4318; metrics + logs)        │
│  • log tailing (files,       │      │  • storage engine (SQLite + chunks)  │
│    journald)                 │      │  • rollup + retention engine         │
│  • disk WAL + backfill       │      │  • query: pulse gRPC API             │
└──────────────────────────────┘      │  •        Prometheus HTTP API subset │
                                      └──────────────┬───────────────────────┘
  Homes: (a) user's machine — spawned by CrossXClient │ gRPC
         (b) self-hosted server                       ▼
         (c) CrossXCloud-managed (paywalled)   CrossXClient (Go backend)
                                               → webui bridge → Monitor widget
  Local-mode transport: agent ──crossx-relay──▶ desktop-registered collector
```

### Workspace layout (one repo, `crossx-pulse`)

| Crate | Role |
|---|---|
| `pulse-model` | shared types: series identity, labels, points, log records, chunk codec |
| `pulse-proto` | pulse gRPC query API protobuf + generated stubs |
| `pulse-storage` | storage engine trait + SQLite implementation (chunks, rollups, retention) |
| `pulse-ingest` | OTLP receivers (tonic gRPC + axum HTTP), OTLP→model mapping, scoping/validation |
| `pulse-query` | query planner over the storage trait; later hosts the PromQL subset executor |
| `pulse-collector` | binary: config, homes, tenancy, auth, supervision glue |
| `pulse-agent` | binary: collectors (metrics/logs), WAL, OTLP export client, relay transport |
| `pulse-relay-client` | Rust implementation of crossx-relay's client role (M3) |

Separate release artifacts per binary; one CI.

## 4. Collector internals

### Ingest

- `opentelemetry-proto` 0.32 tonic server stubs — the receiver is two async
  `Export` impls (`MetricsService`, `LogsService`). OTLP/HTTP (protobuf POST
  `/v1/metrics`, `/v1/logs`) via axum alongside.
- **Scoped OTLP semantics v1**: gauges + cumulative sums only. Delta
  temporality, exponential histograms, summaries → rejected with a clear
  gRPC status and an ingest-error counter. We own the reference agent, so we
  constrain the shapes; the scope widens deliberately, never accidentally.
- Known horizon: tonic entered maintenance mode 2026-05 (CNCF `grpc` crate is
  the successor). Migration surface is two service traits + one client —
  bounded, tracked, not urgent.

### Storage engine (`pulse-storage`)

- SQLite via rusqlite (bundled, WAL mode). **One DB file per tenant** —
  isolation and blast radius by construction. Desktop home has exactly one.
- Series identity: `metric name + sorted label pairs` → `series_id` (hash);
  resource attributes (`crossx.node.id`, `host.name`) become labels.
- Write path: per-series in-memory buffers → sealed into **delta-encoded +
  zstd chunk blobs** keyed `(series_id, chunk_start)`. Expected ~1-3
  bytes/point (~20-50MB/day/tenant raw). Chunk codec carries a version byte —
  swappable (Gorilla is a ~400-line upgrade if ever warranted).
- Rollups: SQL jobs materializing 5s→1m→15m→1h tiers storing
  `sum/count/min/max` (never avg-of-avg), counter-reset-aware for cumulative
  sums.
- Retention: per-tier TTL → tiered `DELETE` + `PRAGMA incremental_vacuum`.
  Policy is config (per home / per tenant), enforcement is ours — this is the
  feature every vendor paywalls, and our managed tier's value must come from
  convenience, not from us gating it.
- Logs: time+node-partitioned zstd chunks, SQLite label index (node, unit,
  level, time range); FTS5 index when full-text search is promised. Brute
  decompress+scan answers "last hour, VM X, level=error" sub-second at our
  volume. No tantivy.

### Query

- **pulse gRPC API** (the contract CrossXClient consumes; storage-agnostic):
  - `RangeQuery{tenant, node_id, metric, window, step, agg}` → frames
  - `ListSeries{tenant, selector}` / label enumeration
  - `LogQuery{tenant, node_id, window, filter}` → log records
  - `Subscribe{tenant, node_id, metrics}` → server-streaming live ticks
    (drives the widget's 5s cadence without polling)
- **Prometheus HTTP API v1 subset** (M4): `/api/v1/query`, `query_range`,
  `series`, `labels`, `label/{name}/values`, `metadata`, `status/buildinfo`
  (Grafana probes it). Parser: GreptimeTeam `promql-parser` (Apache-2.0,
  tracks Prom v3.8 grammar). Executor: ours, scoped to what Grafana
  dashboards actually emit (selectors, `rate`/`irate`, `sum/avg/min/max by`).
  Remote-read: skipped. Remote-write ingest: later bonus.

### Homes & tenancy

Same binary; config selects:

| | (a) local | (b) self-hosted | (c) managed |
|---|---|---|---|
| Spawned by | CrossXClient (child process) | user (systemd/docker) | CrossXCloud ops |
| Bind | localhost + relay registration | public, TLS | public, TLS |
| Tenancy | single tenant | single tenant (default) | multi-tenant |
| Agent auth | via relay (Ed25519) | per-agent token over TLS | per-tenant token over TLS |
| Data dir | app-data dir | operator path | per-tenant volumes / object storage later |

Multi-tenant guardrails (quotas, rate limits, per-tenant keys, provisioning
API) are collector features behind the same binary, activated by config — M5.

## 5. Agent internals (`pulse-agent`)

- **Metrics**: `sysinfo` 0.39 (CPU per-core, memory/swap, disk usage+I/O,
  network rx/tx — Windows/macOS/Linux/FreeBSD) + `procfs` for Linux depth
  (PSI, per-cpu, /proc/net) + windows-rs PDH for Windows gaps. Metric naming:
  **OTel `system.*` semantic conventions** — that naming is the ecosystem
  compatibility contract; optional node_exporter-name mapping later for
  dashboard reuse.
- **Logs**: file tailing with checkpoint + rotation/truncation handling;
  journald via `journalctl --follow -o json` subprocess with cursor
  checkpoint (Vector-proven; avoids libsystemd linking). Windows Event Log is
  a fast-follow.
- **Export**: hand-built tonic OTLP/gRPC client over `opentelemetry-proto`
  types (the Rotel pattern — NOT the otel-rust SDK pipeline, which is shaped
  for in-process instrumentation, not forwarding agents). Batching, zstd,
  exponential backoff + jitter, honors gRPC throttling/Retry-After.
- **Durability**: small append-only disk WAL (tens of MB cap, acked
  trimming), replayed on reconnect. This closes local-mode gaps when the
  user's desktop is off — the collector catches up on backfill.
- **Config**: single TOML written at provision time: collector endpoint,
  transport mode, credential, `crossx.node.id`, collection interval,
  enabled collectors.

### Transport modes

1. **Direct** (self-hosted/managed): OTLP over TLS to the collector's
   public endpoint, per-tenant/per-agent bearer token.
2. **Relay** (local home, M3): the desktop collector **registers** with
   crossx-relay as a target (Ed25519 vault identity, per relay M1
   provisioning); the agent **dials** the relay, authenticates (sign the
   per-connection challenge, pinned relay TLS), and carries OTLP over the
   spliced stream. The relay is role-symmetric, so this reverses the SSH
   direction (desktop-dials-VM) without protocol changes; OTLP keeps standard
   push semantics. Requires `pulse-relay-client`: a Rust implementation of
   the relay's client role per `crossx-relay/docs/protocol.md` (frame codec,
   pinned TLS, Ed25519 PoP, yamux stream). Third-party OTel agents don't get
   relay transport — they push directly to reachable collectors; relay mode
   is a pulse-agent feature.

## 6. Provisioning & identity

The compute node's existing `bootstrap` (cloud-init) field is the delivery
vehicle: CrossXClient renders a snippet that installs `pulse-agent` and
writes its config — endpoint, credential, and **`crossx.node.id` = the canvas
node's stable ID**. That resource attribute is the join key end to end:
Monitor widget → `RangeQuery{node_id}` → series labeled at provision time.
No discovery magic, no name matching.

Key/credential provisioning for relay mode aligns with crossx-relay M1
(vault adapter): the desktop's vault holds the Ed25519 identities; public
keys registered at the relay; agent keys minted per-VM at provision time.

## 7. CrossXClient integration

- **Go backend**: new `pkg/services/telemetry` (gRPC client to the collector)
  + `TelemetryController` on the webui bridge, following the established
  controller `Register(webui.Window)` pattern. In the local home, the Go
  backend also **supervises the collector child process** (spawn on app
  start, health-check, restart-with-backoff, clean shutdown) and registers it
  with the relay.
- **Frontend**: `src/services/telemetry-service.ts` bridge client (follows
  the webui polling/placeholder pattern); `MonitorWidgetNode` swaps
  `useLiveSeries` (mock) for a real hook **polling the bridge at 5s**
  (the go-webui bridge is call-based; the gRPC `Subscribe` stream is for
  direct consumers, and the Go service may use it internally to serve
  polls from cache), windowed query keyed by the connected compute node's ID.
- **Honest states**: no agent yet → "no data" state with a provisioning hint;
  collector unreachable → stale-data indicator with last-seen timestamp. The
  mock generator survives only behind `VITE_SHOWREEL_MODE`.

## 8. Error handling & degradation

| Failure | Behavior |
|---|---|
| Agent can't reach collector | WAL buffers (capped, oldest-dropped), backfill on reconnect |
| Collector down (local) | CrossXClient supervisor restarts with backoff; widget shows stale indicator |
| Malformed/out-of-scope OTLP | Reject whole request with gRPC status + ingest-error counter; never partial-write |
| Ingest overload | Bounded queue → backpressure via gRPC throttle; agent honors and backs off |
| SQLite corruption | Per-tenant blast radius; WAL checkpoint recovery on open; corrupt DB quarantined + recreated, gap reported |
| Clock skew (VM vs collector) | Ingest stamps received_at; series use agent timestamps; skew beyond threshold surfaces a warning label |

## 9. Testing

- **Unit**: chunk codec (round-trip + fuzz), rollup correctness (counter
  resets, sum/count-not-avg), retention tier math, OTLP→model mapping.
- **Integration**: in-process agent→collector→query round-trip; crash
  recovery (kill mid-write, reopen, verify no loss beyond unsealed buffer);
  WAL backfill after simulated outage.
- **Compat**: OTel Collector (contrib) as an alternate emitter against our
  ingest; Grafana against the Prometheus API (M4 gate).
- **E2E**: real agent in a container/VM → collector → Go bridge → widget;
  manual browser QA checklist handed to the user (per working convention).
- Benchmarks (criterion) for ingest path and chunk codec — budget, not
  optimization theater.

## 10. Phasing

- **M0 — core round-trip**: workspace scaffold; `pulse-model` + storage
  engine (write path, chunks, range read); OTLP/gRPC ingest (scoped);
  pulse gRPC `RangeQuery`; agent v0 (Linux, sysinfo metrics, direct
  transport, no WAL); in-process E2E test.
- **M1 — Monitor widget lands**: Go telemetry service + controller +
  collector child-process supervision; frontend telemetry service + real
  widget hook; provisioning snippet in compute bootstrap. *(Product value
  ships here.)*
- **M2 — durability & shape**: agent WAL + backfill; rollup tiers +
  retention; logs pipeline (agent tailing → collector log store → LogQuery);
  Windows/macOS agent parity.
- **M3 — relay transport**: `pulse-relay-client`; desktop collector relay
  registration; key provisioning aligned with relay M1; private-VM + NAT
  support.
- **M4 — open-standards query**: Prometheus HTTP API subset + scoped PromQL
  executor; Grafana datasource verification.
- **M5 — managed home**: multi-tenant config, per-tenant auth/quotas/rate
  limits, tenant provisioning API, paywall plumbing (CrossXData/Appwrite
  side owns billing).

## 11. Open questions (deferred, non-blocking)

- Agent auto-update channel (probably: CrossXClient re-runs bootstrap /
  provider-native re-provision; no self-updater in v1).
- Metrics the widget shows beyond CPU/RAM/traffic once real data exists
  (disk, load — UI decision, data is already collected).
- Managed-home object-storage backend for SQLite files vs local volumes
  (defer until M5 scale is known; storage trait keeps it open).
- Whether `pulse-collector` also accepts Prometheus remote-write ingest
  (would let plain Alloy/Prometheus push to us) — later bonus, not a
  commitment.
