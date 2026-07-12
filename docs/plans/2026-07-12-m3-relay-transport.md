# M3 — Relay Transport (Rust relay lib, agent registration, collector dial pool)

Spec: `docs/design/2026-07-12-pulse-observability-pipeline-design.md` §3, §5 (Transport modes), §10 (M3).
Wire contract: `crossx-relay/docs/protocol.md` (protocol v1 — normative; read fully before coding).
Repos: `A:` crossx-agent, `P:` crossx-pulse, `R:` = `C:\Users\maik\Documents\Projects\CrossXCloud\crossx-relay` (Go).
Gates: as M2. CrossXClient wiring is OUT of M3 scope (M1 branch unmerged); noted as follow-up.

## Locked design decisions

1. **Scope-as-port**: relay v1 `dial` carries `{target_id, proto, port}` — no scope string. The
   telemetry scope IS the port: collector dials `proto="tcp", port=<telemetry_port>` (default 4317).
   The Rust agent's proxy handler intercepts streams whose `proxy_header.port == telemetry_port`
   and hands them to the in-process exporter instead of dialing `127.0.0.1:port`. All OTHER ports
   follow standard agentkit semantics (dial 127.0.0.1:port and splice) — that keeps the agent
   forward-compatible with SSH/SFTP tunnels on the same registration.
2. **gRPC roles over the pipe**: agent stays the OTLP HTTP/2 CLIENT (push semantics); collector is
   the SERVER. Socket direction is decoupled: agent wraps each accepted telemetry proxy stream in a
   single-use tonic connector (`Endpoint::connect_with_connector`); collector feeds each dialed
   relay pipe into a `Server::serve_with_incoming` instance running the SAME OTLP services as the
   TCP listener.
3. **Reconnect ownership**: agent owns its relay registration lifetime (persistent, backoff+jitter,
   re-register after reconnect — spec §5). Collector owns per-target redial (backoff+jitter per
   target; a broken pipe just triggers redial; agent-side WAL (M2) covers the gap).
4. **Key format**: Ed25519 private key file = base64(std) of the 32-byte seed, single line, file
   extension `.ed25519`. Shared by the Go helper and Rust lib.
5. **Static keys for M3** (relay M1 vault adapter is future work): peers.json on the relay, key
   files on agent/collector. Provisioning automation is out of scope.
6. **Crate home**: `A:\crates\crossx-relay-rs` (lib name `crossx_relay`), consumed by `P:` via
   **path dependency** `../crossx-agent/crates/crossx-relay-rs` with a `# TODO(spec §3): switch to
   git dep once crossx-agent is published` comment.

## M3.R — Test material helper (`R:` crossx-relay, Go)

New `R:\cmd\devmaterial\main.go` (test-only helper, documented as such):
- `devmaterial -out <dir>`: writes `relay-cert.pem`, `relay-key.pem` (self-signed leaf usable as
  pinned root, 127.0.0.1 + localhost SANs — reuse/borrow devcerts generation), `agent.ed25519`,
  `desktop.ed25519` (32-byte seeds, base64), `peers.json` (agent principal `agent-e2e` scope
  `["e2e-node"]`, desktop principal `desktop-e2e` scope `["e2e-node"]`), and `golden.json`:
  `{ "seed_b64", "principal_hint": "agent-e2e", "nonce_b64" (fixed 32 bytes of 0x01..0x20),
  "cert_digest_b64" (sha256 of the generated leaf DER), "transcript_b64", "signature_b64" }` —
  transcript/signature computed with the repo's own `auth` package so Rust can interop-test against
  Go's exact bytes.
- Go tests: golden self-verifies with the auth package; peers.json round-trips through the relay's
  store loader.
- Commit in `R:` as `feat(devmaterial): test material + golden transcript generator (test-only)`.

## M3.L — `crossx-relay-rs` library (`A:` new crate)

Deps: tokio, tokio-rustls (rustls 0.23), yamux + tokio-util compat, ed25519-dalek 2, sha2, base64,
serde/serde_json, thiserror, tracing, rand.

```rust
pub struct RelayConfig { pub addr: String, pub root_cert_pem: Vec<u8>, pub key_seed: [u8; 32], pub principal: String }
pub struct Peer { /* authenticated yamux session over pinned TLS */ }
impl Peer {
    pub async fn connect(cfg: &RelayConfig, kind: PeerKind) -> Result<Self, RelayError>; // TLS (root pinned via custom root store), leaf digest captured, yamux client, control stream: auth_init -> challenge -> auth_proof -> auth_resp
    // agent role:
    pub async fn register(&mut self, target_id: &str, proto: &str) -> Result<String, RelayError>; // -> reconnect_token
    pub async fn next_proxy(&mut self) -> Result<ProxyStream, RelayError>; // relay-initiated stream + parsed proxy_header
    // desktop/collector role:
    pub async fn dial(&self, target_id: &str, proto: &str, port: u16) -> Result<RelayPipe, RelayError>; // new stream, dial frame, dial_resp{} success -> pipe
}
pub struct ProxyStream { pub header: ProxyHeader, pub stream: RelayPipe }
pub struct ProxyHeader { pub tunnel_id: String, pub proto: String, pub port: u16, pub client_addr: Option<String> }
pub struct RelayPipe(/* yamux stream, tokio AsyncRead+AsyncWrite via compat */);
// frame module: read_frame/write_frame (u32 BE len + {"t","d"} JSON, 1 MiB cap), typed payload structs exactly per protocol.md §3
// auth module: pub fn transcript(cert_digest: &[u8;32], principal: &str, nonce: &[u8]) -> Vec<u8>; chunk(x) = u32be(len)||x, domain tag "crossx-relay/auth/v1"
pub enum RelayError { Protocol(String), Unauthenticated, Unauthorized, TargetOffline, RegistrationConflict, ProtocolVersion, Io(...), Tls(...) } // maps §8 codes
```

Tests (unit, no network): frame codec round-trip + oversize rejection + fixture JSON from
protocol.md §3; transcript golden test against `R:` devmaterial `golden.json` (COMMITTED as a
fixture file `crates/crossx-relay-rs/tests/fixtures/golden.json` — generate it once via
`go run ./cmd/devmaterial` and copy); error-code mapping. Integration (spawns real Go relay,
`#[ignore]`-gated behind env `RELAY_E2E=1` so plain `cargo test` stays hermetic): full
register/dial/splice echo round-trip.

## M3.A — Agent integration (`A:` crossx-agent)

- Config additions (TOML + env), defaults keep relay OFF:
```toml
[relay]
enabled = false
addr = ""
root_cert = ""            # path to pinned relay cert PEM
key_file = ""             # path to .ed25519 seed file
principal = ""
target_id = ""            # empty -> node_id
telemetry_port = 4317
```
- New `relay.rs` task in the run loop: when enabled, own the connection lifetime — connect,
  register(target_id, "tcp"), loop on next_proxy(); reconnect with backoff+jitter (1s..60s cap) on
  any error, re-register after reconnect. Proxy streams: `port == telemetry_port` → hand to
  exporter transport slot; other ports → tokio::spawn dial `127.0.0.1:port` + bidirectional copy
  with half-close (standard agentkit behavior).
- Exporter transport slot: exporter gains a channel of incoming telemetry pipes; when relay mode is
  on, `try_export` uses the current pipe-backed tonic channel (single-use connector) instead of
  `Endpoint::connect(collector_endpoint)`; a send failure discards the channel and waits for the
  next pipe (WAL absorbs meanwhile — M2 FIFO rule unchanged; direct mode untouched).
- Tests: config parsing; proxy routing decision (pure fn: header+config -> Telemetry|LocalDial);
  exporter-over-provided-duplex (tokio::io::duplex transport with in-test OTLP mock server —
  proves the single-use-connector path without a relay).

## M3.P — Collector integration (`P:` pulse-collector)

- Cargo: add `crossx-relay-rs` path dep (decision 6).
- Config:
```toml
[relay]
enabled = false
addr = ""
root_cert = ""
key_file = ""
principal = ""
targets = []              # node ids to dial for telemetry
telemetry_port = 4317
```
- New `relay_ingest.rs`: when enabled, one `Peer::connect` (desktop kind) + per-target redial task:
  dial(target, "tcp", telemetry_port) → push pipe into an mpsc; a dedicated
  `Server::serve_with_incoming` (same `MetricsServiceServer` + `LogsServiceServer` + auth
  interceptor as the TCP listener) consumes the mpsc stream. Pipe breakage → redial with
  backoff+jitter; `target_offline` → slower retry (30s). Reconnect of the Peer session itself on
  session-level errors.
- Tests: config parsing; incoming-pipe server over tokio duplex (mock the pipe source, assert OTLP
  export lands in storage).

## M3.E — Interop E2E (`P:\scripts\e2e-relay.ps1`)

1. `go build ./cmd/relay ./cmd/devmaterial` in `R:`; run devmaterial into a temp dir.
2. Start relay (`-listen 127.0.0.1:8443 -peers ... -cert ... -key ...`).
3. Start `pulse-collector serve` with `[relay]` enabled, targets `["e2e-node"]`, NO public OTLP
   reachability needed (bind OTLP to a random localhost port to prove ingest comes via relay).
4. Start `crossx-agent run` with `[relay]` enabled, `node_id = "e2e-node"`, collector_endpoint
   pointed at a DEAD port (proves relay path, not direct).
5. Poll `pulse-collector query` for `system.cpu.utilization` node `e2e-node` until non-empty
   (timeout 60s) → `E2E RELAY OK`.
6. Kill/restart legs: kill collector 10s → restart → assert new samples arrive (agent WAL backfill
   over relay); kill relay 10s → restart → assert recovery (agent re-registers, collector redials).
7. Clean shutdown of all three; non-zero exit on any failure.

## Execution notes

- Order: M3.R first (golden fixture feeds M3.L tests), then M3.L, then M3.A ∥ M3.P, then M3.E.
- The yamux crate's API (client mode, inbound streams on a client session) and rustls custom
  verification are the two API-drift hotspots — consult context7 docs; the WIRE format in
  protocol.md is the contract, not any Rust API sketch above.
- Do NOT modify crossx-relay's Go protocol code — only add cmd/devmaterial (+ its tests).
