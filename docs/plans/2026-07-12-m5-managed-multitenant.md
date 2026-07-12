# M5 — Managed Home (multi-tenancy, quotas, admin API)

Spec: `docs/design/2026-07-12-pulse-observability-pipeline-design.md` §4 (Homes & tenancy), §10 (M5).
Repo: `P:` crossx-pulse only. Gates as M2. Depends on M2 + M4 having landed (rollup/purge loops and
the HTTP surface must become tenant-aware here). Billing/paywall itself is CrossXData/Appwrite
territory — the admin API below is the integration seam, nothing more.

## Locked design decisions

1. **Zero breaking change for homes (a)/(b)**: `multi_tenant = false` (default) keeps today's
   behavior exactly — implicit tenant `default`, optional single `auth_token`, one DB file. Every
   existing test keeps passing unmodified.
2. **Tenant model**: `{ id: slug [a-z0-9-]{1,64}, token_hash: sha256 hex, quotas }`, persisted in
   `<data_dir>/tenants.json` (atomic write-temp+rename). Plaintext tokens are returned ONLY by
   CreateTenant/RotateToken responses, never stored, never logged. Token → tenant resolution via
   constant-time hash compare.
3. **Per-tenant DB file**: `<data_dir>/tenants/<id>.sqlite` (blast radius preserved). A
   `TenantRegistry` owns lazy-opened `SqliteStorage` handles; materialize/purge/flush background
   loops iterate all OPEN tenants; `flush()` on shutdown covers all.
4. **Resolution at every front door**: gRPC OTLP ingest, gRPC PulseQuery, and the whole M4 HTTP
   surface resolve the tenant from the bearer token when `multi_tenant = true`. Missing/unknown
   token → `unauthenticated`/401. The tenant id is NEVER taken from request payloads.
5. **Quotas** (config defaults + per-tenant overrides via admin API):
```toml
[quotas]                 # defaults for new tenants
max_series = 10000       # active series per tenant; exceeded -> reject NEW series, existing keep flowing
points_per_sec = 5000    # token bucket (burst 2x); exceeded -> RESOURCE_EXHAUSTED / HTTP 429
log_bytes_per_sec = 262144
```
   Enforcement lives at the ingest boundary (pulse-ingest + remote-write + OTLP/HTTP paths share
   one `QuotaGate` per tenant). Rejections are whole-request, counted, and carry a clear message.
6. **Admin API**: new proto service `pulse.v1.PulseAdmin` — `CreateTenant{id} -> {token}`,
   `RotateToken{id} -> {token}`, `DeleteTenant{id, purge: bool}`, `ListTenants{} -> {infos}`,
   `SetQuotas{id, quotas}`. Served ONLY when `admin_bind` is configured (separate listener,
   default OFF), guarded by mandatory `admin_token` (interceptor). DeleteTenant with purge=true
   closes + deletes the tenant DB file.
7. **Deployment collateral**: `Dockerfile` (multi-stage, distroless-ish slim runtime, volume at
   /data) + `docs/deploy/managed.md` (config example with multi_tenant + admin_bind behind
   localhost/reverse-proxy TLS, backup = copy sqlite files while using WAL checkpoints, quota
   philosophy, CrossXData billing integration seam). Docker build is CI-verified later (no local
   docker) — say so in the doc.

## Structure

| Unit | Content |
|---|---|
| `pulse-collector/src/tenants.rs` | `TenantRegistry` (registry file load/save, lazy storage open, token resolution, QuotaGate per tenant) |
| `pulse-collector/src/admin.rs` | PulseAdmin service impl + admin interceptor |
| `proto/pulse/v1/admin.proto` | PulseAdmin service (separate file; pulse-proto build.rs compiles both) |
| `pulse-ingest` | ingest paths accept a resolved `TenantContext { storage, quota }` instead of a bare storage Arc (single-tenant constructs the same context once) |
| `pulse-http` / `pulse-query` | tenant resolution layers (auth header → TenantContext) |

## Tests

- Isolation property: tenant A's writes are invisible to tenant B's queries (gRPC and HTTP paths).
- Resolution: correct token → correct tenant DB; unknown token → unauthenticated/401; single-tenant
  mode ignores tenancy and behaves exactly as before (existing suites are the regression net).
- Quotas: max_series rejects the (N+1)th series with a clear error while old series still ingest;
  token bucket rejects at sustained overload then recovers; per-tenant override respected.
- Admin lifecycle: create → ingest with token works; rotate → old token dies, new works; delete
  with purge → file gone, token dead; registry survives restart; tokens stored only as hashes
  (assert file content).
- Multi-tenant background loops: rollups materialize + purge run for every open tenant.

## Execution notes

- Sequence AFTER M4 merges in `P:` (same crates touched).
- Extend `scripts/e2e-local.ps1` with a multi-tenant leg: start collector with multi_tenant +
  admin_bind, create two tenants via a `pulse-collector admin` CLI subcommand (thin client for the
  admin API — add it here), ingest as both, assert isolation via queries.
