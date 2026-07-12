# Deploying pulse-collector as a managed multi-tenant service

This is the "home (c)" deployment from the design spec: one collector process
serving many tenants, each isolated in its own SQLite database, provisioned and
metered through the admin API. The same binary runs single-tenant on a desktop
or a self-hosted box — multi-tenancy is entirely opt-in via `multi_tenant`.

## Configuration

Precedence is **defaults < TOML file < `PULSE_` env vars < CLI flags**. A
managed deployment TOML:

```toml
# Public data-plane listeners (bind 0.0.0.0 behind your TLS-terminating proxy).
otlp_bind  = "0.0.0.0:4317"   # OTLP/gRPC ingest
query_bind = "0.0.0.0:4600"   # PulseQuery gRPC
http_bind  = "0.0.0.0:4318"   # OTLP/HTTP + Prometheus remote-write + Prometheus query API
data_dir   = "/data"

# Multi-tenancy: resolve the tenant from the request's bearer token.
multi_tenant = true

# Admin control-plane listener. Keep it OFF the public network — bind loopback
# and reach it via `docker exec`, an SSH tunnel, or a private overlay only.
admin_bind  = "127.0.0.1:4700"
admin_token = "REPLACE_WITH_A_LONG_RANDOM_SECRET"   # required whenever admin_bind is set

# Default quotas applied to newly created tenants (override per tenant via the
# admin API's set-quotas). Enforced at every ingest front door; over-quota
# requests are rejected whole (RESOURCE_EXHAUSTED / HTTP 429), never partial.
[quotas]
max_series        = 10000
points_per_sec    = 5000     # token bucket, burst 2x
log_bytes_per_sec = 262144

# Retention / downsampling (humantime strings). This is the value the managed
# tier sells — long retention with tiered rollups.
[retention]
raw     = "7d"
tier_1m = "30d"
tier_15m = "90d"
tier_1h  = "365d"
logs    = "14d"
```

Every key has a `PULSE_`-prefixed env override (`PULSE_MULTI_TENANT`,
`PULSE_ADMIN_BIND`, `PULSE_ADMIN_TOKEN`, `PULSE_DATA_DIR`, …). The collector
refuses to start if `admin_bind` is set without an `admin_token`.

## Tenant lifecycle (admin API)

The admin API is `pulse.v1.PulseAdmin` (gRPC on `admin_bind`). The collector
binary is also its own admin client:

```sh
# Create a tenant — the plaintext token is returned ONCE and never stored.
pulse-collector admin --addr 127.0.0.1:4700 --admin-token "$ADMIN" create acme
# -> {"id":"acme","token":"<plaintext — hand to the tenant, store nowhere>"}

pulse-collector admin --addr 127.0.0.1:4700 --admin-token "$ADMIN" list
pulse-collector admin --addr 127.0.0.1:4700 --admin-token "$ADMIN" \
    set-quotas acme --max-series 50000 --points-per-sec 20000 --log-bytes-per-sec 1048576
pulse-collector admin --addr 127.0.0.1:4700 --admin-token "$ADMIN" rotate acme      # invalidates the old token
pulse-collector admin --addr 127.0.0.1:4700 --admin-token "$ADMIN" delete acme --purge  # also deletes the DB file
```

Tenants then send telemetry with their bearer token: OTLP/gRPC and OTLP/HTTP
`authorization: Bearer <token>`, Prometheus remote-write and query the same.
Missing or unknown token → `unauthenticated` / HTTP 401. **The tenant id is
never read from a request payload — only from the authenticated token.**

Only `token_hash` (SHA-256 hex) is persisted, in `<data_dir>/tenants.json`
(atomic write-temp+rename). The registry survives restarts; plaintext tokens
exist only in the create/rotate responses.

## Storage & isolation

Each tenant gets `<data_dir>/tenants/<id>.sqlite`, opened lazily on first use.
Isolation is by construction — one file per tenant, no shared tables — and
so is the blast radius: a corrupt tenant DB cannot affect another. The
background rollup-materialize, retention-purge, and flush loops iterate every
open tenant.

## Backups

SQLite is in WAL mode. To back up a tenant without stopping ingest, checkpoint
then copy:

```sh
sqlite3 /data/tenants/acme.sqlite "PRAGMA wal_checkpoint(TRUNCATE);"
cp /data/tenants/acme.sqlite /backups/acme-$(date +%F).sqlite
```

Or snapshot the whole `/data` volume. The registry file `tenants.json` must be
backed up alongside the per-tenant DBs.

## Billing integration seam

The collector meters and enforces quotas but does **not** bill. The intended
split: CrossXData/Appwrite owns plans and invoicing; a billing process calls
`PulseAdmin.SetQuotas` to reflect plan changes and `CreateTenant`/`DeleteTenant`
on signup/cancellation. Usage for billing can be read from `ListTenants` plus
the tenant's own PulseQuery/Prometheus surface (e.g. active series counts).

## Container

See the repository `Dockerfile` (multi-stage; runtime is `debian:bookworm-slim`
with a non-root user and a `/data` volume). It is CI-verified rather than built
locally. The admin port is deliberately not `EXPOSE`d — reach it via
`docker exec` or a private network.
