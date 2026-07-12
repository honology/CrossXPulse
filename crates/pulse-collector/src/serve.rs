//! Serving glue for the collector binary, factored out of `main` so the
//! server-failure path is testable.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pulse_storage::{RetentionPolicy, Storage};

const MATERIALIZE_INTERVAL: Duration = Duration::from_secs(60);
const PURGE_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Start the rollup and retention jobs. Both stop when `shutdown` changes.
pub fn spawn_maintenance<S: Storage>(
    storage: Arc<S>,
    policy: RetentionPolicy,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> [tokio::task::JoinHandle<()>; 2] {
    let materialize_storage = Arc::clone(&storage);
    let materialize_shutdown = shutdown.clone();
    let materialize = tokio::spawn(async move {
        run_materializer(materialize_storage, materialize_shutdown).await;
    });
    let purge = tokio::spawn(async move {
        run_purger(storage, policy, shutdown).await;
    });
    [materialize, purge]
}

async fn run_materializer<S: Storage>(
    storage: Arc<S>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(MATERIALIZE_INTERVAL);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let storage = Arc::clone(&storage);
                run_maintenance_job(move || {
                    storage.materialize_rollups(unix_now_ms()?)?;
                    Ok(())
                }, "rollup materialization").await;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn run_purger<S: Storage>(
    storage: Arc<S>,
    policy: RetentionPolicy,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(PURGE_INTERVAL);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let storage = Arc::clone(&storage);
                let policy = policy.clone();
                run_maintenance_job(move || {
                    let stats = storage.purge(unix_now_ms()?, &policy)?;
                    tracing::info!(?stats, "retention purge complete");
                    Ok(())
                }, "retention purge").await;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn run_maintenance_job(
    job: impl FnOnce() -> anyhow::Result<()> + Send + 'static,
    name: &'static str,
) {
    match tokio::task::spawn_blocking(job).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::error!(%error, job = name, "maintenance job failed"),
        Err(error) => tracing::error!(%error, job = name, "maintenance task failed"),
    }
}

fn unix_now_ms() -> anyhow::Result<i64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| anyhow::anyhow!("system clock before unix epoch: {error}"))?
        .as_millis();
    i64::try_from(millis).map_err(|error| anyhow::anyhow!("system clock out of range: {error}"))
}

/// Await all servers (OTLP/gRPC, pulse.v1 query, HTTP surface), aborting the
/// survivors as soon as any fails so the process exits and the supervisor
/// restarts it — a half-alive collector would pass the query-port health
/// check while ingestion is silently dead (plan D2). Storage is flushed
/// before any serve error propagates so buffered tail points are sealed on
/// every exit path.
pub async fn join_servers_and_flush<S: Storage>(
    otlp: impl Future<Output = anyhow::Result<()>>,
    query: impl Future<Output = anyhow::Result<()>>,
    http: impl Future<Output = anyhow::Result<()>>,
    storage: &S,
) -> anyhow::Result<()> {
    let serve_result = tokio::try_join!(otlp, query, http);
    let flush_result = storage.flush();
    serve_result?;
    flush_result?;
    Ok(())
}
