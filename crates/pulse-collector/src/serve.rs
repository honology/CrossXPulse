//! Serving glue for the collector binary, factored out of `main` so the
//! server-failure path is testable.

use pulse_storage::Storage;

/// Await both servers, aborting the survivor as soon as either fails so the
/// process exits and the supervisor restarts it — a half-alive collector
/// would pass the query-port health check while ingestion is silently dead
/// (plan D2). Storage is flushed before any serve error propagates so
/// buffered tail points are sealed on every exit path.
pub async fn join_servers_and_flush<S: Storage>(
    otlp: impl Future<Output = anyhow::Result<()>>,
    query: impl Future<Output = anyhow::Result<()>>,
    storage: &S,
) -> anyhow::Result<()> {
    let serve_result = tokio::try_join!(otlp, query);
    let flush_result = storage.flush();
    serve_result?;
    flush_result?;
    Ok(())
}
