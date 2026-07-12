//! pulse-collector binary: OTLP ingest + PulseQuery servers (`serve`) and
//! debug clients for range queries (`query`) and log queries (`logs`).

use pulse_collector::{auth, config, relay_ingest};

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use pulse_proto::pulse::v1::pulse_query_client::PulseQueryClient;
use pulse_proto::pulse::v1::pulse_query_server::PulseQueryServer;
use pulse_proto::pulse::v1::{Aggregation, LogQueryRequest, RangeQueryRequest};
use pulse_query::PulseQueryService;
use pulse_storage::SqliteStorage;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::service::interceptor::InterceptedService;
use tracing_subscriber::EnvFilter;

use auth::BearerAuth;
use config::{CliOverrides, CollectorConfig};

#[derive(Parser)]
#[command(
    name = "pulse-collector",
    about = "CrossXCloud observability collector"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Run the collector: OTLP/gRPC ingest + pulse.v1 query API.
    Serve(ServeArgs),
    /// Debug client: range-query a running collector, print JSON frames.
    Query(QueryArgs),
    /// Debug client: log-query a running collector, print JSON records.
    Logs(LogsArgs),
}

#[derive(clap::Args)]
struct ServeArgs {
    /// Path to a TOML config file.
    #[arg(long)]
    config: Option<PathBuf>,
    /// OTLP/gRPC ingest bind address.
    #[arg(long)]
    otlp_bind: Option<String>,
    /// pulse.v1 query API bind address.
    #[arg(long)]
    query_bind: Option<String>,
    /// HTTP bind address (OTLP/HTTP + remote-write + Prometheus API).
    #[arg(long)]
    http_bind: Option<String>,
    /// Directory for the SQLite database.
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Require `authorization: Bearer <token>` on both servers.
    #[arg(long)]
    auth_token: Option<String>,
}

#[derive(clap::Args)]
struct QueryArgs {
    /// Query API address of the running collector.
    #[arg(long, default_value = "127.0.0.1:4600")]
    addr: String,
    /// Metric name, e.g. system.cpu.utilization.
    #[arg(long)]
    metric: String,
    /// crossx.node.id label value to match.
    #[arg(long)]
    node: String,
    /// Window: query the last N seconds.
    #[arg(long, default_value_t = 300)]
    last_secs: i64,
    /// Step bucket size; 0 = raw samples.
    #[arg(long, default_value_t = 0)]
    step_ms: i64,
    /// Aggregation (required when --step-ms > 0).
    #[arg(long, value_enum)]
    agg: Option<CliAgg>,
    /// Bearer token, when the collector was started with one.
    #[arg(long)]
    auth_token: Option<String>,
}

#[derive(clap::Args)]
struct LogsArgs {
    /// Query API address of the running collector.
    #[arg(long, default_value = "127.0.0.1:4600")]
    addr: String,
    /// Node whose logs to fetch (crossx.node.id).
    #[arg(long)]
    node: String,
    /// Window: query the last N seconds.
    #[arg(long, default_value_t = 300)]
    last_secs: i64,
    /// Minimum OTLP severity number; 0 = all records.
    #[arg(long, default_value_t = 0)]
    min_severity: i32,
    /// Case-insensitive body substring filter; empty = no filter.
    #[arg(long, default_value = "")]
    contains: String,
    /// Maximum records returned; 0 = server default.
    #[arg(long, default_value_t = 0)]
    limit: u32,
    /// Bearer token, when the collector was started with one.
    #[arg(long)]
    auth_token: Option<String>,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum CliAgg {
    Avg,
    Min,
    Max,
    Sum,
    Rate,
}

impl From<CliAgg> for Aggregation {
    fn from(agg: CliAgg) -> Self {
        match agg {
            CliAgg::Avg => Aggregation::Avg,
            CliAgg::Min => Aggregation::Min,
            CliAgg::Max => Aggregation::Max,
            CliAgg::Sum => Aggregation::Sum,
            CliAgg::Rate => Aggregation::Rate,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<ExitCode> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    match Cli::parse().command {
        Command::Serve(args) => {
            let toml_text =
                match &args.config {
                    Some(path) => Some(std::fs::read_to_string(path).with_context(|| {
                        format!("failed to read config file {}", path.display())
                    })?),
                    None => None,
                };
            let flags = CliOverrides {
                otlp_bind: args.otlp_bind,
                query_bind: args.query_bind,
                http_bind: args.http_bind,
                data_dir: args.data_dir,
                auth_token: args.auth_token,
            };
            let cfg =
                config::resolve(toml_text.as_deref(), &|key| std::env::var(key).ok(), &flags)?;
            run_serve(cfg).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Query(args) => run_query(args).await,
        Command::Logs(args) => run_logs_query(args).await,
    }
}

async fn run_serve(cfg: CollectorConfig) -> anyhow::Result<()> {
    std::fs::create_dir_all(&cfg.data_dir)
        .with_context(|| format!("failed to create data dir {}", cfg.data_dir.display()))?;
    let storage = Arc::new(SqliteStorage::open(&cfg.data_dir.join("pulse.sqlite"))?);
    let auth = BearerAuth::new(cfg.auth_token.clone());

    // Bind all listeners before announcing readiness so the ready line
    // means every port actually accepts connections.
    let otlp_listener = tokio::net::TcpListener::bind(&cfg.otlp_bind)
        .await
        .with_context(|| format!("failed to bind OTLP listener on {}", cfg.otlp_bind))?;
    let query_listener = tokio::net::TcpListener::bind(&cfg.query_bind)
        .await
        .with_context(|| format!("failed to bind query listener on {}", cfg.query_bind))?;
    let http_listener = tokio::net::TcpListener::bind(&cfg.http_bind)
        .await
        .with_context(|| format!("failed to bind HTTP listener on {}", cfg.http_bind))?;

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut otlp_shutdown = shutdown_rx.clone();
    let mut query_shutdown = shutdown_rx.clone();
    let mut http_shutdown = shutdown_rx.clone();
    let maintenance = pulse_collector::serve::spawn_maintenance(
        Arc::clone(&storage),
        cfg.retention.clone(),
        shutdown_rx.clone(),
    );

    let otlp_server = relay_ingest::serve_otlp_incoming(
        Arc::clone(&storage),
        auth.clone(),
        TcpListenerStream::new(otlp_listener),
        async move {
            let _ = otlp_shutdown.changed().await;
        },
    );
    let query_server = tonic::transport::Server::builder()
        .add_service(InterceptedService::new(
            PulseQueryServer::new(PulseQueryService {
                storage: Arc::clone(&storage),
            }),
            auth.clone(),
        ))
        .serve_with_incoming_shutdown(TcpListenerStream::new(query_listener), async move {
            let _ = query_shutdown.changed().await;
        });
    // One HTTP server carrying OTLP/HTTP ingest, remote-write, and the
    // Prometheus query API (plan M4, locked decision 1).
    let http_server = axum::serve(
        http_listener,
        pulse_http::router(Arc::clone(&storage), cfg.auth_token.clone()),
    )
    .with_graceful_shutdown(async move {
        let _ = http_shutdown.changed().await;
    });

    let signal_shutdown_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        tracing::info!("shutdown signal received");
        let _ = signal_shutdown_tx.send(true);
    });

    tracing::info!(
        otlp_bind = %cfg.otlp_bind,
        query_bind = %cfg.query_bind,
        http_bind = %cfg.http_bind,
        "pulse-collector ready"
    );
    let relay_enabled = cfg.relay.enabled;
    let relay_server =
        relay_ingest::run(cfg.relay, Arc::clone(&storage), auth, shutdown_rx.clone());
    let serve_result = pulse_collector::serve::join_servers_and_flush(
        async {
            if relay_enabled {
                tokio::try_join!(
                    async { otlp_server.await.context("OTLP server failed") },
                    relay_server
                )?;
                Ok(())
            } else {
                otlp_server.await.context("OTLP server failed")
            }
        },
        async { query_server.await.context("query server failed") },
        async { http_server.await.context("HTTP server failed") },
        storage.as_ref(),
    )
    .await;
    let _ = shutdown_tx.send(true);
    for task in maintenance {
        if let Err(error) = task.await {
            tracing::error!(%error, "maintenance task join failed");
        }
    }
    serve_result?;
    tracing::info!("storage flushed; exiting");
    Ok(())
}

/// Resolves when a shutdown signal arrives: Ctrl-C everywhere, plus
/// CTRL_BREAK on Windows. CTRL_BREAK matters because it is the only console
/// event `GenerateConsoleCtrlEvent` can deliver to a *specific* process
/// group — it is what CrossXClient's supervisor sends its collector child
/// for a graceful stop (Windows has no SIGTERM equivalent). Both signals
/// must reach the same flush-and-exit path; the default CTRL_BREAK handler
/// would otherwise terminate the process with tail buffers unsealed.
///
/// A failed listener registration is logged and resolves immediately,
/// preserving the previous fail-safe: a collector that cannot hear shutdown
/// signals exits cleanly rather than running unstoppable.
async fn shutdown_signal() {
    #[cfg(windows)]
    {
        let ctrl_break = async {
            match tokio::signal::windows::ctrl_break() {
                Ok(mut signal) => {
                    signal.recv().await;
                }
                Err(e) => {
                    tracing::error!(error = %e, "failed to listen for ctrl-break");
                    std::future::pending::<()>().await
                }
            }
        };
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                if let Err(e) = result {
                    tracing::error!(error = %e, "failed to listen for ctrl-c");
                }
            }
            () = ctrl_break => {}
        }
    }
    #[cfg(not(windows))]
    if let Err(e) = tokio::signal::ctrl_c().await {
        tracing::error!(error = %e, "failed to listen for ctrl-c");
    }
}

/// Mirror structs so the CLI's JSON shape is explicit and stable.
#[derive(serde::Serialize)]
struct JsonOutput {
    frames: Vec<JsonFrame>,
}

#[derive(serde::Serialize)]
struct JsonFrame {
    metric: String,
    labels: std::collections::BTreeMap<String, String>,
    samples: Vec<(i64, f64)>,
}

fn unix_now_ms() -> anyhow::Result<i64> {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock before unix epoch")?
            .as_millis(),
    )
    .context("system clock out of i64 millisecond range")
}

fn authorized_request<T>(inner: T, auth_token: Option<&str>) -> anyhow::Result<tonic::Request<T>> {
    let mut request = tonic::Request::new(inner);
    if let Some(token) = auth_token {
        let value = format!("Bearer {token}")
            .parse()
            .context("auth token is not valid metadata")?;
        request.metadata_mut().insert("authorization", value);
    }
    Ok(request)
}

async fn run_query(args: QueryArgs) -> anyhow::Result<ExitCode> {
    let now_ms = unix_now_ms()?;
    let request = authorized_request(
        RangeQueryRequest {
            metric: args.metric,
            label_matchers: HashMap::from([("crossx.node.id".to_owned(), args.node)]),
            start_ms: now_ms - args.last_secs * 1_000,
            end_ms: now_ms,
            step_ms: args.step_ms,
            agg: args.agg.map(Aggregation::from).unwrap_or_default() as i32,
        },
        args.auth_token.as_deref(),
    )?;

    let mut client = PulseQueryClient::connect(format!("http://{}", args.addr))
        .await
        .with_context(|| format!("failed to connect to collector at {}", args.addr))?;
    let response = client.range_query(request).await?.into_inner();

    let output = JsonOutput {
        frames: response
            .frames
            .into_iter()
            .map(|f| JsonFrame {
                metric: f.metric,
                labels: f.labels.into_iter().collect(),
                samples: f.samples.into_iter().map(|s| (s.ts_ms, s.value)).collect(),
            })
            .collect(),
    };
    println!("{}", serde_json::to_string(&output)?);

    // Exit 2 on empty frames so scripts can assert data presence (contract
    // used by scripts/e2e-local.ps1).
    if output.frames.is_empty() {
        Ok(ExitCode::from(2))
    } else {
        Ok(ExitCode::SUCCESS)
    }
}

#[derive(serde::Serialize)]
struct JsonLogsOutput {
    records: Vec<JsonLogRecord>,
}

#[derive(serde::Serialize)]
struct JsonLogRecord {
    ts_ms: i64,
    severity: i32,
    body: String,
    attrs: std::collections::BTreeMap<String, String>,
}

async fn run_logs_query(args: LogsArgs) -> anyhow::Result<ExitCode> {
    let now_ms = unix_now_ms()?;
    let request = authorized_request(
        LogQueryRequest {
            node_id: args.node,
            start_ms: now_ms - args.last_secs * 1_000,
            end_ms: now_ms,
            min_severity: args.min_severity,
            contains: args.contains,
            limit: args.limit,
        },
        args.auth_token.as_deref(),
    )?;

    let mut client = PulseQueryClient::connect(format!("http://{}", args.addr))
        .await
        .with_context(|| format!("failed to connect to collector at {}", args.addr))?;
    let response = client.log_query(request).await?.into_inner();

    let output = JsonLogsOutput {
        records: response
            .records
            .into_iter()
            .map(|record| JsonLogRecord {
                ts_ms: record.ts_ms,
                severity: record.severity,
                body: record.body,
                attrs: record.attrs.into_iter().collect(),
            })
            .collect(),
    };
    println!("{}", serde_json::to_string(&output)?);

    // Same contract as `query`: exit 2 on empty results so scripts can
    // assert data presence (scripts/e2e-local.ps1 logs leg).
    if output.records.is_empty() {
        Ok(ExitCode::from(2))
    } else {
        Ok(ExitCode::SUCCESS)
    }
}
