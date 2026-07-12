//! Collector-side OTLP server transport over relay-dialed pipes.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::Context as _;
use base64::Engine as _;
use crossx_relay::{Peer, PeerKind, RelayConfig as PeerConfig, RelayError, RelayPipe};
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsServiceServer;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::MetricsServiceServer;
use pulse_ingest::{OtlpLogsService, OtlpMetricsService};
use pulse_storage::SqliteStorage;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::server::Connected;

use crate::config::RelayConfig;

const INITIAL_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(60);
const TARGET_OFFLINE_RETRY: Duration = Duration::from_secs(30);
const PIPE_CHANNEL_CAPACITY: usize = 32;

/// I/O connection that notifies its dial owner when tonic drops it.
pub struct IncomingPipe<T> {
    inner: T,
    closed: Option<oneshot::Sender<()>>,
}

impl<T> IncomingPipe<T> {
    fn new(inner: T) -> (Self, oneshot::Receiver<()>) {
        let (closed, closed_rx) = oneshot::channel();
        (
            Self {
                inner,
                closed: Some(closed),
            },
            closed_rx,
        )
    }
}

impl<T> Drop for IncomingPipe<T> {
    fn drop(&mut self) {
        if let Some(closed) = self.closed.take() {
            let _ = closed.send(());
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for IncomingPipe<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buffer)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for IncomingPipe<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        Pin::new(&mut self.inner).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl<T> Connected for IncomingPipe<T> {
    type ConnectInfo = ();

    fn connect_info(&self) -> Self::ConnectInfo {}
}

/// Serve the collector's standard OTLP services over any stream of pipes.
pub async fn serve_otlp_incoming<I, IO, IE, F, A>(
    storage: Arc<SqliteStorage>,
    auth: A,
    incoming: I,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    I: Stream<Item = Result<IO, IE>>,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    IE: Into<Box<dyn std::error::Error + Send + Sync>>,
    F: Future<Output = ()>,
    A: Interceptor + Clone + Send + Sync + 'static,
{
    tonic::transport::Server::builder()
        .add_service(InterceptedService::new(
            MetricsServiceServer::new(OtlpMetricsService {
                storage: Arc::clone(&storage),
            }),
            auth.clone(),
        ))
        .add_service(InterceptedService::new(
            LogsServiceServer::new(OtlpLogsService { storage }),
            auth,
        ))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
}

/// Run the relay peer lifecycle and the dedicated OTLP incoming server.
pub async fn run<A>(
    cfg: RelayConfig,
    storage: Arc<SqliteStorage>,
    auth: A,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()>
where
    A: Interceptor + Clone + Send + Sync + 'static,
{
    let peer_config = load_peer_config(&cfg)?;
    let (pipe_tx, pipe_rx) = mpsc::channel(PIPE_CHANNEL_CAPACITY);
    let mut server_shutdown = shutdown.clone();
    let server = serve_otlp_incoming(storage, auth, ReceiverStream::new(pipe_rx), async move {
        let _ = server_shutdown.changed().await;
    });
    let manager = manage_sessions(peer_config, cfg, pipe_tx, shutdown);
    tokio::try_join!(
        async { server.await.context("relay OTLP server failed") },
        manager
    )?;
    Ok(())
}

fn load_peer_config(cfg: &RelayConfig) -> anyhow::Result<PeerConfig> {
    let root_cert_pem = std::fs::read(&cfg.root_cert)
        .with_context(|| format!("failed to read relay root cert {}", cfg.root_cert.display()))?;
    let encoded_seed = std::fs::read_to_string(&cfg.key_file)
        .with_context(|| format!("failed to read relay key {}", cfg.key_file.display()))?;
    let seed = base64::engine::general_purpose::STANDARD
        .decode(encoded_seed.trim())
        .context("relay key is not valid base64")?;
    let key_seed: [u8; 32] = seed.try_into().map_err(|seed: Vec<u8>| {
        anyhow::anyhow!("relay key seed has {} bytes, expected 32", seed.len())
    })?;
    Ok(PeerConfig {
        addr: cfg.addr.clone(),
        root_cert_pem,
        key_seed,
        principal: cfg.principal.clone(),
    })
}

async fn manage_sessions(
    peer_config: PeerConfig,
    cfg: RelayConfig,
    pipe_tx: mpsc::Sender<Result<IncomingPipe<RelayPipe>, io::Error>>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut retry = INITIAL_RETRY;
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        match Peer::connect(&peer_config, PeerKind::Desktop).await {
            Ok(peer) => {
                tracing::info!(
                    targets = cfg.targets.len(),
                    "relay collector peer connected"
                );
                let connected_at = tokio::time::Instant::now();
                let should_stop =
                    run_session(Arc::new(peer), &cfg, pipe_tx.clone(), shutdown.clone()).await;
                if should_stop {
                    return Ok(());
                }
                if connected_at.elapsed() >= MAX_RETRY {
                    retry = INITIAL_RETRY;
                }
            }
            Err(error) => tracing::warn!(%error, "relay collector peer connection failed"),
        }
        tokio::select! {
            () = sleep_with_jitter(retry) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
        }
        retry = retry.saturating_mul(2).min(MAX_RETRY);
    }
}

async fn run_session(
    peer: Arc<Peer>,
    cfg: &RelayConfig,
    pipe_tx: mpsc::Sender<Result<IncomingPipe<RelayPipe>, io::Error>>,
    mut shutdown: watch::Receiver<bool>,
) -> bool {
    let (session_error_tx, mut session_error_rx) = mpsc::channel(1);
    let mut tasks = tokio::task::JoinSet::new();
    for target in &cfg.targets {
        tasks.spawn(redial_target(
            Arc::clone(&peer),
            target.clone(),
            cfg.telemetry_port,
            pipe_tx.clone(),
            session_error_tx.clone(),
            shutdown.clone(),
        ));
    }
    let stop = tokio::select! {
        error = session_error_rx.recv() => {
            if let Some(error) = error {
                tracing::warn!(%error, "relay session failed; reconnecting");
            }
            false
        }
        changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
    };
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    stop
}

async fn redial_target(
    peer: Arc<Peer>,
    target: String,
    telemetry_port: u16,
    pipe_tx: mpsc::Sender<Result<IncomingPipe<RelayPipe>, io::Error>>,
    session_error_tx: mpsc::Sender<RelayError>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut retry = INITIAL_RETRY;
    loop {
        if *shutdown.borrow() {
            return;
        }
        match peer.dial(&target, "tcp", telemetry_port).await {
            Ok(pipe) => {
                tracing::info!(%target, telemetry_port, "relay telemetry pipe connected");
                let connected_at = tokio::time::Instant::now();
                let (pipe, closed) = IncomingPipe::new(pipe);
                if pipe_tx.send(Ok(pipe)).await.is_err() {
                    return;
                }
                tokio::select! {
                    _ = closed => {
                        tracing::info!(%target, "relay telemetry pipe closed; redialing");
                        if connected_at.elapsed() >= MAX_RETRY {
                            retry = INITIAL_RETRY;
                        }
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return;
                        }
                    }
                }
            }
            Err(RelayError::TargetOffline) => {
                tracing::debug!(%target, "relay target offline");
                if wait_exact_or_shutdown(TARGET_OFFLINE_RETRY, &mut shutdown).await {
                    return;
                }
                continue;
            }
            Err(error) => {
                let _ = session_error_tx.send(error).await;
                return;
            }
        }
        if wait_or_shutdown(retry, &mut shutdown).await {
            return;
        }
        retry = retry.saturating_mul(2).min(MAX_RETRY);
    }
}

async fn wait_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = sleep_with_jitter(delay) => false,
        changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
    }
}

async fn wait_exact_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(delay) => false,
        changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
    }
}

async fn sleep_with_jitter(base: Duration) {
    let permille = rand::random_range(800_u32..=1_200);
    tokio::time::sleep(base.mul_f64(f64::from(permille) / 1_000.0)).await;
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use hyper_util::rt::TokioIo;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric::Data,
        number_data_point,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use pulse_model::Labels;
    use pulse_storage::Storage as _;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::transport::Endpoint;
    use tower::service_fn;

    use super::*;
    use crate::auth::BearerAuth;

    #[tokio::test]
    async fn incoming_duplex_pipe_accepts_otlp_export_into_sqlite() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());
        let (pipe_tx, pipe_rx) = mpsc::channel(1);
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let (server_io, _closed) = IncomingPipe::new(server_io);
        pipe_tx.send(Ok::<_, io::Error>(server_io)).await.unwrap();

        let server_storage = Arc::clone(&storage);
        let server = tokio::spawn(async move {
            serve_otlp_incoming(
                server_storage,
                BearerAuth::new(None),
                ReceiverStream::new(pipe_rx),
                std::future::pending(),
            )
            .await
            .unwrap();
        });
        let connector_io = Arc::new(Mutex::new(Some(client_io)));
        let channel = Endpoint::from_static("http://relay.pipe")
            .connect_with_connector(service_fn(move |_| {
                let io = connector_io.lock().unwrap().take();
                async move {
                    io.map(TokioIo::new)
                        .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "pipe consumed"))
                }
            }))
            .await
            .unwrap();
        let mut client = MetricsServiceClient::new(channel);
        client.export(export_request()).await.unwrap();

        let series = storage.list_series(&Labels::new()).unwrap();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].metric, "system.cpu.utilization");
        drop(pipe_tx);
        server.abort();
    }

    fn export_request() -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "crossx.node.id".to_owned(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("relay-node".to_owned())),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "system.cpu.utilization".to_owned(),
                        data: Some(Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: 1_700_000_000_000_000_000,
                                value: Some(number_data_point::Value::AsDouble(0.5)),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }
}
