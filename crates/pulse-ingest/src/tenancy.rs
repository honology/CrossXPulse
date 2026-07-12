use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use pulse_model::{Labels, SeriesPoints};
use pulse_storage::{LogRow, Storage, StorageError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QuotaConfig {
    pub max_series: u64,
    pub points_per_sec: u64,
    pub log_bytes_per_sec: u64,
}

impl Default for QuotaConfig {
    fn default() -> Self {
        Self {
            max_series: 10_000,
            points_per_sec: 5_000,
            log_bytes_per_sec: 262_144,
        }
    }
}

pub struct TenantContext<S: Storage> {
    pub id: Arc<str>,
    pub storage: Arc<S>,
    pub quota: QuotaGate,
}

impl<S: Storage> Clone for TenantContext<S> {
    fn clone(&self) -> Self {
        Self {
            id: Arc::clone(&self.id),
            storage: Arc::clone(&self.storage),
            quota: self.quota.clone(),
        }
    }
}

impl<S: Storage> std::fmt::Debug for TenantContext<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TenantContext")
            .field("id", &self.id)
            .field("quota", &self.quota.config())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum QuotaError {
    #[error("tenant series quota exceeded: maximum {limit} active series")]
    MaxSeries { limit: u64 },
    #[error("tenant points rate quota exceeded: maximum {rate} points per second")]
    PointsRate { rate: u64 },
    #[error("tenant log rate quota exceeded: maximum {rate} bytes per second")]
    LogRate { rate: u64 },
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error(transparent)]
    Quota(#[from] QuotaError),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

#[derive(Debug, Clone)]
pub struct QuotaGate {
    inner: Arc<Mutex<QuotaState>>,
}

#[derive(Debug)]
struct QuotaState {
    config: QuotaConfig,
    points: TokenBucket,
    logs: TokenBucket,
    rejected: u64,
}

#[derive(Debug)]
struct TokenBucket {
    tokens: f64,
    updated: Instant,
}

impl QuotaGate {
    pub fn new(config: QuotaConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(QuotaState {
                points: TokenBucket::full(config.points_per_sec),
                logs: TokenBucket::full(config.log_bytes_per_sec),
                config,
                rejected: 0,
            })),
        }
    }

    pub fn config(&self) -> QuotaConfig {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).config
    }

    pub fn set_config(&self, config: QuotaConfig) {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        state.config = config;
        state.points.cap(config.points_per_sec);
        state.logs.cap(config.log_bytes_per_sec);
    }

    pub fn rejected_requests(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .rejected
    }

    pub fn write_metrics<S: Storage>(
        &self,
        storage: &S,
        batch: Vec<SeriesPoints>,
    ) -> Result<(), IngestError> {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let incoming_ids: HashSet<u64> = batch.iter().map(|series| series.key.id()).collect();
        let existing_ids: HashSet<u64> = storage
            .list_series(&Labels::new())?
            .into_iter()
            .map(|key| key.id())
            .collect();
        let new_count = incoming_ids.difference(&existing_ids).count() as u64;
        if existing_ids.len() as u64 + new_count > state.config.max_series {
            state.rejected += 1;
            return Err(QuotaError::MaxSeries {
                limit: state.config.max_series,
            }
            .into());
        }
        let points = batch.iter().map(|series| series.points.len() as u64).sum();
        let rate = state.config.points_per_sec;
        if !state.points.consume(points, rate) {
            state.rejected += 1;
            return Err(QuotaError::PointsRate { rate }.into());
        }
        storage.write(batch)?;
        Ok(())
    }

    pub fn write_logs<S: Storage>(
        &self,
        storage: &S,
        batches: Vec<(String, Vec<LogRow>)>,
    ) -> Result<(), IngestError> {
        let bytes = batches
            .iter()
            .flat_map(|(node, rows)| rows.iter().map(move |row| log_size(node, row)))
            .sum();
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let rate = state.config.log_bytes_per_sec;
        if !state.logs.consume(bytes, rate) {
            state.rejected += 1;
            return Err(QuotaError::LogRate { rate }.into());
        }
        storage.write_logs_multi(batches)?;
        Ok(())
    }
}

fn log_size(node_id: &str, row: &LogRow) -> u64 {
    (node_id.len() + row.body.len() + row.attrs_json.len()) as u64
}

impl TokenBucket {
    fn full(rate: u64) -> Self {
        Self {
            tokens: burst(rate),
            updated: Instant::now(),
        }
    }

    fn cap(&mut self, rate: u64) {
        self.tokens = self.tokens.min(burst(rate));
        self.updated = Instant::now();
    }

    fn consume(&mut self, amount: u64, rate: u64) -> bool {
        let now = Instant::now();
        self.tokens = (self.tokens + now.duration_since(self.updated).as_secs_f64() * rate as f64)
            .min(burst(rate));
        self.updated = now;
        if amount as f64 > self.tokens {
            false
        } else {
            self.tokens -= amount as f64;
            true
        }
    }
}

fn burst(rate: u64) -> f64 {
    rate.saturating_mul(2) as f64
}
