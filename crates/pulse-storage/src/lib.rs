//! Storage engine for pulse-collector: the [`Storage`] trait plus the
//! default SQLite implementation ([`SqliteStorage`]).

pub mod sqlite;

pub use sqlite::SqliteStorage;

use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};

/// Aggregation applied per step bucket in a range query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Agg {
    Raw,
    Avg,
    Min,
    Max,
    Sum,
    Rate,
}

/// Parameters for [`Storage::range_query`].
#[derive(Debug, Clone)]
pub struct RangeParams {
    pub metric: String,
    /// Exact-match AND semantics; empty = all series of the metric.
    pub label_matchers: Labels,
    /// Inclusive start.
    pub start_ms: i64,
    /// Exclusive end.
    pub end_ms: i64,
    /// 0 => `Agg::Raw` required.
    pub step_ms: i64,
    pub agg: Agg,
}

/// One series' points in a range-query result.
#[derive(Debug, Clone)]
pub struct SeriesData {
    pub key: SeriesKey,
    pub points: Vec<Point>,
}

/// One stored log record. Attributes are encoded as a JSON string map.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogRow {
    pub ts_ms: i64,
    pub severity: i32,
    pub body: String,
    pub attrs_json: String,
}

/// Retention durations for raw chunks, rollup tiers, and log chunks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionPolicy {
    pub raw_ttl_ms: i64,
    pub tier1_ttl_ms: i64,
    pub tier2_ttl_ms: i64,
    pub tier3_ttl_ms: i64,
    pub logs_ttl_ms: i64,
}

/// Rows removed by one retention pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PurgeStats {
    pub raw_chunks: u64,
    pub tier1_rollups: u64,
    pub tier2_rollups: u64,
    pub tier3_rollups: u64,
    pub log_chunks: u64,
}

/// Errors from the storage engine.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Codec(#[from] pulse_model::CodecError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid parameters: {0}")]
    InvalidParams(String),
    #[error("storage lock poisoned")]
    LockPoisoned,
}

/// Storage engine seam (spec section 4): SQLite today, swappable later.
pub trait Storage: Send + Sync + 'static {
    fn write(&self, batch: Vec<SeriesPoints>) -> Result<(), StorageError>;
    fn range_query(&self, q: &RangeParams) -> Result<Vec<SeriesData>, StorageError>;
    fn list_series(&self, matchers: &Labels) -> Result<Vec<SeriesKey>, StorageError>;
    /// Like [`Storage::list_series`] but with each series' kind — the query
    /// API's ListSeries response carries a type field, which `SeriesKey`
    /// alone cannot provide.
    fn list_series_info(
        &self,
        matchers: &Labels,
    ) -> Result<Vec<(SeriesKey, SeriesType)>, StorageError>;
    /// Append log records to one node's tail, sealing full chunks.
    ///
    /// Delivery is at-least-once (agent WAL replay), so implementations must
    /// collapse rows identical in every field to a single stored record.
    fn write_logs(&self, node_id: &str, rows: Vec<LogRow>) -> Result<(), StorageError>;
    /// Write all per-node log batches of one ingest request.
    ///
    /// Implementations should override this to commit or reject the whole
    /// set atomically (spec section 8: never partial-write a request); the
    /// default forwards per node and offers no such guarantee.
    fn write_logs_multi(&self, batches: Vec<(String, Vec<LogRow>)>) -> Result<(), StorageError> {
        for (node_id, rows) in batches {
            self.write_logs(&node_id, rows)?;
        }
        Ok(())
    }
    /// Query matching log records newest-first.
    fn query_logs(
        &self,
        node_id: &str,
        start_ms: i64,
        end_ms: i64,
        min_severity: i32,
        contains: &str,
        limit: usize,
    ) -> Result<Vec<LogRow>, StorageError>;
    /// Materialize all complete sealed-data buckets into every rollup tier.
    fn materialize_rollups(&self, now_ms: i64) -> Result<(), StorageError>;
    /// Delete rows older than their configured retention durations.
    fn purge(&self, now_ms: i64, policy: &RetentionPolicy) -> Result<PurgeStats, StorageError>;
    /// Seal all tail buffers to chunks.
    fn flush(&self) -> Result<(), StorageError>;
}
