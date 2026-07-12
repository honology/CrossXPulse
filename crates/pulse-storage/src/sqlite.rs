//! SQLite-backed storage engine: per-series in-memory tail buffers sealed
//! into delta+zstd chunk rows.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType, encode_chunk};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::LogRow;
use crate::{Agg, PurgeStats, RangeParams, RetentionPolicy, SeriesData, Storage, StorageError};

/// Tail buffers seal into a chunk once they reach this many points.
const SEAL_POINTS: usize = 240;
const SEAL_LOG_RECORDS: usize = 512;
const LOG_TAIL_MAX_AGE_MS: i64 = 60_000;

#[derive(Clone, Copy)]
struct RollupTier {
    code: i64,
    width_ms: i64,
}

const ROLLUP_TIERS: [RollupTier; 3] = [
    RollupTier {
        code: 1,
        width_ms: 60_000,
    },
    RollupTier {
        code: 2,
        width_ms: 900_000,
    },
    RollupTier {
        code: 3,
        width_ms: 3_600_000,
    },
];

/// SQLite storage engine. All SQL goes through one connection behind a
/// mutex; tail buffers live in a second mutex-guarded map. Lock order is
/// always conn before tails.
pub struct SqliteStorage {
    conn: Mutex<Connection>,
    tails: Mutex<HashMap<u64, TailState>>,
    log_tails: Mutex<HashMap<String, LogTailState>>,
}

// Series kind lives only in the `series` table (validated there on every
// write), so the tail carries just the buffered points.
#[derive(Clone)]
struct TailState {
    points: Vec<Point>,
    last_sealed_ms: Option<i64>,
}

#[derive(Clone)]
struct LogTailState {
    rows: Vec<LogRow>,
    started_at_ms: i64,
}

impl SqliteStorage {
    /// Open (or create) the database at `path` and apply the schema.
    pub fn open(path: &Path) -> Result<Self, StorageError> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS series (
               id INTEGER PRIMARY KEY,
               metric TEXT NOT NULL,
               labels_json TEXT NOT NULL,
               kind INTEGER NOT NULL,
               UNIQUE(metric, labels_json)
             );
             CREATE INDEX IF NOT EXISTS idx_series_metric ON series(metric);
             CREATE TABLE IF NOT EXISTS chunks (
               series_id INTEGER NOT NULL,
               start_ms INTEGER NOT NULL,
               end_ms INTEGER NOT NULL,
               n_points INTEGER NOT NULL,
               data BLOB NOT NULL,
               PRIMARY KEY(series_id, start_ms)
             );
             CREATE TABLE IF NOT EXISTS rollups (
               series_id INTEGER NOT NULL,
               tier INTEGER NOT NULL,
               start_ms INTEGER NOT NULL,
               sum REAL NOT NULL,
               count INTEGER NOT NULL,
               min REAL NOT NULL,
               max REAL NOT NULL,
               first REAL NOT NULL,
               last REAL NOT NULL,
               delta_sum REAL NOT NULL,
               PRIMARY KEY(series_id, tier, start_ms)
             );
             CREATE TABLE IF NOT EXISTS rollup_hwm (
               series_id INTEGER NOT NULL,
               tier INTEGER NOT NULL,
               hwm_ms INTEGER NOT NULL,
               PRIMARY KEY(series_id, tier)
             );
             CREATE TABLE IF NOT EXISTS log_chunks (
               node_id TEXT NOT NULL,
               start_ms INTEGER NOT NULL,
               end_ms INTEGER NOT NULL,
               n_records INTEGER NOT NULL,
               data BLOB NOT NULL,
               PRIMARY KEY(node_id, start_ms)
             );",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
            tails: Mutex::new(HashMap::new()),
            log_tails: Mutex::new(HashMap::new()),
        })
    }

    fn lock_conn(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        self.conn.lock().map_err(|_| StorageError::LockPoisoned)
    }

    fn lock_tails(&self) -> Result<MutexGuard<'_, HashMap<u64, TailState>>, StorageError> {
        self.tails.lock().map_err(|_| StorageError::LockPoisoned)
    }

    fn lock_log_tails(
        &self,
    ) -> Result<MutexGuard<'_, HashMap<String, LogTailState>>, StorageError> {
        self.log_tails
            .lock()
            .map_err(|_| StorageError::LockPoisoned)
    }
}

impl Storage for SqliteStorage {
    fn write(&self, batch: Vec<SeriesPoints>) -> Result<(), StorageError> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock_conn()?;
        let mut tails = self.lock_tails()?;
        let tx = conn.transaction()?;

        // Pass 1: register every series and validate kinds before touching
        // any tail state, so a mid-batch conflict never partial-writes
        // (spec section 8).
        for sp in &batch {
            ensure_series(&tx, &sp.key, sp.r#type)?;
        }

        // Pass 2: stage tail updates + chunk inserts; the in-memory map is
        // only mutated after the transaction commits.
        let mut pending: HashMap<u64, TailState> = HashMap::new();
        for sp in batch {
            let id = sp.key.id();
            // Cloning the existing tail (max SEAL_POINTS-1 points) buys
            // atomicity: on any SQL error the live map stays untouched.
            let mut tail = match pending.remove(&id) {
                Some(t) => t,
                None => match tails.get(&id) {
                    Some(t) => t.clone(),
                    None => TailState {
                        points: Vec::new(),
                        last_sealed_ms: query_last_sealed(&tx, id)?,
                    },
                },
            };
            for p in sp.points {
                match tail.last_sealed_ms {
                    Some(sealed) if p.ts_ms <= sealed => {
                        // M0 simplification: no backfill into sealed chunks
                        // (WAL/backfill is M2, spec section 10).
                        tracing::warn!(
                            metric = %sp.key.metric,
                            ts_ms = p.ts_ms,
                            last_sealed_ms = sealed,
                            "dropping point older than last sealed timestamp"
                        );
                    }
                    _ => match tail
                        .points
                        .binary_search_by_key(&p.ts_ms, |point| point.ts_ms)
                    {
                        Ok(index) => tail.points[index] = p,
                        Err(index) => tail.points.insert(index, p),
                    },
                }
            }
            pending.insert(id, tail);
        }
        for (&id, tail) in &mut pending {
            while tail.points.len() >= SEAL_POINTS {
                insert_chunk(&tx, id, &tail.points[..SEAL_POINTS])?;
                tail.last_sealed_ms = Some(tail.points[SEAL_POINTS - 1].ts_ms);
                tail.points.drain(..SEAL_POINTS);
            }
        }

        tx.commit()?;
        for (id, tail) in pending {
            tails.insert(id, tail);
        }
        Ok(())
    }

    fn range_query(&self, q: &RangeParams) -> Result<Vec<SeriesData>, StorageError> {
        validate_range_params(q)?;
        let conn = self.lock_conn()?;
        let tails = self.lock_tails()?;

        let mut out = Vec::new();
        for (id, key, kind) in resolve_series(&conn, &q.metric, &q.label_matchers)? {
            if q.agg == Agg::Rate && kind != SeriesType::CumulativeSum {
                return Err(StorageError::InvalidParams(
                    "rate aggregation is only valid for cumulative sum series".into(),
                ));
            }
            let aggregated = match select_rollup_tier(q) {
                Some(tier) => query_hybrid(&conn, &tails, id, q, kind, tier)?,
                None => query_raw(&conn, &tails, id, q, kind)?,
            };
            if !aggregated.is_empty() {
                out.push(SeriesData {
                    key,
                    points: aggregated,
                });
            }
        }
        Ok(out)
    }

    fn list_series(&self, matchers: &Labels) -> Result<Vec<SeriesKey>, StorageError> {
        Ok(self
            .list_series_info(matchers)?
            .into_iter()
            .map(|(key, _)| key)
            .collect())
    }

    fn list_series_info(
        &self,
        matchers: &Labels,
    ) -> Result<Vec<(SeriesKey, SeriesType)>, StorageError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn
            .prepare("SELECT metric, labels_json, kind FROM series ORDER BY metric, labels_json")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (metric, labels_json, kind_code) = row?;
            let labels = parse_labels(&labels_json)?;
            if labels_match(&labels, matchers) {
                out.push((SeriesKey { metric, labels }, kind_from_code(kind_code)?));
            }
        }
        Ok(out)
    }

    fn write_logs(&self, node_id: &str, rows: Vec<LogRow>) -> Result<(), StorageError> {
        self.write_logs_multi(vec![(node_id.to_owned(), rows)])
    }

    fn write_logs_multi(&self, batches: Vec<(String, Vec<LogRow>)>) -> Result<(), StorageError> {
        // Validate every batch before touching SQL or tail state, so a bad
        // node id can never partial-write earlier batches (spec section 8).
        for (node_id, _) in &batches {
            if node_id.is_empty() {
                return Err(StorageError::InvalidParams(
                    "log node_id must not be empty".into(),
                ));
            }
        }
        if batches.iter().all(|(_, rows)| rows.is_empty()) {
            return Ok(());
        }
        let mut conn = self.lock_conn()?;
        let mut log_tails = self.lock_log_tails()?;
        let tx = conn.transaction()?;
        let now_ms = system_now_ms();
        // Stage tail updates; the live map is only mutated after commit.
        let mut staged: HashMap<String, LogTailState> = HashMap::new();
        for (node_id, rows) in batches {
            if rows.is_empty() {
                continue;
            }
            let mut tail = staged
                .remove(&node_id)
                .or_else(|| log_tails.get(&node_id).cloned())
                .unwrap_or(LogTailState {
                    rows: Vec::new(),
                    started_at_ms: now_ms,
                });
            tail.rows.extend(rows);
            sort_and_dedup_log_rows(&mut tail.rows);
            while tail.rows.len() >= SEAL_LOG_RECORDS {
                insert_log_chunk(&tx, &node_id, &tail.rows[..SEAL_LOG_RECORDS])?;
                tail.rows.drain(..SEAL_LOG_RECORDS);
                tail.started_at_ms = now_ms;
            }
            staged.insert(node_id, tail);
        }
        tx.commit()?;
        for (node_id, tail) in staged {
            if tail.rows.is_empty() {
                log_tails.remove(&node_id);
            } else {
                log_tails.insert(node_id, tail);
            }
        }
        Ok(())
    }

    fn query_logs(
        &self,
        node_id: &str,
        start_ms: i64,
        end_ms: i64,
        min_severity: i32,
        contains: &str,
        limit: usize,
    ) -> Result<Vec<LogRow>, StorageError> {
        if end_ms <= start_ms {
            return Err(StorageError::InvalidParams(
                "end_ms must be greater than start_ms".into(),
            ));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.lock_conn()?;
        let log_tails = self.lock_log_tails()?;
        let mut rows = read_log_chunk_rows(&conn, node_id, start_ms, end_ms)?;
        if let Some(tail) = log_tails.get(node_id) {
            rows.extend(tail.rows.iter().cloned());
        }
        let needle = contains.to_lowercase();
        rows.retain(|row| {
            row.ts_ms >= start_ms
                && row.ts_ms < end_ms
                && row.severity >= min_severity
                && (needle.is_empty() || row.body.to_lowercase().contains(&needle))
        });
        // Backstop dedup: replayed rows that landed in a differently-keyed
        // chunk than their original delivery still collapse at read time.
        sort_and_dedup_log_rows(&mut rows);
        rows.reverse();
        rows.truncate(limit);
        Ok(rows)
    }

    fn materialize_rollups(&self, now_ms: i64) -> Result<(), StorageError> {
        let mut conn = self.lock_conn()?;
        let mut log_tails = self.lock_log_tails()?;
        let tx = conn.transaction()?;
        let series = {
            let mut stmt = tx.prepare("SELECT id, kind FROM series ORDER BY id")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)?))
            })?;
            let mut series = Vec::new();
            for row in rows {
                let (id, kind) = row?;
                series.push((id, kind_from_code(kind)?));
            }
            series
        };

        for (id, kind) in series {
            let Some(last_sealed_ms) = query_last_sealed(&tx, id)? else {
                continue;
            };
            let cutoff_ms = now_ms.min(last_sealed_ms);
            for tier in ROLLUP_TIERS {
                materialize_series_tier(&tx, id, kind, tier, cutoff_ms)?;
            }
        }
        let mut staged_log_tails = log_tails.clone();
        seal_aged_log_tails(&tx, &mut staged_log_tails, now_ms)?;
        tx.commit()?;
        *log_tails = staged_log_tails;
        Ok(())
    }

    fn purge(&self, now_ms: i64, policy: &RetentionPolicy) -> Result<PurgeStats, StorageError> {
        validate_retention_policy(policy)?;
        let mut conn = self.lock_conn()?;
        let mut log_tails = self.lock_log_tails()?;
        let tx = conn.transaction()?;
        let mut staged_log_tails = log_tails.clone();
        seal_aged_log_tails(&tx, &mut staged_log_tails, now_ms)?;
        let raw_chunks = tx.execute(
            "DELETE FROM chunks WHERE end_ms < ?1",
            [now_ms.saturating_sub(policy.raw_ttl_ms)],
        )? as u64;
        let tier1_rollups = purge_rollup_tier(&tx, now_ms, 0, policy.tier1_ttl_ms)?;
        let tier2_rollups = purge_rollup_tier(&tx, now_ms, 1, policy.tier2_ttl_ms)?;
        let tier3_rollups = purge_rollup_tier(&tx, now_ms, 2, policy.tier3_ttl_ms)?;
        let log_chunks = tx.execute(
            "DELETE FROM log_chunks WHERE end_ms < ?1",
            [now_ms.saturating_sub(policy.logs_ttl_ms)],
        )? as u64;
        tx.commit()?;
        *log_tails = staged_log_tails;
        conn.execute_batch("PRAGMA incremental_vacuum;")?;
        Ok(PurgeStats {
            raw_chunks,
            tier1_rollups,
            tier2_rollups,
            tier3_rollups,
            log_chunks,
        })
    }

    fn flush(&self) -> Result<(), StorageError> {
        let mut conn = self.lock_conn()?;
        let mut tails = self.lock_tails()?;
        let mut log_tails = self.lock_log_tails()?;
        let tx = conn.transaction()?;

        // Stage sealed ids first; only clear tails after a successful commit.
        let mut sealed: Vec<(u64, i64)> = Vec::new();
        for (&id, tail) in tails.iter() {
            if tail.points.is_empty() {
                continue;
            }
            insert_chunk(&tx, id, &tail.points)?;
            sealed.push((id, tail.points[tail.points.len() - 1].ts_ms));
        }
        let log_nodes: Vec<String> = log_tails
            .iter()
            .filter_map(|(node_id, tail)| {
                if tail.rows.is_empty() {
                    None
                } else {
                    Some(node_id.clone())
                }
            })
            .collect();
        for node_id in &log_nodes {
            if let Some(tail) = log_tails.get(node_id) {
                insert_log_chunk(&tx, node_id, &tail.rows)?;
            }
        }
        tx.commit()?;
        for (id, last_ms) in sealed {
            if let Some(tail) = tails.get_mut(&id) {
                tail.points.clear();
                tail.last_sealed_ms = Some(last_ms);
            }
        }
        for node_id in log_nodes {
            log_tails.remove(&node_id);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct RollupRow {
    start_ms: i64,
    sum: f64,
    count: i64,
    min: f64,
    max: f64,
    first: f64,
    last: f64,
    delta_sum: f64,
}

struct RollupBucket {
    index: i64,
    sum: f64,
    count: i64,
    min: f64,
    max: f64,
    delta_sum: f64,
    has_delta: bool,
}

/// Pick the widest tier whose step spans at least two rollup windows (plan
/// M2.B). Start/step alignment is deliberately NOT required: real queries
/// derive `start_ms` from "now" and would otherwise always fall back to the
/// raw path, silently losing all history older than the raw TTL. Unaligned
/// grids are answered approximately — see [`query_rollups`].
fn select_rollup_tier(q: &RangeParams) -> Option<RollupTier> {
    ROLLUP_TIERS
        .iter()
        .rev()
        .copied()
        .find(|tier| q.step_ms >= 2 * tier.width_ms)
}

fn query_hybrid(
    conn: &Connection,
    tails: &HashMap<u64, TailState>,
    id: u64,
    q: &RangeParams,
    kind: SeriesType,
    tier: RollupTier,
) -> Result<Vec<Point>, StorageError> {
    let hwm_ms: Option<i64> = conn
        .query_row(
            "SELECT hwm_ms FROM rollup_hwm WHERE series_id = ?1 AND tier = ?2",
            params![id as i64, tier.code],
            |row| row.get(0),
        )
        .optional()?;
    let Some(hwm_ms) = hwm_ms else {
        return query_raw(conn, tails, id, q, kind);
    };
    let covered_limit = hwm_ms.min(q.end_ms);
    if covered_limit <= q.start_ms {
        return query_raw(conn, tails, id, q, kind);
    }
    let rollup_end = q.start_ms + (covered_limit - q.start_ms).div_euclid(q.step_ms) * q.step_ms;
    if rollup_end <= q.start_ms {
        return query_raw(conn, tails, id, q, kind);
    }

    let mut points = query_rollups(conn, id, q, tier, rollup_end)?;
    if rollup_end < q.end_ms {
        let raw_query = RangeParams {
            metric: q.metric.clone(),
            label_matchers: q.label_matchers.clone(),
            start_ms: rollup_end,
            end_ms: q.end_ms,
            step_ms: q.step_ms,
            agg: q.agg,
        };
        points.extend(query_raw(conn, tails, id, &raw_query, kind)?);
    }
    Ok(points)
}

/// Compose stepped buckets from rollup rows over `[q.start_ms, end_ms)`.
///
/// Each rollup window is credited to the query bucket containing its start.
/// Only windows lying wholly inside the range participate, so nothing is
/// double-counted against the raw remainder that begins at `end_ms`. On a
/// tier-aligned grid this is exact; on an unaligned grid the ragged edge
/// windows (less than one tier width per edge) are approximated away — the
/// documented price for keeping rollup-only history reachable.
fn query_rollups(
    conn: &Connection,
    id: u64,
    q: &RangeParams,
    tier: RollupTier,
    end_ms: i64,
) -> Result<Vec<Point>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT start_ms, sum, count, min, max, first, last, delta_sum
         FROM rollups
         WHERE series_id = ?1 AND tier = ?2 AND start_ms >= ?3 AND start_ms + ?4 <= ?5
         ORDER BY start_ms",
    )?;
    let rows = stmt.query_map(
        params![id as i64, tier.code, q.start_ms, tier.width_ms, end_ms],
        |row| {
            Ok(RollupRow {
                start_ms: row.get(0)?,
                sum: row.get(1)?,
                count: row.get(2)?,
                min: row.get(3)?,
                max: row.get(4)?,
                first: row.get(5)?,
                last: row.get(6)?,
                delta_sum: row.get(7)?,
            })
        },
    )?;
    let mut rollups = Vec::new();
    for row in rows {
        rollups.push(row?);
    }

    let mut previous = if q.agg == Agg::Rate {
        read_previous_rollup_last(conn, id, tier.code, q.start_ms)?
            .or(read_last_point_before(conn, id, q.start_ms)?.map(|point| point.value))
    } else {
        None
    };
    let mut buckets: Vec<RollupBucket> = Vec::new();
    for row in rollups {
        let index = (row.start_ms - q.start_ms).div_euclid(q.step_ms);
        if buckets.last().is_none_or(|bucket| bucket.index != index) {
            buckets.push(RollupBucket {
                index,
                sum: 0.0,
                count: 0,
                min: f64::INFINITY,
                max: f64::NEG_INFINITY,
                delta_sum: 0.0,
                has_delta: false,
            });
        }
        let Some(bucket) = buckets.last_mut() else {
            continue;
        };
        bucket.sum += row.sum;
        bucket.count += row.count;
        bucket.min = bucket.min.min(row.min);
        bucket.max = bucket.max.max(row.max);
        if q.agg == Agg::Rate {
            bucket.delta_sum += row.delta_sum;
            bucket.has_delta |= row.count >= 2;
            if let Some(previous) = previous {
                let boundary_delta = row.first - previous;
                bucket.delta_sum += if boundary_delta >= 0.0 {
                    boundary_delta
                } else {
                    row.first
                };
                bucket.has_delta = true;
            }
            previous = Some(row.last);
        }
    }

    let step_secs = q.step_ms as f64 / 1_000.0;
    Ok(buckets
        .into_iter()
        .filter_map(|bucket| {
            let value = match q.agg {
                Agg::Avg => Some(bucket.sum / bucket.count as f64),
                Agg::Min => Some(bucket.min),
                Agg::Max => Some(bucket.max),
                Agg::Sum => Some(bucket.sum),
                Agg::Rate if bucket.has_delta => Some(bucket.delta_sum / step_secs),
                Agg::Rate | Agg::Raw => None,
            }?;
            Some(Point {
                ts_ms: q.start_ms + bucket.index * q.step_ms,
                value,
            })
        })
        .collect())
}

fn query_raw(
    conn: &Connection,
    tails: &HashMap<u64, TailState>,
    id: u64,
    q: &RangeParams,
    kind: SeriesType,
) -> Result<Vec<Point>, StorageError> {
    let mut points = read_chunk_points(conn, id, q.start_ms, q.end_ms)?;
    if let Some(tail) = tails.get(&id) {
        points.extend(tail.points.iter().copied());
    }
    let seed = if q.agg == Agg::Rate {
        match points.iter().rev().find(|point| point.ts_ms < q.start_ms) {
            Some(point) => Some(*point),
            None => read_last_point_before(conn, id, q.start_ms)?,
        }
    } else {
        None
    };
    points.retain(|point| point.ts_ms >= q.start_ms && point.ts_ms < q.end_ms);
    aggregate(&points, seed, q, kind)
}

fn read_previous_rollup_last(
    conn: &Connection,
    id: u64,
    tier: i64,
    start_ms: i64,
) -> Result<Option<f64>, StorageError> {
    Ok(conn
        .query_row(
            "SELECT last FROM rollups
             WHERE series_id = ?1 AND tier = ?2 AND start_ms < ?3
             ORDER BY start_ms DESC LIMIT 1",
            params![id as i64, tier, start_ms],
            |row| row.get(0),
        )
        .optional()?)
}

fn materialize_series_tier(
    tx: &Transaction<'_>,
    id: u64,
    kind: SeriesType,
    tier: RollupTier,
    cutoff_ms: i64,
) -> Result<(), StorageError> {
    let hwm_ms: Option<i64> = tx
        .query_row(
            "SELECT hwm_ms FROM rollup_hwm WHERE series_id = ?1 AND tier = ?2",
            params![id as i64, tier.code],
            |row| row.get(0),
        )
        .optional()?;
    let start_ms = match hwm_ms {
        Some(hwm_ms) => hwm_ms,
        None => {
            let first_ms: Option<i64> = tx.query_row(
                "SELECT MIN(start_ms) FROM chunks WHERE series_id = ?1",
                [id as i64],
                |row| row.get(0),
            )?;
            let Some(first_ms) = first_ms else {
                return Ok(());
            };
            first_ms.div_euclid(tier.width_ms) * tier.width_ms
        }
    };
    let end_ms = cutoff_ms.div_euclid(tier.width_ms) * tier.width_ms;
    if end_ms <= start_ms {
        return Ok(());
    }

    let points = read_chunk_points(tx, id, start_ms, end_ms)?;
    let mut bucket_start = start_ms;
    let mut point_offset = 0;
    while bucket_start < end_ms {
        let bucket_end = bucket_start + tier.width_ms;
        while point_offset < points.len() && points[point_offset].ts_ms < bucket_start {
            point_offset += 1;
        }
        let bucket_len = points[point_offset..].partition_point(|point| point.ts_ms < bucket_end);
        let bucket = &points[point_offset..point_offset + bucket_len];
        if let Some(row) = summarize_rollup(bucket_start, bucket, kind) {
            tx.execute(
                "INSERT INTO rollups
                   (series_id, tier, start_ms, sum, count, min, max, first, last, delta_sum)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(series_id, tier, start_ms) DO UPDATE SET
                   sum = excluded.sum, count = excluded.count, min = excluded.min,
                   max = excluded.max, first = excluded.first, last = excluded.last,
                   delta_sum = excluded.delta_sum",
                params![
                    id as i64,
                    tier.code,
                    row.start_ms,
                    row.sum,
                    row.count,
                    row.min,
                    row.max,
                    row.first,
                    row.last,
                    row.delta_sum,
                ],
            )?;
        }
        point_offset += bucket_len;
        bucket_start = bucket_end;
    }
    tx.execute(
        "INSERT INTO rollup_hwm (series_id, tier, hwm_ms) VALUES (?1, ?2, ?3)
         ON CONFLICT(series_id, tier) DO UPDATE SET hwm_ms = excluded.hwm_ms",
        params![id as i64, tier.code, end_ms],
    )?;
    Ok(())
}

fn summarize_rollup(start_ms: i64, points: &[Point], kind: SeriesType) -> Option<RollupRow> {
    let first = points.first()?;
    let last = points.last()?;
    let sum = points.iter().map(|point| point.value).sum();
    let min = points
        .iter()
        .map(|point| point.value)
        .fold(f64::INFINITY, f64::min);
    let max = points
        .iter()
        .map(|point| point.value)
        .fold(f64::NEG_INFINITY, f64::max);
    let delta_sum = if kind == SeriesType::CumulativeSum {
        points
            .windows(2)
            .map(|pair| {
                let delta = pair[1].value - pair[0].value;
                if delta >= 0.0 { delta } else { pair[1].value }
            })
            .sum()
    } else {
        0.0
    };
    Some(RollupRow {
        start_ms,
        sum,
        count: points.len() as i64,
        min,
        max,
        first: first.value,
        last: last.value,
        delta_sum,
    })
}

fn validate_retention_policy(policy: &RetentionPolicy) -> Result<(), StorageError> {
    if [
        policy.raw_ttl_ms,
        policy.tier1_ttl_ms,
        policy.tier2_ttl_ms,
        policy.tier3_ttl_ms,
        policy.logs_ttl_ms,
    ]
    .into_iter()
    .any(|ttl| ttl < 0)
    {
        return Err(StorageError::InvalidParams(
            "retention durations must be >= 0".into(),
        ));
    }
    Ok(())
}

fn purge_rollup_tier(
    tx: &Transaction<'_>,
    now_ms: i64,
    tier_index: usize,
    ttl_ms: i64,
) -> Result<u64, StorageError> {
    let tier = ROLLUP_TIERS[tier_index];
    Ok(tx.execute(
        "DELETE FROM rollups WHERE tier = ?1 AND start_ms + ?2 <= ?3",
        params![tier.code, tier.width_ms, now_ms.saturating_sub(ttl_ms)],
    )? as u64)
}

fn seal_aged_log_tails(
    tx: &Transaction<'_>,
    log_tails: &mut HashMap<String, LogTailState>,
    now_ms: i64,
) -> Result<(), StorageError> {
    let aged_nodes: Vec<String> = log_tails
        .iter()
        .filter(|(_, tail)| now_ms.saturating_sub(tail.started_at_ms) >= LOG_TAIL_MAX_AGE_MS)
        .map(|(node_id, _)| node_id.clone())
        .collect();
    for node_id in aged_nodes {
        if let Some(tail) = log_tails.remove(&node_id) {
            insert_log_chunk(tx, &node_id, &tail.rows)?;
        }
    }
    Ok(())
}

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as i64)
}

fn insert_log_chunk(
    tx: &Transaction<'_>,
    node_id: &str,
    rows: &[LogRow],
) -> Result<(), StorageError> {
    let (Some(first), Some(_)) = (rows.first(), rows.last()) else {
        return Ok(());
    };
    let existing: Option<Vec<u8>> = tx
        .query_row(
            "SELECT data FROM log_chunks WHERE node_id = ?1 AND start_ms = ?2",
            params![node_id, first.ts_ms],
            |row| row.get(0),
        )
        .optional()?;
    let mut merged = match existing {
        Some(data) => decode_log_rows(&data)?,
        None => Vec::new(),
    };
    merged.extend_from_slice(rows);
    sort_and_dedup_log_rows(&mut merged);
    let Some(last) = merged.last() else {
        return Ok(());
    };
    let data = encode_log_rows(&merged)?;
    tx.execute(
        "INSERT INTO log_chunks (node_id, start_ms, end_ms, n_records, data)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(node_id, start_ms) DO UPDATE SET
           end_ms = excluded.end_ms,
           n_records = excluded.n_records,
           data = excluded.data",
        params![node_id, first.ts_ms, last.ts_ms, merged.len() as i64, data],
    )?;
    Ok(())
}

// Log delivery is at-least-once (the agent's logs WAL replays unacked
// batches, plan M2.C), so rows identical in every field collapse to one:
// sorting by the full tuple makes duplicates adjacent for `dedup`. This is
// the storage-side half of the Interaction contract ("replay can't
// double-store") for logs; genuinely repeated identical lines within one
// millisecond are indistinguishable from replays and also collapse.
fn sort_and_dedup_log_rows(rows: &mut Vec<LogRow>) {
    rows.sort_by(|left, right| {
        (left.ts_ms, left.severity, &left.body, &left.attrs_json).cmp(&(
            right.ts_ms,
            right.severity,
            &right.body,
            &right.attrs_json,
        ))
    });
    rows.dedup();
}

fn encode_log_rows(rows: &[LogRow]) -> Result<Vec<u8>, StorageError> {
    let mut jsonl = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut jsonl, row)?;
        jsonl.push(b'\n');
    }
    Ok(zstd::stream::encode_all(jsonl.as_slice(), 0)?)
}

fn decode_log_rows(data: &[u8]) -> Result<Vec<LogRow>, StorageError> {
    let jsonl = zstd::stream::decode_all(data)?;
    let mut rows = Vec::new();
    for line in jsonl
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        rows.push(serde_json::from_slice(line)?);
    }
    Ok(rows)
}

fn read_log_chunk_rows(
    conn: &Connection,
    node_id: &str,
    start_ms: i64,
    end_ms: i64,
) -> Result<Vec<LogRow>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT data FROM log_chunks
         WHERE node_id = ?1 AND start_ms < ?2 AND end_ms >= ?3
         ORDER BY start_ms DESC",
    )?;
    let chunks = stmt.query_map(params![node_id, end_ms, start_ms], |row| {
        row.get::<_, Vec<u8>>(0)
    })?;
    let mut rows = Vec::new();
    for chunk in chunks {
        rows.extend(decode_log_rows(&chunk?)?);
    }
    Ok(rows)
}

fn ensure_series(
    tx: &Transaction<'_>,
    key: &SeriesKey,
    kind: SeriesType,
) -> Result<(), StorageError> {
    let id = key.id() as i64;
    tx.execute(
        "INSERT OR IGNORE INTO series (id, metric, labels_json, kind) VALUES (?1, ?2, ?3, ?4)",
        params![id, key.metric, key.canonical_labels_json(), kind_code(kind)],
    )?;
    let existing: i64 = tx.query_row("SELECT kind FROM series WHERE id = ?1", [id], |row| {
        row.get(0)
    })?;
    if existing != kind_code(kind) {
        return Err(StorageError::InvalidParams(format!(
            "series '{}' already registered with a different type",
            key.metric
        )));
    }
    Ok(())
}

fn query_last_sealed(tx: &Transaction<'_>, id: u64) -> Result<Option<i64>, StorageError> {
    let max: Option<i64> = tx.query_row(
        "SELECT MAX(end_ms) FROM chunks WHERE series_id = ?1",
        [id as i64],
        |row| row.get(0),
    )?;
    Ok(max)
}

fn insert_chunk(tx: &Transaction<'_>, id: u64, points: &[Point]) -> Result<(), StorageError> {
    // Callers only seal non-empty blocks; guard anyway so a logic slip can't
    // panic on index 0.
    let (Some(first), Some(last)) = (points.first(), points.last()) else {
        return Ok(());
    };
    tx.execute(
        "INSERT INTO chunks (series_id, start_ms, end_ms, n_points, data)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            id as i64,
            first.ts_ms,
            last.ts_ms,
            points.len() as i64,
            encode_chunk(points)
        ],
    )?;
    Ok(())
}

fn resolve_series(
    conn: &Connection,
    metric: &str,
    matchers: &Labels,
) -> Result<Vec<(u64, SeriesKey, SeriesType)>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT id, labels_json, kind FROM series WHERE metric = ?1 ORDER BY labels_json",
    )?;
    let rows = stmt.query_map([metric], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (id, labels_json, kind_code) = row?;
        let labels = parse_labels(&labels_json)?;
        if labels_match(&labels, matchers) {
            out.push((
                id as u64,
                SeriesKey {
                    metric: metric.to_owned(),
                    labels,
                },
                kind_from_code(kind_code)?,
            ));
        }
    }
    Ok(out)
}

fn read_chunk_points(
    conn: &Connection,
    id: u64,
    start_ms: i64,
    end_ms: i64,
) -> Result<Vec<Point>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT data FROM chunks
         WHERE series_id = ?1 AND start_ms < ?2 AND end_ms >= ?3
         ORDER BY start_ms",
    )?;
    let rows = stmt.query_map(params![id as i64, end_ms, start_ms], |row| {
        row.get::<_, Vec<u8>>(0)
    })?;
    let mut points = Vec::new();
    for blob in rows {
        points.extend(pulse_model::decode_chunk(&blob?)?);
    }
    Ok(points)
}

/// Last point of the newest sealed chunk lying entirely before `start_ms` —
/// the rate seed when no loaded point precedes the query window.
fn read_last_point_before(
    conn: &Connection,
    id: u64,
    start_ms: i64,
) -> Result<Option<Point>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT data FROM chunks
         WHERE series_id = ?1 AND end_ms < ?2
         ORDER BY end_ms DESC LIMIT 1",
    )?;
    let blob: Option<Vec<u8>> = stmt
        .query_row(params![id as i64, start_ms], |row| row.get(0))
        .optional()?;
    match blob {
        Some(blob) => Ok(pulse_model::decode_chunk(&blob)?.last().copied()),
        None => Ok(None),
    }
}

fn validate_range_params(q: &RangeParams) -> Result<(), StorageError> {
    if q.end_ms <= q.start_ms {
        return Err(StorageError::InvalidParams(
            "end_ms must be greater than start_ms".into(),
        ));
    }
    if q.step_ms < 0 {
        return Err(StorageError::InvalidParams("step_ms must be >= 0".into()));
    }
    match (q.agg, q.step_ms) {
        (Agg::Raw, 0) => Ok(()),
        (Agg::Raw, _) => Err(StorageError::InvalidParams(
            "raw queries require step_ms == 0".into(),
        )),
        (_, 0) => Err(StorageError::InvalidParams(
            "step_ms == 0 requires raw aggregation".into(),
        )),
        _ => Ok(()),
    }
}

/// Aggregate windowed, ascending `points` per the range-query contract:
/// empty buckets are omitted, bucket timestamps are the bucket start, and
/// `Rate` takes deltas between consecutive samples across the whole window
/// (seeded with the last pre-window sample when available), credits each
/// delta to the bucket containing the later sample, and divides bucket sums
/// by bucket seconds (counter resets contribute the raw new value).
fn aggregate(
    points: &[Point],
    seed: Option<Point>,
    q: &RangeParams,
    kind: SeriesType,
) -> Result<Vec<Point>, StorageError> {
    match q.agg {
        Agg::Raw => Ok(points.to_vec()),
        Agg::Rate => {
            if kind != SeriesType::CumulativeSum {
                return Err(StorageError::InvalidParams(
                    "rate aggregation is only valid for cumulative sum series".into(),
                ));
            }
            Ok(rate_buckets(points, seed, q.start_ms, q.step_ms))
        }
        Agg::Avg => Ok(fold_buckets(points, q.start_ms, q.step_ms, |bucket| {
            bucket.iter().map(|p| p.value).sum::<f64>() / bucket.len() as f64
        })),
        Agg::Min => Ok(fold_buckets(points, q.start_ms, q.step_ms, |bucket| {
            bucket.iter().map(|p| p.value).fold(f64::INFINITY, f64::min)
        })),
        Agg::Max => Ok(fold_buckets(points, q.start_ms, q.step_ms, |bucket| {
            bucket
                .iter()
                .map(|p| p.value)
                .fold(f64::NEG_INFINITY, f64::max)
        })),
        Agg::Sum => Ok(fold_buckets(points, q.start_ms, q.step_ms, |bucket| {
            bucket.iter().map(|p| p.value).sum()
        })),
    }
}

/// Compute per-second counter rates: iterate consecutive sample pairs across
/// the whole window (seeded with the last pre-window sample when available)
/// and credit each delta to the bucket containing the later sample. Deltas
/// crossing bucket boundaries are never discarded, so `step == sampling
/// cadence` (the Monitor widget's query shape, plan D6) yields the true
/// rate. Buckets that receive no delta are omitted.
fn rate_buckets(points: &[Point], seed: Option<Point>, start_ms: i64, step_ms: i64) -> Vec<Point> {
    let mut sums: Vec<(i64, f64)> = Vec::new();
    let mut prev = seed;
    for &p in points {
        if let Some(prev_point) = prev {
            let raw_delta = p.value - prev_point.value;
            // Counter reset: the new value is the counter's whole
            // contribution since the reset.
            let delta = if raw_delta >= 0.0 { raw_delta } else { p.value };
            let bucket_index = (p.ts_ms - start_ms) / step_ms;
            match sums.last_mut() {
                Some((index, sum)) if *index == bucket_index => *sum += delta,
                _ => sums.push((bucket_index, delta)),
            }
        }
        prev = Some(p);
    }
    let step_secs = step_ms as f64 / 1_000.0;
    sums.into_iter()
        .map(|(index, sum)| Point {
            ts_ms: start_ms + index * step_ms,
            value: sum / step_secs,
        })
        .collect()
}

/// Group ascending points into `[start + i*step, start + (i+1)*step)` buckets
/// and fold each non-empty bucket to one value stamped at the bucket start.
fn fold_buckets(
    points: &[Point],
    start_ms: i64,
    step_ms: i64,
    fold: impl Fn(&[Point]) -> f64,
) -> Vec<Point> {
    let mut out = Vec::new();
    let mut rest = points;
    while let Some(first) = rest.first() {
        let bucket_index = (first.ts_ms - start_ms) / step_ms;
        let bucket_end = start_ms + (bucket_index + 1) * step_ms;
        let len = rest.partition_point(|p| p.ts_ms < bucket_end);
        let (bucket, tail) = rest.split_at(len);
        out.push(Point {
            ts_ms: start_ms + bucket_index * step_ms,
            value: fold(bucket),
        });
        rest = tail;
    }
    out
}

fn kind_code(kind: SeriesType) -> i64 {
    match kind {
        SeriesType::Gauge => 0,
        SeriesType::CumulativeSum => 1,
    }
}

fn kind_from_code(code: i64) -> Result<SeriesType, StorageError> {
    match code {
        0 => Ok(SeriesType::Gauge),
        1 => Ok(SeriesType::CumulativeSum),
        other => Err(StorageError::InvalidParams(format!(
            "unknown series kind code {other} in database"
        ))),
    }
}

fn parse_labels(labels_json: &str) -> Result<Labels, StorageError> {
    serde_json::from_str(labels_json).map_err(|e| {
        StorageError::InvalidParams(format!("corrupt labels_json in series table: {e}"))
    })
}

fn labels_match(labels: &Labels, matchers: &Labels) -> bool {
    matchers.iter().all(|(k, v)| labels.get(k) == Some(v))
}
