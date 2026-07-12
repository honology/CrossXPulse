//! SQLite-backed storage engine: per-series in-memory tail buffers sealed
//! into delta+zstd chunk rows.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType, encode_chunk};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::{Agg, RangeParams, SeriesData, Storage, StorageError};

/// Tail buffers seal into a chunk once they reach this many points.
const SEAL_POINTS: usize = 240;

/// SQLite storage engine. All SQL goes through one connection behind a
/// mutex; tail buffers live in a second mutex-guarded map. Lock order is
/// always conn before tails.
pub struct SqliteStorage {
    conn: Mutex<Connection>,
    tails: Mutex<HashMap<u64, TailState>>,
}

// Series kind lives only in the `series` table (validated there on every
// write), so the tail carries just the buffered points.
#[derive(Clone)]
struct TailState {
    points: Vec<Point>,
    last_sealed_ms: Option<i64>,
}

impl SqliteStorage {
    /// Open (or create) the database at `path` and apply the schema.
    pub fn open(path: &Path) -> Result<Self, StorageError> {
        let conn = Connection::open(path)?;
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
             );",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
            tails: Mutex::new(HashMap::new()),
        })
    }

    fn lock_conn(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        self.conn.lock().map_err(|_| StorageError::LockPoisoned)
    }

    fn lock_tails(&self) -> Result<MutexGuard<'_, HashMap<u64, TailState>>, StorageError> {
        self.tails.lock().map_err(|_| StorageError::LockPoisoned)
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
                    _ => tail.points.push(p),
                }
            }
            tail.points.sort_unstable_by_key(|p| p.ts_ms);
            while tail.points.len() >= SEAL_POINTS {
                insert_chunk(&tx, id, &tail.points[..SEAL_POINTS])?;
                tail.last_sealed_ms = Some(tail.points[SEAL_POINTS - 1].ts_ms);
                tail.points.drain(..SEAL_POINTS);
            }
            pending.insert(id, tail);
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
            let mut points = read_chunk_points(&conn, id, q.start_ms, q.end_ms)?;
            if let Some(tail) = tails.get(&id) {
                // Tail points are always newer than sealed chunks, so
                // appending preserves ascending order.
                points.extend(tail.points.iter().copied());
            }
            // Rate deltas span bucket boundaries, so the first in-window
            // sample needs the last sample before the window as its pair.
            // Loaded points cover straddling chunks and the tail; when none
            // precede the window the seed lives in an older sealed chunk.
            let seed = if q.agg == Agg::Rate {
                match points.iter().rev().find(|p| p.ts_ms < q.start_ms) {
                    Some(p) => Some(*p),
                    None => read_last_point_before(&conn, id, q.start_ms)?,
                }
            } else {
                None
            };
            points.retain(|p| p.ts_ms >= q.start_ms && p.ts_ms < q.end_ms);
            let aggregated = aggregate(&points, seed, q, kind)?;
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

    fn flush(&self) -> Result<(), StorageError> {
        let mut conn = self.lock_conn()?;
        let mut tails = self.lock_tails()?;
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
        tx.commit()?;
        for (id, last_ms) in sealed {
            if let Some(tail) = tails.get_mut(&id) {
                tail.points.clear();
                tail.last_sealed_ms = Some(last_ms);
            }
        }
        Ok(())
    }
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
