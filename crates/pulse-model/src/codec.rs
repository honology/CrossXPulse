//! Versioned chunk codec.
//!
//! Wire format: `[version u8][zstd(payload)]` where the payload is
//! `unsigned varint n`, `first_ts i64 LE`, then `n-1` zigzag-varint timestamp
//! deltas, then `n` values as consecutive `f64` LE. Points are assumed sorted
//! ascending by `ts_ms` (storage guarantees it).

use crate::series::Point;

/// Current chunk codec version byte.
pub const CODEC_V1: u8 = 1;

// zstd level 3: good ratio for delta-encoded telemetry without burning CPU.
const ZSTD_LEVEL: i32 = 3;

/// Errors from [`decode_chunk`].
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("unsupported chunk codec version {0}")]
    BadVersion(u8),
    #[error("corrupt chunk: {0}")]
    Corrupt(String),
}

/// Encode sorted points into a v1 chunk blob.
pub fn encode_chunk(points: &[Point]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(16 + points.len() * 10);
    write_uvarint(&mut payload, points.len() as u64);
    if let Some(first) = points.first() {
        payload.extend_from_slice(&first.ts_ms.to_le_bytes());
        let mut prev_ts = first.ts_ms;
        for p in &points[1..] {
            write_uvarint(&mut payload, zigzag_encode(p.ts_ms - prev_ts));
            prev_ts = p.ts_ms;
        }
        for p in points {
            payload.extend_from_slice(&p.value.to_le_bytes());
        }
    }
    // In-memory compression of a Vec cannot fail for IO reasons; fall back to
    // an empty payload only in the (unreachable) error case.
    let compressed = zstd::encode_all(payload.as_slice(), ZSTD_LEVEL).unwrap_or_default();
    let mut out = Vec::with_capacity(1 + compressed.len());
    out.push(CODEC_V1);
    out.extend_from_slice(&compressed);
    out
}

/// Decode a chunk blob produced by [`encode_chunk`].
pub fn decode_chunk(data: &[u8]) -> Result<Vec<Point>, CodecError> {
    let (&version, compressed) = data
        .split_first()
        .ok_or_else(|| CodecError::Corrupt("empty chunk".into()))?;
    if version != CODEC_V1 {
        return Err(CodecError::BadVersion(version));
    }
    let payload = zstd::decode_all(compressed)
        .map_err(|e| CodecError::Corrupt(format!("zstd decode failed: {e}")))?;
    let mut cursor = payload.as_slice();

    let n = read_uvarint(&mut cursor)?;
    if n == 0 {
        return Ok(Vec::new());
    }
    // Validate the untrusted count against the payload before allocating:
    // n points need at least 8 bytes (first_ts) + 1 byte per delta varint
    // + 8 bytes per value. A corrupt count must yield Corrupt, not a
    // capacity-overflow panic or an allocation abort.
    let min_len = 8u128 + (u128::from(n) - 1) + u128::from(n) * 8;
    if (cursor.len() as u128) < min_len {
        return Err(CodecError::Corrupt(format!(
            "claimed {n} points but payload holds only {} bytes",
            cursor.len()
        )));
    }
    let n = n as usize;
    let mut timestamps = Vec::with_capacity(n);
    timestamps.push(read_i64_le(&mut cursor)?);
    for _ in 1..n {
        let delta = zigzag_decode(read_uvarint(&mut cursor)?);
        let prev = timestamps[timestamps.len() - 1];
        timestamps.push(
            prev.checked_add(delta)
                .ok_or_else(|| CodecError::Corrupt("timestamp delta overflows i64".into()))?,
        );
    }
    let mut points = Vec::with_capacity(n);
    for ts_ms in timestamps {
        let value = f64::from_le_bytes(read_array::<8>(&mut cursor)?);
        points.push(Point { ts_ms, value });
    }
    if !cursor.is_empty() {
        return Err(CodecError::Corrupt(format!(
            "{} trailing bytes after {} points",
            cursor.len(),
            n
        )));
    }
    Ok(points)
}

fn write_uvarint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn read_uvarint(cursor: &mut &[u8]) -> Result<u64, CodecError> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        let (&byte, rest) = cursor
            .split_first()
            .ok_or_else(|| CodecError::Corrupt("truncated varint".into()))?;
        *cursor = rest;
        if shift >= 64 || (shift == 63 && byte > 1) {
            return Err(CodecError::Corrupt("varint overflows u64".into()));
        }
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn zigzag_decode(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

fn read_i64_le(cursor: &mut &[u8]) -> Result<i64, CodecError> {
    Ok(i64::from_le_bytes(read_array::<8>(cursor)?))
}

fn read_array<const N: usize>(cursor: &mut &[u8]) -> Result<[u8; N], CodecError> {
    if cursor.len() < N {
        return Err(CodecError::Corrupt("truncated payload".into()));
    }
    let (head, rest) = cursor.split_at(N);
    *cursor = rest;
    let mut arr = [0u8; N];
    arr.copy_from_slice(head);
    Ok(arr)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series::Point;

    #[test]
    fn chunk_roundtrip_exact() {
        let pts: Vec<Point> = (0..240)
            .map(|i| Point {
                ts_ms: 1_700_000_000_000 + i * 5_000,
                value: (i as f64) * 0.7 - 3.0,
            })
            .collect();
        let enc = encode_chunk(&pts);
        assert_eq!(enc[0], CODEC_V1);
        assert_eq!(decode_chunk(&enc).unwrap(), pts);
    }

    #[test]
    fn chunk_roundtrip_randomized_seeded() {
        // Simple LCG so we stay deterministic without a rand dep.
        let mut s: u64 = 42;
        let mut next = move || {
            s = s
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            s
        };
        for _ in 0..200 {
            let n = (next() % 500 + 1) as usize;
            let mut ts = (next() % 1_000_000_000) as i64;
            let pts: Vec<Point> = (0..n)
                .map(|_| {
                    ts += (next() % 60_000) as i64;
                    Point {
                        ts_ms: ts,
                        value: f64::from_bits(next()).abs() % 1e12,
                    }
                })
                .collect();
            // NaN-guard: replace non-finite generated values with 0.0.
            let pts: Vec<Point> = pts
                .into_iter()
                .map(|p| Point {
                    value: if p.value.is_finite() { p.value } else { 0.0 },
                    ..p
                })
                .collect();
            assert_eq!(decode_chunk(&encode_chunk(&pts)).unwrap(), pts);
        }
    }

    #[test]
    fn decode_rejects_bad_version_and_garbage() {
        assert!(matches!(
            decode_chunk(&[9, 1, 2, 3]),
            Err(CodecError::BadVersion(9))
        ));
        assert!(decode_chunk(&[CODEC_V1, 0xde, 0xad]).is_err());
        assert!(decode_chunk(&[]).is_err());
    }

    #[test]
    fn empty_chunk_roundtrips_to_empty_vec() {
        assert_eq!(decode_chunk(&encode_chunk(&[])).unwrap(), Vec::new());
    }

    #[test]
    fn decode_rejects_absurd_point_count_when_payload_is_small() {
        // A corrupt chunk claiming more points than its payload could ever
        // hold must yield Corrupt — not a capacity-overflow panic (which
        // would poison the storage mutexes) or an allocation abort.
        for claimed_n in [1u64 << 61, 1u64 << 40, 1_000] {
            let mut payload = Vec::new();
            write_uvarint(&mut payload, claimed_n);
            let compressed =
                zstd::encode_all(payload.as_slice(), ZSTD_LEVEL).expect("compress test payload");
            let mut blob = vec![CODEC_V1];
            blob.extend_from_slice(&compressed);
            assert!(
                matches!(decode_chunk(&blob), Err(CodecError::Corrupt(_))),
                "claimed n = {claimed_n} must be rejected as corrupt"
            );
        }
    }
}
