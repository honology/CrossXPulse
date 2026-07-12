//! Series identity: metric name + sorted labels, hashed to a stable id.

/// Label set for a series. `BTreeMap` keeps keys sorted, which makes the
/// serialized JSON canonical without extra work.
pub type Labels = std::collections::BTreeMap<String, String>;

/// Identity of a time series: metric name plus its full label set.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SeriesKey {
    pub metric: String,
    pub labels: Labels,
}

impl SeriesKey {
    /// Canonical (sorted-key) JSON encoding of the labels.
    pub fn canonical_labels_json(&self) -> String {
        // BTreeMap serializes with sorted keys, and string keys/values never
        // fail JSON serialization, so this cannot error in practice.
        serde_json::to_string(&self.labels).unwrap_or_else(|_| String::from("{}"))
    }

    /// Stable 64-bit series id: xxh3_64 over `metric\0labels_json`.
    pub fn id(&self) -> u64 {
        let mut buf = Vec::with_capacity(self.metric.len() + 64);
        buf.extend_from_slice(self.metric.as_bytes());
        buf.push(0);
        buf.extend_from_slice(self.canonical_labels_json().as_bytes());
        xxhash_rust::xxh3::xxh3_64(&buf)
    }
}

/// One sample: millisecond timestamp + value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Point {
    pub ts_ms: i64,
    pub value: f64,
}

/// Series kind accepted by the scoped OTLP ingest (spec section 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeriesType {
    Gauge,
    CumulativeSum,
}

/// A batch of points for one series, as produced by ingest mapping.
#[derive(Debug, Clone)]
pub struct SeriesPoints {
    pub key: SeriesKey,
    pub r#type: SeriesType,
    pub points: Vec<Point>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn series_id_is_stable_and_label_order_independent() {
        let mut l1 = Labels::new();
        l1.insert("b".into(), "2".into());
        l1.insert("a".into(), "1".into());
        let k1 = SeriesKey {
            metric: "m".into(),
            labels: l1,
        };
        let mut l2 = Labels::new();
        l2.insert("a".into(), "1".into());
        l2.insert("b".into(), "2".into());
        let k2 = SeriesKey {
            metric: "m".into(),
            labels: l2,
        };
        assert_eq!(k1.id(), k2.id());
        assert_ne!(
            k1.id(),
            SeriesKey {
                metric: "m2".into(),
                labels: k1.labels.clone()
            }
            .id()
        );
    }
}
