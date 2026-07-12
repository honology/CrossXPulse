//! Shared model types for the pulse collector: series identity, points, and
//! the versioned chunk codec.

pub mod codec;
pub mod series;

pub use codec::{CODEC_V1, CodecError, decode_chunk, encode_chunk};
pub use series::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
