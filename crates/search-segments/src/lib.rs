#![doc = include_str!("../README.md")]

mod fetch;
mod manifest;
mod reader;
mod segment;
mod writer;

pub use reader::SegmentIndexReader;
pub use segment::TARGET_BLOCK_SIZE;
pub use writer::{MAX_LIVE_SEGMENTS, SegmentIndexWriter};

/// Errors from reading or writing a segment index.
#[derive(Debug, thiserror::Error)]
pub enum SegmentIndexError {
    /// The underlying Hypercore failed.
    #[error("hypercore: {0}")]
    Hypercore(#[from] hypercore::HypercoreError),
    /// A block could not be encoded or decoded.
    #[error("encoding: {0}")]
    Encoding(#[from] compact_encoding::EncodingError),
    /// The core holds no index yet.
    #[error("the core is empty, so it holds no index")]
    EmptyCore,
    /// The last block is not a valid manifest, or it points at blocks that don't fit.
    #[error("invalid manifest: {0}")]
    InvalidManifest(String),
    /// The index was built with a different term normalizer, so its terms would not match ours.
    #[error("the index uses term normalizer {index_normalizer:?}, this reader {TERM_NORMALIZER_VERSION:?}", TERM_NORMALIZER_VERSION = search_core::TERM_NORMALIZER_VERSION)]
    NormalizerMismatch {
        /// The normalizer the index was built with.
        index_normalizer: String,
    },
    /// A block the index needs was not available.
    #[error("block {0} is missing")]
    MissingBlock(u64),
    /// A block contradicts the manifest, e.g. a doc id the directory places in a block is not there.
    #[error("corrupt index: {0}")]
    Corrupt(String),
    /// The writer refused the batch of feeds.
    #[error(transparent)]
    Validation(#[from] search_core::FeedValidationError),
}

#[cfg(test)]
mod tests;
