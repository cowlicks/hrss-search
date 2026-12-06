#![doc = include_str!("../README.md")]

mod keys;
mod reader;
mod writer;

pub use reader::BeeIndexReader;
pub use writer::BeeIndexWriter;

/// Errors from reading or writing a Hyperbee index.
#[derive(Debug, thiserror::Error)]
pub enum BeeIndexError {
    /// The underlying Hyperbee failed.
    #[error("hyperbee: {0}")]
    Hyperbee(#[from] hyperbee::HyperbeeError),
    /// A value could not be encoded or decoded.
    #[error("encoding: {0}")]
    Encoding(#[from] compact_encoding::EncodingError),
    /// The writer refused the batch of feeds.
    #[error(transparent)]
    Validation(#[from] search_core::FeedValidationError),
    /// The index was built with a different term normalizer, so its terms would not match ours.
    #[error("the index uses term normalizer {index_normalizer:?}, this reader {TERM_NORMALIZER_VERSION:?}", TERM_NORMALIZER_VERSION = search_core::TERM_NORMALIZER_VERSION)]
    NormalizerMismatch {
        /// The normalizer the index was built with.
        index_normalizer: String,
    },
    /// The core holds no index yet.
    #[error("the core holds no index")]
    EmptyIndex,
    /// The index contradicts itself, e.g. a key points at a feed that is not there.
    #[error("corrupt index: {0}")]
    Corrupt(String),
}

#[cfg(test)]
mod tests;
