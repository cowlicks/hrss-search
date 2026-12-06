#![doc = include_str!("../README.md")]

mod format;
mod reader;
mod writer;

pub use format::DATA_BLOCK_SIZE;
pub use reader::SnapshotIndexReader;
pub use writer::SnapshotIndexWriter;

/// Errors from reading or writing a snapshot index.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// The underlying Hypercore failed.
    #[error("hypercore: {0}")]
    Hypercore(#[from] hypercore::HypercoreError),
    /// A snapshot or manifest block could not be encoded or decoded.
    #[error("encoding: {0}")]
    Encoding(#[from] compact_encoding::EncodingError),
    /// The core holds no snapshot yet.
    #[error("the core is empty, so it holds no snapshot")]
    EmptyCore,
    /// The last block is not a valid manifest, or it points at blocks that don't fit.
    #[error("invalid manifest: {0}")]
    InvalidManifest(String),
    /// A block the snapshot needs was not available.
    #[error("block {0} is missing")]
    MissingBlock(u64),
    /// The writer refused the batch of feeds.
    #[error(transparent)]
    Validation(#[from] search_core::FeedValidationError),
}

#[cfg(test)]
mod tests;
