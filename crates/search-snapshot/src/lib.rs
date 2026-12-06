//! Search index stored as a whole-index snapshot in a Hypercore.
//!
//! The snapshot holds only the feed records. Readers download all of it and build the term index
//! locally with [`search_core::normalize_terms`], so the core never stores postings, and a reader
//! always indexes with its own normalizer. This is the baseline backend; see
//! `hrss/SEARCH_DESIGN.md`.
//!
//! # Layout in the core
//!
//! ```text
//! [ data block 0 .. data block n-1 ][ manifest ]
//!                                     ^ always the last block
//! ```
//!
//! The data blocks are the encoded snapshot cut into [`DATA_BLOCK_SIZE`] pieces. The manifest
//! says where they start and how many there are. Each update appends a whole new snapshot and
//! its manifest in one batch, then clears the previous snapshot's blocks.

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
    /// A feed's source URL could not be parsed.
    #[error("invalid source URL {source_url:?}: {parse_error}")]
    InvalidSourceUrl {
        /// The URL as given.
        source_url: String,
        /// Why it failed to parse.
        parse_error: url::ParseError,
    },
    /// Two feeds were mirrored from the same source; the index allows one feed per source.
    #[error("source URL {source_url:?} already belongs to another feed")]
    DuplicateSourceUrl {
        /// The URL as given for the new feed.
        source_url: String,
        /// The feed already using the source URL.
        existing_feed_id: search_core::FeedId,
        /// The feed that was refused.
        new_feed_id: search_core::FeedId,
    },
}

fn normalize_source_url_or_error(source_url: &str) -> Result<String, SnapshotError> {
    search_core::normalize_source_url(source_url).map_err(|parse_error| {
        SnapshotError::InvalidSourceUrl {
            source_url: source_url.to_owned(),
            parse_error,
        }
    })
}

#[cfg(test)]
mod tests;
