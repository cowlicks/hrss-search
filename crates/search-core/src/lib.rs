//! Shared pieces of Hypercore-based feed search: the feed record, normalization of terms and
//! source URLs, and the traits every index backend implements.
//!
//! Writers and readers must normalize identically, so normalization lives here rather than in a
//! backend. Design notes are in `hrss/SEARCH_DESIGN.md`.

mod normalize;

pub use normalize::{TERM_NORMALIZER_VERSION, normalize_source_url, normalize_terms};

/// A Hypercore public key identifying a feed.
pub type FeedId = [u8; 32];

/// What the index stores about one feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedRecord {
    /// Key of the feed's Hypercore.
    pub feed_id: FeedId,
    /// Feed title, indexed.
    pub title: String,
    /// Feed description, indexed.
    pub description: String,
    /// URL of the RSS feed this was mirrored from, used to find existing mirrors.
    pub source_url: String,
    /// Tags, indexed.
    pub tags: Vec<String>,
}

/// Builds and updates an index. Only the curator writes.
#[expect(
    async_fn_in_trait,
    reason = "no tasks are spawned (structured concurrency), so futures need not be Send"
)]
pub trait SearchIndexWriter {
    /// Error returned by the backend.
    type Error: std::error::Error;

    /// Adds feeds, replacing any already in the index with the same feed id.
    async fn upsert_feeds(&mut self, feeds: &[FeedRecord]) -> Result<(), Self::Error>;
}

/// Queries an index, usually over a sparse replica.
#[expect(
    async_fn_in_trait,
    reason = "no tasks are spawned (structured concurrency), so futures need not be Send"
)]
pub trait SearchIndexReader {
    /// Error returned by the backend.
    type Error: std::error::Error;

    /// Feeds matching every term of `query_text` after [`normalize_terms`].
    async fn find_feeds_matching_all_terms(
        &self,
        query_text: &str,
    ) -> Result<Vec<FeedRecord>, Self::Error>;

    /// The feed already mirrored from `source_url`, compared after [`normalize_source_url`].
    async fn find_feed_by_source_url(
        &self,
        source_url: &str,
    ) -> Result<Option<FeedRecord>, Self::Error>;
}
