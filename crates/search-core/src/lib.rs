#![doc = include_str!("../README.md")]

mod encoding;
mod normalize;

use std::collections::BTreeSet;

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

impl FeedRecord {
    /// The distinct terms a query can match this feed by: [`normalize_terms`] of the title, the
    /// description and each tag.
    pub fn indexed_terms(&self) -> BTreeSet<String> {
        [&self.title, &self.description]
            .into_iter()
            .chain(&self.tags)
            .flat_map(|text| normalize_terms(text))
            .collect()
    }
}

/// Why a writer refused a batch of feeds. Every backend checks the same rules.
#[derive(Debug, thiserror::Error)]
pub enum FeedValidationError {
    /// A feed's source URL could not be parsed.
    #[error("invalid source URL {source_url:?}: {parse_error}")]
    InvalidSourceUrl {
        /// The URL as given.
        source_url: String,
        /// Why it failed to parse.
        parse_error: url::ParseError,
    },
    /// Two feeds were mirrored from the same source; an index allows one feed per source.
    #[error("source URL {source_url:?} already belongs to another feed")]
    DuplicateSourceUrl {
        /// The URL as given for the refused feed.
        source_url: String,
        /// The feed already using the source URL.
        existing_feed_id: FeedId,
        /// The feed that was refused.
        new_feed_id: FeedId,
    },
}

/// Builds and updates an index. Only the curator writes.
#[expect(
    async_fn_in_trait,
    reason = "no tasks are spawned (structured concurrency), so futures need not be Send"
)]
pub trait SearchIndexWriter {
    /// Error returned by the backend.
    type Error: std::error::Error + Send + Sync + 'static;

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
    type Error: std::error::Error + Send + Sync + 'static;

    /// Up to `max_results` feeds matching every term of `query_text` after [`normalize_terms`].
    ///
    /// Which matches come first is up to the backend: there is no ranking yet. Backends that
    /// fetch each match's record over the network only fetch the ones returned.
    async fn find_feeds_matching_all_terms(
        &self,
        query_text: &str,
        max_results: usize,
    ) -> Result<Vec<FeedRecord>, Self::Error>;

    /// The feed already mirrored from `source_url`, compared after [`normalize_source_url`].
    async fn find_feed_by_source_url(
        &self,
        source_url: &str,
    ) -> Result<Option<FeedRecord>, Self::Error>;
}
