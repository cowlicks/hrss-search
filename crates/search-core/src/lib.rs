#![doc = include_str!("../README.md")]

mod encoding;
mod normalize;

use std::collections::{BTreeMap, BTreeSet};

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

/// Normalizes each feed's source URL, and checks no two feeds share one.
///
/// Returns the feed id for each normalized source URL, sorted by URL. Fails on the first feed
/// whose URL is invalid or already taken by an earlier feed.
pub fn feed_ids_by_normalized_source_url<'a>(
    feeds: impl IntoIterator<Item = &'a FeedRecord>,
) -> Result<BTreeMap<String, FeedId>, FeedValidationError> {
    let mut feed_ids_by_url = BTreeMap::new();
    for feed in feeds {
        let normalized_source_url = normalize_source_url(&feed.source_url)?;
        if let Some(&existing_feed_id) = feed_ids_by_url.get(&normalized_source_url) {
            return Err(FeedValidationError::DuplicateSourceUrl {
                source_url: feed.source_url.clone(),
                existing_feed_id,
                new_feed_id: feed.feed_id,
            });
        }
        feed_ids_by_url.insert(normalized_source_url, feed.feed_id);
    }
    Ok(feed_ids_by_url)
}

/// The first `max_results` ids present in every list, in ascending order. Each list must be
/// sorted ascending. No lists means no matches.
///
/// Walks the shortest list and binary-searches the others, so the cost follows the rarest term.
pub fn intersect_sorted_posting_lists<Id: Ord + Copy>(
    mut posting_lists: Vec<&[Id]>,
    max_results: usize,
) -> Vec<Id> {
    posting_lists.sort_by_key(|posting_list| posting_list.len());
    let Some((shortest, others)) = posting_lists.split_first() else {
        return Vec::new();
    };
    shortest
        .iter()
        .copied()
        .filter(|id| {
            others
                .iter()
                .all(|posting_list| posting_list.binary_search(id).is_ok())
        })
        .take(max_results)
        .collect()
}

/// Builds and updates an index. Only the curator writes.
#[expect(
    async_fn_in_trait,
    reason = "no tasks are spawned (structured concurrency), so futures need not be Send"
)]
pub trait SearchIndexWriter {
    /// Error returned by the backend.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Adds feeds, replacing any already in the index with the same feed id. Feeds whose record
    /// is already in the index unchanged are skipped; if every one is, nothing is written.
    async fn upsert_feeds(&mut self, feeds: &[FeedRecord]) -> Result<(), Self::Error>;

    /// Removes the feeds with these ids, so queries stop finding them and their source URLs are
    /// free to be claimed again. Ids not in the index are ignored; if none of them are, nothing
    /// is written.
    async fn remove_feeds(&mut self, feed_ids: &[FeedId]) -> Result<(), Self::Error>;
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

    /// The feed with this id, if the index lists it. A submitter's app uses this to see that its
    /// feed was listed.
    async fn find_feed_by_id(&self, feed_id: &FeedId) -> Result<Option<FeedRecord>, Self::Error>;

    /// Catches up with the index if the core's length changed since the reader opened or last
    /// refreshed; does nothing otherwise. Call it when the replica learns a new length. A backend
    /// that reads the core at its current length on every query has nothing to do.
    async fn refresh(&mut self) -> Result<(), Self::Error>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed(id_byte: u8, source_url: &str) -> FeedRecord {
        FeedRecord {
            feed_id: [id_byte; 32],
            title: String::new(),
            description: String::new(),
            source_url: source_url.to_owned(),
            tags: Vec::new(),
        }
    }

    #[test]
    fn source_urls_are_normalized_and_must_be_unique() {
        let feeds = [
            feed(1, "https://EXAMPLE.com/b.xml"),
            feed(2, "https://example.com/a.xml"),
        ];
        let feed_ids_by_url = feed_ids_by_normalized_source_url(&feeds).unwrap();
        let sorted: Vec<_> = feed_ids_by_url.into_iter().collect();
        assert_eq!(
            sorted,
            [
                ("https://example.com/a.xml".to_owned(), [2; 32]),
                ("https://example.com/b.xml".to_owned(), [1; 32]),
            ]
        );

        let shared = [
            feed(1, "https://example.com/a.xml"),
            feed(2, "https://example.com/a.xml#x"),
        ];
        assert!(matches!(
            feed_ids_by_normalized_source_url(&shared),
            Err(FeedValidationError::DuplicateSourceUrl {
                existing_feed_id: [1, ..],
                new_feed_id: [2, ..],
                ..
            })
        ));
        assert!(matches!(
            feed_ids_by_normalized_source_url(&[feed(1, "not a url")]),
            Err(FeedValidationError::InvalidSourceUrl { .. })
        ));
    }

    #[test]
    fn intersection_keeps_ids_in_every_list_up_to_max_results() {
        let common: &[u32] = &[1, 2, 3, 5, 8, 13];
        let odd: &[u32] = &[1, 3, 5, 7, 9, 11, 13];
        assert_eq!(
            intersect_sorted_posting_lists(vec![common, odd], 10),
            [1, 3, 5, 13]
        );
        assert_eq!(intersect_sorted_posting_lists(vec![common, odd], 2), [1, 3]);
        assert_eq!(intersect_sorted_posting_lists(vec![common], 10), common);
        assert!(intersect_sorted_posting_lists::<u32>(vec![], 10).is_empty());
        assert!(intersect_sorted_posting_lists(vec![common, &[]], 10).is_empty());
    }
}
