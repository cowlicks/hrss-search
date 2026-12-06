use std::collections::{BTreeSet, HashMap};

use hypercore::Hypercore;
use search_core::{FeedRecord, SearchIndexReader, normalize_terms};

use crate::{SnapshotError, format::read_latest_snapshot, normalize_source_url_or_error};

/// Searches a snapshot downloaded in full when the reader is loaded.
///
/// Queries are answered from memory. To see a newer snapshot, load a new reader.
#[derive(Debug)]
pub struct SnapshotIndexReader {
    feeds: Vec<FeedRecord>,
    /// Indexes into `feeds`, sorted, for each term in a feed's title, description or tags.
    feed_indexes_by_term: HashMap<String, Vec<usize>>,
    feed_index_by_normalized_source_url: HashMap<String, usize>,
}

impl SnapshotIndexReader {
    /// Downloads the latest snapshot in `hypercore` and indexes it.
    ///
    /// Uses the core's length as it is now: on a replica, it must already know the length it
    /// should read. Blocks not stored locally are waited for, so replication must be driven
    /// meanwhile.
    pub async fn load(hypercore: &Hypercore) -> Result<Self, SnapshotError> {
        let (_manifest, feeds) = read_latest_snapshot(hypercore).await?;
        let mut feed_indexes_by_term: HashMap<String, Vec<usize>> = HashMap::new();
        let mut feed_index_by_normalized_source_url = HashMap::new();
        for (feed_index, feed) in feeds.iter().enumerate() {
            let feed_terms: BTreeSet<String> = [&feed.title, &feed.description]
                .into_iter()
                .chain(&feed.tags)
                .flat_map(|text| normalize_terms(text))
                .collect();
            for term in feed_terms {
                feed_indexes_by_term
                    .entry(term)
                    .or_default()
                    .push(feed_index);
            }
            feed_index_by_normalized_source_url
                .insert(normalize_source_url_or_error(&feed.source_url)?, feed_index);
        }
        Ok(Self {
            feeds,
            feed_indexes_by_term,
            feed_index_by_normalized_source_url,
        })
    }

    /// How many feeds the snapshot holds.
    pub fn feed_count(&self) -> usize {
        self.feeds.len()
    }
}

impl SearchIndexReader for SnapshotIndexReader {
    type Error = SnapshotError;

    /// A query with no terms matches nothing.
    async fn find_feeds_matching_all_terms(
        &self,
        query_text: &str,
    ) -> Result<Vec<FeedRecord>, SnapshotError> {
        let query_terms: BTreeSet<String> = normalize_terms(query_text).into_iter().collect();
        let mut posting_lists = Vec::with_capacity(query_terms.len());
        for term in &query_terms {
            match self.feed_indexes_by_term.get(term) {
                Some(posting_list) => posting_lists.push(posting_list),
                None => return Ok(Vec::new()),
            }
        }
        posting_lists.sort_by_key(|posting_list| posting_list.len());
        let Some((shortest, others)) = posting_lists.split_first() else {
            return Ok(Vec::new());
        };
        Ok(shortest
            .iter()
            .filter(|feed_index| {
                others
                    .iter()
                    .all(|posting_list| posting_list.binary_search(feed_index).is_ok())
            })
            .map(|&feed_index| self.feeds[feed_index].clone())
            .collect())
    }

    async fn find_feed_by_source_url(
        &self,
        source_url: &str,
    ) -> Result<Option<FeedRecord>, SnapshotError> {
        Ok(self
            .feed_index_by_normalized_source_url
            .get(&normalize_source_url_or_error(source_url)?)
            .map(|&feed_index| self.feeds[feed_index].clone()))
    }
}
