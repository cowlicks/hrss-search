use std::collections::{BTreeSet, HashMap};

use hypercore::Hypercore;
use search_core::{
    FeedId, FeedRecord, SearchIndexReader, intersect_sorted_posting_lists, normalize_source_url,
    normalize_terms,
};

use crate::{SnapshotError, format::read_latest_snapshot};

/// Searches a snapshot downloaded in full when the reader is loaded.
///
/// Queries are answered from memory. [`refresh`](SearchIndexReader::refresh) downloads a newer
/// snapshot once the core has one.
#[derive(Debug)]
pub struct SnapshotIndexReader {
    hypercore: Hypercore,
    /// The core's length when the snapshot was read.
    loaded_length: u64,
    feeds: Vec<FeedRecord>,
    /// Indexes into `feeds`, sorted, for each term in a feed's title, description or tags.
    feed_indexes_by_term: HashMap<String, Vec<usize>>,
    feed_index_by_normalized_source_url: HashMap<String, usize>,
    feed_index_by_id: HashMap<FeedId, usize>,
}

impl SnapshotIndexReader {
    /// Downloads the latest snapshot in `hypercore` and indexes it.
    ///
    /// Uses the core's length as it is now: on a replica, it must already know the length it
    /// should read. Blocks not stored locally are waited for, so replication must be driven
    /// meanwhile.
    pub async fn load(hypercore: &Hypercore) -> Result<Self, SnapshotError> {
        let loaded_length = hypercore.info().length;
        let (_manifest, feeds) = read_latest_snapshot(hypercore).await?;
        let mut feed_indexes_by_term: HashMap<String, Vec<usize>> = HashMap::new();
        let mut feed_index_by_normalized_source_url = HashMap::new();
        let mut feed_index_by_id = HashMap::new();
        for (feed_index, feed) in feeds.iter().enumerate() {
            for term in feed.indexed_terms() {
                feed_indexes_by_term
                    .entry(term)
                    .or_default()
                    .push(feed_index);
            }
            feed_index_by_normalized_source_url
                .insert(normalize_source_url(&feed.source_url)?, feed_index);
            feed_index_by_id.insert(feed.feed_id, feed_index);
        }
        Ok(Self {
            hypercore: hypercore.clone(),
            loaded_length,
            feeds,
            feed_indexes_by_term,
            feed_index_by_normalized_source_url,
            feed_index_by_id,
        })
    }

    /// How many feeds the snapshot holds.
    pub fn feed_count(&self) -> usize {
        self.feeds.len()
    }
}

impl SearchIndexReader for SnapshotIndexReader {
    type Error = SnapshotError;

    /// A query with no terms matches nothing. Matches come in feed id order.
    async fn find_feeds_matching_all_terms(
        &self,
        query_text: &str,
        max_results: usize,
    ) -> Result<Vec<FeedRecord>, SnapshotError> {
        let query_terms: BTreeSet<String> = normalize_terms(query_text).into_iter().collect();
        let mut posting_lists = Vec::with_capacity(query_terms.len());
        for term in &query_terms {
            match self.feed_indexes_by_term.get(term) {
                Some(posting_list) => posting_lists.push(posting_list.as_slice()),
                None => return Ok(Vec::new()),
            }
        }
        Ok(intersect_sorted_posting_lists(posting_lists, max_results)
            .into_iter()
            .map(|feed_index| self.feeds[feed_index].clone())
            .collect())
    }

    async fn find_feed_by_source_url(
        &self,
        source_url: &str,
    ) -> Result<Option<FeedRecord>, SnapshotError> {
        Ok(self
            .feed_index_by_normalized_source_url
            .get(&normalize_source_url(source_url)?)
            .map(|&feed_index| self.feeds[feed_index].clone()))
    }

    async fn find_feed_by_id(&self, feed_id: &FeedId) -> Result<Option<FeedRecord>, SnapshotError> {
        Ok(self
            .feed_index_by_id
            .get(feed_id)
            .map(|&feed_index| self.feeds[feed_index].clone()))
    }

    /// Downloads and indexes the whole snapshot again if the core's length changed.
    async fn refresh(&mut self) -> Result<(), SnapshotError> {
        if self.hypercore.info().length != self.loaded_length {
            *self = Self::load(&self.hypercore).await?;
        }
        Ok(())
    }
}
