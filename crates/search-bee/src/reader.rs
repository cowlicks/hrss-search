use futures::{StreamExt, TryStreamExt, future::try_join_all, stream};
use hyperbee::Hyperbee;
use hypercore::Hypercore;
use search_core::{
    FeedRecord, SearchIndexReader, TERM_NORMALIZER_VERSION, normalize_source_url, normalize_terms,
};

use crate::{
    BeeIndexError,
    keys::{DocId, NORMALIZER_KEY, get_doc_id, get_feed, get_posting_list, get_value, source_key},
};

/// Most feed records fetched at once for one query's results. Each fetch waits on at most one
/// block at a time, and `hypercore` loses `get`s past 32 waiting at once (see `TODO.md`).
const MAX_FEEDS_FETCHED_AT_ONCE: usize = 16;

/// Answers queries by reading only the parts of the tree each query needs.
#[derive(Debug)]
pub struct BeeIndexReader {
    bee: Hyperbee,
}

impl BeeIndexReader {
    /// Opens a reader on `hypercore`, and checks the index uses our term normalizer.
    ///
    /// Reads the core at whatever length it knows, now and for each later query, so a replica
    /// sees updates once it learns a new length. Blocks not stored locally are waited for, so
    /// replication must be driven meanwhile.
    pub async fn open(hypercore: &Hypercore) -> Result<Self, BeeIndexError> {
        if hypercore.info().length == 0 {
            return Err(BeeIndexError::EmptyIndex);
        }
        let bee = Hyperbee::from_hypercore(hypercore.clone())?;
        let index_normalizer = get_value(&bee, NORMALIZER_KEY)
            .await?
            .ok_or_else(|| BeeIndexError::Corrupt("no normalizer recorded".to_owned()))?;
        if index_normalizer != TERM_NORMALIZER_VERSION.as_bytes() {
            return Err(BeeIndexError::NormalizerMismatch {
                index_normalizer: String::from_utf8_lossy(&index_normalizer).into_owned(),
            });
        }
        Ok(Self { bee })
    }
}

impl SearchIndexReader for BeeIndexReader {
    type Error = BeeIndexError;

    /// Fetches every query term's posting list at once, intersects them, then fetches the
    /// first `max_results` matching feeds a few at a time. Matches come in the order feeds were
    /// first added. A query with no terms matches nothing.
    async fn find_feeds_matching_all_terms(
        &self,
        query_text: &str,
        max_results: usize,
    ) -> Result<Vec<FeedRecord>, BeeIndexError> {
        let mut query_terms = normalize_terms(query_text);
        query_terms.sort();
        query_terms.dedup();
        if query_terms.is_empty() {
            return Ok(Vec::new());
        }
        let mut posting_lists = try_join_all(
            query_terms
                .iter()
                .map(|term| get_posting_list(&self.bee, term)),
        )
        .await?;
        posting_lists.sort_by_key(Vec::len);
        let (shortest, others) = posting_lists
            .split_first()
            .expect("there is at least one query term");
        let matching_doc_ids: Vec<DocId> = shortest
            .iter()
            .copied()
            .filter(|doc_id| {
                others
                    .iter()
                    .all(|posting_list| posting_list.binary_search(doc_id).is_ok())
            })
            .take(max_results)
            .collect();
        stream::iter(matching_doc_ids)
            .map(|doc_id| get_feed(&self.bee, doc_id))
            .buffered(MAX_FEEDS_FETCHED_AT_ONCE)
            .try_collect()
            .await
    }

    async fn find_feed_by_source_url(
        &self,
        source_url: &str,
    ) -> Result<Option<FeedRecord>, BeeIndexError> {
        let key = source_key(&normalize_source_url(source_url)?);
        match get_doc_id(&self.bee, &key).await? {
            Some(doc_id) => Ok(Some(get_feed(&self.bee, doc_id).await?)),
            None => Ok(None),
        }
    }
}
