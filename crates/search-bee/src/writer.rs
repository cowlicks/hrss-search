use std::collections::{BTreeMap, HashMap};

use compact_encoding::CompactEncoding;
use hyperbee::Hyperbee;
use hypercore::Hypercore;
use search_core::{
    FeedId, FeedRecord, FeedValidationError, SearchIndexWriter, TERM_NORMALIZER_VERSION,
    normalize_source_url,
};

use crate::{
    BeeIndexError,
    keys::{
        DocId, NEXT_DOC_ID_KEY, NORMALIZER_KEY, doc_id_key, feed_key, get_doc_id, get_feed,
        get_posting_list, get_value, source_key, term_key,
    },
};

/// Writes the index as an inverted index in a Hyperbee on a core the curator owns.
#[derive(Debug)]
pub struct BeeIndexWriter {
    bee: Hyperbee,
}

impl BeeIndexWriter {
    /// Opens a writer on `hypercore`. A new index records our term normalizer; an existing one
    /// must use it.
    pub async fn open(hypercore: Hypercore) -> Result<Self, BeeIndexError> {
        let is_new_index = hypercore.info().length == 0;
        let bee = Hyperbee::from_hypercore(hypercore)?;
        if is_new_index {
            bee.put(NORMALIZER_KEY, Some(TERM_NORMALIZER_VERSION.as_bytes()))
                .await?;
        } else {
            let index_normalizer = get_value(&bee, NORMALIZER_KEY).await?.unwrap_or_default();
            if index_normalizer != TERM_NORMALIZER_VERSION.as_bytes() {
                return Err(BeeIndexError::NormalizerMismatch {
                    index_normalizer: String::from_utf8_lossy(&index_normalizer).into_owned(),
                });
            }
        }
        Ok(Self { bee })
    }

    /// Checks the batch against itself and the index, without writing. Returns each feed's
    /// normalized source URL.
    async fn validate(
        &self,
        feeds_by_id: &BTreeMap<FeedId, &FeedRecord>,
    ) -> Result<BTreeMap<FeedId, String>, BeeIndexError> {
        let mut normalized_source_urls = BTreeMap::new();
        let mut feed_id_by_normalized_source_url = HashMap::new();
        for (feed_id, feed) in feeds_by_id {
            let normalized_source_url = normalize_source_url(&feed.source_url)?;
            if let Some(existing_feed_id) =
                feed_id_by_normalized_source_url.insert(normalized_source_url.clone(), *feed_id)
            {
                return Err(duplicate_source_url(feed, existing_feed_id));
            }
            normalized_source_urls.insert(*feed_id, normalized_source_url);
        }
        for (normalized_source_url, feed_id) in &feed_id_by_normalized_source_url {
            let Some(doc_id) = get_doc_id(&self.bee, &source_key(normalized_source_url)).await?
            else {
                continue;
            };
            let existing_feed_id = get_feed(&self.bee, doc_id).await?.feed_id;
            if existing_feed_id != *feed_id {
                return Err(duplicate_source_url(feeds_by_id[feed_id], existing_feed_id));
            }
        }
        Ok(normalized_source_urls)
    }
}

fn duplicate_source_url(feed: &FeedRecord, existing_feed_id: FeedId) -> BeeIndexError {
    FeedValidationError::DuplicateSourceUrl {
        source_url: feed.source_url.clone(),
        existing_feed_id,
        new_feed_id: feed.feed_id,
    }
    .into()
}

/// The posting list for `term`, loaded from the index the first time it is changed.
async fn posting_list_to_change<'a>(
    bee: &Hyperbee,
    changed_posting_lists: &'a mut BTreeMap<String, Vec<DocId>>,
    term: &str,
) -> Result<&'a mut Vec<DocId>, BeeIndexError> {
    if !changed_posting_lists.contains_key(term) {
        let posting_list = get_posting_list(bee, term).await?;
        changed_posting_lists.insert(term.to_owned(), posting_list);
    }
    Ok(changed_posting_lists
        .get_mut(term)
        .expect("inserted above if it was missing"))
}

impl SearchIndexWriter for BeeIndexWriter {
    type Error = BeeIndexError;

    /// Validates the whole batch first, so an invalid or duplicate source URL writes nothing.
    /// A feed id given twice keeps its last record. Moving a source URL from one feed to another
    /// in a single batch is refused as a duplicate.
    ///
    /// Changed posting lists are gathered first, so each changed term costs one `put`. Writes
    /// are not atomic: `hyperbee` has no batch, so a failure part way leaves some written.
    async fn upsert_feeds(&mut self, feeds: &[FeedRecord]) -> Result<(), BeeIndexError> {
        let feeds_by_id: BTreeMap<FeedId, &FeedRecord> =
            feeds.iter().map(|feed| (feed.feed_id, feed)).collect();
        let normalized_source_urls = self.validate(&feeds_by_id).await?;

        let first_new_doc_id = get_doc_id(&self.bee, NEXT_DOC_ID_KEY).await?.unwrap_or(0);
        let mut next_doc_id = first_new_doc_id;
        let mut changed_posting_lists: BTreeMap<String, Vec<DocId>> = BTreeMap::new();
        let mut values_to_put: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut keys_to_delete: Vec<Vec<u8>> = Vec::new();
        for (feed_id, feed) in &feeds_by_id {
            let normalized_source_url = &normalized_source_urls[feed_id];
            let (doc_id, previous_record) = match get_doc_id(&self.bee, &doc_id_key(feed_id))
                .await?
            {
                Some(doc_id) => (doc_id, Some(get_feed(&self.bee, doc_id).await?)),
                None => {
                    let doc_id = next_doc_id;
                    next_doc_id = next_doc_id
                        .checked_add(1)
                        .ok_or_else(|| BeeIndexError::Corrupt("ran out of doc ids".to_owned()))?;
                    values_to_put.push((doc_id_key(feed_id), doc_id.to_encoded_bytes()?.into()));
                    (doc_id, None)
                }
            };

            let previous_terms = previous_record
                .as_ref()
                .map(FeedRecord::indexed_terms)
                .unwrap_or_default();
            let new_terms = feed.indexed_terms();
            for term in previous_terms.difference(&new_terms) {
                let posting_list =
                    posting_list_to_change(&self.bee, &mut changed_posting_lists, term).await?;
                if let Ok(position) = posting_list.binary_search(&doc_id) {
                    posting_list.remove(position);
                }
            }
            for term in new_terms.difference(&previous_terms) {
                let posting_list =
                    posting_list_to_change(&self.bee, &mut changed_posting_lists, term).await?;
                if let Err(position) = posting_list.binary_search(&doc_id) {
                    posting_list.insert(position, doc_id);
                }
            }

            if let Some(previous_record) = &previous_record {
                let previous_source_url = normalize_source_url(&previous_record.source_url)?;
                if previous_source_url != *normalized_source_url {
                    keys_to_delete.push(source_key(&previous_source_url));
                }
            }
            values_to_put.push((feed_key(doc_id), feed.to_encoded_bytes()?.into()));
            values_to_put.push((
                source_key(normalized_source_url),
                doc_id.to_encoded_bytes()?.into(),
            ));
        }

        for (term, posting_list) in &changed_posting_lists {
            if posting_list.is_empty() {
                self.bee.del(&term_key(term)).await?;
            } else {
                self.bee
                    .put(&term_key(term), Some(&posting_list.to_encoded_bytes()?))
                    .await?;
            }
        }
        for key in &keys_to_delete {
            self.bee.del(key).await?;
        }
        for (key, value) in &values_to_put {
            self.bee.put(key, Some(value)).await?;
        }
        if next_doc_id != first_new_doc_id {
            self.bee
                .put(NEXT_DOC_ID_KEY, Some(&next_doc_id.to_encoded_bytes()?))
                .await?;
        }
        Ok(())
    }
}
