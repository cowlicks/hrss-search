use std::collections::{BTreeMap, BTreeSet};

use compact_encoding::CompactEncoding;
use hyperbee::Hyperbee;
use hypercore::Hypercore;
use search_core::{
    FeedId, FeedRecord, FeedValidationError, SearchIndexWriter, TERM_NORMALIZER_VERSION,
    feed_ids_by_normalized_source_url, normalize_source_url,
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
        let feed_id_by_normalized_source_url =
            feed_ids_by_normalized_source_url(feeds_by_id.values().copied())?;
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
        Ok(feed_id_by_normalized_source_url
            .into_iter()
            .map(|(normalized_source_url, feed_id)| (feed_id, normalized_source_url))
            .collect())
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

/// Changes gathered for one update and written in one Hyperbee batch. Posting lists are loaded the
/// first time a term changes and changed in memory, so each changed term costs one `put`.
#[derive(Debug, Default)]
struct PendingChanges {
    changed_posting_lists: BTreeMap<String, Vec<DocId>>,
    keys_to_delete: Vec<Vec<u8>>,
    values_to_put: Vec<(Vec<u8>, Vec<u8>)>,
}

impl PendingChanges {
    /// The posting list for `term`, loaded from the index the first time it is changed.
    async fn posting_list_to_change(
        &mut self,
        bee: &Hyperbee,
        term: &str,
    ) -> Result<&mut Vec<DocId>, BeeIndexError> {
        if !self.changed_posting_lists.contains_key(term) {
            let posting_list = get_posting_list(bee, term).await?;
            self.changed_posting_lists
                .insert(term.to_owned(), posting_list);
        }
        Ok(self
            .changed_posting_lists
            .get_mut(term)
            .expect("inserted above if it was missing"))
    }

    async fn add_to_posting_lists(
        &mut self,
        bee: &Hyperbee,
        terms: impl IntoIterator<Item = &String>,
        doc_id: DocId,
    ) -> Result<(), BeeIndexError> {
        for term in terms {
            let posting_list = self.posting_list_to_change(bee, term).await?;
            if let Err(position) = posting_list.binary_search(&doc_id) {
                posting_list.insert(position, doc_id);
            }
        }
        Ok(())
    }

    async fn remove_from_posting_lists(
        &mut self,
        bee: &Hyperbee,
        terms: impl IntoIterator<Item = &String>,
        doc_id: DocId,
    ) -> Result<(), BeeIndexError> {
        for term in terms {
            let posting_list = self.posting_list_to_change(bee, term).await?;
            if let Ok(position) = posting_list.binary_search(&doc_id) {
                posting_list.remove(position);
            }
        }
        Ok(())
    }

    /// Writes the changes in one batch, appended at once, so a failure writes nothing. Writes
    /// nothing if there are no changes.
    async fn write(self, bee: &Hyperbee) -> Result<(), BeeIndexError> {
        let mut batch = bee.batch();
        for (term, posting_list) in &self.changed_posting_lists {
            if posting_list.is_empty() {
                batch.del(&term_key(term)).await?;
            } else {
                batch
                    .put(&term_key(term), Some(&posting_list.to_encoded_bytes()?))
                    .await?;
            }
        }
        for key in &self.keys_to_delete {
            batch.del(key).await?;
        }
        for (key, value) in &self.values_to_put {
            batch.put(key, Some(value)).await?;
        }
        batch.commit().await?;
        Ok(())
    }
}

impl SearchIndexWriter for BeeIndexWriter {
    type Error = BeeIndexError;

    /// Validates the whole batch first, so an invalid or duplicate source URL writes nothing.
    /// A feed id given twice keeps its last record. Moving a source URL from one feed to another
    /// in a single batch is refused as a duplicate.
    ///
    /// Every write goes in one Hyperbee batch, appended at once, so a failure writes nothing.
    async fn upsert_feeds(&mut self, feeds: &[FeedRecord]) -> Result<(), BeeIndexError> {
        let feeds_by_id: BTreeMap<FeedId, &FeedRecord> =
            feeds.iter().map(|feed| (feed.feed_id, feed)).collect();
        let normalized_source_urls = self.validate(&feeds_by_id).await?;

        let first_new_doc_id = get_doc_id(&self.bee, NEXT_DOC_ID_KEY).await?.unwrap_or(0);
        let mut next_doc_id = first_new_doc_id;
        let mut changes = PendingChanges::default();
        for (feed_id, feed) in &feeds_by_id {
            let normalized_source_url = &normalized_source_urls[feed_id];
            let (doc_id, previous_record) =
                match get_doc_id(&self.bee, &doc_id_key(feed_id)).await? {
                    Some(doc_id) => (doc_id, Some(get_feed(&self.bee, doc_id).await?)),
                    None => {
                        let doc_id = next_doc_id;
                        next_doc_id = next_doc_id.checked_add(1).ok_or_else(|| {
                            BeeIndexError::Corrupt("ran out of doc ids".to_owned())
                        })?;
                        changes
                            .values_to_put
                            .push((doc_id_key(feed_id), doc_id.to_encoded_bytes()?.into()));
                        (doc_id, None)
                    }
                };
            if previous_record.as_ref() == Some(*feed) {
                continue;
            }

            let previous_terms = previous_record
                .as_ref()
                .map(FeedRecord::indexed_terms)
                .unwrap_or_default();
            let new_terms = feed.indexed_terms();
            changes
                .remove_from_posting_lists(&self.bee, previous_terms.difference(&new_terms), doc_id)
                .await?;
            changes
                .add_to_posting_lists(&self.bee, new_terms.difference(&previous_terms), doc_id)
                .await?;

            if let Some(previous_record) = &previous_record {
                let previous_source_url = normalize_source_url(&previous_record.source_url)?;
                if previous_source_url != *normalized_source_url {
                    changes
                        .keys_to_delete
                        .push(source_key(&previous_source_url));
                }
            }
            changes
                .values_to_put
                .push((feed_key(doc_id), feed.to_encoded_bytes()?.into()));
            changes.values_to_put.push((
                source_key(normalized_source_url),
                doc_id.to_encoded_bytes()?.into(),
            ));
        }
        if next_doc_id != first_new_doc_id {
            changes.values_to_put.push((
                NEXT_DOC_ID_KEY.to_vec(),
                next_doc_id.to_encoded_bytes()?.into(),
            ));
        }
        changes.write(&self.bee).await
    }

    /// Deletes each feed's keys and removes it from its terms' posting lists, in one Hyperbee
    /// batch. Doc ids are not reused.
    async fn remove_feeds(&mut self, feed_ids: &[FeedId]) -> Result<(), BeeIndexError> {
        let mut changes = PendingChanges::default();
        for feed_id in feed_ids.iter().collect::<BTreeSet<_>>() {
            let Some(doc_id) = get_doc_id(&self.bee, &doc_id_key(feed_id)).await? else {
                continue;
            };
            let record = get_feed(&self.bee, doc_id).await?;
            changes
                .remove_from_posting_lists(&self.bee, &record.indexed_terms(), doc_id)
                .await?;
            changes.keys_to_delete.extend([
                doc_id_key(feed_id),
                feed_key(doc_id),
                source_key(&normalize_source_url(&record.source_url)?),
            ]);
        }
        changes.write(&self.bee).await
    }
}
