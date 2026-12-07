use std::collections::BTreeSet;

use hypercore::Hypercore;
use search_core::{
    FeedRecord, SearchIndexReader, intersect_sorted_posting_lists, normalize_source_url,
    normalize_terms,
};

use crate::{
    SegmentIndexError,
    format::{
        DocId, SegmentDirectory, find_posting_list, find_record, find_source_doc_id, get_block,
        get_blocks, read_manifest,
    },
};

/// Answers queries by fetching only the blocks that hold the query's keys.
///
/// Reads the segment the manifest described when the reader was opened. To see a newer one,
/// open a new reader: the writer clears replaced segments, so their blocks may stop being
/// available from it.
#[derive(Debug)]
pub struct SegmentIndexReader {
    hypercore: Hypercore,
    pub(crate) directory: SegmentDirectory,
}

impl SegmentIndexReader {
    /// Opens a reader on the latest segment in `hypercore`: fetches only the manifest, its last
    /// block.
    ///
    /// Uses the core's length as it is now: on a replica, it must already know the length it
    /// should read. Blocks not stored locally are waited for, so replication must be driven
    /// meanwhile.
    pub async fn open(hypercore: &Hypercore) -> Result<Self, SegmentIndexError> {
        Ok(Self {
            directory: read_manifest(hypercore).await?,
            hypercore: hypercore.clone(),
        })
    }

    /// The records of `doc_ids`, in the same order. Fetches each record block they are in once.
    async fn get_records(&self, doc_ids: &[DocId]) -> Result<Vec<FeedRecord>, SegmentIndexError> {
        let record_locations = doc_ids
            .iter()
            .map(|&doc_id| {
                let (block_index, first_doc_id) =
                    self.directory.record_block_for(doc_id).ok_or_else(|| {
                        SegmentIndexError::Corrupt(format!("doc id {doc_id} has no record block"))
                    })?;
                Ok((doc_id, block_index, first_doc_id))
            })
            .collect::<Result<Vec<_>, SegmentIndexError>>()?;
        let record_blocks = get_blocks(
            &self.hypercore,
            record_locations
                .iter()
                .map(|&(_, block_index, _)| block_index)
                .collect(),
        )
        .await?;
        record_locations
            .into_iter()
            .map(|(doc_id, block_index, first_doc_id)| {
                find_record(&record_blocks[&block_index], first_doc_id, doc_id)
            })
            .collect()
    }
}

impl SearchIndexReader for SegmentIndexReader {
    type Error = SegmentIndexError;

    /// Fetches the posting block of every query term at once, intersects the posting lists,
    /// then fetches the record blocks of the first `max_results` matches at once. Matches come
    /// in feed id order. A query with no terms matches nothing.
    async fn find_feeds_matching_all_terms(
        &self,
        query_text: &str,
        max_results: usize,
    ) -> Result<Vec<FeedRecord>, SegmentIndexError> {
        let query_terms: BTreeSet<String> = normalize_terms(query_text).into_iter().collect();
        let mut posting_block_by_term = Vec::with_capacity(query_terms.len());
        for term in &query_terms {
            match self.directory.posting_block_for(term) {
                Some(block_index) => posting_block_by_term.push((term, block_index)),
                // Sorts before every term in the segment.
                None => return Ok(Vec::new()),
            }
        }
        let posting_blocks = get_blocks(
            &self.hypercore,
            posting_block_by_term
                .iter()
                .map(|&(_, block_index)| block_index)
                .collect(),
        )
        .await?;
        let mut posting_lists = Vec::with_capacity(posting_block_by_term.len());
        for (term, block_index) in posting_block_by_term {
            match find_posting_list(&posting_blocks[&block_index], term)? {
                Some(posting_list) => posting_lists.push(posting_list),
                None => return Ok(Vec::new()),
            }
        }
        let matching_doc_ids = intersect_sorted_posting_lists(
            posting_lists.iter().map(Vec::as_slice).collect(),
            max_results,
        );
        self.get_records(&matching_doc_ids).await
    }

    /// Fetches the source block that would hold the URL, then the feed's record block.
    async fn find_feed_by_source_url(
        &self,
        source_url: &str,
    ) -> Result<Option<FeedRecord>, SegmentIndexError> {
        let normalized_source_url = normalize_source_url(source_url)?;
        let Some(source_block) = self.directory.source_block_for(&normalized_source_url) else {
            return Ok(None);
        };
        let block = get_block(&self.hypercore, source_block).await?;
        let Some(doc_id) = find_source_doc_id(&block, &normalized_source_url)? else {
            return Ok(None);
        };
        Ok(self.get_records(&[doc_id]).await?.pop())
    }
}
