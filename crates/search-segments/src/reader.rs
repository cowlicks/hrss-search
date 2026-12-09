use std::collections::BTreeSet;

use hypercore::Hypercore;
use search_core::{
    FeedId, FeedRecord, SearchIndexReader, intersect_sorted_posting_lists, normalize_source_url,
    normalize_terms,
};

use crate::{
    SegmentIndexError,
    fetch::get_blocks,
    manifest::{Manifest, read_manifest},
    segment::{DocId, find_posting_list, find_record, find_record_by_feed_id, find_source_doc_id},
};

/// Answers queries by fetching only the blocks that hold the query's keys, from every live
/// segment at once.
///
/// Reads the segments the manifest listed when the reader opened or last refreshed. Call
/// [`refresh`](SearchIndexReader::refresh) when the core grows: the writer clears merged
/// segments, so a reader on an old manifest may wait for blocks no peer has any more.
#[derive(Debug)]
pub struct SegmentIndexReader {
    hypercore: Hypercore,
    pub(crate) manifest: Manifest,
    /// The core's length when the manifest was read.
    manifest_length: u64,
}

/// A record's place: its segment's position in the manifest, and its doc id there.
type RecordLocation = (usize, DocId);

impl SegmentIndexReader {
    /// Opens a reader on the latest manifest in `hypercore`: fetches only its last block.
    ///
    /// Uses the core's length as it is now: on a replica, it must already know the length it
    /// should read. Blocks not stored locally are waited for, so replication must be driven
    /// meanwhile.
    pub async fn open(hypercore: &Hypercore) -> Result<Self, SegmentIndexError> {
        let manifest_length = hypercore.info().length;
        Ok(Self {
            manifest: read_manifest(hypercore).await?,
            hypercore: hypercore.clone(),
            manifest_length,
        })
    }

    /// The records at `locations`, in the same order. Fetches each record block once.
    async fn get_records(
        &self,
        locations: &[RecordLocation],
    ) -> Result<Vec<FeedRecord>, SegmentIndexError> {
        let record_blocks = locations
            .iter()
            .map(|&(position, doc_id)| {
                let (block_index, first_doc_id) = self.manifest.segments[position]
                    .directory
                    .record_block_for(doc_id)
                    .ok_or_else(|| {
                        SegmentIndexError::Corrupt(format!(
                            "doc id {doc_id} of segment {position} has no record block"
                        ))
                    })?;
                Ok((doc_id, block_index, first_doc_id))
            })
            .collect::<Result<Vec<_>, SegmentIndexError>>()?;
        let blocks = get_blocks(
            &self.hypercore,
            record_blocks
                .iter()
                .map(|&(_, block_index, _)| block_index)
                .collect(),
        )
        .await?;
        record_blocks
            .into_iter()
            .map(|(doc_id, block_index, first_doc_id)| {
                find_record(&blocks[&block_index], first_doc_id, doc_id)
            })
            .collect()
    }
}

impl SearchIndexReader for SegmentIndexReader {
    type Error = SegmentIndexError;

    /// Fetches the posting block of every query term in every segment at once, intersects each
    /// segment's posting lists, skipping replaced records, then fetches the record blocks of the
    /// first `max_results` matches at once. Matches come newest segment first, in feed id order
    /// within a segment. A query with no terms matches nothing.
    async fn find_feeds_matching_all_terms(
        &self,
        query_text: &str,
        max_results: usize,
    ) -> Result<Vec<FeedRecord>, SegmentIndexError> {
        let query_terms: BTreeSet<String> = normalize_terms(query_text).into_iter().collect();
        if query_terms.is_empty() {
            return Ok(Vec::new());
        }
        // For each segment, newest first, the posting block that would hold each term. A segment
        // is left out if a term sorts before all of its terms.
        let posting_blocks_by_segment: Vec<(usize, Vec<(&String, u64)>)> = self
            .manifest
            .segments
            .iter()
            .enumerate()
            .rev()
            .filter_map(|(position, segment)| {
                let term_blocks = query_terms
                    .iter()
                    .map(|term| {
                        let block_index = segment.directory.posting_block_for(term)?;
                        Some((term, block_index))
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some((position, term_blocks))
            })
            .collect();
        let posting_blocks = get_blocks(
            &self.hypercore,
            posting_blocks_by_segment
                .iter()
                .flat_map(|(_, term_blocks)| term_blocks.iter().map(|&(_, block)| block))
                .collect(),
        )
        .await?;

        let mut matches: Vec<RecordLocation> = Vec::new();
        'segments: for (position, term_blocks) in posting_blocks_by_segment {
            let remaining_results = max_results - matches.len();
            if remaining_results == 0 {
                break;
            }
            let mut posting_lists = Vec::with_capacity(term_blocks.len());
            for (term, block_index) in term_blocks {
                match find_posting_list(&posting_blocks[&block_index], term)? {
                    Some(posting_list) => posting_lists.push(posting_list),
                    None => continue 'segments,
                }
            }
            let segment = &self.manifest.segments[position];
            // At most every replaced doc id is skipped, so ask for that many more.
            let candidates = intersect_sorted_posting_lists(
                posting_lists.iter().map(Vec::as_slice).collect(),
                remaining_results.saturating_add(segment.replaced_doc_ids.len()),
            );
            matches.extend(
                candidates
                    .into_iter()
                    .filter(|&doc_id| !segment.is_replaced(doc_id))
                    .take(remaining_results)
                    .map(|doc_id| (position, doc_id)),
            );
        }
        self.get_records(&matches).await
    }

    /// Fetches the source block that would hold the URL in every segment at once, then the
    /// record block of the newest match that is not replaced.
    async fn find_feed_by_source_url(
        &self,
        source_url: &str,
    ) -> Result<Option<FeedRecord>, SegmentIndexError> {
        let normalized_source_url = normalize_source_url(source_url)?;
        let source_block_by_segment: Vec<(usize, u64)> = self
            .manifest
            .segments
            .iter()
            .enumerate()
            .rev()
            .filter_map(|(position, segment)| {
                let block_index = segment.directory.source_block_for(&normalized_source_url)?;
                Some((position, block_index))
            })
            .collect();
        let source_blocks = get_blocks(
            &self.hypercore,
            source_block_by_segment
                .iter()
                .map(|&(_, block_index)| block_index)
                .collect(),
        )
        .await?;
        for (position, block_index) in source_block_by_segment {
            let Some(doc_id) =
                find_source_doc_id(&source_blocks[&block_index], &normalized_source_url)?
            else {
                continue;
            };
            if !self.manifest.segments[position].is_replaced(doc_id) {
                return Ok(self.get_records(&[(position, doc_id)]).await?.pop());
            }
        }
        Ok(None)
    }

    /// Fetches the newest manifest if the core's length changed: one block. Blocks already
    /// fetched from segments that are still live stay cached.
    async fn refresh(&mut self) -> Result<(), SegmentIndexError> {
        let length = self.hypercore.info().length;
        if length != self.manifest_length {
            self.manifest = read_manifest(&self.hypercore).await?;
            self.manifest_length = length;
        }
        Ok(())
    }

    /// Fetches the record block that would hold the feed in every segment at once, and returns
    /// the newest record that is not replaced: one round trip.
    async fn find_feed_by_id(
        &self,
        feed_id: &FeedId,
    ) -> Result<Option<FeedRecord>, SegmentIndexError> {
        let record_block_by_segment: Vec<(usize, u64, DocId)> = self
            .manifest
            .segments
            .iter()
            .enumerate()
            .rev()
            .filter_map(|(position, segment)| {
                let (block_index, first_doc_id) =
                    segment.directory.record_block_for_feed_id(feed_id)?;
                Some((position, block_index, first_doc_id))
            })
            .collect();
        let record_blocks = get_blocks(
            &self.hypercore,
            record_block_by_segment
                .iter()
                .map(|&(_, block_index, _)| block_index)
                .collect(),
        )
        .await?;
        for (position, block_index, first_doc_id) in record_block_by_segment {
            let Some((doc_id, record)) =
                find_record_by_feed_id(&record_blocks[&block_index], first_doc_id, feed_id)?
            else {
                continue;
            };
            if !self.manifest.segments[position].is_replaced(doc_id) {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }
}
