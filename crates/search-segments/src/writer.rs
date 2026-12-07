use std::collections::BTreeMap;

use hypercore::Hypercore;
use search_core::{FeedId, FeedRecord, SearchIndexWriter, feed_ids_by_normalized_source_url};

use crate::{
    SegmentIndexError,
    format::{SegmentDirectory, encode_segment, read_all_records, read_manifest},
};

/// Writes the index as one sorted segment to a Hypercore the curator owns.
///
/// Keeps every feed in memory and writes a whole new segment on each update; delta segments
/// are not built yet.
#[derive(Debug)]
pub struct SegmentIndexWriter {
    hypercore: Hypercore,
    feeds_by_id: BTreeMap<FeedId, FeedRecord>,
    /// The segment currently in the core, so the next update can clear it.
    current_segment: Option<SegmentDirectory>,
}

impl SegmentIndexWriter {
    /// Opens a writer on `hypercore`, loading the feeds of the segment already in it, if any.
    /// Fails if that segment was built with another term normalizer.
    pub async fn open(hypercore: Hypercore) -> Result<Self, SegmentIndexError> {
        let (feeds_by_id, current_segment) = match read_manifest(&hypercore).await {
            Ok(directory) => (
                read_all_records(&hypercore, &directory)
                    .await?
                    .into_iter()
                    .map(|feed| (feed.feed_id, feed))
                    .collect(),
                Some(directory),
            ),
            Err(SegmentIndexError::EmptyCore) => (BTreeMap::new(), None),
            Err(error) => return Err(error),
        };
        Ok(Self {
            hypercore,
            feeds_by_id,
            current_segment,
        })
    }
}

impl SearchIndexWriter for SegmentIndexWriter {
    type Error = SegmentIndexError;

    /// Fails without writing anything if any feed's source URL is invalid, or if two feeds would
    /// share a source URL.
    async fn upsert_feeds(&mut self, feeds: &[FeedRecord]) -> Result<(), SegmentIndexError> {
        let mut updated_feeds_by_id = self.feeds_by_id.clone();
        for feed in feeds {
            updated_feeds_by_id.insert(feed.feed_id, feed.clone());
        }
        let feed_ids_by_url = feed_ids_by_normalized_source_url(updated_feeds_by_id.values())?;
        let segment = encode_segment(
            self.hypercore.info().length,
            &updated_feeds_by_id,
            &feed_ids_by_url,
        )?;
        let manifest = segment.directory.encode_as_manifest()?;
        let mut blocks: Vec<&[u8]> = segment.blocks.iter().map(Vec::as_slice).collect();
        blocks.push(&manifest);
        // One batch, so the core never ends in segment blocks without their manifest.
        self.hypercore.append_batch(&blocks).await?;
        self.feeds_by_id = updated_feeds_by_id;

        if let Some(previous_segment) = self.current_segment.replace(segment.directory) {
            // Readers only need the latest segment. Clear the old one, manifest included.
            self.hypercore
                .clear(
                    previous_segment.first_block,
                    previous_segment.blocks().end + 1,
                )
                .await?;
        }
        Ok(())
    }
}
