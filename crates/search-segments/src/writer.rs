use std::collections::{BTreeMap, HashMap};

use hypercore::Hypercore;
use search_core::{FeedId, FeedRecord, SearchIndexWriter, feed_ids_by_normalized_source_url};

use crate::{
    SegmentIndexError,
    fetch::read_all_records,
    manifest::{LiveSegment, Manifest, read_manifest},
    segment::{DocId, encode_segment},
};

/// How much bigger than the feeds being merged an older segment may be and still join the merge.
///
/// An update merges its feeds with the newest segments, oldest-ward, while the next segment holds
/// at most this many times the live feeds gathered so far. Segment sizes then grow about this
/// fast from newest to oldest, so there are about log base `MERGE_SIZE_RATIO` of the feed count
/// segments, and a feed is rewritten about once per size tier, not on every merge.
pub const MERGE_SIZE_RATIO: usize = 8;

/// Writes the index as sorted segments to a Hypercore the curator owns.
///
/// Each update appends one segment, merging into it the newest segments that are not much bigger
/// than the update (see [`MERGE_SIZE_RATIO`]), then a new manifest. Keeps every feed in memory,
/// for validation and merging.
#[derive(Debug)]
pub struct SegmentIndexWriter {
    hypercore: Hypercore,
    feeds_by_id: BTreeMap<FeedId, FeedRecord>,
    /// The manifest in the core's last block. No segments if the core is empty.
    pub(crate) manifest: Manifest,
    /// For each segment in `manifest.segments`, its records not replaced by newer segments.
    live_feed_counts: Vec<usize>,
    /// Where each feed's current record is: its segment's position in `manifest.segments`, and
    /// its doc id there.
    location_by_feed_id: HashMap<FeedId, (usize, DocId)>,
}

impl SegmentIndexWriter {
    /// Opens a writer on `hypercore`, loading the feeds of the segments already in it, if any.
    /// Fails if they were built with another term normalizer.
    pub async fn open(hypercore: Hypercore) -> Result<Self, SegmentIndexError> {
        let manifest = match read_manifest(&hypercore).await {
            Ok(manifest) => manifest,
            Err(SegmentIndexError::EmptyCore) => Manifest::default(),
            Err(error) => return Err(error),
        };
        let mut feeds_by_id = BTreeMap::new();
        let mut live_feed_counts = Vec::new();
        let mut location_by_feed_id = HashMap::new();
        for (position, segment) in manifest.segments.iter().enumerate() {
            let records = read_all_records(&hypercore, &segment.directory).await?;
            live_feed_counts.push(records.len() - segment.replaced_doc_ids.len());
            for (doc_id, record) in (0..).zip(records) {
                if !segment.is_replaced(doc_id) {
                    location_by_feed_id.insert(record.feed_id, (position, doc_id));
                    feeds_by_id.insert(record.feed_id, record);
                }
            }
        }
        Ok(Self {
            hypercore,
            feeds_by_id,
            manifest,
            live_feed_counts,
            location_by_feed_id,
        })
    }

    /// Rewrites every feed as one segment, then clears everything before it. Queries then fetch
    /// from one segment, and replaced records stop taking space.
    ///
    /// [`upsert_feeds`](SearchIndexWriter::upsert_feeds) merges segments itself as they pile up;
    /// this is for compacting on request.
    pub async fn merge_segments(&mut self) -> Result<(), SegmentIndexError> {
        let feed_ids_by_url = feed_ids_by_normalized_source_url(self.feeds_by_id.values())?;
        self.write_segment(
            &BTreeMap::new(),
            0,
            self.feeds_by_id.clone(),
            &feed_ids_by_url,
        )
        .await
    }

    /// Position of the oldest segment to merge with a batch of `batch_feed_count` feeds: the
    /// newest segments, while each holds at most [`MERGE_SIZE_RATIO`] times the feeds gathered
    /// so far. The segment count means none.
    fn first_segment_to_merge(&self, batch_feed_count: usize) -> usize {
        let mut gathered_feed_count = batch_feed_count;
        let mut first_merged = self.live_feed_counts.len();
        for (position, &live_feed_count) in self.live_feed_counts.iter().enumerate().rev() {
            if live_feed_count > MERGE_SIZE_RATIO.saturating_mul(gathered_feed_count) {
                break;
            }
            gathered_feed_count += live_feed_count;
            first_merged = position;
        }
        first_merged
    }

    /// Appends one segment holding `batch` and every live feed of the segments from position
    /// `first_merged` on, then a manifest listing the segments before it and the new one. Clears
    /// the merged segments and the previous manifest.
    ///
    /// `updated_feeds_by_id` and `feed_ids_by_url` are every feed once the batch is written, as
    /// validated.
    async fn write_segment(
        &mut self,
        batch: &BTreeMap<FeedId, FeedRecord>,
        first_merged: usize,
        updated_feeds_by_id: BTreeMap<FeedId, FeedRecord>,
        feed_ids_by_url: &BTreeMap<String, FeedId>,
    ) -> Result<(), SegmentIndexError> {
        let is_in_new_segment = |feed_id: &FeedId| {
            batch.contains_key(feed_id)
                || self
                    .location_by_feed_id
                    .get(feed_id)
                    .is_some_and(|&(position, _)| position >= first_merged)
        };
        let segment_feeds: BTreeMap<FeedId, FeedRecord> = updated_feeds_by_id
            .iter()
            .filter(|(feed_id, _)| is_in_new_segment(feed_id))
            .map(|(feed_id, feed)| (*feed_id, feed.clone()))
            .collect();
        let segment_feed_ids_by_url: BTreeMap<String, FeedId> = feed_ids_by_url
            .iter()
            .filter(|(_, feed_id)| segment_feeds.contains_key(*feed_id))
            .map(|(url, feed_id)| (url.clone(), *feed_id))
            .collect();
        let first_block = self.hypercore.info().length;
        let segment = encode_segment(first_block, &segment_feeds, &segment_feed_ids_by_url)?;

        let mut manifest = Manifest {
            segments: self.manifest.segments[..first_merged].to_vec(),
        };
        let mut live_feed_counts = self.live_feed_counts[..first_merged].to_vec();
        for feed_id in batch.keys() {
            if let Some(&(position, doc_id)) = self.location_by_feed_id.get(feed_id)
                && position < first_merged
            {
                let replaced_doc_ids = &mut manifest.segments[position].replaced_doc_ids;
                let insert_at = replaced_doc_ids.partition_point(|&replaced| replaced < doc_id);
                replaced_doc_ids.insert(insert_at, doc_id);
                live_feed_counts[position] -= 1;
            }
        }
        manifest.segments.push(LiveSegment {
            directory: segment.directory,
            replaced_doc_ids: Vec::new(),
        });
        live_feed_counts.push(segment_feeds.len());

        let encoded_manifest = manifest.encode()?;
        let mut blocks: Vec<&[u8]> = segment.blocks.iter().map(Vec::as_slice).collect();
        // One batch, so the core never ends without a manifest.
        blocks.push(&encoded_manifest);
        self.hypercore.append_batch(&blocks).await?;
        if first_block > 0 {
            // The merged segments and every manifest since they were written, or, if none were
            // merged, the previous manifest.
            let first_cleared = self
                .manifest
                .segments
                .get(first_merged)
                .map_or(first_block - 1, |merged| merged.directory.first_block);
            self.hypercore.clear(first_cleared, first_block).await?;
        }

        for (doc_id, &feed_id) in (0..).zip(segment_feeds.keys()) {
            self.location_by_feed_id
                .insert(feed_id, (first_merged, doc_id));
        }
        self.feeds_by_id = updated_feeds_by_id;
        self.manifest = manifest;
        self.live_feed_counts = live_feed_counts;
        Ok(())
    }
}

impl SearchIndexWriter for SegmentIndexWriter {
    type Error = SegmentIndexError;

    /// Appends a segment with the feeds in the batch, merged with the newest segments that are
    /// not much bigger (see [`MERGE_SIZE_RATIO`]), and a manifest marking the batch's older
    /// records replaced. An empty batch writes nothing.
    ///
    /// Fails without writing anything if any feed's source URL is invalid, or if two feeds would
    /// share a source URL.
    async fn upsert_feeds(&mut self, feeds: &[FeedRecord]) -> Result<(), SegmentIndexError> {
        let batch: BTreeMap<FeedId, FeedRecord> = feeds
            .iter()
            .map(|feed| (feed.feed_id, feed.clone()))
            .collect();
        if batch.is_empty() {
            return Ok(());
        }
        let mut updated_feeds_by_id = self.feeds_by_id.clone();
        updated_feeds_by_id.extend(batch.clone());
        let feed_ids_by_url = feed_ids_by_normalized_source_url(updated_feeds_by_id.values())?;
        let first_merged = self.first_segment_to_merge(batch.len());
        self.write_segment(&batch, first_merged, updated_feeds_by_id, &feed_ids_by_url)
            .await
    }
}
