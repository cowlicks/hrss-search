use std::collections::{BTreeMap, HashMap};

use hypercore::Hypercore;
use search_core::{FeedId, FeedRecord, SearchIndexWriter, feed_ids_by_normalized_source_url};

use crate::{
    SegmentIndexError,
    fetch::read_all_records,
    manifest::{LiveSegment, Manifest, read_manifest},
    segment::{DocId, encode_segment},
};

/// Most segments live at once. An update that would add one more merges every feed into a single
/// segment instead. Each query fetches blocks from every live segment, so this bounds its blocks.
pub const MAX_LIVE_SEGMENTS: usize = 8;

/// Writes the index as sorted segments to a Hypercore the curator owns.
///
/// Each update appends a delta segment holding only the feeds in it, then a new manifest. Keeps
/// every feed in memory, for validation and merging.
#[derive(Debug)]
pub struct SegmentIndexWriter {
    hypercore: Hypercore,
    feeds_by_id: BTreeMap<FeedId, FeedRecord>,
    /// The manifest in the core's last block. No segments if the core is empty.
    manifest: Manifest,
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
        let mut location_by_feed_id = HashMap::new();
        for (position, segment) in manifest.segments.iter().enumerate() {
            let records = read_all_records(&hypercore, &segment.directory).await?;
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
            location_by_feed_id,
        })
    }

    /// Rewrites every feed as one segment, then clears everything before it. Queries then fetch
    /// from one segment again, and replaced records stop taking space.
    ///
    /// [`upsert_feeds`](SearchIndexWriter::upsert_feeds) does this itself when there would be
    /// more than [`MAX_LIVE_SEGMENTS`].
    pub async fn merge_segments(&mut self) -> Result<(), SegmentIndexError> {
        let feed_ids_by_url = feed_ids_by_normalized_source_url(self.feeds_by_id.values())?;
        self.write_single_segment(self.feeds_by_id.clone(), &feed_ids_by_url)
            .await
    }

    async fn write_single_segment(
        &mut self,
        feeds_by_id: BTreeMap<FeedId, FeedRecord>,
        feed_ids_by_url: &BTreeMap<String, FeedId>,
    ) -> Result<(), SegmentIndexError> {
        let first_block = self.hypercore.info().length;
        let segment = encode_segment(first_block, &feeds_by_id, feed_ids_by_url)?;
        let manifest = Manifest {
            segments: vec![LiveSegment {
                directory: segment.directory,
                replaced_doc_ids: Vec::new(),
            }],
        };
        self.append_with_manifest(&segment.blocks, &manifest)
            .await?;
        if first_block > 0 {
            // Everything before the new segment: old segments and old manifests.
            self.hypercore.clear(0, first_block).await?;
        }
        self.location_by_feed_id = (0..)
            .zip(feeds_by_id.keys())
            .map(|(doc_id, &feed_id)| (feed_id, (0, doc_id)))
            .collect();
        self.feeds_by_id = feeds_by_id;
        self.manifest = manifest;
        Ok(())
    }

    /// Appends a segment's blocks and its manifest in one batch, so the core never ends without
    /// a manifest.
    async fn append_with_manifest(
        &self,
        segment_blocks: &[Vec<u8>],
        manifest: &Manifest,
    ) -> Result<(), SegmentIndexError> {
        let encoded_manifest = manifest.encode()?;
        let mut blocks: Vec<&[u8]> = segment_blocks.iter().map(Vec::as_slice).collect();
        blocks.push(&encoded_manifest);
        self.hypercore.append_batch(&blocks).await?;
        Ok(())
    }
}

impl SearchIndexWriter for SegmentIndexWriter {
    type Error = SegmentIndexError;

    /// Appends a delta segment with the feeds in the batch, and a manifest marking their older
    /// records replaced; or, if that would make more than [`MAX_LIVE_SEGMENTS`], merges every
    /// feed into one segment. An empty batch writes nothing.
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
        if self.manifest.segments.len() >= MAX_LIVE_SEGMENTS {
            return self
                .write_single_segment(updated_feeds_by_id, &feed_ids_by_url)
                .await;
        }

        let batch_feed_ids_by_url: BTreeMap<String, FeedId> = feed_ids_by_url
            .into_iter()
            .filter(|(_, feed_id)| batch.contains_key(feed_id))
            .collect();
        let delta = encode_segment(self.hypercore.info().length, &batch, &batch_feed_ids_by_url)?;
        let mut manifest = self.manifest.clone();
        for feed_id in batch.keys() {
            if let Some(&(position, doc_id)) = self.location_by_feed_id.get(feed_id) {
                let replaced_doc_ids = &mut manifest.segments[position].replaced_doc_ids;
                let insert_at = replaced_doc_ids.partition_point(|&replaced| replaced < doc_id);
                replaced_doc_ids.insert(insert_at, doc_id);
            }
        }
        let delta_position = manifest.segments.len();
        manifest.segments.push(LiveSegment {
            directory: delta.directory,
            replaced_doc_ids: Vec::new(),
        });
        let previous_manifest_block = self.hypercore.info().length.checked_sub(1);
        self.append_with_manifest(&delta.blocks, &manifest).await?;
        if let Some(previous_manifest_block) = previous_manifest_block {
            self.hypercore
                .clear(previous_manifest_block, previous_manifest_block + 1)
                .await?;
        }

        for (doc_id, &feed_id) in (0..).zip(batch.keys()) {
            self.location_by_feed_id
                .insert(feed_id, (delta_position, doc_id));
        }
        self.feeds_by_id = updated_feeds_by_id;
        self.manifest = manifest;
        Ok(())
    }
}
