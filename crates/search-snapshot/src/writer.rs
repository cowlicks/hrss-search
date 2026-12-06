use std::collections::{BTreeMap, HashMap};

use hypercore::Hypercore;
use search_core::{
    FeedId, FeedRecord, FeedValidationError, SearchIndexWriter, normalize_source_url,
};

use crate::{
    SnapshotError,
    format::{DATA_BLOCK_SIZE, Manifest, encode_snapshot, read_latest_snapshot},
};

/// Writes the index as a whole-index snapshot to a Hypercore the curator owns.
///
/// Keeps every feed in memory and rewrites the whole snapshot on each update.
#[derive(Debug)]
pub struct SnapshotIndexWriter {
    hypercore: Hypercore,
    feeds_by_id: BTreeMap<FeedId, FeedRecord>,
    /// Where the snapshot currently in the core is, so the next update can clear it.
    current_manifest: Option<Manifest>,
}

impl SnapshotIndexWriter {
    /// Opens a writer on `hypercore`, loading the snapshot already in it, if any.
    pub async fn open(hypercore: Hypercore) -> Result<Self, SnapshotError> {
        let (feeds_by_id, current_manifest) = match read_latest_snapshot(&hypercore).await {
            Ok((manifest, feeds)) => (
                feeds.into_iter().map(|feed| (feed.feed_id, feed)).collect(),
                Some(manifest),
            ),
            Err(SnapshotError::EmptyCore) => (BTreeMap::new(), None),
            Err(error) => return Err(error),
        };
        Ok(Self {
            hypercore,
            feeds_by_id,
            current_manifest,
        })
    }

    async fn append_snapshot(&mut self) -> Result<(), SnapshotError> {
        let snapshot = encode_snapshot(self.feeds_by_id.values())?;
        let manifest = Manifest {
            first_data_block: self.hypercore.info().length,
            data_block_count: snapshot.chunks(DATA_BLOCK_SIZE).len() as u64,
        };
        let mut blocks: Vec<&[u8]> = snapshot.chunks(DATA_BLOCK_SIZE).collect();
        let encoded_manifest = manifest.encode()?;
        blocks.push(&encoded_manifest);
        // One batch, so the core never ends in data blocks without their manifest.
        self.hypercore.append_batch(&blocks).await?;

        if let Some(previous_manifest) = self.current_manifest.replace(manifest) {
            // Readers only need the latest snapshot. Clear the old one, manifest included.
            self.hypercore
                .clear(
                    previous_manifest.first_data_block,
                    previous_manifest.first_data_block + previous_manifest.data_block_count + 1,
                )
                .await?;
        }
        Ok(())
    }
}

impl SearchIndexWriter for SnapshotIndexWriter {
    type Error = SnapshotError;

    /// Fails without writing anything if any feed's source URL is invalid, or if two feeds would
    /// share a source URL.
    async fn upsert_feeds(&mut self, feeds: &[FeedRecord]) -> Result<(), SnapshotError> {
        let mut updated_feeds_by_id = self.feeds_by_id.clone();
        for feed in feeds {
            updated_feeds_by_id.insert(feed.feed_id, feed.clone());
        }
        let mut feed_id_by_normalized_source_url = HashMap::new();
        for feed in updated_feeds_by_id.values() {
            let normalized_source_url = normalize_source_url(&feed.source_url)?;
            if let Some(existing_feed_id) =
                feed_id_by_normalized_source_url.insert(normalized_source_url, feed.feed_id)
            {
                return Err(FeedValidationError::DuplicateSourceUrl {
                    source_url: feed.source_url.clone(),
                    existing_feed_id,
                    new_feed_id: feed.feed_id,
                }
                .into());
            }
        }
        self.feeds_by_id = updated_feeds_by_id;
        self.append_snapshot().await
    }
}
