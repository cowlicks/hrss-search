//! Encoding of the snapshot and its manifest.

use compact_encoding::{CompactEncoding, EncodingError, to_encoded_bytes};
use hypercore::Hypercore;
use search_core::{FeedId, FeedRecord};

use crate::SnapshotError;

/// Size of each data block. The last one may be shorter.
pub const DATA_BLOCK_SIZE: usize = 64 * 1024;

/// Marks a manifest block and its format version.
const MANIFEST_FORMAT: &str = "search-snapshot-v1";

/// Where the current snapshot's data blocks are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Manifest {
    pub(crate) first_data_block: u64,
    pub(crate) data_block_count: u64,
}

impl Manifest {
    pub(crate) fn encode(&self) -> Result<Box<[u8]>, EncodingError> {
        Ok(to_encoded_bytes!(
            MANIFEST_FORMAT.to_owned(),
            self.first_data_block,
            self.data_block_count
        ))
    }

    fn decode(block: &[u8]) -> Result<Self, SnapshotError> {
        let (format, rest) = String::decode(block)?;
        if format != MANIFEST_FORMAT {
            return Err(SnapshotError::InvalidManifest(format!(
                "expected format {MANIFEST_FORMAT:?}, found {format:?}"
            )));
        }
        let (first_data_block, rest) = u64::decode(rest)?;
        let (data_block_count, rest) = u64::decode(rest)?;
        if !rest.is_empty() {
            return Err(SnapshotError::InvalidManifest(format!(
                "{} trailing bytes",
                rest.len()
            )));
        }
        Ok(Self {
            first_data_block,
            data_block_count,
        })
    }

    /// Index of the block after the last data block, where this manifest sits.
    fn manifest_block(&self) -> u64 {
        self.first_data_block + self.data_block_count
    }
}

/// Encodes feed records as one byte string: the record count, then each record.
pub(crate) fn encode_snapshot<'a>(
    feeds: impl ExactSizeIterator<Item = &'a FeedRecord>,
) -> Result<Vec<u8>, EncodingError> {
    let mut snapshot = Vec::from(to_encoded_bytes!(feeds.len() as u64));
    for feed in feeds {
        snapshot.extend_from_slice(&to_encoded_bytes!(
            feed.feed_id,
            feed.title,
            feed.description,
            feed.source_url,
            feed.tags
        ));
    }
    Ok(snapshot)
}

fn decode_snapshot(snapshot: &[u8]) -> Result<Vec<FeedRecord>, EncodingError> {
    let (feed_count, mut rest) = u64::decode(snapshot)?;
    // Don't trust the count for preallocation: a bad count would allocate before failing.
    let mut feeds = Vec::new();
    for _ in 0..feed_count {
        let (feed_id, after) = FeedId::decode(rest)?;
        let (title, after) = String::decode(after)?;
        let (description, after) = String::decode(after)?;
        let (source_url, after) = String::decode(after)?;
        let (tags, after) = Vec::<String>::decode(after)?;
        rest = after;
        feeds.push(FeedRecord {
            feed_id,
            title,
            description,
            source_url,
            tags,
        });
    }
    if !rest.is_empty() {
        return Err(EncodingError::invalid_data(&format!(
            "{} trailing bytes after {feed_count} feeds",
            rest.len()
        )));
    }
    Ok(feeds)
}

/// Reads the manifest from the core's last block and returns it with the feeds it points at.
/// Waits for blocks that aren't stored locally, so replication must be driven meanwhile. Data
/// blocks are downloaded as one range.
pub(crate) async fn read_latest_snapshot(
    hypercore: &Hypercore,
) -> Result<(Manifest, Vec<FeedRecord>), SnapshotError> {
    let core_length = hypercore.info().length;
    let Some(manifest_block) = core_length.checked_sub(1) else {
        return Err(SnapshotError::EmptyCore);
    };
    let manifest = Manifest::decode(&get_block(hypercore, manifest_block).await?)?;
    if manifest.manifest_block() != manifest_block {
        return Err(SnapshotError::InvalidManifest(format!(
            "data blocks {} + {} do not end at the manifest, block {manifest_block}",
            manifest.first_data_block, manifest.data_block_count
        )));
    }
    // Download the whole range first: the replicator then requests the blocks several at a time,
    // instead of one round trip per block. The range is kept in the core, so this scales to any
    // number of blocks (concurrent `get`s don't: see `TODO.md` about the event queue).
    let data_block_range = manifest.first_data_block..manifest_block;
    hypercore.download(data_block_range.clone()).done().await?;
    let mut data_blocks = Vec::new();
    for block_index in data_block_range {
        data_blocks.push(get_block(hypercore, block_index).await?);
    }
    Ok((manifest, decode_snapshot(&data_blocks.concat())?))
}

async fn get_block(hypercore: &Hypercore, block_index: u64) -> Result<Vec<u8>, SnapshotError> {
    hypercore
        .get(block_index)
        .await?
        .ok_or(SnapshotError::MissingBlock(block_index))
}
