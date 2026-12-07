//! Fetching blocks from the core, waiting for them on a sparse replica.

use std::collections::{BTreeMap, BTreeSet};

use futures::{StreamExt, TryStreamExt, stream};
use hypercore::Hypercore;
use search_core::FeedRecord;

use crate::{
    SegmentIndexError,
    segment::{SegmentDirectory, decode_record_block},
};

/// Most blocks waited on at once. `hypercore` loses `get`s past 32 waiting at once (see
/// `TODO.md`), and requests at most 16 blocks from a peer at a time anyway.
const MAX_BLOCKS_FETCHED_AT_ONCE: usize = 16;

/// Every record in the segment, in doc id order. Downloads the record blocks as one range.
pub(crate) async fn read_all_records(
    hypercore: &Hypercore,
    directory: &SegmentDirectory,
) -> Result<Vec<FeedRecord>, SegmentIndexError> {
    let record_blocks = directory.record_blocks();
    hypercore.download(record_blocks.clone()).done().await?;
    let mut records = Vec::new();
    for block_index in record_blocks {
        records.extend(decode_record_block(
            &get_block(hypercore, block_index).await?,
        )?);
    }
    Ok(records)
}

/// Fetches blocks concurrently, a few at a time.
pub(crate) async fn get_blocks(
    hypercore: &Hypercore,
    block_indexes: BTreeSet<u64>,
) -> Result<BTreeMap<u64, Vec<u8>>, SegmentIndexError> {
    stream::iter(block_indexes)
        .map(|block_index| async move {
            Ok::<_, SegmentIndexError>((block_index, get_block(hypercore, block_index).await?))
        })
        .buffered(MAX_BLOCKS_FETCHED_AT_ONCE)
        .try_collect()
        .await
}

pub(crate) async fn get_block(
    hypercore: &Hypercore,
    block_index: u64,
) -> Result<Vec<u8>, SegmentIndexError> {
    hypercore
        .get(block_index)
        .await?
        .ok_or(SegmentIndexError::MissingBlock(block_index))
}
