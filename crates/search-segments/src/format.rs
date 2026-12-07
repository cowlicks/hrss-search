//! The segment's blocks, the manifest describing them, and fetching them from a core.

use std::{
    borrow::Borrow,
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Range,
};

use compact_encoding::{CompactEncoding, EncodingError, to_encoded_bytes};
use futures::{StreamExt, TryStreamExt, stream};
use hypercore::Hypercore;
use search_core::{FeedId, FeedRecord, TERM_NORMALIZER_VERSION};

use crate::SegmentIndexError;

/// Blocks are filled with whole entries up to this size. An entry bigger than this, such as the
/// posting list of a very common term, gets a block of its own.
pub const TARGET_BLOCK_SIZE: usize = 64 * 1024;

/// Marks a manifest block and its format version.
pub(crate) const MANIFEST_FORMAT: &str = "search-segments-v1";

/// Most blocks waited on at once. `hypercore` loses `get`s past 32 waiting at once (see
/// `TODO.md`), and requests at most 16 blocks from a peer at a time anyway.
const MAX_BLOCKS_FETCHED_AT_ONCE: usize = 16;

/// A feed's position in the segment, in feed id order.
pub(crate) type DocId = u32;

/// Where a segment's blocks are, and the first key in each of them.
///
/// The segment is three sections, one after another: records, postings, sources. Each is a run
/// of blocks of entries sorted by key, so the first keys say which block holds any key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SegmentDirectory {
    /// The segment's first block, the first record block.
    pub(crate) first_block: u64,
    pub(crate) first_doc_id_per_record_block: Vec<DocId>,
    pub(crate) first_term_per_posting_block: Vec<String>,
    pub(crate) first_source_url_per_source_block: Vec<String>,
}

impl SegmentDirectory {
    fn record_blocks(&self) -> Range<u64> {
        section_after(self.first_block, &self.first_doc_id_per_record_block)
    }

    fn posting_blocks(&self) -> Range<u64> {
        section_after(self.record_blocks().end, &self.first_term_per_posting_block)
    }

    fn source_blocks(&self) -> Range<u64> {
        section_after(
            self.posting_blocks().end,
            &self.first_source_url_per_source_block,
        )
    }

    /// Every block of the segment, not including the manifest after it.
    pub(crate) fn blocks(&self) -> Range<u64> {
        self.first_block..self.source_blocks().end
    }

    /// The record block that would hold `doc_id`, and the first doc id in it.
    pub(crate) fn record_block_for(&self, doc_id: DocId) -> Option<(u64, DocId)> {
        let block_index = block_containing(
            &self.first_doc_id_per_record_block,
            &doc_id,
            self.record_blocks(),
        )?;
        let position = block_index - self.first_block;
        Some((
            block_index,
            self.first_doc_id_per_record_block[position as usize],
        ))
    }

    /// The posting block that would hold `term`'s posting list.
    pub(crate) fn posting_block_for(&self, term: &str) -> Option<u64> {
        block_containing(
            &self.first_term_per_posting_block,
            term,
            self.posting_blocks(),
        )
    }

    /// The source block that would hold `normalized_source_url`.
    pub(crate) fn source_block_for(&self, normalized_source_url: &str) -> Option<u64> {
        block_containing(
            &self.first_source_url_per_source_block,
            normalized_source_url,
            self.source_blocks(),
        )
    }

    /// Encodes the manifest: this directory and the term normalizer the segment was built with.
    pub(crate) fn encode_as_manifest(&self) -> Result<Box<[u8]>, EncodingError> {
        Ok(to_encoded_bytes!(
            MANIFEST_FORMAT.to_owned(),
            TERM_NORMALIZER_VERSION.to_owned(),
            self.first_block,
            self.first_doc_id_per_record_block,
            self.first_term_per_posting_block,
            self.first_source_url_per_source_block
        ))
    }

    fn decode_manifest(block: &[u8]) -> Result<Self, SegmentIndexError> {
        let (format, rest) = String::decode(block)?;
        if format != MANIFEST_FORMAT {
            return Err(SegmentIndexError::InvalidManifest(format!(
                "expected format {MANIFEST_FORMAT:?}, found {format:?}"
            )));
        }
        let (index_normalizer, rest) = String::decode(rest)?;
        if index_normalizer != TERM_NORMALIZER_VERSION {
            return Err(SegmentIndexError::NormalizerMismatch { index_normalizer });
        }
        let (first_block, rest) = u64::decode(rest)?;
        let (first_doc_id_per_record_block, rest) = Vec::<DocId>::decode(rest)?;
        let (first_term_per_posting_block, rest) = Vec::<String>::decode(rest)?;
        let (first_source_url_per_source_block, rest) = Vec::<String>::decode(rest)?;
        if !rest.is_empty() {
            return Err(SegmentIndexError::InvalidManifest(format!(
                "{} trailing bytes",
                rest.len()
            )));
        }
        Ok(Self {
            first_block,
            first_doc_id_per_record_block,
            first_term_per_posting_block,
            first_source_url_per_source_block,
        })
    }
}

fn section_after<Key>(start: u64, first_keys: &[Key]) -> Range<u64> {
    start..start + first_keys.len() as u64
}

/// The block in `section` whose first key is the greatest one not after `key`, if any.
fn block_containing<FirstKey: Borrow<Key>, Key: Ord + ?Sized>(
    first_keys: &[FirstKey],
    key: &Key,
    section: Range<u64>,
) -> Option<u64> {
    let blocks_starting_at_or_before_key =
        first_keys.partition_point(|first_key| first_key.borrow() <= key);
    let position = blocks_starting_at_or_before_key.checked_sub(1)?;
    Some(section.start + position as u64)
}

/// A segment ready to append: its blocks, then the directory to put in the manifest after them.
pub(crate) struct EncodedSegment {
    pub(crate) blocks: Vec<Vec<u8>>,
    pub(crate) directory: SegmentDirectory,
}

/// Encodes `feeds` as a segment starting at block `first_block`.
///
/// `feed_ids_by_normalized_source_url` must be every feed's normalized source URL, as checked
/// by the writer.
pub(crate) fn encode_segment(
    first_block: u64,
    feeds: &BTreeMap<FeedId, FeedRecord>,
    feed_ids_by_normalized_source_url: &BTreeMap<String, FeedId>,
) -> Result<EncodedSegment, EncodingError> {
    let mut records = SectionBuilder::default();
    let mut doc_id_by_feed_id = HashMap::new();
    let mut doc_ids_by_term: BTreeMap<String, Vec<DocId>> = BTreeMap::new();
    for (position, feed) in feeds.values().enumerate() {
        let doc_id = DocId::try_from(position)
            .map_err(|_| EncodingError::overflow("a segment holds at most u32::MAX feeds"))?;
        records.push_entry(|| doc_id, &feed.to_encoded_bytes()?);
        doc_id_by_feed_id.insert(feed.feed_id, doc_id);
        for term in feed.indexed_terms() {
            doc_ids_by_term.entry(term).or_default().push(doc_id);
        }
    }

    let mut postings = SectionBuilder::default();
    for (term, doc_ids) in &doc_ids_by_term {
        postings.push_entry(|| term.clone(), &encode_posting_entry(term, doc_ids)?);
    }

    let mut sources = SectionBuilder::default();
    for (normalized_source_url, feed_id) in feed_ids_by_normalized_source_url {
        let mut entry = Vec::new();
        append_encoded(&mut entry, normalized_source_url)?;
        append_encoded(&mut entry, &doc_id_by_feed_id[feed_id])?;
        sources.push_entry(|| normalized_source_url.clone(), &entry);
    }

    Ok(EncodedSegment {
        blocks: [records.blocks, postings.blocks, sources.blocks].concat(),
        directory: SegmentDirectory {
            first_block,
            first_doc_id_per_record_block: records.first_keys,
            first_term_per_posting_block: postings.first_keys,
            first_source_url_per_source_block: sources.first_keys,
        },
    })
}

/// Packs entries, in key order, into blocks of about [`TARGET_BLOCK_SIZE`], never splitting one.
struct SectionBuilder<Key> {
    blocks: Vec<Vec<u8>>,
    first_keys: Vec<Key>,
}

impl<Key> Default for SectionBuilder<Key> {
    fn default() -> Self {
        Self {
            blocks: Vec::new(),
            first_keys: Vec::new(),
        }
    }
}

impl<Key> SectionBuilder<Key> {
    fn push_entry(&mut self, key: impl FnOnce() -> Key, entry: &[u8]) {
        match self.blocks.last_mut() {
            Some(block) if block.len() + entry.len() <= TARGET_BLOCK_SIZE => {
                block.extend_from_slice(entry);
            }
            _ => {
                self.blocks.push(entry.to_vec());
                self.first_keys.push(key());
            }
        }
    }
}

fn append_encoded(entry: &mut Vec<u8>, value: &impl CompactEncoding) -> Result<(), EncodingError> {
    entry.extend_from_slice(&value.to_encoded_bytes()?);
    Ok(())
}

/// A posting entry is the term, the number of doc ids, then the first doc id and the gap to each
/// next one. Gaps are small for common terms, and `u32`s encode in 1 byte below 253.
fn encode_posting_entry(term: &String, doc_ids: &[DocId]) -> Result<Vec<u8>, EncodingError> {
    let mut entry = Vec::new();
    append_encoded(&mut entry, term)?;
    let doc_id_count = DocId::try_from(doc_ids.len())
        .map_err(|_| EncodingError::overflow("a posting list holds at most u32::MAX doc ids"))?;
    append_encoded(&mut entry, &doc_id_count)?;
    let mut previous_doc_id = 0;
    for &doc_id in doc_ids {
        append_encoded(&mut entry, &(doc_id - previous_doc_id))?;
        previous_doc_id = doc_id;
    }
    Ok(entry)
}

/// The posting list of `term` in a posting block, or `None` if the block doesn't have it.
pub(crate) fn find_posting_list(
    block: &[u8],
    term: &str,
) -> Result<Option<Vec<DocId>>, EncodingError> {
    let mut rest = block;
    while !rest.is_empty() {
        let (entry_term, after_term) = String::decode(rest)?;
        let (doc_id_count, mut after_doc_ids) = DocId::decode(after_term)?;
        // Entries are sorted, so a later term means this block doesn't have it.
        if entry_term.as_str() > term {
            return Ok(None);
        }
        let mut doc_ids = Vec::new();
        let mut doc_id: DocId = 0;
        for _ in 0..doc_id_count {
            let (gap, after_gap) = DocId::decode(after_doc_ids)?;
            after_doc_ids = after_gap;
            doc_id = doc_id
                .checked_add(gap)
                .ok_or_else(|| EncodingError::overflow("doc id past u32::MAX"))?;
            doc_ids.push(doc_id);
        }
        if entry_term == term {
            return Ok(Some(doc_ids));
        }
        rest = after_doc_ids;
    }
    Ok(None)
}

/// The doc id for `normalized_source_url` in a source block, or `None` if the block doesn't have
/// it.
pub(crate) fn find_source_doc_id(
    block: &[u8],
    normalized_source_url: &str,
) -> Result<Option<DocId>, EncodingError> {
    let mut rest = block;
    while !rest.is_empty() {
        let (entry_source_url, after_source_url) = String::decode(rest)?;
        let (doc_id, after_doc_id) = DocId::decode(after_source_url)?;
        if entry_source_url == normalized_source_url {
            return Ok(Some(doc_id));
        }
        rest = after_doc_id;
    }
    Ok(None)
}

/// The record of `doc_id` in a record block whose first record is `first_doc_id`.
pub(crate) fn find_record(
    block: &[u8],
    first_doc_id: DocId,
    doc_id: DocId,
) -> Result<FeedRecord, SegmentIndexError> {
    let mut rest = block;
    for _ in first_doc_id..doc_id {
        rest = FeedRecord::decode(rest)?.1;
    }
    if rest.is_empty() {
        return Err(SegmentIndexError::Corrupt(format!(
            "doc id {doc_id} is not in the record block starting at {first_doc_id}"
        )));
    }
    Ok(FeedRecord::decode(rest)?.0)
}

fn decode_record_block(block: &[u8]) -> Result<Vec<FeedRecord>, EncodingError> {
    let mut records = Vec::new();
    let mut rest = block;
    while !rest.is_empty() {
        let (record, after) = FeedRecord::decode(rest)?;
        records.push(record);
        rest = after;
    }
    Ok(records)
}

/// Reads the manifest in the core's last block. Fails if it describes a segment that does not
/// end right before it, or was built with another term normalizer.
pub(crate) async fn read_manifest(
    hypercore: &Hypercore,
) -> Result<SegmentDirectory, SegmentIndexError> {
    let Some(manifest_block) = hypercore.info().length.checked_sub(1) else {
        return Err(SegmentIndexError::EmptyCore);
    };
    let directory =
        SegmentDirectory::decode_manifest(&get_block(hypercore, manifest_block).await?)?;
    if directory.blocks().end != manifest_block {
        return Err(SegmentIndexError::InvalidManifest(format!(
            "segment blocks {:?} do not end at the manifest, block {manifest_block}",
            directory.blocks()
        )));
    }
    Ok(directory)
}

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
