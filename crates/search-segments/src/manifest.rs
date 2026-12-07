//! The manifest: the core's last block, listing the live segments.

use compact_encoding::{CompactEncoding, EncodingError};
use hypercore::Hypercore;
use search_core::TERM_NORMALIZER_VERSION;

use crate::{
    SegmentIndexError,
    fetch::get_block,
    segment::{DocId, SegmentDirectory, append_encoded},
};

/// Marks a manifest block and its format version.
pub(crate) const MANIFEST_FORMAT: &str = "search-segments-v1";

/// The live segments, oldest first. A feed in a newer segment replaces its record in older ones.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Manifest {
    pub(crate) segments: Vec<LiveSegment>,
}

/// A live segment, and which of its doc ids newer segments have replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LiveSegment {
    pub(crate) directory: SegmentDirectory,
    /// Sorted. Queries skip these: a newer segment holds the feed's current record.
    pub(crate) replaced_doc_ids: Vec<DocId>,
}

impl LiveSegment {
    pub(crate) fn is_replaced(&self, doc_id: DocId) -> bool {
        self.replaced_doc_ids.binary_search(&doc_id).is_ok()
    }
}

impl Manifest {
    /// The format, the term normalizer the segments were built with, then each segment's
    /// directory and replaced doc ids, oldest first.
    pub(crate) fn encode(&self) -> Result<Vec<u8>, EncodingError> {
        let mut block = Vec::new();
        append_encoded(&mut block, &MANIFEST_FORMAT.to_owned())?;
        append_encoded(&mut block, &TERM_NORMALIZER_VERSION.to_owned())?;
        let segment_count = u32::try_from(self.segments.len())
            .map_err(|_| EncodingError::overflow("at most u32::MAX segments"))?;
        append_encoded(&mut block, &segment_count)?;
        for segment in &self.segments {
            let directory = &segment.directory;
            append_encoded(&mut block, &directory.first_block)?;
            append_encoded(&mut block, &directory.first_doc_id_per_record_block)?;
            append_encoded(&mut block, &directory.first_term_per_posting_block)?;
            append_encoded(&mut block, &directory.first_source_url_per_source_block)?;
            append_encoded(&mut block, &segment.replaced_doc_ids)?;
        }
        Ok(block)
    }

    fn decode(block: &[u8]) -> Result<Self, SegmentIndexError> {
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
        let (segment_count, mut rest) = u32::decode(rest)?;
        // Don't trust the count for preallocation: a bad count would allocate before failing.
        let mut segments = Vec::new();
        for _ in 0..segment_count {
            let (first_block, after) = u64::decode(rest)?;
            let (first_doc_id_per_record_block, after) = Vec::<DocId>::decode(after)?;
            let (first_term_per_posting_block, after) = Vec::<String>::decode(after)?;
            let (first_source_url_per_source_block, after) = Vec::<String>::decode(after)?;
            let (replaced_doc_ids, after) = Vec::<DocId>::decode(after)?;
            rest = after;
            segments.push(LiveSegment {
                directory: SegmentDirectory {
                    first_block,
                    first_doc_id_per_record_block,
                    first_term_per_posting_block,
                    first_source_url_per_source_block,
                },
                replaced_doc_ids,
            });
        }
        if !rest.is_empty() {
            return Err(SegmentIndexError::InvalidManifest(format!(
                "{} trailing bytes",
                rest.len()
            )));
        }
        Ok(Self { segments })
    }

    /// Checks the segments come one after another, without overlapping, and the newest ends
    /// right before the manifest.
    fn check_positions(&self, manifest_block: u64) -> Result<(), SegmentIndexError> {
        let mut previous_end = 0;
        for segment in &self.segments {
            let blocks = segment.directory.blocks();
            if blocks.start < previous_end {
                return Err(SegmentIndexError::InvalidManifest(format!(
                    "segment blocks {blocks:?} start before the previous segment ends, at \
                     {previous_end}"
                )));
            }
            previous_end = blocks.end;
        }
        if let Some(newest) = self.segments.last()
            && newest.directory.blocks().end != manifest_block
        {
            return Err(SegmentIndexError::InvalidManifest(format!(
                "the newest segment, blocks {:?}, does not end at the manifest, block \
                 {manifest_block}",
                newest.directory.blocks()
            )));
        }
        Ok(())
    }
}

/// Reads the manifest in the core's last block. Fails if its segments don't fit before it, or
/// were built with another term normalizer.
pub(crate) async fn read_manifest(hypercore: &Hypercore) -> Result<Manifest, SegmentIndexError> {
    let Some(manifest_block) = hypercore.info().length.checked_sub(1) else {
        return Err(SegmentIndexError::EmptyCore);
    };
    let manifest = Manifest::decode(&get_block(hypercore, manifest_block).await?)?;
    manifest.check_positions(manifest_block)?;
    Ok(manifest)
}
