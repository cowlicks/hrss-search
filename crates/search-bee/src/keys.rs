//! The keys of the index, and reading and writing their values.

use compact_encoding::CompactEncoding;
use hyperbee::Hyperbee;
use search_core::{FeedId, FeedRecord};

use crate::BeeIndexError;

/// A feed's position in the index, used in posting lists instead of its 32-byte [`FeedId`].
pub(crate) type DocId = u32;

/// Value: [`search_core::TERM_NORMALIZER_VERSION`] the index was built with.
pub(crate) const NORMALIZER_KEY: &[u8] = b"normalizer";
/// Value: the next unused [`DocId`].
pub(crate) const NEXT_DOC_ID_KEY: &[u8] = b"next-doc-id";

/// `t/<term>`. Value: sorted [`DocId`]s of the feeds with that term.
pub(crate) fn term_key(term: &str) -> Vec<u8> {
    [b"t/", term.as_bytes()].concat()
}

/// `f/<doc id, big endian>`. Value: the [`FeedRecord`].
pub(crate) fn feed_key(doc_id: DocId) -> Vec<u8> {
    [b"f/".as_slice(), &doc_id.to_be_bytes()].concat()
}

/// `i/<feed id>`. Value: the feed's [`DocId`].
pub(crate) fn doc_id_key(feed_id: &FeedId) -> Vec<u8> {
    [b"i/".as_slice(), feed_id].concat()
}

/// `s/<normalized source URL>`. Value: the [`DocId`] of the feed mirrored from it.
pub(crate) fn source_key(normalized_source_url: &str) -> Vec<u8> {
    [b"s/", normalized_source_url.as_bytes()].concat()
}

/// The value at `key`, or `None` if there is none.
pub(crate) async fn get_value(
    bee: &Hyperbee,
    key: &[u8],
) -> Result<Option<Vec<u8>>, BeeIndexError> {
    Ok(bee.get(key).await?.and_then(|(_seq, value)| value))
}

/// Decodes all of `bytes` as one `T`.
pub(crate) fn decode_all<T: CompactEncoding>(bytes: &[u8]) -> Result<T, BeeIndexError> {
    let (value, rest) = T::decode(bytes)?;
    if !rest.is_empty() {
        return Err(BeeIndexError::Corrupt(format!(
            "{} trailing bytes after a value",
            rest.len()
        )));
    }
    Ok(value)
}

pub(crate) async fn get_doc_id(bee: &Hyperbee, key: &[u8]) -> Result<Option<DocId>, BeeIndexError> {
    get_value(bee, key)
        .await?
        .map(|bytes| decode_all::<DocId>(&bytes))
        .transpose()
}

pub(crate) async fn get_posting_list(
    bee: &Hyperbee,
    term: &str,
) -> Result<Vec<DocId>, BeeIndexError> {
    get_value(bee, &term_key(term))
        .await?
        .map_or(Ok(Vec::new()), |bytes| decode_all::<Vec<DocId>>(&bytes))
}

/// The feed at `doc_id`, which must exist: every [`DocId`] in the index points at a feed.
pub(crate) async fn get_feed(bee: &Hyperbee, doc_id: DocId) -> Result<FeedRecord, BeeIndexError> {
    let bytes = get_value(bee, &feed_key(doc_id))
        .await?
        .ok_or_else(|| BeeIndexError::Corrupt(format!("doc id {doc_id} has no feed")))?;
    decode_all(&bytes)
}
