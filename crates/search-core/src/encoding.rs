//! Compact encoding of a [`FeedRecord`], shared by every backend that stores records.

use compact_encoding::{CompactEncoding, EncodingError, map_encode, sum_encoded_size};

use crate::{FeedId, FeedRecord};

/// Fields in order: feed id (32 bytes), title, description, source URL, tags.
impl CompactEncoding for FeedRecord {
    fn encoded_size(&self) -> Result<usize, EncodingError> {
        Ok(sum_encoded_size!(
            self.feed_id,
            self.title,
            self.description,
            self.source_url,
            self.tags
        ))
    }

    fn encode<'a>(&self, buffer: &'a mut [u8]) -> Result<&'a mut [u8], EncodingError> {
        Ok(map_encode!(
            buffer,
            self.feed_id,
            self.title,
            self.description,
            self.source_url,
            self.tags
        ))
    }

    fn decode(buffer: &[u8]) -> Result<(Self, &[u8]), EncodingError> {
        let (feed_id, rest) = FeedId::decode(buffer)?;
        let (title, rest) = String::decode(rest)?;
        let (description, rest) = String::decode(rest)?;
        let (source_url, rest) = String::decode(rest)?;
        let (tags, rest) = Vec::<String>::decode(rest)?;
        Ok((
            Self {
                feed_id,
                title,
                description,
                source_url,
                tags,
            },
            rest,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feed_record_round_trips() {
        let feed = FeedRecord {
            feed_id: [7; 32],
            title: "Rust in Production".to_owned(),
            description: "Interviews".to_owned(),
            source_url: "https://example.com/rust.xml".to_owned(),
            tags: vec!["programming".to_owned(), "rust".to_owned()],
        };
        let encoded = feed.to_encoded_bytes().unwrap();
        let (decoded, rest) = FeedRecord::decode(&encoded).unwrap();
        assert_eq!(decoded, feed);
        assert!(rest.is_empty());
    }
}
