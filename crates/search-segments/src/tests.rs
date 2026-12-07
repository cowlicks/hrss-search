use compact_encoding::to_encoded_bytes;
use hypercore::{GetOptions, Hypercore, HypercoreBuilder, Storage};
use search_core::{FeedRecord, FeedValidationError, SearchIndexReader, SearchIndexWriter};

use crate::{
    SegmentIndexError, SegmentIndexReader, SegmentIndexWriter, TARGET_BLOCK_SIZE,
    format::MANIFEST_FORMAT,
};

async fn memory_hypercore() -> Hypercore {
    HypercoreBuilder::new(Storage::new_memory().await.unwrap())
        .build()
        .await
        .unwrap()
}

fn feed(id_byte: u8, title: &str, description: &str, source_url: &str) -> FeedRecord {
    FeedRecord {
        feed_id: [id_byte; 32],
        title: title.to_owned(),
        description: description.to_owned(),
        source_url: source_url.to_owned(),
        tags: Vec::new(),
    }
}

fn rust_feed() -> FeedRecord {
    FeedRecord {
        tags: vec!["programming".to_owned()],
        ..feed(
            1,
            "Rust in Production",
            "Interviews with teams shipping Rust",
            "https://example.com/rust.xml",
        )
    }
}

fn cooking_feed() -> FeedRecord {
    feed(
        2,
        "Weeknight Cooking",
        "Quick dinners, explained",
        "https://example.com/cooking.xml",
    )
}

fn feed_ids(feeds: &[FeedRecord]) -> Vec<u8> {
    feeds.iter().map(|feed| feed.feed_id[0]).collect()
}

/// Feeds big enough that each section of the segment spans several blocks: every feed shares
/// the term "common", and has its own title term "unique<id>", 100 description terms of its
/// own, and a long source URL.
fn many_feeds() -> Vec<FeedRecord> {
    (0..=200)
        .map(|id_byte| {
            let own_words: Vec<String> =
                (0..100).map(|word| format!("f{id_byte}w{word}")).collect();
            feed(
                id_byte,
                &format!("Common unique{id_byte}"),
                &own_words.join(" "),
                &format!(
                    "https://example.com/{}/{id_byte}.xml",
                    "long-path".repeat(40)
                ),
            )
        })
        .collect()
}

#[tokio::test]
async fn finds_feeds_by_terms_from_title_description_and_tags() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(feed_ids(&find("RUST").await.unwrap()), [1]);
    assert_eq!(feed_ids(&find("shipping programming").await.unwrap()), [1]);
    assert_eq!(feed_ids(&find("dinners").await.unwrap()), [2]);
    assert!(find("rust dinners").await.unwrap().is_empty());
    assert!(find("unknown").await.unwrap().is_empty());
    // Sorts before every term in the index.
    assert!(find("0").await.unwrap().is_empty());
    assert!(find(" -- ").await.unwrap().is_empty());
}

#[tokio::test]
async fn finds_feeds_by_normalized_source_url() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let found = reader
        .find_feed_by_source_url("HTTPS://EXAMPLE.com/rust.xml#top")
        .await
        .unwrap();
    assert_eq!(found, Some(rust_feed()));
    for not_indexed in ["https://example.com/other.xml", "a:b"] {
        let not_found = reader.find_feed_by_source_url(not_indexed).await.unwrap();
        assert_eq!(not_found, None, "{not_indexed}");
    }
    assert!(matches!(
        reader.find_feed_by_source_url("not a url").await,
        Err(SegmentIndexError::Validation(
            FeedValidationError::InvalidSourceUrl { .. }
        ))
    ));
}

#[tokio::test]
async fn upsert_replaces_a_feed_with_the_same_id() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let renamed = FeedRecord {
        title: "Ferris Weekly".to_owned(),
        description: String::new(),
        tags: Vec::new(),
        source_url: "https://example.com/ferris.xml".to_owned(),
        ..rust_feed()
    };
    writer
        .upsert_feeds(std::slice::from_ref(&renamed))
        .await
        .unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert!(find("rust").await.unwrap().is_empty());
    assert_eq!(
        find("ferris").await.unwrap(),
        std::slice::from_ref(&renamed)
    );
    let old_source = reader
        .find_feed_by_source_url(&rust_feed().source_url)
        .await
        .unwrap();
    assert_eq!(old_source, None);
    let new_source = reader
        .find_feed_by_source_url(&renamed.source_url)
        .await
        .unwrap();
    assert_eq!(new_source, Some(renamed));
}

#[tokio::test]
async fn reopened_writer_keeps_existing_feeds() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    drop(writer);

    let mut reopened = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    reopened.upsert_feeds(&[cooking_feed()]).await.unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let both = reader
        .find_feeds_matching_all_terms("rust", usize::MAX)
        .await
        .unwrap()
        .into_iter()
        .chain(
            reader
                .find_feeds_matching_all_terms("cooking", usize::MAX)
                .await
                .unwrap(),
        );
    assert_eq!(feed_ids(&both.collect::<Vec<_>>()), [1, 2]);
}

#[tokio::test]
async fn invalid_or_duplicate_source_url_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let length_before = hypercore.info().length;

    let invalid = feed(3, "Bad", "", "not a url");
    assert!(matches!(
        writer.upsert_feeds(&[cooking_feed(), invalid]).await,
        Err(SegmentIndexError::Validation(
            FeedValidationError::InvalidSourceUrl { .. }
        ))
    ));
    let same_source = feed(4, "Mirror", "", "https://EXAMPLE.com/rust.xml");
    assert!(matches!(
        writer.upsert_feeds(&[same_source]).await,
        Err(SegmentIndexError::Validation(
            FeedValidationError::DuplicateSourceUrl { .. }
        ))
    ));
    assert_eq!(hypercore.info().length, length_before);

    // The refused feeds didn't stay in the writer's memory either.
    writer.upsert_feeds(&[]).await.unwrap();
    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let cooking = reader
        .find_feeds_matching_all_terms("cooking", usize::MAX)
        .await
        .unwrap();
    assert!(cooking.is_empty());
}

#[tokio::test]
async fn keys_are_found_in_every_block_of_every_section() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    let feeds = many_feeds();
    writer.upsert_feeds(&feeds).await.unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let directory = &reader.directory;
    assert!(
        directory.first_doc_id_per_record_block.len() > 1
            && directory.first_term_per_posting_block.len() > 1
            && directory.first_source_url_per_source_block.len() > 1,
        "each section should span several {TARGET_BLOCK_SIZE} byte blocks: {directory:?}"
    );
    for feed in &feeds {
        let query = format!("common unique{}", feed.feed_id[0]);
        let by_terms = reader
            .find_feeds_matching_all_terms(&query, usize::MAX)
            .await
            .unwrap();
        assert_eq!(by_terms, std::slice::from_ref(feed), "{query}");
        let by_source = reader
            .find_feed_by_source_url(&feed.source_url)
            .await
            .unwrap();
        assert_eq!(by_source.as_ref(), Some(feed));
    }
    let common = reader
        .find_feeds_matching_all_terms("common", usize::MAX)
        .await
        .unwrap();
    assert_eq!(common, feeds);
}

#[tokio::test]
async fn the_previous_segment_is_cleared() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&many_feeds()).await.unwrap();
    let first_segment_length = hypercore.info().length;

    writer.upsert_feeds(&[]).await.unwrap();
    for block_index in 0..first_segment_length {
        let block = hypercore
            .get_with_options(block_index, GetOptions::without_waiting())
            .await
            .unwrap();
        assert!(block.is_none(), "block {block_index} was not cleared");
    }
    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let found = reader
        .find_feeds_matching_all_terms("unique7", usize::MAX)
        .await
        .unwrap();
    assert_eq!(feed_ids(&found), [7]);
}

#[tokio::test]
async fn an_index_with_no_feeds_matches_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[]).await.unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let found = reader
        .find_feeds_matching_all_terms("rust", usize::MAX)
        .await
        .unwrap();
    assert!(found.is_empty());
    let by_source = reader
        .find_feed_by_source_url("https://example.com/rust.xml")
        .await
        .unwrap();
    assert_eq!(by_source, None);
}

#[tokio::test]
async fn reader_on_an_empty_core_fails() {
    let hypercore = memory_hypercore().await;
    assert!(matches!(
        SegmentIndexReader::open(&hypercore).await,
        Err(SegmentIndexError::EmptyCore)
    ));
}

#[tokio::test]
async fn a_last_block_that_is_not_a_manifest_fails() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    hypercore.append(b"\x05hello").await.unwrap();

    assert!(matches!(
        SegmentIndexReader::open(&hypercore).await,
        Err(SegmentIndexError::InvalidManifest(_))
    ));
    assert!(matches!(
        SegmentIndexWriter::open(hypercore).await,
        Err(SegmentIndexError::InvalidManifest(_))
    ));
}

#[tokio::test]
async fn an_index_built_with_another_normalizer_is_refused() {
    let hypercore = memory_hypercore().await;
    let empty_first_keys: Vec<String> = Vec::new();
    let encode_manifest = || -> Result<_, compact_encoding::EncodingError> {
        Ok(to_encoded_bytes!(
            MANIFEST_FORMAT.to_owned(),
            "some-other-normalizer".to_owned(),
            0_u64,
            Vec::<u32>::new(),
            empty_first_keys.clone(),
            empty_first_keys
        ))
    };
    let manifest = encode_manifest().unwrap();
    hypercore.append(&manifest).await.unwrap();

    for result in [
        SegmentIndexReader::open(&hypercore).await.err(),
        SegmentIndexWriter::open(hypercore.clone()).await.err(),
    ] {
        assert!(
            matches!(
                &result,
                Some(SegmentIndexError::NormalizerMismatch { index_normalizer })
                    if index_normalizer == "some-other-normalizer"
            ),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn returns_at_most_max_results() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    let feeds: Vec<FeedRecord> = (0..10)
        .map(|id_byte| {
            feed(
                id_byte,
                "Shared title",
                "",
                &format!("https://example.com/{id_byte}.xml"),
            )
        })
        .collect();
    writer.upsert_feeds(&feeds).await.unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let found = reader
        .find_feeds_matching_all_terms("shared", 3)
        .await
        .unwrap();
    assert_eq!(feed_ids(&found), [0, 1, 2]);
    let none = reader
        .find_feeds_matching_all_terms("shared", 0)
        .await
        .unwrap();
    assert!(none.is_empty());
}
