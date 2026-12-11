use compact_encoding::to_encoded_bytes;
use hypercore::{GetOptions, Hypercore, HypercoreBuilder, Storage};
use search_core::{FeedRecord, FeedValidationError, SearchIndexReader, SearchIndexWriter};

use crate::{
    MERGE_SIZE_RATIO, SegmentIndexError, SegmentIndexReader, SegmentIndexWriter, TARGET_BLOCK_SIZE,
    manifest::MANIFEST_FORMAT,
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
    writer.merge_segments().await.unwrap();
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
    assert_eq!(reader.manifest.segments.len(), 1);
    let directory = &reader.manifest.segments[0].directory;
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
async fn an_update_appends_a_delta_segment_and_keeps_the_older_one() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&many_feeds()).await.unwrap();
    let first_manifest_block = hypercore.info().length - 1;

    writer.upsert_feeds(&[cooking_feed()]).await.unwrap();
    let held_locally = |block_index| {
        let hypercore = hypercore.clone();
        async move {
            hypercore
                .get_with_options(block_index, GetOptions::without_waiting())
                .await
                .unwrap()
                .is_some()
        }
    };
    for block_index in 0..first_manifest_block {
        assert!(
            held_locally(block_index).await,
            "block {block_index} was cleared"
        );
    }
    assert!(
        !held_locally(first_manifest_block).await,
        "the old manifest was not cleared"
    );

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    assert_eq!(reader.manifest.segments.len(), 2);
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(feed_ids(&find("unique7").await.unwrap()), [7]);
    assert_eq!(feed_ids(&find("dinners").await.unwrap()), [2]);
    let by_source = reader
        .find_feed_by_source_url(&cooking_feed().source_url)
        .await
        .unwrap();
    assert_eq!(by_source, Some(cooking_feed()));
}

#[tokio::test]
async fn merging_clears_everything_before_the_merged_segment() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&many_feeds()).await.unwrap();
    writer.upsert_feeds(&[cooking_feed()]).await.unwrap();
    let length_before_merge = hypercore.info().length;

    writer.merge_segments().await.unwrap();
    for block_index in 0..length_before_merge {
        let block = hypercore
            .get_with_options(block_index, GetOptions::without_waiting())
            .await
            .unwrap();
        assert!(block.is_none(), "block {block_index} was not cleared");
    }
    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    assert_eq!(reader.manifest.segments.len(), 1);
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(feed_ids(&find("unique7").await.unwrap()), [7]);
    assert_eq!(feed_ids(&find("dinners").await.unwrap()), [2]);
}

fn numbered_feed(number: u32) -> FeedRecord {
    let mut feed_id = [0; 32];
    feed_id[..4].copy_from_slice(&number.to_be_bytes());
    FeedRecord {
        feed_id,
        title: format!("Feed unique{number}"),
        description: String::new(),
        source_url: format!("https://example.com/{number}.xml"),
        tags: Vec::new(),
    }
}

#[tokio::test]
async fn an_update_merges_the_newest_segments_that_are_not_much_bigger() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    let base_feed_count = MERGE_SIZE_RATIO as u32 * 2 + 1;
    let base: Vec<FeedRecord> = (0..base_feed_count).map(numbered_feed).collect();
    writer.upsert_feeds(&base).await.unwrap();
    let segment_count = || async {
        SegmentIndexReader::open(&hypercore)
            .await
            .unwrap()
            .manifest
            .segments
            .len()
    };

    // One feed against 17: the base is too big to merge, so the feed is a delta.
    writer.upsert_feeds(&[numbered_feed(1000)]).await.unwrap();
    assert_eq!(segment_count().await, 2);
    // The one-feed delta is not much bigger than the next feed, so they merge.
    writer.upsert_feeds(&[numbered_feed(1001)]).await.unwrap();
    assert_eq!(segment_count().await, 2);
    // A batch as big as the base: everything merges.
    let big_batch: Vec<FeedRecord> = (2000..2000 + base_feed_count).map(numbered_feed).collect();
    writer.upsert_feeds(&big_batch).await.unwrap();
    assert_eq!(segment_count().await, 1);
}

/// Many one-feed updates: segment sizes grow geometrically from newest to oldest, so the
/// segment count stays logarithmic and each feed is rewritten a few times, not on every merge.
#[tokio::test]
async fn many_small_updates_keep_few_segments_and_write_little() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    let base: Vec<FeedRecord> = (0..1000).map(numbered_feed).collect();
    writer.upsert_feeds(&base).await.unwrap();
    let base_byte_length = hypercore.info().byte_length;

    let update_count = 300;
    let mut most_segments = 0;
    for number in 1000..1000 + update_count {
        writer.upsert_feeds(&[numbered_feed(number)]).await.unwrap();
        most_segments = most_segments.max(writer.manifest.segments.len());
    }
    let appended_by_updates = hypercore.info().byte_length - base_byte_length;

    assert!(most_segments <= 5, "{most_segments} segments");
    // Rewriting the whole index every 8 updates would append the base 37 times over.
    let full_merges_every_8_updates = u64::from(update_count / 8) * base_byte_length;
    assert!(
        appended_by_updates * 5 < full_merges_every_8_updates,
        "{appended_by_updates} bytes appended by updates, base {base_byte_length}"
    );
    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let found = reader
        .find_feeds_matching_all_terms("feed", usize::MAX)
        .await
        .unwrap();
    assert_eq!(found.len(), 1000 + update_count as usize);
}

#[tokio::test]
async fn max_results_counts_only_current_records() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    let shared_feed = |id_byte: u8, description: &str| {
        feed(
            id_byte,
            "Shared title",
            description,
            &format!("https://example.com/{id_byte}.xml"),
        )
    };
    // Big enough that a batch of 3 is written as a delta, not merged with it.
    let originals: Vec<FeedRecord> = (0..30).map(|id_byte| shared_feed(id_byte, "")).collect();
    writer.upsert_feeds(&originals).await.unwrap();
    let replacements: Vec<FeedRecord> = (0..3).map(|id_byte| shared_feed(id_byte, "new")).collect();
    writer.upsert_feeds(&replacements).await.unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    assert_eq!(reader.manifest.segments.len(), 2);
    let first_page = reader
        .find_feeds_matching_all_terms("shared", 5)
        .await
        .unwrap();
    // Newest segment first: the replacements, then the originals that were not replaced.
    assert_eq!(feed_ids(&first_page), [0, 1, 2, 3, 4]);
    assert_eq!(first_page[..3], replacements);
    let all = reader
        .find_feeds_matching_all_terms("shared", usize::MAX)
        .await
        .unwrap();
    assert_eq!(feed_ids(&all), (0..30).collect::<Vec<_>>());
}

#[tokio::test]
async fn reopened_writer_keeps_replacements() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    // Enough other feeds that the renamed one is written as a delta, replacing the original.
    let others = (100..100 + MERGE_SIZE_RATIO as u32).map(numbered_feed);
    let base: Vec<FeedRecord> = std::iter::once(rust_feed()).chain(others).collect();
    writer.upsert_feeds(&base).await.unwrap();
    let renamed = FeedRecord {
        title: "Ferris Weekly".to_owned(),
        description: String::new(),
        tags: Vec::new(),
        ..rust_feed()
    };
    writer
        .upsert_feeds(std::slice::from_ref(&renamed))
        .await
        .unwrap();
    assert_eq!(writer.manifest.segments.len(), 2);
    drop(writer);

    let mut reopened = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    reopened.merge_segments().await.unwrap();
    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert!(find("rust").await.unwrap().is_empty());
    assert_eq!(
        find("ferris").await.unwrap(),
        std::slice::from_ref(&renamed)
    );
}

#[tokio::test]
async fn removed_feeds_are_not_found_and_free_their_source_url() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();
    let length = hypercore.info().length;
    writer.remove_feeds(&[[1; 32], [99; 32]]).await.unwrap();
    assert_eq!(hypercore.info().length, length + 1, "only a manifest");

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert!(find("rust").await.unwrap().is_empty());
    assert_eq!(feed_ids(&find("cooking").await.unwrap()), [2]);
    let rust_source = reader
        .find_feed_by_source_url("https://example.com/rust.xml")
        .await
        .unwrap();
    assert_eq!(rust_source, None);

    let new_mirror = FeedRecord {
        feed_id: [3; 32],
        ..rust_feed()
    };
    writer.upsert_feeds(&[new_mirror]).await.unwrap();
    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let found = reader
        .find_feed_by_source_url("https://example.com/rust.xml")
        .await
        .unwrap();
    assert_eq!(found.map(|feed| feed.feed_id), Some([3; 32]));
}

#[tokio::test]
async fn removing_only_unknown_feeds_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let length = hypercore.info().length;
    writer.remove_feeds(&[[99; 32]]).await.unwrap();
    writer.remove_feeds(&[]).await.unwrap();
    assert_eq!(hypercore.info().length, length);
}

#[tokio::test]
async fn upserting_only_unchanged_feeds_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();
    let length = hypercore.info().length;
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    assert_eq!(hypercore.info().length, length);

    let renamed_rust_feed = FeedRecord {
        title: "Renamed".to_owned(),
        ..rust_feed()
    };
    writer
        .upsert_feeds(&[cooking_feed(), renamed_rust_feed])
        .await
        .unwrap();
    assert!(hypercore.info().length > length);
}

#[tokio::test]
async fn a_segment_left_with_no_live_feeds_is_dropped_and_cleared() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    let base: Vec<FeedRecord> = (0..MERGE_SIZE_RATIO as u32 * 2 + 1)
        .map(numbered_feed)
        .collect();
    writer.upsert_feeds(&base).await.unwrap();
    writer.upsert_feeds(&[numbered_feed(100)]).await.unwrap();
    assert_eq!(writer.manifest.segments.len(), 2);
    let delta_blocks = writer.manifest.segments[1].directory.blocks();

    writer
        .remove_feeds(&[numbered_feed(100).feed_id])
        .await
        .unwrap();
    assert_eq!(writer.manifest.segments.len(), 1);
    for block_index in delta_blocks {
        let block = hypercore
            .get_with_options(block_index, GetOptions::without_waiting())
            .await
            .unwrap();
        assert!(block.is_none(), "block {block_index} was not cleared");
    }

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    assert_eq!(reader.manifest.segments.len(), 1);
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert!(find("unique100").await.unwrap().is_empty());
    assert_eq!(find("unique3").await.unwrap(), [numbered_feed(3)]);

    // A reopened writer agrees, and builds on it.
    drop(writer);
    let mut reopened = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    reopened.upsert_feeds(&[numbered_feed(101)]).await.unwrap();
    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(find("unique101").await.unwrap(), [numbered_feed(101)]);
    assert_eq!(find("unique3").await.unwrap(), [numbered_feed(3)]);
}

#[tokio::test]
async fn removing_every_feed_leaves_an_index_that_matches_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();
    writer.remove_feeds(&[[1; 32], [2; 32]]).await.unwrap();
    assert!(writer.manifest.segments.is_empty());

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    assert!(
        reader
            .find_feeds_matching_all_terms("rust", usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
}

#[tokio::test]
async fn an_index_with_no_feeds_matches_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[]).await.unwrap();
    assert_eq!(hypercore.info().length, 0, "an empty batch writes nothing");
    writer.merge_segments().await.unwrap();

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
    let encode_manifest = || -> Result<_, compact_encoding::EncodingError> {
        Ok(to_encoded_bytes!(
            MANIFEST_FORMAT.to_owned(),
            "some-other-normalizer".to_owned(),
            0_u32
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

#[tokio::test]
async fn finds_feeds_by_id_current_record_only() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();
    let renamed = FeedRecord {
        title: "Ferris Weekly".to_owned(),
        ..rust_feed()
    };
    writer
        .upsert_feeds(std::slice::from_ref(&renamed))
        .await
        .unwrap();
    writer.remove_feeds(&[[2; 32]]).await.unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    assert_eq!(
        reader.find_feed_by_id(&[1; 32]).await.unwrap(),
        Some(renamed)
    );
    assert_eq!(reader.find_feed_by_id(&[2; 32]).await.unwrap(), None);
    assert_eq!(reader.find_feed_by_id(&[99; 32]).await.unwrap(), None);
}

#[tokio::test]
async fn finds_every_feed_by_id_across_record_blocks_and_segments() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    let feeds = many_feeds();
    writer.upsert_feeds(&feeds).await.unwrap();
    let renamed = FeedRecord {
        title: "Renamed".to_owned(),
        ..feeds[100].clone()
    };
    writer
        .upsert_feeds(std::slice::from_ref(&renamed))
        .await
        .unwrap();

    let reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    assert_eq!(reader.manifest.segments.len(), 2);
    assert!(
        reader.manifest.segments[0]
            .directory
            .first_feed_id_per_record_block
            .len()
            > 1
    );
    for feed in &feeds {
        let expected = if feed.feed_id == renamed.feed_id {
            &renamed
        } else {
            feed
        };
        let found = reader.find_feed_by_id(&feed.feed_id).await.unwrap();
        assert_eq!(found.as_ref(), Some(expected));
    }
    // An id between two stored ones, and one after them all.
    let mut between = feeds[7].feed_id;
    between[31] = 0xff;
    for missing in [[0xfe; 32], between] {
        assert_eq!(reader.find_feed_by_id(&missing).await.unwrap(), None);
    }
}

#[tokio::test]
async fn a_refreshed_reader_sees_updates() {
    let hypercore = memory_hypercore().await;
    let mut writer = SegmentIndexWriter::open(hypercore.clone()).await.unwrap();
    // A base too big to merge with a one-feed update, so the update below writes a delta and
    // clears nothing the stale reader needs: a reader on a merged-away segment waits forever
    // for its cleared blocks (see `TODO.md`).
    let mut base: Vec<FeedRecord> = (0..MERGE_SIZE_RATIO as u32 * 2 + 1)
        .map(numbered_feed)
        .collect();
    base.push(rust_feed());
    writer.upsert_feeds(&base).await.unwrap();
    let mut reader = SegmentIndexReader::open(&hypercore).await.unwrap();
    reader.refresh().await.unwrap();

    writer.upsert_feeds(&[cooking_feed()]).await.unwrap();
    writer.remove_feeds(&[[1; 32]]).await.unwrap();
    assert_eq!(writer.manifest.segments.len(), 2, "a delta, not a merge");
    // Until refreshed, the reader answers from the index as it was.
    assert_eq!(
        feed_ids(
            &reader
                .find_feeds_matching_all_terms("rust", usize::MAX)
                .await
                .unwrap()
        ),
        [1]
    );
    reader.refresh().await.unwrap();
    assert_eq!(reader.manifest.segments.len(), 2);
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(feed_ids(&find("cooking").await.unwrap()), [2]);
    assert!(find("rust").await.unwrap().is_empty());
}
