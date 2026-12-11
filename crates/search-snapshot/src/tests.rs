use hypercore::{GetOptions, Hypercore, HypercoreBuilder, Storage};
use search_core::{FeedRecord, FeedValidationError, SearchIndexReader, SearchIndexWriter};

use crate::{DATA_BLOCK_SIZE, SnapshotError, SnapshotIndexReader, SnapshotIndexWriter};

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

#[tokio::test]
async fn finds_feeds_by_terms_from_title_description_and_tags() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();

    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    assert_eq!(reader.feed_count(), 2);
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(feed_ids(&find("RUST").await.unwrap()), [1]);
    assert_eq!(feed_ids(&find("shipping programming").await.unwrap()), [1]);
    assert_eq!(feed_ids(&find("dinners").await.unwrap()), [2]);
    assert!(find("rust dinners").await.unwrap().is_empty());
    assert!(find("unknown").await.unwrap().is_empty());
    assert!(find(" -- ").await.unwrap().is_empty());
}

#[tokio::test]
async fn finds_feeds_by_normalized_source_url() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();

    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    let found = reader
        .find_feed_by_source_url("HTTPS://EXAMPLE.com/rust.xml#top")
        .await
        .unwrap();
    assert_eq!(found, Some(rust_feed()));
    let not_found = reader
        .find_feed_by_source_url("https://example.com/other.xml")
        .await
        .unwrap();
    assert_eq!(not_found, None);
    assert!(matches!(
        reader.find_feed_by_source_url("not a url").await,
        Err(SnapshotError::Validation(
            FeedValidationError::InvalidSourceUrl { .. }
        ))
    ));
}

#[tokio::test]
async fn upsert_replaces_a_feed_with_the_same_id() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let renamed = FeedRecord {
        title: "Ferris Weekly".to_owned(),
        description: String::new(),
        tags: Vec::new(),
        ..rust_feed()
    };
    writer.upsert_feeds(&[renamed]).await.unwrap();

    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    assert_eq!(reader.feed_count(), 1);
    assert!(
        reader
            .find_feeds_matching_all_terms("rust", usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
    let found = reader
        .find_feeds_matching_all_terms("ferris", usize::MAX)
        .await
        .unwrap();
    assert_eq!(feed_ids(&found), [1]);
}

#[tokio::test]
async fn removed_feeds_are_not_found_and_free_their_source_url() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();
    writer.remove_feeds(&[[1; 32], [99; 32]]).await.unwrap();

    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    assert_eq!(reader.feed_count(), 1);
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
}

#[tokio::test]
async fn removing_only_unknown_feeds_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let length = hypercore.info().length;
    writer.remove_feeds(&[[99; 32]]).await.unwrap();
    writer.remove_feeds(&[]).await.unwrap();
    assert_eq!(hypercore.info().length, length);
}

#[tokio::test]
async fn upserting_only_unchanged_feeds_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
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
async fn reopened_writer_keeps_existing_feeds() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    drop(writer);

    let mut reopened = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    reopened.upsert_feeds(&[cooking_feed()]).await.unwrap();

    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    assert_eq!(reader.feed_count(), 2);
}

#[tokio::test]
async fn invalid_or_duplicate_source_url_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let length_before = hypercore.info().length;

    let invalid = feed(3, "Bad", "", "not a url");
    assert!(matches!(
        writer.upsert_feeds(&[cooking_feed(), invalid]).await,
        Err(SnapshotError::Validation(
            FeedValidationError::InvalidSourceUrl { .. }
        ))
    ));
    let same_source = feed(4, "Mirror", "", "https://EXAMPLE.com/rust.xml");
    assert!(matches!(
        writer.upsert_feeds(&[same_source]).await,
        Err(SnapshotError::Validation(
            FeedValidationError::DuplicateSourceUrl { .. }
        ))
    ));
    assert_eq!(hypercore.info().length, length_before);

    // The refused feeds didn't stay in the writer's memory either.
    writer.upsert_feeds(&[]).await.unwrap();
    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    assert_eq!(reader.feed_count(), 1);
}

#[tokio::test]
async fn snapshot_spans_several_blocks_and_the_previous_one_is_cleared() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    let long_description = "word ".repeat(1000);
    let feeds: Vec<FeedRecord> = (0..=200)
        .map(|id_byte| {
            feed(
                id_byte,
                &format!("Feed {id_byte}"),
                &long_description,
                &format!("https://example.com/{id_byte}.xml"),
            )
        })
        .collect();
    writer.upsert_feeds(&feeds).await.unwrap();
    let first_snapshot_length = hypercore.info().length;
    assert!(
        first_snapshot_length > 2,
        "{} feeds of over 5 KB should not fit in one {DATA_BLOCK_SIZE} byte block",
        feeds.len()
    );

    let retitled_feed = FeedRecord {
        title: "Retitled".to_owned(),
        ..feeds[0].clone()
    };
    writer.upsert_feeds(&[retitled_feed]).await.unwrap();
    let local_only = GetOptions::without_waiting;
    for block_index in 0..first_snapshot_length {
        let block = hypercore
            .get_with_options(block_index, local_only())
            .await
            .unwrap();
        assert!(block.is_none(), "block {block_index} was not cleared");
    }
    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    assert_eq!(reader.feed_count(), feeds.len());
    let found = reader
        .find_feeds_matching_all_terms("feed 7", usize::MAX)
        .await
        .unwrap();
    assert_eq!(feed_ids(&found), [7]);
}

#[tokio::test]
async fn reader_on_an_empty_core_fails() {
    let hypercore = memory_hypercore().await;
    assert!(matches!(
        SnapshotIndexReader::load(&hypercore).await,
        Err(SnapshotError::EmptyCore)
    ));
}

#[tokio::test]
async fn a_last_block_that_is_not_a_manifest_fails() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    hypercore.append(b"\x05hello").await.unwrap();

    assert!(matches!(
        SnapshotIndexReader::load(&hypercore).await,
        Err(SnapshotError::InvalidManifest(_))
    ));
    assert!(matches!(
        SnapshotIndexWriter::open(hypercore).await,
        Err(SnapshotError::InvalidManifest(_))
    ));
}

#[tokio::test]
async fn returns_at_most_max_results() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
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

    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    let found = reader
        .find_feeds_matching_all_terms("shared", 3)
        .await
        .unwrap();
    assert_eq!(found.len(), 3);
    let none = reader
        .find_feeds_matching_all_terms("shared", 0)
        .await
        .unwrap();
    assert!(none.is_empty());
}

#[tokio::test]
async fn finds_feeds_by_id_current_record_only() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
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

    let reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    assert_eq!(
        reader.find_feed_by_id(&[1; 32]).await.unwrap(),
        Some(renamed)
    );
    assert_eq!(reader.find_feed_by_id(&[2; 32]).await.unwrap(), None);
    assert_eq!(reader.find_feed_by_id(&[99; 32]).await.unwrap(), None);
}

#[tokio::test]
async fn a_refreshed_reader_sees_updates() {
    let hypercore = memory_hypercore().await;
    let mut writer = SnapshotIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let mut reader = SnapshotIndexReader::load(&hypercore).await.unwrap();
    reader.refresh().await.unwrap();

    writer.upsert_feeds(&[cooking_feed()]).await.unwrap();
    writer.remove_feeds(&[[1; 32]]).await.unwrap();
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
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(feed_ids(&find("cooking").await.unwrap()), [2]);
    assert!(find("rust").await.unwrap().is_empty());
}
