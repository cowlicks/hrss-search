use hyperbee::Hyperbee;
use hypercore::{Hypercore, HypercoreBuilder, Storage};
use search_core::{FeedRecord, FeedValidationError, SearchIndexReader, SearchIndexWriter};

use crate::{
    BeeIndexError, BeeIndexReader, BeeIndexWriter,
    keys::{NORMALIZER_KEY, get_value, term_key},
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

#[tokio::test]
async fn finds_feeds_by_terms_from_title_description_and_tags() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();

    let reader = BeeIndexReader::open(&hypercore).await.unwrap();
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
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();

    let reader = BeeIndexReader::open(&hypercore).await.unwrap();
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
        Err(BeeIndexError::Validation(
            FeedValidationError::InvalidSourceUrl { .. }
        ))
    ));
}

#[tokio::test]
async fn upsert_replaces_a_feed_and_drops_terms_and_source_it_no_longer_has() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();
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

    let reader = BeeIndexReader::open(&hypercore).await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert!(find("rust").await.unwrap().is_empty());
    assert_eq!(feed_ids(&find("ferris").await.unwrap()), [1]);
    assert_eq!(feed_ids(&find("dinners").await.unwrap()), [2]);
    let old_source = reader
        .find_feed_by_source_url("https://example.com/rust.xml")
        .await
        .unwrap();
    assert_eq!(old_source, None);
    let new_source = reader
        .find_feed_by_source_url("https://example.com/ferris.xml")
        .await
        .unwrap();
    assert_eq!(new_source, Some(renamed));
    // A term no feed has any more is deleted, not left as an empty list.
    let bee = Hyperbee::from_hypercore(hypercore).unwrap();
    assert_eq!(get_value(&bee, &term_key("rust")).await.unwrap(), None);
}

#[tokio::test]
async fn reopened_writer_keeps_existing_feeds_and_doc_ids() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    drop(writer);

    let mut reopened = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    reopened.upsert_feeds(&[cooking_feed()]).await.unwrap();

    let reader = BeeIndexReader::open(&hypercore).await.unwrap();
    let rust = reader
        .find_feeds_matching_all_terms("rust", usize::MAX)
        .await
        .unwrap();
    assert_eq!(feed_ids(&rust), [1]);
    let cooking = reader
        .find_feeds_matching_all_terms("cooking", usize::MAX)
        .await
        .unwrap();
    assert_eq!(feed_ids(&cooking), [2]);
}

#[tokio::test]
async fn invalid_or_duplicate_source_url_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let length_before = hypercore.info().length;

    let invalid = feed(3, "Bad", "", "not a url");
    assert!(matches!(
        writer.upsert_feeds(&[cooking_feed(), invalid]).await,
        Err(BeeIndexError::Validation(
            FeedValidationError::InvalidSourceUrl { .. }
        ))
    ));
    let same_source_as_indexed = feed(4, "Mirror", "", "https://EXAMPLE.com/rust.xml");
    assert!(matches!(
        writer.upsert_feeds(&[same_source_as_indexed]).await,
        Err(BeeIndexError::Validation(
            FeedValidationError::DuplicateSourceUrl { .. }
        ))
    ));
    let same_source_in_batch = feed(5, "Twin", "", "https://example.com/cooking.xml");
    assert!(matches!(
        writer
            .upsert_feeds(&[cooking_feed(), same_source_in_batch])
            .await,
        Err(BeeIndexError::Validation(
            FeedValidationError::DuplicateSourceUrl { .. }
        ))
    ));
    assert_eq!(hypercore.info().length, length_before);
}

#[tokio::test]
async fn an_index_with_another_normalizer_is_refused() {
    let hypercore = memory_hypercore().await;
    BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    let bee = Hyperbee::from_hypercore(hypercore.clone()).unwrap();
    bee.put(NORMALIZER_KEY, Some(b"some-other-v9"))
        .await
        .unwrap();

    assert!(matches!(
        BeeIndexReader::open(&hypercore).await,
        Err(BeeIndexError::NormalizerMismatch { .. })
    ));
    assert!(matches!(
        BeeIndexWriter::open(hypercore).await,
        Err(BeeIndexError::NormalizerMismatch { .. })
    ));
}

#[tokio::test]
async fn reader_on_an_empty_core_fails() {
    let hypercore = memory_hypercore().await;
    assert!(matches!(
        BeeIndexReader::open(&hypercore).await,
        Err(BeeIndexError::EmptyIndex)
    ));
}

#[tokio::test]
async fn returns_at_most_max_results() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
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

    let reader = BeeIndexReader::open(&hypercore).await.unwrap();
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
async fn removed_feeds_are_not_found_and_free_their_source_url() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer
        .upsert_feeds(&[rust_feed(), cooking_feed()])
        .await
        .unwrap();
    writer.remove_feeds(&[[1; 32], [99; 32]]).await.unwrap();

    let reader = BeeIndexReader::open(&hypercore).await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert!(find("rust").await.unwrap().is_empty());
    assert_eq!(feed_ids(&find("cooking").await.unwrap()), [2]);
    let rust_source = reader
        .find_feed_by_source_url("https://example.com/rust.xml")
        .await
        .unwrap();
    assert_eq!(rust_source, None);
    // A term only the removed feed had loses its key, rather than keeping an empty list.
    let bee = Hyperbee::from_hypercore(hypercore.clone()).unwrap();
    assert_eq!(bee.get(b"t/rust").await.unwrap(), None);

    let new_mirror = FeedRecord {
        feed_id: [3; 32],
        ..rust_feed()
    };
    writer.upsert_feeds(&[new_mirror]).await.unwrap();
}

#[tokio::test]
async fn removing_only_unknown_feeds_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let length = hypercore.info().length;
    writer.remove_feeds(&[[99; 32]]).await.unwrap();
    writer.remove_feeds(&[]).await.unwrap();
    assert_eq!(hypercore.info().length, length);
}

#[tokio::test]
async fn upserting_only_unchanged_feeds_writes_nothing() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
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
async fn finds_feeds_by_id_current_record_only() {
    let hypercore = memory_hypercore().await;
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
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

    let reader = BeeIndexReader::open(&hypercore).await.unwrap();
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
    let mut writer = BeeIndexWriter::open(hypercore.clone()).await.unwrap();
    writer.upsert_feeds(&[rust_feed()]).await.unwrap();
    let mut reader = BeeIndexReader::open(&hypercore).await.unwrap();
    reader.refresh().await.unwrap();

    writer.upsert_feeds(&[cooking_feed()]).await.unwrap();
    writer.remove_feeds(&[[1; 32]]).await.unwrap();
    // Every query reads the core at its current length, so the update shows at once.
    assert!(
        reader
            .find_feeds_matching_all_terms("rust", usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
    reader.refresh().await.unwrap();
    let find = |query: &'static str| reader.find_feeds_matching_all_terms(query, usize::MAX);
    assert_eq!(feed_ids(&find("cooking").await.unwrap()), [2]);
    assert!(find("rust").await.unwrap().is_empty());
}
