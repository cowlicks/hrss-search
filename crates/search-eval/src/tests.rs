use std::time::Duration;

use crate::{SegmentsBackend, SnapshotBackend, generate_feeds, measure_backend, pick_queries};

#[test]
fn corpus_is_deterministic_and_queries_come_from_titles() {
    let feeds = generate_feeds(50, 7);
    assert_eq!(feeds, generate_feeds(50, 7));
    assert_ne!(feeds, generate_feeds(50, 8));
    let queries = pick_queries(&feeds, 10, 3);
    assert_eq!(queries.len(), 10);
    for query in &queries {
        assert!(
            feeds
                .iter()
                .any(|feed| feed.title.starts_with(query.as_str())),
            "query {query:?} is not the start of any title"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn snapshot_reader_fetches_every_block_once_and_queries_fetch_none() {
    let feeds = generate_feeds(500, 1);
    let queries = pick_queries(&feeds, 5, 2);
    let round_trip_latency = Duration::from_millis(100);

    let measurements = measure_backend::<SnapshotBackend>(&feeds, &queries, round_trip_latency)
        .await
        .unwrap();

    assert_eq!(measurements.feed_count, 500);
    assert!(
        measurements.index_block_count >= 2,
        "data blocks and a manifest"
    );
    assert_eq!(
        measurements.open.blocks_fetched,
        measurements.index_block_count
    );
    assert!(measurements.open.bytes_received > 0);
    assert!(measurements.open.round_trips >= 1.0);
    assert_eq!(measurements.per_query.len(), 5);
    for query_cost in &measurements.per_query {
        assert_eq!(query_cost.blocks_fetched, 0);
        assert_eq!(query_cost.round_trips, 0.0);
    }
    // One more feed is not enough for another data block, so the new snapshot is the same size.
    assert_eq!(
        measurements.refresh_after_update.blocks_fetched,
        measurements.index_block_count
    );
}

/// More than 32 data blocks: concurrent `get`s of that many blocks hang in `hypercore` (see
/// `TODO.md`), so this checks the snapshot downloads them as a range, several per round trip.
#[tokio::test(start_paused = true)]
async fn snapshot_open_fetches_many_blocks_per_round_trip() {
    let feeds = generate_feeds(8_000, 1);
    let queries = pick_queries(&feeds, 1, 2);

    let measurements =
        measure_backend::<SnapshotBackend>(&feeds, &queries, Duration::from_millis(100))
            .await
            .unwrap();

    assert!(measurements.index_block_count > 33);
    assert_eq!(
        measurements.open.blocks_fetched,
        measurements.index_block_count
    );
    assert!(
        measurements.open.round_trips < measurements.index_block_count as f64 / 4.0,
        "{} round trips for {} blocks",
        measurements.open.round_trips,
        measurements.index_block_count
    );
}

/// Enough feeds for many blocks in each section: opening fetches only the manifest, and a query
/// fetches its posting blocks together, then its record blocks together.
#[tokio::test(start_paused = true)]
async fn segments_open_fetches_the_manifest_and_queries_take_a_few_round_trips() {
    let feeds = generate_feeds(8_000, 1);
    let queries = pick_queries(&feeds, 10, 2);

    let measurements =
        measure_backend::<SegmentsBackend>(&feeds, &queries, Duration::from_millis(100))
            .await
            .unwrap();

    assert!(measurements.index_block_count > 33);
    assert_eq!(measurements.open.blocks_fetched, 1);
    assert_eq!(measurements.open.round_trips, 1.0);
    for query_cost in measurements
        .per_query
        .iter()
        .chain(&measurements.per_query_after_update)
    {
        // Posting blocks, then record blocks: up to 20 of them, 16 requested at a time.
        assert!(
            query_cost.round_trips <= 3.0,
            "{} round trips",
            query_cost.round_trips
        );
    }
    // A delta segment for one feed: a record block, a posting block, a source block, and the
    // manifest. Its blocks are new; the rest of the index stays valid.
    assert_eq!(measurements.update_appended_block_count, 4);
    assert_eq!(measurements.refresh_after_update.blocks_fetched, 1);
}
