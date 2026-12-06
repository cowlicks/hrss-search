use std::time::Duration;

use crate::{SnapshotBackend, generate_feeds, measure_backend, pick_queries};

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
        measurements.reopen_after_update.blocks_fetched,
        measurements.index_block_count
    );
}
