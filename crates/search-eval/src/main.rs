//! Runs every backend on synthetic corpora of several sizes and prints a table of the costs.
//!
//! Usage: `cargo run --release -p search-eval [feed counts...]`, e.g. `-- 1000 10000`.

use std::time::Duration;

use search_eval::{
    Backend, BeeBackend, Measurements, SegmentsBackend, SnapshotBackend, generate_feeds,
    measure_backend, pick_queries,
};

const DEFAULT_FEED_COUNTS: [u32; 3] = [1_000, 10_000, 50_000];
const QUERY_COUNT: usize = 20;
const ROUND_TRIP_LATENCY: Duration = Duration::from_millis(100);
const CORPUS_SEED: u64 = 1;
const QUERY_SEED: u64 = 2;

#[tokio::main(flavor = "current_thread", start_paused = true)]
async fn main() -> anyhow::Result<()> {
    let feed_counts: Vec<u32> = match std::env::args().skip(1).map(|arg| arg.parse()).collect() {
        Ok(counts) if Vec::is_empty(&counts) => DEFAULT_FEED_COUNTS.to_vec(),
        Ok(counts) => counts,
        Err(error) => anyhow::bail!("feed counts must be numbers: {error}"),
    };
    println!(
        "Round trips are sequential {}ms round trips. Queries: median and maximum over \
         {QUERY_COUNT}.\n",
        ROUND_TRIP_LATENCY.as_millis()
    );
    println!(
        "| backend | feeds | index blocks | index MiB | open: blocks | open: KiB \
         | open: round trips | query: results | query: blocks | query: round trips \
         | query: max round trips | update: blocks appended | update: KiB appended \
         | refresh: blocks | refresh: KiB | refresh: round trips \
         | query after update: blocks | query after update: round trips |"
    );
    println!(
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    );
    for feed_count in feed_counts {
        let feeds = generate_feeds(feed_count, CORPUS_SEED);
        let queries = pick_queries(&feeds, QUERY_COUNT, QUERY_SEED);
        print_row(&run::<SnapshotBackend>(&feeds, &queries).await?);
        print_row(&run::<BeeBackend>(&feeds, &queries).await?);
        print_row(&run::<SegmentsBackend>(&feeds, &queries).await?);
    }
    Ok(())
}

async fn run<B: Backend>(
    feeds: &[search_core::FeedRecord],
    queries: &[String],
) -> anyhow::Result<Measurements> {
    measure_backend::<B>(feeds, queries, ROUND_TRIP_LATENCY).await
}

fn print_row(measurements: &Measurements) {
    let query_round_trips: Vec<f64> = measurements
        .per_query
        .iter()
        .map(|cost| cost.round_trips)
        .collect();
    let query_blocks: Vec<f64> = measurements
        .per_query
        .iter()
        .map(|cost| cost.blocks_fetched as f64)
        .collect();
    let query_matches: Vec<f64> = measurements
        .per_query_match_count
        .iter()
        .map(|&count| count as f64)
        .collect();
    let round_trips_after_update: Vec<f64> = measurements
        .per_query_after_update
        .iter()
        .map(|cost| cost.round_trips)
        .collect();
    let blocks_after_update: Vec<f64> = measurements
        .per_query_after_update
        .iter()
        .map(|cost| cost.blocks_fetched as f64)
        .collect();
    let kib = |bytes: u64| bytes as f64 / 1024.0;
    println!(
        "| {} | {} | {} | {:.1} | {} | {:.0} | {:.1} | {:.0} | {:.0} | {:.1} | {:.1} | {} | {:.0} | {} | {:.0} | {:.1} | {:.0} | {:.1} |",
        measurements.backend,
        measurements.feed_count,
        measurements.index_block_count,
        kib(measurements.index_byte_length) / 1024.0,
        measurements.open.blocks_fetched,
        kib(measurements.open.bytes_received),
        measurements.open.round_trips,
        median(&query_matches),
        median(&query_blocks),
        median(&query_round_trips),
        query_round_trips.iter().copied().fold(0.0, f64::max),
        measurements.update_appended_block_count,
        kib(measurements.update_appended_byte_length),
        measurements.refresh_after_update.blocks_fetched,
        kib(measurements.refresh_after_update.bytes_received),
        measurements.refresh_after_update.round_trips,
        median(&blocks_after_update),
        median(&round_trips_after_update),
    );
}

fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    match sorted.len() {
        0 => f64::NAN,
        length if length % 2 == 1 => sorted[length / 2],
        length => (sorted[length / 2 - 1] + sorted[length / 2]) / 2.0,
    }
}
