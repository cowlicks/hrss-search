//! Runs every backend on synthetic corpora of several sizes and prints a table of the costs.
//!
//! Usage: `cargo run --release -p search-eval [feed counts...]`, e.g. `-- 1000 10000`.

use std::time::Duration;

use search_eval::{
    Backend, Cost, Measurements, SnapshotBackend, generate_feeds, measure_backend, pick_queries,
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
        "Round trips are sequential {}ms round trips. Queries: mean over {QUERY_COUNT}.\n",
        ROUND_TRIP_LATENCY.as_millis()
    );
    println!(
        "| backend | feeds | index blocks | open: blocks | open: KiB | open: round trips \
         | query: blocks | query: round trips | reopen: blocks | reopen: KiB | reopen: round trips |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for feed_count in feed_counts {
        let feeds = generate_feeds(feed_count, CORPUS_SEED);
        let queries = pick_queries(&feeds, QUERY_COUNT, QUERY_SEED);
        print_row(&run::<SnapshotBackend>(&feeds, &queries).await?);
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
    let query_count = measurements.per_query.len() as f64;
    let mean = |field: fn(&Cost) -> f64| {
        measurements.per_query.iter().map(field).sum::<f64>() / query_count
    };
    let kib = |bytes: u64| bytes as f64 / 1024.0;
    println!(
        "| {} | {} | {} | {} | {:.0} | {:.1} | {:.1} | {:.1} | {} | {:.0} | {:.1} |",
        measurements.backend,
        measurements.feed_count,
        measurements.index_block_count,
        measurements.open.blocks_fetched,
        kib(measurements.open.bytes_received),
        measurements.open.round_trips,
        mean(|cost| cost.blocks_fetched as f64),
        mean(|cost| cost.round_trips),
        measurements.reopen_after_update.blocks_fetched,
        kib(measurements.reopen_after_update.bytes_received),
        measurements.reopen_after_update.round_trips,
    );
}
