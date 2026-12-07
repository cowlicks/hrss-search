//! Builds one backend's index, replicates it to a sparse reader, and measures what reading costs.

use std::time::Duration;

use anyhow::{Context, bail, ensure};
use hypercore::{Hypercore, HypercoreBuilder, PartialKeypair, Storage, replication::UpdateOptions};
use search_core::{FeedRecord, SearchIndexReader, SearchIndexWriter};
use tokio::time::Instant;

use crate::{
    Backend,
    link::{LinkCounters, connected_pair},
};

/// Longest a single step may wait. Clock time is paused, so this costs nothing unless
/// replication is stuck, in which case the step fails instead of hanging.
const STEP_TIMEOUT: Duration = Duration::from_secs(600);

/// Most results a query asks for: one page, as a search screen would show.
pub const RESULTS_PER_QUERY: usize = 20;

/// What one step cost the reader.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Cost {
    /// Blocks the reader did not have before and has after.
    pub blocks_fetched: u64,
    /// Bytes the reader received, including protocol overhead.
    pub bytes_received: u64,
    /// Sequential round trips: elapsed time divided by the injected round-trip latency.
    pub round_trips: f64,
}

/// Everything measured for one backend on one corpus.
#[derive(Debug, Clone)]
pub struct Measurements {
    /// [`Backend::NAME`].
    pub backend: &'static str,
    /// Feeds in the index.
    pub feed_count: usize,
    /// Length of the index core after the initial write.
    pub index_block_count: u64,
    /// Bytes of block data in the index core after the initial write.
    pub index_byte_length: u64,
    /// Blocks the writer appended to add one feed.
    pub update_appended_block_count: u64,
    /// Bytes of block data the writer appended to add one feed.
    pub update_appended_byte_length: u64,
    /// Opening a reader on a replica that knows the length but holds no blocks.
    pub open: Cost,
    /// Each query, in order.
    pub per_query: Vec<Cost>,
    /// How many feeds each query returned, in order, at most [`RESULTS_PER_QUERY`]. Backends
    /// that fetch each result's record pay for every one.
    pub per_query_match_count: Vec<usize>,
    /// After the writer adds one feed and the reader has learned the new length: opening a new
    /// reader. Learning the length is left out, since a connected reader is told it.
    pub reopen_after_update: Cost,
    /// The same queries again on the reopened reader, in order: what staying current costs a
    /// backend that reads the index lazily, as cached blocks go stale.
    pub per_query_after_update: Vec<Cost>,
}

/// Measures backend `B` on `feeds`, running `queries` against it.
///
/// Run it on a tokio runtime with a paused clock (`start_paused = true`): the injected latency
/// then costs no real time, and elapsed time counts round trips exactly. Every query must match
/// at least one feed, and the feed added for the update must be found afterwards; either failing
/// is an error.
pub async fn measure_backend<B: Backend>(
    feeds: &[FeedRecord],
    queries: &[String],
    round_trip_latency: Duration,
) -> anyhow::Result<Measurements> {
    let writer_core = HypercoreBuilder::new(Storage::new_memory().await?)
        .build()
        .await?;
    let mut writer = B::open_writer(writer_core.clone()).await?;
    writer.upsert_feeds(feeds).await?;
    let index_block_count = writer_core.info().length;
    let index_byte_length = writer_core.info().byte_length;

    let reader_core = HypercoreBuilder::new(Storage::new_memory().await?)
        .key_pair(PartialKeypair {
            public: writer_core.key_pair().public,
            secret: None,
        })
        .build()
        .await?;
    let (writer_link, reader_link, counters) = connected_pair(round_trip_latency);
    // Both ends' replication is polled next to the measurements below, the whole time, as a
    // connected peer's would be. Nothing is spawned.
    let writer_replication = writer_core.replicate(writer_link);
    let reader_replication = reader_core.replicate(reader_link);

    let probe = Probe {
        reader_core: &reader_core,
        counters: &counters,
        round_trip_latency,
    };
    let measuring = async {
        wait_for_new_length(&reader_core, round_trip_latency)
            .await
            .context("connecting")?;

        let start = probe.start();
        let reader = within_step_timeout("opening", B::open_reader(&reader_core)).await?;
        let open = probe.cost_since(start);

        let (per_query, per_query_match_count) = run_queries(&reader, queries, &probe).await?;

        let added_feed = FeedRecord {
            feed_id: [0xff; 32],
            title: "Added after the first snapshot".to_owned(),
            description: String::new(),
            source_url: "https://feeds.example.com/added.xml".to_owned(),
            tags: Vec::new(),
        };
        let before_update = writer_core.info();
        writer
            .upsert_feeds(std::slice::from_ref(&added_feed))
            .await?;
        let after_update = writer_core.info();
        wait_for_new_length(&reader_core, round_trip_latency)
            .await
            .context("updating")?;
        let start = probe.start();
        let updated_reader = within_step_timeout("reopening", B::open_reader(&reader_core)).await?;
        let reopen_after_update = probe.cost_since(start);
        let (per_query_after_update, _) = run_queries(&updated_reader, queries, &probe).await?;
        ensure!(
            updated_reader
                .find_feed_by_source_url(&added_feed.source_url)
                .await?
                .is_some(),
            "the feed added in the update was not found"
        );

        Ok(Measurements {
            backend: B::NAME,
            feed_count: feeds.len(),
            index_block_count,
            index_byte_length,
            update_appended_block_count: after_update.length - before_update.length,
            update_appended_byte_length: after_update.byte_length - before_update.byte_length,
            open,
            per_query,
            per_query_match_count,
            reopen_after_update,
            per_query_after_update,
        })
    };
    tokio::select! {
        result = writer_replication => bail!("the writer's replication ended first: {result:?}"),
        result = reader_replication => bail!("the reader's replication ended first: {result:?}"),
        measurements = measuring => measurements,
    }
}

/// Runs each query in turn, returning what each cost and how many feeds it returned. Every
/// query must return at least one feed.
async fn run_queries(
    reader: &impl SearchIndexReader,
    queries: &[String],
    probe: &Probe<'_>,
) -> anyhow::Result<(Vec<Cost>, Vec<usize>)> {
    let mut per_query = Vec::with_capacity(queries.len());
    let mut per_query_match_count = Vec::with_capacity(queries.len());
    for query in queries {
        let start = probe.start();
        let found = within_step_timeout("querying", async {
            Ok(reader
                .find_feeds_matching_all_terms(query, RESULTS_PER_QUERY)
                .await?)
        })
        .await?;
        per_query.push(probe.cost_since(start));
        ensure!(!found.is_empty(), "query {query:?} matched nothing");
        per_query_match_count.push(found.len());
    }
    Ok((per_query, per_query_match_count))
}

/// Runs one step, failing if it takes longer than [`STEP_TIMEOUT`] of clock time.
async fn within_step_timeout<T>(
    step: &str,
    future: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(STEP_TIMEOUT, future)
        .await
        .with_context(|| format!("{step} took longer than {STEP_TIMEOUT:?}"))?
        .with_context(|| format!("{step} failed"))
}

/// Waits until the reader's length grows.
///
/// [`Hypercore::update`] answers `false` at once while the writer's announcement of a new length
/// is still on its way, so this asks again every `poll_interval` until it arrives.
async fn wait_for_new_length(
    reader_core: &Hypercore,
    poll_interval: Duration,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + STEP_TIMEOUT;
    loop {
        let options = UpdateOptions {
            timeout: Some(STEP_TIMEOUT),
            ..Default::default()
        };
        if reader_core.update(options).await? {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "the reader's length did not grow within {STEP_TIMEOUT:?}"
        );
        tokio::time::sleep(poll_interval).await;
    }
}

struct Probe<'a> {
    reader_core: &'a Hypercore,
    counters: &'a LinkCounters,
    round_trip_latency: Duration,
}

#[derive(Clone, Copy)]
struct ProbeStart {
    at: Instant,
    blocks_held: u64,
    bytes_received: u64,
}

impl Probe<'_> {
    fn start(&self) -> ProbeStart {
        ProbeStart {
            at: Instant::now(),
            blocks_held: self.blocks_held(),
            bytes_received: self.counters.bytes_received(),
        }
    }

    fn cost_since(&self, start: ProbeStart) -> Cost {
        Cost {
            blocks_fetched: self.blocks_held() - start.blocks_held,
            bytes_received: self.counters.bytes_received() - start.bytes_received,
            round_trips: start.at.elapsed().as_secs_f64() / self.round_trip_latency.as_secs_f64(),
        }
    }

    fn blocks_held(&self) -> u64 {
        let length = self.reader_core.info().length;
        (0..length)
            .filter(|&block_index| self.reader_core.has(block_index))
            .count() as u64
    }
}
