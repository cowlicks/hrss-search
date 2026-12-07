use hypercore::Hypercore;
use search_bee::{BeeIndexReader, BeeIndexWriter};
use search_core::{SearchIndexReader, SearchIndexWriter};
use search_segments::{SegmentIndexReader, SegmentIndexWriter};
use search_snapshot::{SnapshotIndexReader, SnapshotIndexWriter};

/// How the harness opens one backend's writer and reader. Everything else goes through the
/// `search-core` traits.
#[expect(
    async_fn_in_trait,
    reason = "no tasks are spawned (structured concurrency), so futures need not be Send"
)]
pub trait Backend {
    /// Name shown in reports.
    const NAME: &'static str;
    /// The backend's writer.
    type Writer: SearchIndexWriter;
    /// The backend's reader.
    type Reader: SearchIndexReader;

    /// Opens a writer on the curator's core.
    async fn open_writer(hypercore: Hypercore) -> anyhow::Result<Self::Writer>;
    /// Opens a reader on a replica whose length is already up to date.
    async fn open_reader(hypercore: &Hypercore) -> anyhow::Result<Self::Reader>;
}

/// [`search_snapshot`]: the whole index as one snapshot.
#[derive(Debug)]
pub struct SnapshotBackend;

impl Backend for SnapshotBackend {
    const NAME: &'static str = "snapshot";
    type Writer = SnapshotIndexWriter;
    type Reader = SnapshotIndexReader;

    async fn open_writer(hypercore: Hypercore) -> anyhow::Result<Self::Writer> {
        Ok(SnapshotIndexWriter::open(hypercore).await?)
    }

    async fn open_reader(hypercore: &Hypercore) -> anyhow::Result<Self::Reader> {
        Ok(SnapshotIndexReader::load(hypercore).await?)
    }
}

/// [`search_bee`]: an inverted index in a Hyperbee.
#[derive(Debug)]
pub struct BeeBackend;

impl Backend for BeeBackend {
    const NAME: &'static str = "bee";
    type Writer = BeeIndexWriter;
    type Reader = BeeIndexReader;

    async fn open_writer(hypercore: Hypercore) -> anyhow::Result<Self::Writer> {
        Ok(BeeIndexWriter::open(hypercore).await?)
    }

    async fn open_reader(hypercore: &Hypercore) -> anyhow::Result<Self::Reader> {
        Ok(BeeIndexReader::open(hypercore).await?)
    }
}

/// [`search_segments`]: sorted, immutable segments with a manifest as the last block.
#[derive(Debug)]
pub struct SegmentsBackend;

impl Backend for SegmentsBackend {
    const NAME: &'static str = "segments";
    type Writer = SegmentIndexWriter;
    type Reader = SegmentIndexReader;

    async fn open_writer(hypercore: Hypercore) -> anyhow::Result<Self::Writer> {
        Ok(SegmentIndexWriter::open(hypercore).await?)
    }

    async fn open_reader(hypercore: &Hypercore) -> anyhow::Result<Self::Reader> {
        Ok(SegmentIndexReader::open(hypercore).await?)
    }
}
