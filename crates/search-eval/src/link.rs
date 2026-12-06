//! An in-memory connection between two cores that counts traffic and delays it.

use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures::{Sink, Stream};
use hypercore_handshake::{
    Cipher, CipherIo, CipherTrait,
    state_machine::{SecStream, hc_specific::generate_keypair},
};
use tokio::time::{Instant, Sleep};
use tokio_util::compat::TokioAsyncReadCompatExt;
use uint24le_framing::Uint24LELengthPrefixedFraming;

/// Room in the in-memory pipe each way.
const PIPE_CAPACITY: usize = 1024 * 1024;

/// Traffic seen by the reader's end of a [`connected_pair`], in frames after encryption.
#[derive(Debug, Default)]
pub struct LinkCounters {
    bytes_received: AtomicU64,
    bytes_sent: AtomicU64,
}

impl LinkCounters {
    /// Bytes the reader has received.
    pub fn bytes_received(&self) -> u64 {
        self.bytes_received.load(Ordering::Relaxed)
    }

    /// Bytes the reader has sent.
    pub fn bytes_sent(&self) -> u64 {
        self.bytes_sent.load(Ordering::Relaxed)
    }
}

/// Connects a writer and a reader over an encrypted in-memory pipe.
///
/// Every frame the reader receives arrives `round_trip_latency` after it was sent, and frames
/// to the writer arrive at once. A request and its answer therefore cost one
/// `round_trip_latency`, so with a paused clock, elapsed time divided by it is the number of
/// sequential round trips. Frames stay pipelined: a burst sent together arrives together.
pub fn connected_pair(
    round_trip_latency: Duration,
) -> (
    impl CipherTrait + 'static,
    impl CipherTrait + 'static,
    Arc<LinkCounters>,
) {
    let (writer_end, reader_end) = tokio::io::duplex(PIPE_CAPACITY);
    let counters = Arc::new(LinkCounters::default());
    let reader_io = MeasuredIo {
        inner: Uint24LELengthPrefixedFraming::new(reader_end.compat()),
        incoming_latency: round_trip_latency,
        in_flight: VecDeque::new(),
        delivery_timer: Box::pin(tokio::time::sleep(Duration::ZERO)),
        inner_ended: false,
        counters: counters.clone(),
    };
    let writer_io = Uint24LELengthPrefixedFraming::new(writer_end.compat());
    let keypair = generate_keypair().expect("generating a keypair");
    let writer = Cipher::new(
        Some(boxed_io(writer_io)),
        SecStream::new_initiator_xx(&[])
            .expect("starting a handshake")
            .into(),
    );
    let reader = Cipher::new(
        Some(boxed_io(reader_io)),
        SecStream::new_responder_xx(&keypair, &[])
            .expect("starting a handshake")
            .into(),
    );
    (writer, reader, counters)
}

fn boxed_io(
    io: impl CipherIo<Error = std::io::Error>,
) -> Box<dyn CipherIo<Error = std::io::Error>> {
    Box::new(io)
}

/// Frame IO that counts bytes both ways and delays incoming frames.
struct MeasuredIo<Io> {
    inner: Io,
    incoming_latency: Duration,
    /// Frames received from `inner`, with when they may be delivered, oldest first.
    in_flight: VecDeque<(Instant, Vec<u8>)>,
    delivery_timer: Pin<Box<Sleep>>,
    inner_ended: bool,
    counters: Arc<LinkCounters>,
}

impl<Io> Stream for MeasuredIo<Io>
where
    Io: Stream<Item = std::io::Result<Vec<u8>>> + Unpin,
{
    type Item = std::io::Result<Vec<u8>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        // Take everything that has arrived, so each frame's delay starts when it was sent.
        while !this.inner_ended {
            match Pin::new(&mut this.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    this.counters
                        .bytes_received
                        .fetch_add(frame.len() as u64, Ordering::Relaxed);
                    let deliver_at = Instant::now() + this.incoming_latency;
                    this.in_flight.push_back((deliver_at, frame));
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => this.inner_ended = true,
                Poll::Pending => break,
            }
        }
        let Some(&(deliver_at, _)) = this.in_flight.front() else {
            return if this.inner_ended {
                Poll::Ready(None)
            } else {
                Poll::Pending
            };
        };
        this.delivery_timer.as_mut().reset(deliver_at);
        match this.delivery_timer.as_mut().poll(cx) {
            Poll::Ready(()) => {
                let (_, frame) = this.in_flight.pop_front().expect("front was just seen");
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<Io> Sink<Vec<u8>> for MeasuredIo<Io>
where
    Io: Sink<Vec<u8>, Error = std::io::Error> + Unpin,
{
    type Error = std::io::Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, frame: Vec<u8>) -> Result<(), Self::Error> {
        let this = self.get_mut();
        this.counters
            .bytes_sent
            .fetch_add(frame.len() as u64, Ordering::Relaxed);
        Pin::new(&mut this.inner).start_send(frame)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_close(cx)
    }
}
