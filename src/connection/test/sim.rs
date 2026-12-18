//! Dynamics of the sender on a simulated link, in paused time.
//!
//! The link has a fixed rate and delay in each direction, and an unlimited buffer:
//! whatever the connections put on it queues up, and the queue shows as the round trip time.

use std::{
    collections::VecDeque,
    io,
    num::{NonZeroU16, NonZeroU32},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{mpsc, oneshot},
    time::{Instant, Sleep},
};

use crate::{
    config::{RammuxConfig, RammuxRole},
    connection::{RammuxConnection, RammuxProgress, RammuxStats},
    stream::{RammuxDuplex, SinkClose, StreamStats},
};

/// One direction of the link.
struct Dir {
    inner: Mutex<DirState>,
    /// Bytes per second.
    rate: f64,
    delay: Duration,
}

#[derive(Default)]
struct DirState {
    /// When the serializer is free again.
    free_at: Option<Instant>,
    /// Bytes on the wire: (arrival, bytes).
    wire: VecDeque<(Instant, Bytes)>,
    /// Bytes waiting to be serialized: (finish, len).
    queue: VecDeque<(Instant, usize)>,
    reader: Option<Waker>,
    /// Writes of fewer than [`SHORT_WRITE`] bytes: the ones that carry no data.
    short_writes: u64,
}

/// Writes shorter than this carry only control frames.
const SHORT_WRITE: usize = 100;

impl Dir {
    fn new(mbit: f64, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: Default::default(),
            rate: mbit * 1e6 / 8.0,
            delay,
        })
    }

    /// Bytes that wait in the buffer of the link, including the one being serialized.
    fn queued(&self) -> usize {
        let mut inner = self.inner.lock().unwrap();
        let now = Instant::now();
        while inner
            .queue
            .front()
            .is_some_and(|(finish, _)| *finish <= now)
        {
            inner.queue.pop_front();
        }
        inner.queue.iter().map(|(_, len)| len).sum()
    }

    /// Writes of fewer than [`SHORT_WRITE`] bytes so far.
    fn short_writes(&self) -> u64 {
        self.inner.lock().unwrap().short_writes
    }
}

/// One end of the link.
struct End {
    tx: Arc<Dir>,
    rx: Arc<Dir>,
    sleep: Pin<Box<Sleep>>,
    /// Delivered, not read yet.
    ready: Bytes,
}

fn link(mbit: f64, one_way: Duration) -> (End, End, Arc<Dir>, Arc<Dir>) {
    let a_to_b = Dir::new(mbit, one_way);
    let b_to_a = Dir::new(mbit, one_way);
    let end = |tx: &Arc<Dir>, rx: &Arc<Dir>| End {
        tx: tx.clone(),
        rx: rx.clone(),
        sleep: Box::pin(tokio::time::sleep(Duration::ZERO)),
        ready: Bytes::new(),
    };
    (end(&a_to_b, &b_to_a), end(&b_to_a, &a_to_b), a_to_b, b_to_a)
}

impl AsyncWrite for End {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let dir = &self.tx;
        let mut inner = dir.inner.lock().unwrap();
        let now = Instant::now();
        let start = inner.free_at.map_or(now, |free_at| free_at.max(now));
        let finish = start + Duration::from_secs_f64(buf.len() as f64 / dir.rate);
        inner.free_at = Some(finish);
        inner.queue.push_back((finish, buf.len()));
        if buf.len() < SHORT_WRITE {
            inner.short_writes += 1;
        }
        inner
            .wire
            .push_back((finish + dir.delay, Bytes::copy_from_slice(buf)));
        if let Some(waker) = inner.reader.take() {
            waker.wake();
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncRead for End {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if !this.ready.is_empty() {
                let n = this.ready.len().min(buf.remaining());
                buf.put_slice(&this.ready.split_to(n));
                return Poll::Ready(Ok(()));
            }
            let mut inner = this.rx.inner.lock().unwrap();
            match inner.wire.front() {
                Some((arrival, _)) if *arrival <= Instant::now() => {
                    this.ready = inner.wire.pop_front().unwrap().1;
                },
                Some((arrival, _)) => {
                    let arrival = *arrival;
                    this.sleep.as_mut().reset(arrival);
                    drop(inner);
                    let _ = this.sleep.as_mut().poll(cx);
                    return Poll::Pending;
                },
                None => {
                    inner.reader = Some(cx.waker().clone());
                    return Poll::Pending;
                },
            }
        }
    }
}

type Open = oneshot::Sender<RammuxDuplex>;

/// Runs a connection, opens streams on demand, and publishes the stats.
async fn drive(
    mut conn: RammuxConnection<End>,
    mut open: mpsc::UnboundedReceiver<Open>,
    inbound: mpsc::UnboundedSender<RammuxDuplex>,
    stats: Arc<Mutex<RammuxStats>>,
) {
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    loop {
        tokio::select! {
            progress = conn.progress() => {
                if let RammuxProgress::Inbound(stream) = progress.expect("the connection works") {
                    let _ = inbound.send(stream);
                }
            },
            _ = tick.tick() => {
                *stats.lock().unwrap() = conn.stats();
            },
            Some(tx) = open.recv() => {
                let stream = conn.try_start_outbound().unwrap().expect("a free stream");
                let _ = tx.send(stream);
            },
        }
    }
}

/// What the writer of a stream saw of its reader, see [`Rig::bulk_watched`].
#[derive(Default)]
struct Watch {
    /// The last answer of `stats`.
    last: Option<StreamStats>,
    /// The longest time it saw since the last window update, while a window or more was in flight.
    longest_wait: Duration,
}

struct Rig {
    open: mpsc::UnboundedSender<Open>,
    server_open: mpsc::UnboundedSender<Open>,
    client_stats: Arc<Mutex<RammuxStats>>,
    forward: Arc<Dir>,
    backward: Arc<Dir>,
    /// Bytes read by the receiver, per stream, in the order of opening.
    read: Vec<Arc<AtomicU64>>,
    server_streams: mpsc::UnboundedReceiver<RammuxDuplex>,
    client_streams: mpsc::UnboundedReceiver<RammuxDuplex>,
}

impl Rig {
    fn new(mbit: f64, rtt: Duration, config: RammuxConfig) -> Self {
        let (client_io, server_io, forward, backward) = link(mbit, rtt / 2);
        let client = RammuxConnection::new(RammuxRole::Client, client_io, config.clone());
        let server = RammuxConnection::new(RammuxRole::Server, server_io, config);
        let (open, open_rx) = mpsc::unbounded_channel();
        let (server_open, server_open_rx) = mpsc::unbounded_channel();
        let (client_in, client_streams) = mpsc::unbounded_channel();
        let (server_in, server_streams) = mpsc::unbounded_channel();
        let client_stats = Arc::new(Mutex::new(RammuxStats::default()));
        tokio::spawn(drive(client, open_rx, client_in, client_stats.clone()));
        tokio::spawn(drive(
            server,
            server_open_rx,
            server_in,
            Arc::new(Mutex::new(RammuxStats::default())),
        ));
        Self {
            open,
            server_open,
            client_stats,
            forward,
            backward,
            read: Vec::new(),
            server_streams,
            client_streams,
        }
    }

    /// Writes `bytes` on a new stream and returns how long the server took to read them all.
    async fn burst(&mut self, bytes: u64) -> Duration {
        let (tx, rx) = oneshot::channel();
        self.open.send(tx).unwrap();
        let stream = rx.await.unwrap();
        let (mut sink, _stream) = stream.into_split();
        let start = Instant::now();
        tokio::spawn(async move {
            let chunk = Bytes::from(vec![5_u8; 16 * 1024]);
            for _ in 0..bytes / chunk.len() as u64 {
                sink.send(chunk.clone()).await.unwrap();
            }
            std::future::pending::<()>().await;
            drop(_stream);
        });
        let server_stream = self.server_streams.recv().await.unwrap();
        let counter = Arc::new(AtomicU64::new(0));
        self.read.push(counter.clone());
        let read = counter.clone();
        tokio::spawn(async move {
            let (_sink, mut stream) = server_stream.into_split();
            // The writer never closes: the stream ends with the connection.
            while let Some(Ok(data)) = stream.next().await {
                read.fetch_add(data.len() as u64, Ordering::Relaxed);
            }
        });
        while counter.load(Ordering::Relaxed) < bytes {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        start.elapsed()
    }

    /// Starts a bulk upload: the client writes as fast as it can, the server reads
    /// until `stall_at` (never, if [`None`]).
    async fn bulk(&mut self, stall_at: Option<Instant>) {
        self.bulk_writing(stall_at, 64 * 1024).await;
    }

    /// Like [`Self::bulk`], with the given size of one write.
    async fn bulk_writing(&mut self, stall_at: Option<Instant>, write: usize) {
        self.bulk_until(stall_at, write, None).await;
    }

    /// Like [`Self::bulk_writing`], and the client resets the stream at `reset_at`, if given.
    async fn bulk_until(
        &mut self,
        stall_at: Option<Instant>,
        write: usize,
        reset_at: Option<Instant>,
    ) {
        let (tx, rx) = oneshot::channel();
        self.open.send(tx).unwrap();
        let stream = rx.await.unwrap();
        let (mut sink, _stream) = stream.into_split();
        tokio::spawn(async move {
            let chunk = Bytes::from(vec![5_u8; write]);
            let writing = async { while sink.send(chunk.clone()).await.is_ok() {} };
            match reset_at {
                Some(at) => {
                    let _ = tokio::time::timeout_at(at, writing).await;
                    sink.on_close(SinkClose::Reset);
                    drop(sink);
                },
                None => writing.await,
            }
            drop(_stream);
        });
        self.read_bulk(stall_at).await;
    }

    /// Starts a bulk upload like [`Self::bulk_writing`], whose writer does not flush.
    async fn bulk_feeding(&mut self, write: usize) {
        let (tx, rx) = oneshot::channel();
        self.open.send(tx).unwrap();
        let stream = rx.await.unwrap();
        let (mut sink, _stream) = stream.into_split();
        tokio::spawn(async move {
            let chunk = Bytes::from(vec![5_u8; write]);
            while sink.feed(chunk.clone()).await.is_ok() {}
            drop(_stream);
        });
        self.read_bulk(None).await;
    }

    /// Starts a bulk upload like [`Self::bulk`], whose writer asks about its reader every 10 ms.
    async fn bulk_watched(&mut self, stall_at: Option<Instant>) -> Arc<Mutex<Watch>> {
        let (tx, rx) = oneshot::channel();
        self.open.send(tx).unwrap();
        let stream = rx.await.unwrap();
        let (mut sink, _stream) = stream.into_split();
        let watch = Arc::new(Mutex::new(Watch::default()));
        let seen = watch.clone();
        tokio::spawn(async move {
            let chunk = Bytes::from(vec![5_u8; 64 * 1024]);
            loop {
                let sent =
                    tokio::time::timeout(Duration::from_millis(10), sink.send(chunk.clone())).await;
                if matches!(sent, Ok(Err(..))) {
                    break;
                }
                let stall = sink.stats();
                let mut seen = seen.lock().unwrap();
                seen.last = Some(stall);
                if let Some(updated) = stall.last_ack
                    && stall.unacked >= WINDOW
                {
                    seen.longest_wait = seen.longest_wait.max(updated.elapsed());
                }
            }
            drop(_stream);
        });
        self.read_bulk(stall_at).await;
        watch
    }

    /// The server reads the stream that the client started last, until `stall_at` (never, if [`None`]).
    async fn read_bulk(&mut self, stall_at: Option<Instant>) {
        let server_stream = self.server_streams.recv().await.unwrap();
        let counter = Arc::new(AtomicU64::new(0));
        self.read.push(counter.clone());
        tokio::spawn(async move {
            let (_sink, mut stream) = server_stream.into_split();
            // The writer never closes: the stream ends with the connection.
            while let Some(Ok(data)) = stream.next().await {
                counter.fetch_add(data.len() as u64, Ordering::Relaxed);
                if stall_at.is_some_and(|at| Instant::now() >= at) {
                    std::future::pending::<()>().await;
                }
            }
        });
    }

    /// Starts a bulk download: the server writes as fast as it can, the client reads.
    async fn bulk_download(&mut self) {
        let (tx, rx) = oneshot::channel();
        self.server_open.send(tx).unwrap();
        let stream = rx.await.unwrap();
        let (mut sink, _stream) = stream.into_split();
        tokio::spawn(async move {
            let chunk = Bytes::from(vec![5_u8; 64 * 1024]);
            while sink.send(chunk.clone()).await.is_ok() {}
            drop(_stream);
        });

        let client_stream = self.client_streams.recv().await.unwrap();
        let counter = Arc::new(AtomicU64::new(0));
        self.read.push(counter.clone());
        tokio::spawn(async move {
            let (_sink, mut stream) = client_stream.into_split();
            // The writer never closes: the stream ends with the connection.
            while let Some(Ok(data)) = stream.next().await {
                counter.fetch_add(data.len() as u64, Ordering::Relaxed);
            }
        });
    }

    fn stats(&self) -> RammuxStats {
        self.client_stats.lock().unwrap().clone()
    }

    fn bytes(&self, stream: usize) -> u64 {
        self.read[stream].load(Ordering::Relaxed)
    }

    /// Mbit/s that the server read from the stream while `window` passed.
    async fn rate(&self, stream: usize, window: Duration) -> f64 {
        let before = self.bytes(stream);
        tokio::time::sleep(window).await;
        (self.bytes(stream) - before) as f64 * 8.0 / 1e6 / window.as_secs_f64()
    }
}

const MBIT: f64 = 20.0;
const RTT: Duration = Duration::from_millis(50);

/// The base window of the streams.
const WINDOW: u64 = 32 * 1024;

fn config() -> RammuxConfig {
    let mut config = RammuxConfig::new();
    config.frame_limit = NonZeroU16::new(16 * 1024).unwrap();
    config.local_recv_window = NonZeroU32::new(32 * 1024).unwrap();
    config.remote_recv_window = NonZeroU32::new(32 * 1024).unwrap();
    config.local_recv_pool = 512 * 1024;
    config.remote_recv_pool = 512 * 1024;
    config.inbound_frame_timeout = Duration::from_secs(3600);
    config
}

#[tokio::test(start_paused = true)]
async fn a_bulk_stream_grows_to_the_pool_and_fills_the_link() {
    let mut rig = Rig::new(MBIT, RTT, config());
    rig.bulk(None).await;

    tokio::time::sleep(Duration::from_secs(5)).await;
    let rate = rig.rate(0, Duration::from_secs(10)).await;
    let stats = rig.stats();
    // Nearly the whole link.
    assert!(rate > 0.9 * MBIT, "{rate} Mbit/s");
    // The stream borrowed (nearly) all of the pool, and there is a queue: the loop is much longer than the path.
    let pool = 512 * 1024;
    assert!(stats.pool_tx_used * 10 >= pool * 9, "{stats:?}");
    assert!(stats.pool_tx_used <= pool, "{stats:?}");
    let srtt = stats.srtt.unwrap();
    assert!(srtt > 3 * RTT, "{srtt:?}");
    // The queue is what the pool and the windows hold beyond the bandwidth-delay product.
    let queued = rig.forward.queued() as f64;
    let expected = (544.0 * 1024.0) - MBIT * 1e6 / 8.0 * RTT.as_secs_f64();
    assert!(
        queued > 0.7 * expected && queued < 1.1 * expected,
        "{queued} {expected}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stalled_reader_stops_borrowing() {
    let mut rig = Rig::new(MBIT, RTT, without_advance(config()));
    // The reader stops early in the ramp, before the stream reached the pool.
    rig.bulk(Some(Instant::now() + Duration::from_millis(150)))
        .await;

    tokio::time::sleep(Duration::from_secs(5)).await;
    let early = rig.stats();
    tokio::time::sleep(Duration::from_secs(20)).await;
    let late = rig.stats();
    assert_eq!(early.pool_tx_used, late.pool_tx_used, "{early:?} {late:?}");
    assert!(late.pool_tx_used < 512 * 1024 / 2, "{late:?}");
    assert!(late.pool_tx_used > 0);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_reader_does_not_hold_up_the_others() {
    let mut rig = Rig::new(MBIT, RTT, config());
    rig.bulk(Some(Instant::now() + Duration::from_millis(150)))
        .await;
    rig.bulk(None).await;

    tokio::time::sleep(Duration::from_secs(8)).await;
    let rate = rig.rate(1, Duration::from_secs(10)).await;
    assert!(rate > 0.85 * MBIT, "{rate} Mbit/s");
}

#[tokio::test(start_paused = true)]
async fn a_reset_returns_what_a_stalled_reader_holds() {
    let mut rig = Rig::new(MBIT, RTT, config());
    let start = Instant::now();
    rig.bulk_until(
        Some(start + Duration::from_millis(150)),
        64 * 1024,
        Some(start + Duration::from_secs(5)),
    )
    .await;

    tokio::time::sleep_until(start + Duration::from_millis(4900)).await;
    let stalled = rig.stats();
    assert!(stalled.pool_tx_used > 0, "{stalled:?}");

    // The reader still does not read. The reset takes a round trip, and a little for the queued data.
    tokio::time::sleep_until(start + Duration::from_secs(5) + 4 * RTT).await;
    let reset = rig.stats();
    assert_eq!(reset.pool_tx_used, 0, "{reset:?}");
}

#[tokio::test(start_paused = true)]
async fn the_writer_sees_that_its_reader_stalled() {
    let mut rig = Rig::new(MBIT, RTT, config());
    let stall_at = Instant::now() + Duration::from_millis(150);
    let stalled = rig.bulk_watched(Some(stall_at)).await;
    let healthy = rig.bulk_watched(None).await;
    let waited = Duration::from_secs(20);
    tokio::time::sleep_until(stall_at + waited).await;

    // The stalled stream holds more than its window, and the last window update is as old as the stall.
    let stall = stalled.lock().unwrap().last.unwrap();
    assert!(stall.unacked > WINDOW, "{stall:?}");
    let since_update = stall.last_ack.unwrap().elapsed();
    let slack = Duration::from_millis(200);
    assert!(
        since_update > waited - slack && since_update < waited + slack,
        "{since_update:?}"
    );

    // The window updates of the healthy stream keep coming.
    let healthy = healthy.lock().unwrap();
    let since_update = healthy.last.unwrap().last_ack.unwrap().elapsed();
    assert!(since_update < slack, "{since_update:?}");
    assert!(healthy.longest_wait < slack, "{:?}", healthy.longest_wait);
}

/// The caveat of `RammuxSink::stats`: the time since the last window update is long on a slow
/// connection too, with readers that keep up.
#[tokio::test(start_paused = true)]
async fn window_updates_are_rare_on_a_slow_link() {
    // 8 streams share 0.5 Mbit/s: each one moves 16 KiB, a credit step, in about 2 s.
    let mut rig = Rig::new(0.5, RTT, config());
    let mut watches = Vec::new();
    for _ in 0..8 {
        watches.push(rig.bulk_watched(None).await);
    }
    tokio::time::sleep(Duration::from_secs(120)).await;

    for (stream, watch) in watches.iter().enumerate() {
        assert!(rig.bytes(stream) > 256 * 1024, "{}", rig.bytes(stream));
        // Measured: 6 to 12 s, with the window full.
        let longest = watch.lock().unwrap().longest_wait;
        assert!(longest > Duration::from_secs(4), "{stream}: {longest:?}");
        assert!(longest < Duration::from_secs(30), "{stream}: {longest:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn busy_streams_converge_to_equal_shares() {
    let mut rig = Rig::new(MBIT, RTT, config());
    // X holds the whole pool before Y starts.
    rig.bulk(None).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let alone = rig.rate(0, Duration::from_secs(2)).await;
    assert!(alone > 0.9 * MBIT, "{alone}");
    rig.bulk(None).await;

    tokio::time::sleep(Duration::from_secs(12)).await;
    let before = (rig.bytes(0), rig.bytes(1));
    tokio::time::sleep(Duration::from_secs(10)).await;
    let (x, y) = (rig.bytes(0) - before.0, rig.bytes(1) - before.1);
    let total = (x + y) as f64 * 8.0 / 1e6 / 10.0;
    assert!(total > 0.9 * MBIT, "{total}");
    let (low, high) = (x.min(y) as f64, x.max(y) as f64);
    assert!(low / high > 0.8, "x {x} y {y}");
}

/// A new stream starts on its base window and about doubles (at least) its window every loop,
/// like yamux and the adaptive window of HTTP/2, until the pool or the link stops it.
#[tokio::test(start_paused = true)]
async fn a_new_stream_at_least_doubles_per_loop() {
    let mut config = without_advance(config());
    config.local_recv_pool = 16 * 1024 * 1024;
    config.remote_recv_pool = 16 * 1024 * 1024;
    // A link that is not the limit in the first loops.
    let mut rig = Rig::new(2000.0, RTT, config);
    rig.bulk(None).await;

    let mut last = 0;
    let mut per_loop = Vec::new();
    for _ in 0..6 {
        tokio::time::sleep(RTT).await;
        let now = rig.bytes(0);
        per_loop.push((now - last) as f64);
        last = now;
    }
    // The first loop is the base window.
    assert!(per_loop[0] <= 32.0 * 1024.0 + 1.0, "{per_loop:?}");
    for pair in per_loop.windows(2) {
        assert!(pair[1] >= 1.8 * pair[0], "{per_loop:?}");
    }
}

/// Writes `bytes` to the stream in small writes and closes it, while reading everything the peer writes.
/// Returns the number of bytes read.
async fn talk(stream: RammuxDuplex, bytes: usize) -> usize {
    let (mut sink, mut stream) = stream.into_split();
    let writer = tokio::spawn(async move {
        let mut left = bytes;
        while left > 0 {
            let n = left.min(700);
            sink.send(Bytes::from(vec![7_u8; n])).await.unwrap();
            left -= n;
        }
        sink.close().await.unwrap();
    });
    let mut read = 0;
    while let Some(data) = stream.next().await {
        read += data.unwrap().len();
    }
    writer.await.unwrap();
    read
}

#[rstest::rstest]
#[case::base_window_of_one_byte_and_no_pool(1, 1_000)]
#[case::base_window_below_a_frame_and_no_pool(100, 30_000)]
#[case::no_pool(64 * 1024, 300_000)]
#[tokio::test(start_paused = true)]
async fn streams_in_both_directions_complete_with_tiny_windows_and_no_pool(
    #[case] window: u32,
    #[case] bytes: usize,
) {
    let mut config = config();
    config.local_recv_window = NonZeroU32::new(window).unwrap();
    config.remote_recv_window = NonZeroU32::new(window).unwrap();
    config.local_recv_pool = 0;
    config.remote_recv_pool = 0;
    let streams = 4;

    let (client_io, server_io, ..) = link(MBIT, RTT / 2);
    let mut done = Vec::new();
    for (role, io) in [
        (RammuxRole::Client, client_io),
        (RammuxRole::Server, server_io),
    ] {
        let conn = RammuxConnection::new(role, io, config.clone());
        let (open, open_rx) = mpsc::unbounded_channel();
        let (inbound, mut inbound_rx) = mpsc::unbounded_channel();
        let stats = Arc::new(Mutex::new(RammuxStats::default()));
        tokio::spawn(drive(conn, open_rx, inbound, stats));
        for _ in 0..streams {
            let (tx, rx) = oneshot::channel();
            open.send(tx).unwrap();
            done.push(tokio::spawn(talk(rx.await.unwrap(), bytes)));
        }
        done.push(tokio::spawn(async move {
            let mut talks = Vec::new();
            for _ in 0..streams {
                talks.push(tokio::spawn(talk(inbound_rx.recv().await.unwrap(), bytes)));
            }
            let mut read = 0;
            for talk in talks {
                read += talk.await.unwrap();
            }
            read
        }));
        std::mem::forget(open);
    }

    let all = futures::future::join_all(done);
    let read = tokio::time::timeout(Duration::from_secs(3000), all)
        .await
        .expect("the streams are stuck");
    let read = read.into_iter().map(Result::unwrap).sum::<usize>();
    // Each side reads `streams` streams of its own and `streams` of the peer's.
    assert_eq!(read, 2 * 2 * streams * bytes);
}

#[tokio::test(start_paused = true)]
async fn the_shares_of_streams_do_not_follow_the_size_of_their_writes() {
    let mut rig = Rig::new(MBIT, RTT, config());
    rig.bulk_feeding(16 * 1024).await;
    rig.bulk_feeding(2 * 1024).await;

    tokio::time::sleep(Duration::from_secs(10)).await;
    let before = (rig.bytes(0), rig.bytes(1));
    tokio::time::sleep(Duration::from_secs(20)).await;
    let (big, small) = (rig.bytes(0) - before.0, rig.bytes(1) - before.1);
    let ratio = big as f64 / small as f64;
    assert!((0.9..1.1).contains(&ratio), "big {big} small {small}");
}

#[rstest::rstest]
#[case(2 * 1024, 2 * 1024)]
#[case(64 * 1024, 2 * 1024)]
#[tokio::test(start_paused = true)]
async fn the_sink_holds_enough_for_full_frames_with_a_large_frame_limit(
    #[case] first: usize,
    #[case] second: usize,
) {
    let mut config = config();
    config.frame_limit = NonZeroU16::new(48 * 1024).unwrap();
    let mut rig = Rig::new(MBIT, RTT, config);
    rig.bulk_feeding(first).await;
    rig.bulk_feeding(second).await;

    tokio::time::sleep(Duration::from_secs(10)).await;
    let before = (rig.bytes(0), rig.bytes(1));
    tokio::time::sleep(Duration::from_secs(20)).await;
    let (first, second) = (rig.bytes(0) - before.0, rig.bytes(1) - before.1);
    let ratio = first as f64 / second as f64;
    assert!((0.9..1.1).contains(&ratio), "first {first} second {second}");
}

#[tokio::test(start_paused = true)]
async fn a_writer_that_flushes_every_small_write_gets_a_smaller_share() {
    // A flush completes when nothing waits in the sink, so the sink of a writer that flushes after
    // every write never holds two writes, and its frames are as small as its writes. A turn moves
    // one frame, so streams that compete for the pool split it in proportion to their bytes per write
    // (as long as that is below the frame limit): a known limit, see TRANSIT_CONTROL.md.
    let mut rig = Rig::new(MBIT, RTT, config());
    rig.bulk_writing(None, 16 * 1024).await;
    rig.bulk_writing(None, 2 * 1024).await;

    tokio::time::sleep(Duration::from_secs(10)).await;
    let before = (rig.bytes(0), rig.bytes(1));
    tokio::time::sleep(Duration::from_secs(20)).await;
    let (big, small) = (rig.bytes(0) - before.0, rig.bytes(1) - before.1);
    // 16 KiB against 2 KiB per write: about 8 to 1.
    let ratio = big as f64 / small as f64;
    assert!((6.0..10.0).contains(&ratio), "big {big} small {small}");
}

/// No advance: the sender follows only the proven rate.
fn without_advance(mut config: RammuxConfig) -> RammuxConfig {
    config.stream_advance_grant = 0.0;
    config.conn_advance_grant = 0.0;
    config
}

/// The advance of the sim tests: `g` = 1/16 and `G` = 1/4 of the pool.
fn with_advance(mut config: RammuxConfig) -> RammuxConfig {
    config.stream_advance_grant = 1.0 / 16.0;
    config.conn_advance_grant = 0.25;
    config
}

/// A link of 300 Mbit/s and 200 ms, where the pool is a lot more than the bandwidth-delay product.
fn big_pool_config() -> RammuxConfig {
    let mut config = config();
    config.local_recv_window = NonZeroU32::new(64 * 1024).unwrap();
    config.remote_recv_window = NonZeroU32::new(64 * 1024).unwrap();
    config.local_recv_pool = 16 * 1024 * 1024;
    config.remote_recv_pool = 16 * 1024 * 1024;
    config
}

#[tokio::test(start_paused = true)]
async fn the_advance_speeds_up_the_burst_of_a_fresh_stream() {
    let rtt = Duration::from_millis(200);
    // Today: the burst leaves in the base window, and each doubling costs a loop.
    let off = Rig::new(300.0, rtt, without_advance(big_pool_config()))
        .burst(2 * 1024 * 1024)
        .await;
    let on = Rig::new(300.0, rtt, with_advance(big_pool_config()))
        .burst(2 * 1024 * 1024)
        .await;
    // Measured: 925 ms against 330 ms. The link alone needs 56 ms and the path 100 ms.
    assert!(off > 3 * rtt, "{off:?}");
    assert!(on * 2 < off, "{on:?} against {off:?}");
    assert!(on < 2 * rtt, "{on:?}");
}

/// Time until `second` carries `share` of the link, after it started next to a stream that holds the pool.
async fn latecomer_catches_up(config: RammuxConfig, mbit: f64, share: f64) -> Duration {
    let mut rig = Rig::new(mbit, RTT, config);
    rig.bulk(None).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    let start = Instant::now();
    rig.bulk(None).await;
    let step = Duration::from_millis(100);
    let mut last = rig.bytes(1);
    loop {
        tokio::time::sleep(step).await;
        let now = rig.bytes(1);
        let rate = (now - last) as f64 * 8.0 / 1e6 / step.as_secs_f64();
        last = now;
        if rate >= share * mbit {
            return start.elapsed();
        }
        assert!(start.elapsed() < Duration::from_secs(120), "never");
    }
}

#[tokio::test(start_paused = true)]
async fn the_advance_speeds_up_a_latecomer() {
    let off = latecomer_catches_up(without_advance(big_pool_config()), 100.0, 0.4).await;
    let on = latecomer_catches_up(with_advance(big_pool_config()), 100.0, 0.4).await;
    // Measured: 5.5 s against 1.4 s.
    assert!(on < off.mul_f64(0.8), "{on:?} against {off:?}");
}

#[tokio::test(start_paused = true)]
async fn a_stalled_reader_stops_borrowing_with_the_advance() {
    let mut rig = Rig::new(MBIT, RTT, with_advance(config()));
    rig.bulk(Some(Instant::now() + Duration::from_millis(150)))
        .await;

    tokio::time::sleep(Duration::from_secs(5)).await;
    let early = rig.stats();
    tokio::time::sleep(Duration::from_secs(20)).await;
    let late = rig.stats();
    // Nothing is borrowed after the stall, whatever the advance did before it.
    assert_eq!(early.pool_tx_used, late.pool_tx_used, "{early:?} {late:?}");
    // Limit 2 of `TRANSIT_CONTROL.md` costs more: the stream ramps faster, so it holds more by the time it
    // stalls (measured: 233 KiB of the 512 KiB pool against 154 KiB without the advance). The extra hold is not
    // bounded by the budget, only by the pool: the faster ramp compounds. The bound of the test without the advance
    // still holds, with little margin.
    assert!(late.pool_tx_used < 512 * 1024 / 2, "{late:?}");
    assert!(late.pool_tx_used > 0);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_reader_does_not_hold_up_the_others_with_the_advance() {
    let mut rig = Rig::new(MBIT, RTT, with_advance(config()));
    rig.bulk(Some(Instant::now() + Duration::from_millis(150)))
        .await;
    rig.bulk(None).await;

    tokio::time::sleep(Duration::from_secs(8)).await;
    let rate = rig.rate(1, Duration::from_secs(10)).await;
    // The stalled stream holds more than without the advance (see above), but the healthy stream still
    // gets the link: measured 19.99 Mbit/s of 20, as without the advance.
    assert!(rate > 0.85 * MBIT, "{rate} Mbit/s");
}

#[tokio::test(start_paused = true)]
async fn a_new_stream_starts_within_the_grant_with_the_advance() {
    let mut config = with_advance(config());
    config.local_recv_pool = 16 * 1024 * 1024;
    config.remote_recv_pool = 16 * 1024 * 1024;
    let grant = 16 * 1024 * 1024 / 16;
    let mut rig = Rig::new(2000.0, RTT, config);
    rig.bulk(None).await;

    let mut last = 0;
    let mut per_loop = Vec::new();
    for _ in 0..6 {
        tokio::time::sleep(RTT).await;
        let now = rig.bytes(0);
        per_loop.push((now - last) as f64);
        last = now;
    }
    // The first loop is the base window and the grant: the rule changes that on purpose (measured: 1.03 MiB,
    // 1 MiB of it the grant). Its credit comes back in one piece, which proves `ALLOWANCE_RTTS / RATE_RTTS`
    // of it (measured: 1.65 times). The doubling goes on from there, while the link is not the limit
    // (measured: 2.09 and 1.99 times).
    assert!(
        per_loop[0] <= 32.0 * 1024.0 + grant as f64 + 1.0,
        "{per_loop:?}"
    );
    assert!(per_loop[0] > grant as f64, "{per_loop:?}");
    assert!(per_loop[1] >= 1.6 * per_loop[0], "{per_loop:?}");
    for pair in per_loop[1..].windows(2).take(2) {
        assert!(pair[1] >= 1.8 * pair[0], "{per_loop:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_download_keeps_its_share_next_to_many_uploads() {
    // The client sends the data of the uploads and the window updates of the download on the same link.
    // This link buffers without limit, so the queue builds up in the link and not in the muxer, and the
    // order in which the muxer writes its frames hardly matters here: measured 11.0 Mbit/s for the download
    // both when window updates and data shared one round robin, and since window updates go first.
    // The download is limited by its loop, which includes the queue of the uploads.
    let mut rig = Rig::new(MBIT, RTT, config());
    let uploads = 16;
    for _ in 0..uploads {
        rig.bulk(None).await;
    }
    rig.bulk_download().await;

    tokio::time::sleep(Duration::from_secs(10)).await;
    let before = (0..=uploads).map(|s| rig.bytes(s)).collect::<Vec<_>>();
    let window = Duration::from_secs(10);
    tokio::time::sleep(window).await;
    let mbit = |s: usize| (rig.bytes(s) - before[s]) as f64 * 8.0 / 1e6 / window.as_secs_f64();
    let up = (0..uploads).map(mbit).sum::<f64>();
    let down = mbit(uploads);
    assert!(up > 0.95 * MBIT, "{up} Mbit/s");
    assert!(down > 10.0, "{down} Mbit/s");
}

/// The link of the tests of credit: 100 Mbit/s, and 25 ms each way.
const FAST_MBIT: f64 = 100.0;

/// The size of the pool moves where the burst ends between two steps of credit: with some, the last step
/// happens to take the last byte, with others it leaves less than `T_c` uncredited. That is less than the base
/// window, so nothing stays borrowed from the pool.
#[rstest::rstest]
#[case::pool_of_512_kib(512 * 1024)]
#[case::pool_of_1_mib(1024 * 1024)]
#[case::pool_of_2_mib(2 * 1024 * 1024)]
#[case::pool_of_4_mib(4 * 1024 * 1024)]
#[case::pool_of_6_mib(6 * 1024 * 1024)]
#[tokio::test(start_paused = true)]
async fn a_burst_ends_with_nothing_borrowed(#[case] pool: u32) {
    let mut config = config();
    config.local_recv_pool = pool;
    config.remote_recv_pool = pool;
    let mut rig = Rig::new(FAST_MBIT, RTT, config);
    rig.burst(8 * 1024 * 1024).await;
    // The stream stays open, and nobody reads or writes on it any more.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stats = rig.stats();
    assert_eq!(stats.pool_tx_used, 0, "{stats:?}");
    assert_eq!(stats.advance_held, 0, "{stats:?}");
}

#[tokio::test(start_paused = true)]
async fn one_way_bulk_needs_few_control_writes() {
    let mut rig = Rig::new(FAST_MBIT, RTT, config());
    rig.bulk(None).await;
    tokio::time::sleep(Duration::from_secs(3)).await;

    let (bytes, writes) = (rig.bytes(0), rig.backward.short_writes());
    tokio::time::sleep(Duration::from_secs(10)).await;
    let mb = (rig.bytes(0) - bytes) as f64 / 1e6;
    let per_mb = (rig.backward.short_writes() - writes) as f64 / mb;
    // Everything the receiver writes is control: `WINDOW`, `PING` and `PONG`. A `WINDOW` goes for every `T_c`
    // of 16 KiB, about 61 per MB. The `PING`s and the `PONG`s add few writes of their own: the schedule sends
    // a `PING` at most every eighth of a round trip, on a `WINDOW` when one goes, and a `PONG` rides on the
    // next frame.
    // Measured: 65.6 per MB.
    assert!(per_mb < 72.0, "{per_mb} control writes per MB");
}
