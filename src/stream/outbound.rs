//! The sending direction of a stream.

use std::{
    collections::VecDeque,
    num::{NonZeroU16, NonZeroU32},
    task::{Poll, Waker},
};

use bytes::{Buf, Bytes, BytesMut};
use futures::task::AtomicWaker;
use tokio::time::Instant;

use crate::{
    error::{StreamError, StreamViolation},
    flow::{Loan, RateEstimate, Window},
    stream::{ConnFlow, FinState, SinkClose, StreamRef, waker::WakerSlot},
};

/// What the sending direction of a stream needs from the rest of the connection.
pub struct Ctx<'a> {
    /// State shared by the streams of the connection.
    pub flow: &'a mut ConnFlow,
    /// This stream, as the turn queue knows it. The caller holds the lock of its state.
    pub me: &'a StreamRef,
    /// The time.
    pub now: Instant,
}

impl Ctx<'_> {
    /// Wakes the [`DataUpdates`](super::updates::DataUpdates) of this stream.
    fn wake_data_task(&self) {
        self.me.data_task.wake();
    }
}

/// The sending direction of a stream.
///
/// The receiver does not tune its windows. This side decides how much of the peer's pool
/// the stream uses: in proportion to the rate its reader has proven, and when its turn comes.
/// See `TRANSIT_CONTROL.md` for the rules and the reasons.
pub struct OutboundTraffic {
    state: OutboundState,
    ledger: Ledger,
}

enum OutboundState {
    /// The application may write.
    Open {
        /// Data written by the application and not sent yet.
        ready_data: SendQueue,
        /// Waits for [`Self::Open::ready_data`] to have room, or to be sent.
        writer: WakerSlot,
        /// Whether the writer waits for all the data to be sent, and not for room.
        flushing: bool,
    },
    /// The application closed writing, and `FIN_WRITE` was not handed to the connection yet.
    HalfClosed {
        /// Data to send before `FIN_WRITE`, if any. Always empty unless the close is [`SinkClose::Clean`].
        ready_data: SendQueue,
        /// Waits for `FIN_WRITE` to be sent.
        writer: WakerSlot,
        /// What `FIN_WRITE` says.
        close: SinkClose,
    },
    /// Nothing more will be sent but `FIN_WRITE`, if it was not sent yet.
    Closed { fin_state: FinState, end: WriteEnd },
}

/// How many frames of the largest size a sink lets wait by default, see [`SendQueue`].
///
/// The writer of a full sink is woken when half of the limit is free. With four frames, two are
/// left for the stream to send before the writer brings more, so the frames stay full.
const DEFAULT_WRITE_BUFFER_FRAMES: usize = 4;

/// Chunks that the application wrote, and that were not sent yet.
///
/// A sink that held one chunk at a time would make the writer and the connection take turns for
/// every frame: the writer waits for the connection to send the chunk, and the connection waits for
/// the writer to bring the next one. With a few chunks waiting, the connection sends all that the
/// peer's credit allows in one go, and the writer brings several chunks when it is woken.
///
/// The queue hands out bytes, not chunks, so that a frame is as large for a stream that writes
/// small chunks as for any other. A turn in the queue for the pool is one frame, and a frame
/// of one small chunk would waste most of the turn.
struct SendQueue {
    chunks: VecDeque<Bytes>,
    /// Sum of the lengths of the chunks.
    bytes: usize,
    /// The application may write while the chunks [hold](Self::held) less than this, or while none waits.
    limit: usize,
}

impl SendQueue {
    fn new(limit: usize) -> Self {
        Self {
            chunks: VecDeque::new(),
            bytes: 0,
            limit,
        }
    }

    fn is_empty(&self) -> bool {
        self.bytes == 0
    }

    /// Returns the memory that the waiting chunks hold: their bytes and their handles.
    ///
    /// Without the handles, a queue of chunks of one byte would hold many times its limit.
    fn held(&self) -> usize {
        self.bytes + self.chunks.len() * size_of::<Bytes>()
    }

    /// Returns whether the application may write another chunk.
    fn has_room(&self) -> bool {
        self.bytes == 0 || self.held() < self.limit
    }

    /// Returns whether a writer that waits for room should be woken: half of the room is free.
    ///
    /// A writer woken as soon as there is any room would be woken for every chunk that leaves.
    fn is_low(&self) -> bool {
        self.held() <= self.limit / 2
    }

    /// Takes the queue, and leaves an empty one with the same limit.
    fn take_all(&mut self) -> Self {
        std::mem::replace(self, Self::new(self.limit))
    }

    /// Adds a chunk, which is not empty.
    fn push(&mut self, chunk: Bytes) {
        self.bytes += chunk.len();
        self.chunks.push_back(chunk);
    }

    /// Takes the first `len` bytes, which the queue has.
    ///
    /// Bytes of one chunk are not copied. Bytes of several chunks are copied into one buffer.
    fn take(&mut self, len: usize) -> Bytes {
        self.bytes -= len;
        let front = self
            .chunks
            .front_mut()
            .expect("there is a chunk to take from");
        if front.len() > len {
            return front.split_to(len);
        }
        if front.len() == len {
            return self.chunks.pop_front().expect("the queue has a front");
        }
        let mut joined = BytesMut::with_capacity(len);
        while joined.len() < len {
            let front = self
                .chunks
                .front_mut()
                .expect("the queue has the bytes to take");
            let part = front.len().min(len - joined.len());
            joined.extend_from_slice(&front[..part]);
            if part == front.len() {
                self.chunks.pop_front();
            } else {
                front.advance(part);
            }
        }
        joined.freeze()
    }

    fn clear(&mut self) {
        self.chunks.clear();
        self.bytes = 0;
    }
}

/// Why the sending direction of a stream is closed.
#[derive(Clone, Copy)]
enum WriteEnd {
    /// The application closed it with [`SinkClose::Clean`].
    Closed,
    /// The application closed it with [`SinkClose::Abort`]. `FIN_WRITE` carries `ABORT`.
    Aborted,
    /// The application closed it with [`SinkClose::Reset`]. `FIN_WRITE` carries `RESET`.
    Reset,
    /// The peer stopped reading, or the connection is gone. The application gets the error.
    Failed(StreamError),
}

impl WriteEnd {
    /// Returns the end of a close of the application.
    fn of_close(close: SinkClose) -> Self {
        match close {
            SinkClose::Clean => Self::Closed,
            SinkClose::Abort => Self::Aborted,
            SinkClose::Reset => Self::Reset,
        }
    }

    /// Returns what a write of the application gets.
    fn write_error(self) -> StreamError {
        match self {
            Self::Closed | Self::Aborted | Self::Reset => StreamError::SinkClosed,
            Self::Failed(error) => error,
        }
    }

    /// Returns what `FIN_WRITE` says.
    fn fin_write(self) -> FinWrite {
        match self {
            Self::Closed | Self::Failed(..) => FinWrite::Clean,
            Self::Aborted => FinWrite::Abort,
            Self::Reset => FinWrite::Reset,
        }
    }

    /// Returns what a flush or a close of the application gets.
    fn flushed(self) -> Result<(), StreamError> {
        match self {
            Self::Closed | Self::Aborted | Self::Reset => Ok(()),
            Self::Failed(error) => Err(error),
        }
    }
}

/// The `FIN_WRITE` of a sending direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinWrite {
    /// The application closed writing, or the peer stopped reading, or the connection is gone.
    Clean,
    /// The application closed writing with [`SinkClose::Abort`]: `FIN_WRITE` with `ABORT`.
    Abort,
    /// The application closed writing with [`SinkClose::Reset`]: `FIN_WRITE` with `RESET`.
    Reset,
}

impl OutboundTraffic {
    pub fn new(frame_limit: NonZeroU16, base_window: u32) -> Self {
        Self {
            state: OutboundState::Open {
                ready_data: SendQueue::new(
                    DEFAULT_WRITE_BUFFER_FRAMES * usize::from(frame_limit.get()),
                ),
                writer: WakerSlot::default(),
                flushing: false,
            },
            ledger: Ledger {
                window: Window::new(base_window),
                frame_limit: u64::from(frame_limit.get()),
                loan: Loan::default(),
                rate: RateEstimate::new(Instant::now()),
                last_ack: None,
            },
        }
    }

    /// Returns the `FIN_*` state of this direction.
    pub fn fin_state(&self) -> FinState {
        match &self.state {
            OutboundState::Open { .. } | OutboundState::HalfClosed { .. } => FinState::default(),
            OutboundState::Closed { fin_state, .. } => *fin_state,
        }
    }

    // The application side.

    /// Returns whether the application can write.
    pub fn poll_write_ready(&mut self, waker: &Waker) -> Poll<Result<(), StreamError>> {
        match &mut self.state {
            OutboundState::Open { ready_data, .. } if ready_data.has_room() => Poll::Ready(Ok(())),
            OutboundState::Open {
                writer, flushing, ..
            } => {
                writer.register(waker);
                *flushing = false;
                Poll::Pending
            },
            OutboundState::HalfClosed { .. } => Poll::Ready(Err(StreamError::SinkClosed)),
            OutboundState::Closed { end, .. } => Poll::Ready(Err(end.write_error())),
        }
    }

    /// Takes data from the application. The direction must be [ready](Self::poll_write_ready).
    ///
    /// Wakes the `data_task` of the stream, which sends the data, unless data was waiting already:
    /// the task then knows that there is data, and waits for something else.
    pub fn write(&mut self, data: Bytes, data_task: &AtomicWaker) -> Result<(), StreamError> {
        match &mut self.state {
            OutboundState::Open { ready_data, .. } if !ready_data.has_room() => {
                Err(StreamError::SinkNotReady)
            },
            OutboundState::Open { ready_data, .. } => {
                if !data.is_empty() {
                    let was_empty = ready_data.is_empty();
                    ready_data.push(data);
                    if was_empty {
                        data_task.wake();
                    }
                }
                Ok(())
            },
            OutboundState::HalfClosed { .. } => Err(StreamError::SinkClosed),
            OutboundState::Closed { end, .. } => Err(end.write_error()),
        }
    }

    /// Sets how many bytes may wait before the application has to wait, see [`SendQueue`].
    ///
    /// Does nothing once the application closed writing.
    pub fn set_write_buffer(&mut self, limit: usize) {
        if let OutboundState::Open { ready_data, .. } = &mut self.state {
            ready_data.limit = limit;
        }
    }

    /// Returns whether everything the application wrote was handed to the connection,
    /// and `FIN_WRITE` too if the application closed writing.
    ///
    /// Fails if the direction was closed by anything but the application.
    pub fn poll_flushed(&mut self, waker: &Waker) -> Poll<Result<(), StreamError>> {
        match &mut self.state {
            OutboundState::Open { ready_data, .. } if ready_data.is_empty() => Poll::Ready(Ok(())),
            OutboundState::Open {
                writer, flushing, ..
            } => {
                writer.register(waker);
                *flushing = true;
                Poll::Pending
            },
            OutboundState::HalfClosed { writer, .. } => {
                writer.register(waker);
                Poll::Pending
            },
            OutboundState::Closed { end, .. } => Poll::Ready(end.flushed()),
        }
    }

    /// The application closes writing. With [`SinkClose::Clean`], `FIN_WRITE` follows the data that is
    /// not sent yet. With [`SinkClose::Abort`] or [`SinkClose::Reset`], the data that is not sent yet
    /// is dropped, and `FIN_WRITE` with `ABORT` or `RESET` follows at once.
    ///
    /// A close that is not clean replaces a close that waits to send its `FIN_WRITE`, and drops the data
    /// of that close too. A clean close changes no close. Does nothing once `FIN_WRITE` went out,
    /// or once the direction ended for another reason.
    ///
    /// Wakes the `data_task` of the stream if `FIN_WRITE` is due now: no data is left to send.
    pub fn close_writing(&mut self, close: SinkClose, data_task: &AtomicWaker) {
        let (ready_data, writer) = match &mut self.state {
            OutboundState::Open {
                ready_data, writer, ..
            } => (ready_data, writer),
            OutboundState::HalfClosed {
                ready_data,
                close: pending,
                ..
            } => {
                if close != SinkClose::Clean {
                    ready_data.clear();
                    *pending = close;
                    data_task.wake();
                }
                return;
            },
            OutboundState::Closed { .. } => return,
        };
        if close != SinkClose::Clean {
            ready_data.clear();
        }
        if ready_data.is_empty() {
            data_task.wake();
        }
        // The close completes only once `FIN_WRITE` is handed to the connection, and not when the data is:
        // a downgrade right after the close must not cut `FIN_WRITE` off.
        self.state = OutboundState::HalfClosed {
            ready_data: ready_data.take_all(),
            writer: std::mem::take(writer),
            close,
        };
    }

    /// Returns the bytes sent and not acked by the peer.
    pub fn unacked(&self) -> u64 {
        self.ledger.window.unacked()
    }

    /// Returns the bytes written by the application and not sent yet.
    pub fn unsent(&self) -> u64 {
        match &self.state {
            OutboundState::Open { ready_data, .. }
            | OutboundState::HalfClosed { ready_data, .. } => ready_data.bytes as u64,
            OutboundState::Closed { .. } => 0,
        }
    }

    /// Returns when the peer last acked bytes, if it did.
    pub fn last_ack(&self) -> Option<Instant> {
        self.ledger.last_ack
    }

    // The connection side.

    /// Polls for what this direction sends next: a chunk of data, and the `FIN_WRITE` that follows it, if any.
    ///
    /// Returns [`Poll::Pending`] when there is nothing to send. Registering the waker is up to the caller.
    pub fn poll_update(&mut self, ctx: &mut Ctx<'_>) -> Poll<(Bytes, Option<FinWrite>)> {
        match &mut self.state {
            OutboundState::Open {
                ready_data,
                writer,
                flushing,
            } => {
                let Some(len) = self.ledger.plan(ctx, ready_data.bytes) else {
                    return Poll::Pending;
                };
                let chunk = ready_data.take(len);
                // The writer waits for room, or for everything to be sent.
                let due = if *flushing {
                    ready_data.is_empty()
                } else {
                    ready_data.is_low()
                };
                if due {
                    writer.wake();
                }
                Poll::Ready((chunk, None))
            },

            OutboundState::HalfClosed {
                ready_data,
                writer,
                close,
            } => {
                // Only data waits for room. `FIN_WRITE` alone goes out at once.
                let chunk = if ready_data.is_empty() {
                    Bytes::new()
                } else {
                    let Some(len) = self.ledger.plan(ctx, ready_data.bytes) else {
                        return Poll::Pending;
                    };
                    let chunk = ready_data.take(len);
                    if !ready_data.is_empty() {
                        return Poll::Ready((chunk, None));
                    }
                    chunk
                };
                writer.wake();
                let end = WriteEnd::of_close(*close);
                self.state = OutboundState::Closed {
                    fin_state: FinState {
                        sent: true,
                        received: false,
                    },
                    end,
                };
                Poll::Ready((chunk, Some(end.fin_write())))
            },

            OutboundState::Closed { fin_state, end } => {
                // A closed stream must not hold up the others.
                ctx.flow.pass_turn(ctx.me);
                if fin_state.sent {
                    return Poll::Pending;
                }
                fin_state.sent = true;
                Poll::Ready((Bytes::new(), Some(end.fin_write())))
            },
        }
    }

    /// The peer returned credit. The bytes go back to the shared pool, not to this stream.
    pub fn received_window_update(
        &mut self,
        credit: NonZeroU32,
        ctx: &mut Ctx<'_>,
    ) -> Result<(), StreamViolation> {
        let credit = credit.get();
        if let OutboundState::Closed {
            fin_state: FinState { received: true, .. },
            ..
        } = &self.state
        {
            return Err(StreamViolation("sent window update after FIN_READ"));
        }
        let unacked = self
            .ledger
            .window
            .unacked()
            .checked_sub(u64::from(credit))
            .ok_or(StreamViolation("returned more credit than was in flight"))?;

        let freed = self.ledger.window.set(&mut ctx.flow.tx_pool, unacked);
        self.ledger.last_ack = Some(ctx.now);
        // The credit pays back the advance first.
        self.ledger
            .loan
            .repay(&mut ctx.flow.advance, u64::from(credit));
        // The estimate only runs once the loop time is known, or its time constant is not.
        if let Some(tau) = ctx.flow.srtt.rate_tau() {
            self.ledger.rate.add(credit, ctx.now, tau);
        }
        if freed {
            ctx.flow.turns.wake_front();
        }
        // A larger allowance, and the stream may have been waiting for it.
        if let OutboundState::Open { ready_data, .. } | OutboundState::HalfClosed { ready_data, .. } =
            &self.state
            && !ready_data.is_empty()
        {
            ctx.wake_data_task();
        }
        Ok(())
    }

    /// The peer stopped reading. The bytes in flight are forgotten,
    /// which returns the share of the pool that the stream used.
    pub fn received_fin_read(&mut self, ctx: &mut Ctx<'_>) -> Result<(), StreamViolation> {
        self.end(StreamError::PeerStoppedReading, &ctx.me.data_task)?;
        if self.ledger.window.set(&mut ctx.flow.tx_pool, 0) {
            ctx.flow.turns.wake_front();
        }
        // The whole advance goes back, wherever the stream was in its episode.
        self.ledger.loan.release(&mut ctx.flow.advance);
        Ok(())
    }

    /// Closes the direction without the accounting, when the connection is gone.
    ///
    /// A direction that the application closed before stays closed.
    pub fn abort(&mut self, reason: StreamError, data_task: &AtomicWaker) {
        let _ = self.end(reason, data_task);
    }

    /// The peer stopped reading, or the connection is gone: nothing more is sent but `FIN_WRITE`,
    /// the data that was not sent is dropped, and the application gets the `error`.
    /// A close that is not clean has no data to lose, and keeps its end.
    ///
    /// Wakes the `data_task` of the stream if `FIN_WRITE` is due now.
    fn end(&mut self, error: StreamError, data_task: &AtomicWaker) -> Result<(), StreamViolation> {
        match &mut self.state {
            OutboundState::HalfClosed { writer, close, .. } if *close != SinkClose::Clean => {
                writer.wake();
                data_task.wake();
                self.state = OutboundState::Closed {
                    fin_state: FinState {
                        sent: false,
                        received: true,
                    },
                    end: WriteEnd::of_close(*close),
                };
                Ok(())
            },
            OutboundState::Open { writer, .. } | OutboundState::HalfClosed { writer, .. } => {
                writer.wake();
                data_task.wake();
                self.state = OutboundState::Closed {
                    fin_state: FinState {
                        sent: false,
                        received: true,
                    },
                    end: WriteEnd::Failed(error),
                };
                Ok(())
            },
            OutboundState::Closed { fin_state, .. } if fin_state.received => {
                Err(StreamViolation("sent duplicate FIN_READ"))
            },
            OutboundState::Closed { fin_state, .. } => {
                fin_state.received = true;
                Ok(())
            },
        }
    }

    /// Returns the advance the stream drew and has not repaid.
    #[cfg(test)]
    pub fn advance(&self) -> u64 {
        self.ledger.loan.advance()
    }

    /// Gives the stream an allowance of the given size, to decay from now.
    ///
    /// Half a byte more than asked, so that rounding in the estimate cannot take a whole byte away.
    #[cfg(test)]
    pub fn prime(&mut self, allowance: u32, srtt: f64, now: Instant) {
        self.ledger
            .rate
            .grant_allowance(f64::from(allowance) + 0.5, now, srtt);
    }
}

/// What the sender knows about the bytes of a stream in flight, and how it decides what to send.
struct Ledger {
    /// Bytes in flight, against the base window the peer grants to the stream and the peer's pool.
    window: Window,
    /// Largest `DATA` payload.
    frame_limit: u64,
    /// What the stream owes to the advance of the connection.
    loan: Loan,
    /// The rate at which the reader of the peer proved to read, `R_s`.
    rate: RateEstimate,
    /// When the peer last returned credit, if it did.
    last_ack: Option<Instant>,
}

impl Ledger {
    /// Decides how many of the `waiting` bytes the stream sends now, and accounts for them.
    ///
    /// With `base_room = max(0, B - unacked)` and `full = min(frame_limit, waiting)`:
    ///
    /// 1. Nothing waits: nothing to send.
    /// 2. `full` fits in the base window: send it, no turn needed.
    /// 3. Otherwise the stream may use `shared` bytes of the pool besides its base window:
    ///    what its borrowing rule still permits and the pool has room for, but only if it is its turn.
    ///    It sends `n = min(full, base_room + shared)` bytes if that is any.
    ///    If it used the pool, it gives the turn away, and takes a new one if it has more to send.
    ///    - Nothing can be sent because the borrowing rule permits nothing: only the stream's own credit
    ///      can help, so it waits for that outside of the turn queue. Nothing wakes it when other streams
    ///      repay the budget of the advance. A list of such waiters was tried and dropped: its front is
    ///      the stream that waited longest without credit of its own, the one most likely to have a stalled
    ///      reader, so every repayment would hand the freed budget to the worst candidate and pin it.
    ///      A stream that missed the budget by a moment gets its first proof one loop later instead.
    ///    - Nothing can be sent otherwise (not its turn, or the pool is empty): it waits in the turn queue.
    ///
    /// The borrowing rule is `proven + unproven`: the allowance grown by the advance the stream holds,
    /// and the part of the grant that the budget still covers (see `TRANSIT_CONTROL.md`).
    /// What the stream takes from the pool beyond `proven` is drawn from the advance.
    ///
    /// A frame is whatever fits. Waiting for a whole frame would let residue of credit, a small
    /// pool or a small window block a stream that has room.
    fn plan(&mut self, ctx: &mut Ctx<'_>, waiting: usize) -> Option<usize> {
        let waiting = waiting as u64;
        if waiting == 0 {
            ctx.flow.pass_turn(ctx.me);
            return None;
        }

        // An idle stream with something to send starts an episode. `unacked < T_c` leaves no advance behind:
        // the advance is part of the bytes in flight beyond `B`, and credit pays it back first.
        if self.window.is_idle() {
            self.loan.start_episode(&ctx.flow.advance);
        }

        let base_room = self.window.base_room();
        let full = self.frame_limit.min(waiting);
        if base_room >= full {
            self.window.add(&mut ctx.flow.tx_pool, full);
            return Some(to_len(full));
        }

        let allowance = ctx
            .flow
            .srtt
            .secs()
            .map_or(0.0, |srtt| self.rate.allowance(ctx.now, srtt));
        // Whole bytes of the allowance, and of the advance in hand, that are not borrowed yet.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let proven = (allowance + self.loan.advance() as f64 - self.window.borrowed() as f64)
            .max(0.0) as u64;
        let may_borrow = proven + self.loan.unproven(&ctx.flow.advance);
        let shared = if ctx.flow.turns.has_turn(ctx.me) {
            may_borrow.min(ctx.flow.tx_pool.room())
        } else {
            0
        };
        let n = full.min(base_room + shared);
        if n == 0 {
            if may_borrow == 0 {
                ctx.flow.pass_turn(ctx.me);
            } else {
                ctx.flow.turns.join(ctx.me);
            }
            return None;
        }

        let taken = n.saturating_sub(base_room);
        self.window.add(&mut ctx.flow.tx_pool, n);
        self.loan
            .draw(&mut ctx.flow.advance, taken.saturating_sub(proven));
        if n > base_room {
            ctx.flow.turns.leave(ctx.me);
            if waiting > n {
                ctx.flow.turns.join(ctx.me);
            }
            if ctx.flow.tx_pool.has_room() {
                ctx.flow.turns.wake_front();
            }
        }
        Some(to_len(n))
    }
}

/// Converts a number of bytes to send, which is never more than the bytes waiting.
fn to_len(bytes: u64) -> usize {
    usize::try_from(bytes).expect("never more than the bytes waiting")
}
