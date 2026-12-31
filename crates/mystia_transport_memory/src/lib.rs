//! Deterministic in-memory peer-to-peer implementation of [`mystia_transport`]
//! with bounded flow-control windows and fault injection.
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental API that may change
//! before stability. Requires nightly Rust (`impl_trait_in_assoc_type`).
//! Also re-exported as `mystia::transport_memory` from the
//! [`mystia`](https://docs.rs/mystia) umbrella crate when the
//! `transport-memory` feature is enabled.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code.
//!
//! # Feature flags
//!
//! - `std` *(enabled by default)* adds `MutexSynchronization` for cross-thread use.
//!   [`RefCellSynchronization`] stays single-threaded with or without `std`.
//!   Streams and datagrams share the family selected in [`pair`].
//!
//! # Key items
//!
//! - Construction and configuration: [`pair`], [`Pair`], and [`Config`]
//!   (stream credit limits, per-stream and optional connection byte windows,
//!   fragment size, manual acknowledgement/close stepping, reliable reset,
//!   and datagram budgets).
//! - Transport and stream handles: [`MemoryTransport`], [`MemoryReceive`],
//!   [`MemorySend`], and [`MemoryDatagrams`].
//! - Fault injection and diagnostics: [`PeerCode`], [`MemoryError`],
//!   [`CloseError`], plus injection and stepping methods on
//!   [`MemoryTransport`] (`fail_next_finish`, `fail_next_reset`,
//!   `fail_next_ack`, `reverse_streams`, `inject_failure`,
//!   `inject_peer_close`, `advance_close`, `acknowledge`).
//!
//! # Concurrency and backpressure contract
//!
//! Use one handle per pending item poll. Raw byte and item polls retain at
//! most one waker per handle until replacement, notification, or handle
//! drop. Future-based operations register independent waiters withdrawn on
//! drop. No external wake, waker replacement destructor, or buffer callback
//! runs under the shared borrow; external destructors and wake
//! implementations are expected to complete without panicking.
//!
//! A full stream window stalls writes. Stream slots bound fixed overhead
//! independently of the buffered byte count. A full datagram queue refuses
//! the new item without taking it. Only local callers can create additional
//! waiters. Close explicitly before dropping the last endpoint if its peer
//! is waiting.
//!
//! # Example
//!
//! ```
//! use mystia_transport::{CloseState, Transport};
//! use mystia_transport_memory::{Config, Pair, RefCellSynchronization, pair};
//!
//! let Pair { first, second } = pair::<RefCellSynchronization>(Config::default());
//! assert_eq!(first.close_state(), CloseState::Open);
//! assert_eq!(second.close_state(), CloseState::Open);
//! ```

#![no_std]
#![feature(impl_trait_in_assoc_type)]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

extern crate alloc;
#[cfg(test)]
extern crate std;

use alloc::{
    collections::{BTreeMap, VecDeque},
    vec::Vec,
};
use bytes::Bytes;
use core::{
    future::poll_fn,
    task::{Context, Poll, Waker},
};
use mystia_transport::*;
#[cfg(feature = "std")]
pub use nitori_sync::MutexSynchronization;
pub use nitori_sync::RefCellSynchronization;
use nitori_sync::{SharedState, Synchronization};
use snafu::Snafu;
mod datagram;
mod pipe;
mod wait;
pub use datagram::MemoryDatagrams;
use pipe::Pipe;
pub use pipe::{MemoryReceive, MemorySend};
use wait::{Deferred, Event, Registration, Wait};

type Shared<Z> = <Z as Synchronization>::SharedState<State>;

/// Per-direction limits. Stream slots include unaccepted streams and stay
/// charged until both endpoints release their halves. The byte window is
/// separate from the fixed per-stream slot. Datagrams charge their payload
/// plus the size of a Bytes queue entry, including for empty datagrams.
#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum live outgoing unidirectional streams per endpoint.
    pub unidirectional: usize,
    /// Maximum live outgoing bidirectional streams per endpoint.
    pub bidirectional: usize,
    /// Buffered bytes per stream direction.
    pub window: usize,
    /// Shared buffered byte limit per sending endpoint across both stream
    /// kinds, including unaccepted streams. None uses only per-stream limits.
    pub connection_window: Option<usize>,
    /// Largest read or write transfer.
    pub fragment: core::num::NonZeroUsize,
    /// Hold terminal acknowledgements until explicitly released.
    pub manual_ack: bool,
    /// Hold local close writes and driver completion until advanced.
    /// Both endpoints immediately see Closing and refuse new work, including
    /// stream IO. The peer sees Ended after the first advance. Both ended
    /// futures resolve after the second advance. An injected terminal event
    /// before the first advance interrupts the pending close write.
    pub manual_close: bool,
    /// Enable reliable prefix resets.
    pub reliable_reset: bool,
    /// None disables datagrams.
    pub datagrams: Option<DatagramLimits>,
    /// Incoming queue byte budget, including fixed entry costs.
    pub datagram_budget: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            unidirectional: 16,
            bidirectional: 16,
            window: 65536,
            connection_window: None,
            fragment: core::num::NonZeroUsize::MAX,
            manual_ack: false,
            manual_close: false,
            reliable_reset: true,
            datagrams: Some(DatagramLimits {
                guaranteed: 1200,
                peer: 1200,
            }),
            datagram_budget: 65536,
        }
    }
}
/// The shared shutdown cause retained by refused operations on both sides.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum CloseError {
    /// The initiating endpoint supplied a close signal.
    #[snafu(display("the initiating endpoint supplied a close signal"))]
    Signal {
        /// Original code and namespace.
        code: PeerCode,
        /// Original reason bytes.
        reason: Bytes,
    },
    /// Injected loss of the transport without a close signal.
    #[snafu(display("injected loss of the transport without a close signal"))]
    InjectedFailure,
}
/// Transport and fault-injection failures.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum MemoryError {
    /// A reset was refused before changing the stream.
    #[snafu(display("a reset was refused before changing the stream"))]
    ResetRefused,
    /// A FIN was refused before changing the stream.
    #[snafu(display("a FIN was refused before changing the stream"))]
    FinishRefused,
    /// Injected acknowledgement failure.
    #[snafu(display("injected acknowledgement failure"))]
    AckFailed,
    /// No further admission on this session.
    #[snafu(display("no further admission on this session"))]
    Closed {
        /// The shutdown cause observed when the operation failed.
        source: CloseError,
    },
    /// Stream ID space exhausted.
    #[snafu(display("stream ID space exhausted"))]
    Exhausted,
    /// Operation requires an open direction.
    #[snafu(display("operation requires an open direction"))]
    Finished,
    /// Peer reset the stream.
    #[snafu(display("peer reset the stream"))]
    Reset {
        /// Peer code and namespace.
        code: PeerCode,
    },
    /// Peer sent STOP_SENDING.
    #[snafu(display("peer sent STOP_SENDING"))]
    Stopped {
        /// Peer code and namespace.
        code: PeerCode,
    },
    /// Reset offset exceeds accepted application bytes.
    #[snafu(display("reset offset exceeds accepted application bytes"))]
    InvalidOffset,
    /// Reliable resets disabled.
    #[snafu(display("reliable resets disabled"))]
    ResetUnsupported,
    /// Peer disabled datagrams.
    #[snafu(display("peer disabled datagrams"))]
    DatagramUnsupported,
    /// The incoming datagram queue has insufficient space.
    #[snafu(display("the incoming datagram queue has insufficient space"))]
    QueueFull {
        /// Remaining bytes including the per-item cost.
        available: usize,
    },
    /// Datagram exceeds the current payload capacity.
    #[snafu(display("datagram exceeds the current payload capacity"))]
    TooLarge {
        /// Current capacity.
        limit: usize,
    },
    /// Stream byte offset would overflow.
    #[snafu(display("stream byte offset would overflow"))]
    OffsetOverflow,
}
/// A simulated peer signal. Injection can exercise codes wider than local sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerCode {
    /// Application code, including zero.
    Application(u64),
    /// An untranslated transport code.
    Transport(u64),
}
impl PeerCode {
    fn observe<E>(self, source: E) -> Observation<E> {
        match self {
            Self::Application(n) => Observation::Application(n),
            Self::Transport(code) => Observation::Transport { code, source },
        }
    }
}
type Result<T> = core::result::Result<T, MemoryError>;
type Both<Z> = BidirectionalStream<MemoryReceive<Z>, MemorySend<Z>>;
#[derive(Default)]
struct Side {
    fail_reset: bool,
    fail_finish: bool,
    fail_ack: bool,
    incoming: [VecDeque<u64>; 2],
    used: [usize; 2],
    buffered: usize,
    reverse_streams: bool,
    packets: VecDeque<Bytes>,
    charge: usize,
    drop_next: bool,
    reverse: bool,
    limits: Option<DatagramLimits>,
}
enum Shutdown {
    Open,
    Closing {
        initiator: usize,
        code: PeerCode,
        reason: Bytes,
    },
    Written {
        initiator: usize,
        code: PeerCode,
        reason: Bytes,
        complete: bool,
    },
    // Distinct from Written so an interrupted close cannot report success.
    InjectedPeer {
        initiator: usize,
        code: PeerCode,
        reason: Bytes,
    },
    Failed,
}
struct State {
    config: Config,
    sides: [Side; 2],
    shutdown: Shutdown,
    next: u64,
    streams: BTreeMap<u64, Stream>,
    waiters: VecDeque<Registration>,
}
struct Stream {
    initiator: usize,
    dir: usize,
    halves: u8,
    pipes: [Pipe; 2],
}
fn direction(d: StreamDirection) -> usize {
    usize::from(d == StreamDirection::Bidirectional)
}
impl State {
    fn open(&self) -> Result<()> {
        let source = match &self.shutdown {
            Shutdown::Open => return Ok(()),
            Shutdown::Closing { code, reason, .. }
            | Shutdown::InjectedPeer { code, reason, .. }
            | Shutdown::Written { code, reason, .. } => CloseError::Signal {
                code: *code,
                reason: reason.clone(),
            },
            Shutdown::Failed => CloseError::InjectedFailure,
        };
        Err(MemoryError::Closed { source })
    }
    fn before_close_write(&self) -> Result<()> {
        match self.shutdown {
            Shutdown::Closing { .. } => Ok(()),
            _ => self.open(),
        }
    }
    fn stop_admission(&mut self, shutdown: Shutdown, done: &mut Deferred) {
        if let Shutdown::Closing { reason, .. } = core::mem::replace(&mut self.shutdown, shutdown) {
            // Admission stopped on the first close poll. Release the old
            // reason outside the shared borrow, even if its owner reenters.
            done.bytes.push(reason);
            self.broadcast(Event::Shutdown, done);
            return;
        }
        for side in &mut self.sides {
            done.bytes.extend(core::mem::take(&mut side.packets));
            side.charge = 0;
            side.buffered = 0;
            side.used = [0; 2];
            side.incoming = Default::default();
        }
        self.streams.clear();
        self.wake_all(done);
    }
    fn credit(&self, side: usize, d: usize) -> bool {
        self.sides[side].used[d] < [self.config.unidirectional, self.config.bidirectional][d]
    }
    fn advance(&mut self, done: &mut Deferred) {
        let phase = core::mem::replace(&mut self.shutdown, Shutdown::Open);
        self.shutdown = match phase {
            Shutdown::Closing {
                initiator,
                code,
                reason,
            } => Shutdown::Written {
                initiator,
                code,
                reason,
                complete: false,
            },
            Shutdown::Written {
                initiator,
                code,
                reason,
                ..
            } => Shutdown::Written {
                initiator,
                code,
                reason,
                complete: true,
            },
            other => other,
        };
        self.broadcast(Event::Shutdown, done)
    }
}
/// One endpoint. Clones share admission, stream queues and shutdown.
#[must_use = "keep the endpoint to drive the transport"]
pub struct MemoryTransport<Z: Synchronization> {
    shared: Shared<Z>,
    side: usize,
}
impl<Z: Synchronization> Clone for MemoryTransport<Z> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            side: self.side,
        }
    }
}
/// Two connected endpoints with symmetric initial settings.
#[must_use = "retain both endpoints to exchange streams and datagrams"]
pub struct Pair<Z: Synchronization> {
    /// First endpoint.
    pub first: MemoryTransport<Z>,
    /// Second endpoint.
    pub second: MemoryTransport<Z>,
}
/// Construct two endpoints sharing one state using the chosen synchronization family.
///
/// A local endpoint stays on its creating thread even when `std` is enabled.
///
/// ```compile_fail,E0277
/// use mystia_transport_memory::{RefCellSynchronization, pair};
/// fn require_send<T: Send>(_: T) {}
/// require_send(pair::<RefCellSynchronization>(Default::default()).first);
/// ```
pub fn pair<Z: Synchronization>(config: Config) -> Pair<Z> {
    let sides = core::array::from_fn(|_| Side {
        limits: config.datagrams,
        ..Side::default()
    });
    let state = State {
        config,
        sides,
        shutdown: Shutdown::Open,
        next: 0,
        streams: BTreeMap::new(),
        waiters: VecDeque::new(),
    };
    let shared = Z::share(state);
    Pair {
        first: MemoryTransport {
            shared: shared.clone(),
            side: 0,
        },
        second: MemoryTransport { shared, side: 1 },
    }
}
impl<Z: Synchronization> MemoryTransport<Z> {
    /// Refuse the next FIN before changing the stream.
    pub fn fail_next_finish(&self) {
        self.shared.with(|s| s.sides[self.side].fail_finish = true)
    }
    /// Fail the next outgoing stream reset without applying it.
    pub fn fail_next_reset(&self) {
        self.shared.with(|s| s.sides[self.side].fail_reset = true)
    }
    /// Fail the next acknowledgement poll without changing the session.
    pub fn fail_next_ack(&self) {
        self.shared.with(|s| s.sides[self.side].fail_ack = true)
    }
    /// Insert subsequent arrivals at the front of this endpoint's accept
    /// queues. Stream IDs and byte order within each stream are unchanged.
    pub fn reverse_streams(&self, reverse: bool) {
        self.shared
            .with(|s| s.sides[self.side].reverse_streams = reverse)
    }
    /// Fail both ends immediately, including during a held close write.
    /// A completed write or a previous injection cannot be replaced.
    pub fn inject_failure(&self) -> Result<()> {
        wait::change(&self.shared, |s, done| {
            s.before_close_write()?;
            s.stop_admission(Shutdown::Failed, done);
            Ok(())
        })
    }
    /// Simulate a close from the opposite endpoint, bypassing manual delay.
    /// A held close write fails with the injected cause. The opposite end
    /// observes Local. Completed writes and prior injections are final.
    pub fn inject_peer_close(&self, code: PeerCode, mut reason: Bytes) -> Result<()> {
        wait::change(&self.shared, |s, done| {
            s.before_close_write()?;
            s.stop_admission(
                Shutdown::InjectedPeer {
                    initiator: 1 - self.side,
                    code,
                    reason: core::mem::take(&mut reason),
                },
                done,
            );
            Ok(())
        })
    }
    /// Advance one held close milestone, even if the initiating future was cancelled.
    pub fn advance_close(&self) {
        wait::change(&self.shared, State::advance)
    }
    /// Acknowledge all terminal sends currently awaiting confirmation on this endpoint.
    pub fn acknowledge(&self) {
        wait::change(&self.shared, |s, done| {
            let mut events = Vec::new();
            for (&id, stream) in &mut s.streams {
                let pipe = &mut stream.pipes[self.side];
                if pipe.end.is_some() && !pipe.acked {
                    pipe.acked = true;
                    events.push(Event::Ack(id, self.side))
                }
            }
            for e in events {
                s.broadcast(e, done)
            }
        })
    }
    /// Number of live outgoing streams, including those still queued at the peer.
    pub fn outstanding(&self, d: StreamDirection) -> usize {
        self.shared.with(|s| s.sides[self.side].used[direction(d)])
    }
    async fn stream(&self, d: usize, opening: bool) -> Result<u64> {
        let side = self.side;
        let event = if opening {
            Event::Open(side, d)
        } else {
            Event::Accept(side, d)
        };
        let mut wait = Wait::<Z>::new(&self.shared, event);
        poll_fn(|cx| {
            wait.poll(cx, |s, done| {
                s.open()?;
                if !opening {
                    return match s.sides[side].incoming[d].pop_front() {
                        Some(id) => Poll::Ready(Ok(id)),
                        None => Poll::Pending,
                    };
                }
                if s.next == u64::MAX {
                    return Poll::Ready(Err(MemoryError::Exhausted));
                }
                if !s.credit(side, d) {
                    return Poll::Pending;
                }
                let id = s.next;
                s.next = id.checked_add(1).ok_or(MemoryError::Exhausted)?;
                if s.next == u64::MAX {
                    for endpoint in 0..2 {
                        for dir in 0..2 {
                            s.broadcast(Event::Open(endpoint, dir), done);
                            s.broadcast(Event::Credit(endpoint, dir), done);
                        }
                    }
                }
                s.streams.insert(
                    id,
                    Stream {
                        initiator: side,
                        dir: d,
                        halves: if d == 0 { 2 } else { 4 },
                        pipes: Default::default(),
                    },
                );
                s.sides[side].used[d] += 1;
                let receiver = &mut s.sides[1 - side];
                if receiver.reverse_streams {
                    receiver.incoming[d].push_front(id)
                } else {
                    receiver.incoming[d].push_back(id)
                }
                s.one(Event::Accept(1 - side, d), done);
                Poll::Ready(Ok(id))
            })
        })
        .await
    }
    fn both(&self, id: u64) -> Both<Z> {
        Both {
            receive: MemoryReceive::new(self, id),
            send: MemorySend::new(self, id),
        }
    }
}
impl<Z: Synchronization> Transport for MemoryTransport<Z> {
    type Error = MemoryError;
    type Receive = MemoryReceive<Z>;
    type Send = MemorySend<Z>;
    type DatagramError = MemoryError;
    fn classify_datagram_error(error: &MemoryError) -> DatagramErrorKind {
        match error {
            MemoryError::TooLarge { .. } => DatagramErrorKind::TooLarge,
            MemoryError::DatagramUnsupported => DatagramErrorKind::NotSupported,
            MemoryError::QueueFull { .. } => DatagramErrorKind::QueueFull,
            MemoryError::Closed { .. } => DatagramErrorKind::SessionEnded,
            _ => DatagramErrorKind::Other,
        }
    }
    type Datagrams = MemoryDatagrams<Z>;
    type OpenUnidirectional<'a> = impl Future<Output = Result<MemorySend<Z>>> + 'a;
    type AcceptUnidirectional<'a> = impl Future<Output = Result<MemoryReceive<Z>>> + 'a;
    type OpenBidirectional<'a> = impl Future<Output = Result<Both<Z>>> + 'a;
    type AcceptBidirectional<'a> = impl Future<Output = Result<Both<Z>>> + 'a;
    type Close<'a> = impl Future<Output = Result<()>> + 'a;
    type Ended<'a> = impl Future<Output = SessionEnd<MemoryError>> + 'a;
    fn open_unidirectional(&self) -> Self::OpenUnidirectional<'_> {
        async move { Ok(MemorySend::new(self, self.stream(0, true).await?)) }
    }
    fn accept_unidirectional(&self) -> Self::AcceptUnidirectional<'_> {
        async move { Ok(MemoryReceive::new(self, self.stream(0, false).await?)) }
    }
    fn open_bidirectional(&self) -> Self::OpenBidirectional<'_> {
        async move { Ok(self.both(self.stream(1, true).await?)) }
    }
    fn accept_bidirectional(&self) -> Self::AcceptBidirectional<'_> {
        async move { Ok(self.both(self.stream(1, false).await?)) }
    }
    fn datagrams(&self) -> MemoryDatagrams<Z> {
        MemoryDatagrams::new(self)
    }
    fn datagram_limits(
        &self,
    ) -> core::result::Result<DatagramLimits, DatagramLimitsError<MemoryError>> {
        self.shared.with(|s| {
            s.open()
                .map_err(|source| DatagramLimitsError::Ended { source })?;
            s.sides[self.side]
                .limits
                .ok_or(DatagramLimitsError::Unsupported)
        })
    }
    fn close_state(&self) -> CloseState {
        self.shared.with(|s| match s.shutdown {
            Shutdown::Open => CloseState::Open,
            Shutdown::Closing { .. } => CloseState::Closing,
            Shutdown::Written { initiator, .. } | Shutdown::InjectedPeer { initiator, .. }
                if initiator == self.side =>
            {
                CloseState::Written
            }
            _ => CloseState::Ended,
        })
    }
    fn close(&self, code: u32, reason: Bytes) -> Self::Close<'_> {
        async move {
            let mut reason = Some(reason);
            let mut wait = Wait::<Z>::new(&self.shared, Event::Shutdown);
            poll_fn(|cx| {
                wait.poll(cx, |s, done| {
                    if let Some(value) = reason.take() {
                        if let Err(e) = s.open() {
                            done.bytes.push(value);
                            return Poll::Ready(Err(e));
                        }
                        s.stop_admission(
                            Shutdown::Closing {
                                initiator: self.side,
                                code: PeerCode::Application(code.into()),
                                reason: value,
                            },
                            done,
                        );
                        if !s.config.manual_close {
                            s.advance(done);
                            s.advance(done)
                        }
                    }
                    match s.shutdown {
                        Shutdown::Written { .. } => Poll::Ready(Ok(())),
                        Shutdown::Failed | Shutdown::InjectedPeer { .. } => Poll::Ready(s.open()),
                        Shutdown::Closing { .. } | Shutdown::Open => Poll::Pending,
                    }
                })
            })
            .await
        }
    }
    fn ended(&self) -> Self::Ended<'_> {
        async move {
            let mut wait = Wait::<Z>::new(&self.shared, Event::Shutdown);
            poll_fn(|cx| {
                wait.poll(cx, |s, _| match &s.shutdown {
                    Shutdown::Failed => Poll::Ready(SessionEnd::Failed(MemoryError::Closed {
                        source: CloseError::InjectedFailure,
                    })),
                    Shutdown::InjectedPeer {
                        initiator,
                        code,
                        reason,
                    }
                    | Shutdown::Written {
                        initiator,
                        code,
                        reason,
                        complete: true,
                    } => Poll::Ready(if *initiator == self.side {
                        SessionEnd::Local
                    } else {
                        SessionEnd::Peer {
                            signal: code.observe(MemoryError::Closed {
                                source: CloseError::Signal {
                                    code: *code,
                                    reason: reason.clone(),
                                },
                            }),
                            reason: reason.clone(),
                        }
                    }),
                    _ => Poll::Pending,
                })
            })
            .await
        }
    }
}
impl<Z: Synchronization> StreamCredit for MemoryTransport<Z> {
    type WaitForCredit<'a> = impl Future<Output = Result<()>> + 'a;
    fn can_open(&self, d: StreamDirection) -> Result<bool> {
        self.shared.with(|s| {
            s.open()?;
            if s.next == u64::MAX {
                return Err(MemoryError::Exhausted);
            }
            Ok(s.credit(self.side, direction(d)))
        })
    }
    fn wait_for_credit(&self, d: StreamDirection) -> Self::WaitForCredit<'_> {
        async move {
            let d = direction(d);
            let mut wait = Wait::<Z>::new(&self.shared, Event::Credit(self.side, d));
            poll_fn(|cx| {
                wait.poll(cx, |s, _| {
                    s.open()?;
                    if s.next == u64::MAX {
                        return Poll::Ready(Err(MemoryError::Exhausted));
                    }
                    if s.credit(self.side, d) {
                        Poll::Ready(Ok(()))
                    } else {
                        Poll::Pending
                    }
                })
            })
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::pin::pin;
    #[test]
    fn last_stream_id_exhausts_both_directions() {
        let Pair { first, second } = pair::<RefCellSynchronization>(Config::default());
        first.shared.with(|s| s.next = u64::MAX - 1);
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(_stream)) = pin!(first.open_unidirectional()).poll(&mut cx) else {
            panic!()
        };
        for endpoint in [&first, &second] {
            for direction in [
                StreamDirection::Unidirectional,
                StreamDirection::Bidirectional,
            ] {
                assert_eq!(endpoint.can_open(direction), Err(MemoryError::Exhausted));
                assert_eq!(
                    pin!(endpoint.wait_for_credit(direction)).poll(&mut cx),
                    Poll::Ready(Err(MemoryError::Exhausted))
                );
            }
            assert!(matches!(
                pin!(endpoint.open_bidirectional()).poll(&mut cx),
                Poll::Ready(Err(MemoryError::Exhausted))
            ));
            assert!(matches!(
                pin!(endpoint.open_unidirectional()).poll(&mut cx),
                Poll::Ready(Err(MemoryError::Exhausted))
            ));
        }
        assert!(matches!(
            pin!(second.accept_unidirectional()).poll(&mut cx),
            Poll::Ready(Ok(_))
        ));
    }
}
