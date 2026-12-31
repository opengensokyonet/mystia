//! Protocol-neutral stream and datagram session transport traits for Media
//! over QUIC Transport (`mystia`).
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental API that may change
//! before stability. Also re-exported as `mystia::transport` from the
//! [`mystia`](https://docs.rs/mystia) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code. It enables no nightly language features of its own, keeping
//! trait definitions minimal, though consumer builds still require nightly
//! Rust (`nightly-2026-12-22`) through its transitive `nitori_call` and
//! `nitori_io` dependencies.
//!
//! # Feature flags
//!
//! - `std` *(enabled by default)*: enables `std` support in `bytes`, `snafu`,
//!   `nitori_call`, and `nitori_io`.
//!
//! # Core traits and types
//!
//! - [`Transport`]: cloneable session handle for opening and accepting
//!   unidirectional and bidirectional streams, sending and receiving
//!   datagrams, querying [`DatagramLimits`], and driving graceful or abrupt
//!   shutdown ([`CloseState`], [`SessionEnd`]).
//! - [`StreamCredit`]: optional extension trait to inspect or wait for
//!   stream-opening credit by [`StreamDirection`].
//! - [`ReceiveStream`], [`SendStream`], [`ReliableReset`], and
//!   [`BidirectionalStream`]: stream halves built on `nitori_call::Receiver`
//!   and `nitori_io` byte operations, preserving peer reset/stop codes via
//!   [`Observation`] and terminal acknowledgement via [`CommittedEnd`].
//! - Datagram diagnostics: [`DatagramLimitsError`] and [`DatagramErrorKind`].

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

extern crate alloc;
#[cfg(test)]
extern crate std;

use bytes::Bytes;
use core::error::Error;
use nitori_call::Receiver;
use nitori_io::{Combine, Read, ReadChunk, ReceiveItem, SendItem, Skip, Write};
use snafu::Snafu;

/// Independent halves of a stream.
#[derive(Debug)]
pub struct BidirectionalStream<R, W> {
    /// Incoming bytes.
    pub receive: R,
    /// Outgoing bytes.
    pub send: W,
}
/// Advertised payload limits in bytes. Neither limit implies that a usable
/// path exists. A supported payload limit of zero allows empty datagrams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatagramLimits {
    /// Conservative capacity across supported paths.
    pub guaranteed: usize,
    /// Maximum payload accepted by the peer.
    pub peer: usize,
}
/// Origin of an observed failure. Application code zero and grease values
/// are preserved. Transport-specific codes are never mapped to zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation<E> {
    /// A decoded application signal.
    Application(u64),
    /// A peer signal outside the application namespace.
    Transport {
        /// Raw transport value.
        code: u64,
        /// Original diagnostics.
        source: E,
    },
    /// Local failure or session termination.
    Failed(E),
}
/// The final cause, available after shutdown processing completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionEnd<E> {
    /// The local close completed.
    Local,
    /// Peer close, retaining the reason exactly.
    Peer {
        /// Classified peer signal.
        signal: Observation<E>,
        /// Original bytes.
        reason: Bytes,
    },
    /// The transport ended without a peer close.
    Failed(E),
}
/// Lifecycle milestones. Stopping admission precedes close completion.
/// Driver completion is observed separately with Transport::ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CloseState {
    /// New work may be admitted.
    Open,
    /// Shutdown accepted, new work refused.
    Closing,
    /// The transport finished writing its close.
    Written,
    /// A peer close or failure stopped admission.
    Ended,
}
/// Outcome of a transport acknowledgement, independent of application reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommittedEnd {
    /// All bytes and FIN were acknowledged.
    Fin,
    /// The reset and its reliable prefix were acknowledged.
    Reset {
        /// Local reset code.
        code: u32,
        /// Reliable application byte count.
        app_offset: u64,
    },
}
/// Incoming byte stream. A failed read preserves its peer signal or original cause.
pub trait ReceiveStream:
    Receiver<Family: Read<Error = Self::ReadError, Metadata = ()> + ReadChunk<Chunk = Bytes> + Skip>
    + Unpin
    + 'static
{
    /// Source diagnostics including reset codes.
    type ReadError: Error + 'static;
    /// Abandon reads and request that the peer stop writing.
    /// Return Ok(()) also when this receive direction is already known
    /// to be terminal. Return Err only if termination cannot be established.
    fn stop_sending(&mut self, code: u32) -> Result<(), Self::ReadError>;
    /// Classify the original error without consulting mutable stream state.
    fn peer_reset_code(error: &Self::ReadError) -> Observation<&Self::ReadError>;
}
/// Outgoing byte stream. Cancellation of an observation withdraws only
/// that observation. Neither observation requires another application write.
pub trait SendStream:
    Receiver<Family: Write<(), Error = Self::WriteError, Report: Combine>> + Unpin + 'static
{
    /// Sink diagnostics including stop codes.
    type WriteError: Error + 'static;
    /// A wait for transport acknowledgement.
    type AllDataCommitted<'a>: Future<Output = Result<CommittedEnd, Self::WriteError>>
    where
        Self: 'a;
    /// A cancellable wait for STOP_SENDING while the direction is open.
    type Stopped<'a>: Future<Output = Observation<Self::WriteError>>
    where
        Self: 'a;
    /// Submit FIN without waiting for acknowledgement.
    fn finish(&mut self) -> Result<(), Self::WriteError>;
    /// Reset even after an unacknowledged FIN.
    /// Return Ok(()) also for an already confirmed terminal send direction.
    /// A peer stop alone does not prove termination. Return Err only if
    /// termination cannot be established, preserving the original failure.
    fn reset(&mut self, code: u32) -> Result<(), Self::WriteError>;
    /// Retrieve the original stop signal from a write error.
    fn peer_stop_code(error: &Self::WriteError) -> Observation<&Self::WriteError>;
    /// Wait for the peer transport to acknowledge the entire terminal prefix.
    fn all_data_committed(&self) -> Self::AllDataCommitted<'_>;
    /// Wait independently of writes. Dropping the future releases its registration.
    fn stopped(&self) -> Self::Stopped<'_>;
}
/// Optional reliable prefix resets.
pub trait ReliableReset: SendStream {
    /// Whether the peer supports retaining a prefix.
    fn supports_reliable_reset(&self) -> bool;
    /// Retain application bytes below the supplied offset and reset the remainder.
    fn reset_at(&mut self, code: u32, app_offset: u64) -> Result<(), Self::WriteError>;
}
/// Failure querying datagram support.
#[derive(Debug, Snafu)]
pub enum DatagramLimitsError<E> {
    /// The peer did not negotiate datagrams.
    #[snafu(display("the peer did not negotiate datagrams"))]
    Unsupported,
    /// The session no longer accepts work.
    #[snafu(display("the session no longer accepts work"))]
    Ended {
        /// Original transport reason.
        source: E,
    },
}
/// Recovery categories for datagram sends and receives. Keep the original
/// transport error for the concrete limits, close reason and source chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatagramErrorKind {
    /// The payload exceeds the current maximum.
    TooLarge,
    /// The peer does not support datagrams.
    NotSupported,
    /// The sender cannot admit another datagram yet.
    QueueFull,
    /// The session no longer accepts work.
    SessionEnded,
    /// Another transport failure.
    Other,
}
/// A cloneable session. Open and accept futures commit only on successful
/// completion. Dropping a pending future leaves streams and credit available.
/// Datagram operations use independent poll handles. Drop the handle to
/// withdraw a pending poll, as required by the item IO contract.
pub trait Transport: Clone + 'static {
    /// Session diagnostics.
    type Error: Error + 'static;
    /// Receive half returned by this session.
    type Receive: ReceiveStream;
    /// Send half returned by this session.
    type Send: SendStream;
    /// Concrete source shared by the datagram send and receive operations.
    type DatagramError: Error + 'static;
    /// Classify without consuming the diagnostic or rechecking session state.
    fn classify_datagram_error(error: &Self::DatagramError) -> DatagramErrorKind;
    /// One independently cancellable datagram handle.
    type Datagrams: Receiver<
            Family: ReceiveItem<Item = Bytes, Error = Self::DatagramError>
                        + SendItem<Bytes, (), Error = Self::DatagramError>,
        > + Unpin;
    /// Pending outgoing unidirectional stream.
    type OpenUnidirectional<'a>: Future<Output = Result<Self::Send, Self::Error>>
    where
        Self: 'a;
    /// Pending incoming unidirectional stream.
    type AcceptUnidirectional<'a>: Future<Output = Result<Self::Receive, Self::Error>>
    where
        Self: 'a;
    /// Pending outgoing bidirectional stream.
    type OpenBidirectional<'a>: Future<
        Output = Result<BidirectionalStream<Self::Receive, Self::Send>, Self::Error>,
    >
    where
        Self: 'a;
    /// Pending incoming bidirectional stream.
    type AcceptBidirectional<'a>: Future<
        Output = Result<BidirectionalStream<Self::Receive, Self::Send>, Self::Error>,
    >
    where
        Self: 'a;
    /// Completion of the close write. Dropping after admission cannot reopen the session.
    type Close<'a>: Future<Output = Result<(), Self::Error>>
    where
        Self: 'a;
    /// Completion of the session driver.
    type Ended<'a>: Future<Output = SessionEnd<Self::Error>>
    where
        Self: 'a;
    /// Wait for credit and open a sending direction.
    fn open_unidirectional(&self) -> Self::OpenUnidirectional<'_>;
    /// Take the next unidirectional stream.
    fn accept_unidirectional(&self) -> Self::AcceptUnidirectional<'_>;
    /// Wait for credit and open both directions.
    fn open_bidirectional(&self) -> Self::OpenBidirectional<'_>;
    /// Take the next bidirectional stream.
    fn accept_bidirectional(&self) -> Self::AcceptBidirectional<'_>;
    /// Create a datagram handle.
    fn datagrams(&self) -> Self::Datagrams;
    /// Return negotiated bounds. Current path capacity may be unknown.
    fn datagram_limits(&self) -> Result<DatagramLimits, DatagramLimitsError<Self::Error>>;
    /// Stop admission and wait for the close write.
    fn close(&self, code: u32, reason: Bytes) -> Self::Close<'_>;
    /// Observe admission and close progress.
    fn close_state(&self) -> CloseState;
    /// Wait for final shutdown, including any driver work.
    fn ended(&self) -> Self::Ended<'_>;
}
/// Direction of stream creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamDirection {
    /// Only the initiator sends.
    Unidirectional,
    /// Both endpoints may send.
    Bidirectional,
}
/// Optional credit observation. A successful observation reserves nothing.
pub trait StreamCredit: Transport {
    /// A cancellable readiness observation.
    type WaitForCredit<'a>: Future<Output = Result<(), Self::Error>>
    where
        Self: 'a;
    /// Inspect current opening credit.
    fn can_open(&self, direction: StreamDirection) -> Result<bool, Self::Error>;
    /// Wait until credit becomes available or the session ends.
    fn wait_for_credit(&self, direction: StreamDirection) -> Self::WaitForCredit<'_>;
}
