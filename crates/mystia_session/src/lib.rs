//! Bidirectional Media over QUIC Transport (`draft-ietf-moq-transport-23`)
//! endpoint session layer over an already negotiated [`mystia_transport::Transport`].
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental preview release tracking
//! `draft-ietf-moq-transport-23`. Public APIs may change before stability.
//! Requires nightly Rust (`impl_trait_in_assoc_type`). Also re-exported as `mystia::session` from the
//! [`mystia`](https://docs.rs/mystia) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code.
//!
//! # Feature flags
//!
//! - `std` *(enabled by default)* adds `MutexSynchronization` for cross-thread use.
//!   [`RefCellSynchronization`] also accepts single-threaded transports and
//!   diagnostics with or without `std`. Choose the family in [`Session::new`].
//!
//! # Key items
//!
//! - Starting and driving a session: [`Session::new`],
//!   [`StartedSession`], [`SessionDriver`],
//!   [`SessionHandle`], [`Config`], and [`Role`].
//! - Requests and tracks: [`Request`], [`RequestId`], [`Track`],
//!   [`TrackAlias`], and [`Event`].
//! - Subgroup data streams: [`SubgroupReader`], [`SubgroupWriter`],
//!   [`ObjectPayload`], [`ObjectPayloadSink`], [`StreamView`], [`Delivery`],
//!   and [`DeliveryReport`].
//! - Errors and diagnostics: [`StartError`], [`SetupError`],
//!   [`WaitError`], [`OpenRequestError`], [`ReadError`], [`WriteError`],
//!   [`ObjectHeadError`], [`ObjectWriteError`], [`ProtocolError`], and
//!   [`SharedTransportError`].
//!
//! A failed operation owns its diagnostic. Follow [`core::error::Error::source`]
//! to the original failure. [`SharedTransportError`] also exposes the
//! [`TransportError`] through `AsRef`, including after the session has ended.
//!
//! # Driving and flow-control sizing
//!
//! Drive the returned [`SessionDriver`] concurrently with application
//! operations on [`SessionHandle`] and the underlying transport. Each side
//! needs its own control stream. For a per-stream window `W` and receive
//! credits `U` (unidirectional), `B` (peer bidirectional), and `L` (local
//! bidirectional), reserve `(U + B + L) * W` bytes per direction before
//! granting credit, including unclassified streams and any additional
//! carrier streams. This conservative bound leaves one whole window per
//! stream even if all others stall; with equal windows the minimum for one
//! byte of progress on any one stream is `(U + B + L - 1) * W + 1`.
//!
//! Applications own authorization, scheduling, and matching shared track
//! aliases to subscriptions; the session delivers each physical stream once.
//! The embedding transport authenticates the negotiated version. Admission
//! of incoming requests and updates is explicit: use the [`Request`] handle
//! to accept or reject after checking credentials, and keep it alive for
//! the duration of the request. No application callback runs under a
//! session lock.
//!
//! # Example
//!
//! **Runnable example** (requires `mystia_session` and `mystia_transport_memory`
//! with default features, `mystia_transport`, `mystia_wire`, `bytes = "1"`,
//! `nitori_clock_tokio = "0.1.0-alpha.2"`, and
//! `tokio = { version = "1", features = ["macros", "rt", "time"] }`) —
//! establishing a bidirectional MOQT `draft-23` session, polling both
//! `SessionDriver` futures concurrently with a `SUBSCRIBE` + subgroup object
//! exchange, and closing cleanly (see `crates/mystia_session/tests/session.rs`
//! for the full deterministic test harness):
//!
//! ```rust,ignore
//! use bytes::Bytes;
//! use mystia_session::{Config, Event, RefCellSynchronization, Role, Session, StartedSession, Track};
//! use mystia_transport::SessionEnd;
//! use mystia_transport_memory::{Config as MemoryConfig, Pair, pair};
//! use mystia_wire::{
//!     error_code::SessionCode,
//!     kvp::{CoreProperties, PropertyIndex, Scope},
//!     message::Message,
//!     stream::{ObjectHead, ObjectStatus, SubgroupHeader, SubgroupId},
//! };
//! use nitori_clock_tokio::TokioClock;
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let Pair { first, second } = pair::<RefCellSynchronization>(MemoryConfig::default());
//!     let clock = TokioClock;
//!
//!     let StartedSession { driver: client_driver, handle: client } = Session::new::<RefCellSynchronization, _, _>(
//!         first,
//!         clock,
//!         Config {
//!             role: Role::Client,
//!             ..Default::default()
//!         },
//!     )?;
//!     let StartedSession { driver: server_driver, handle: server } = Session::new::<RefCellSynchronization, _, _>(
//!         second,
//!         clock,
//!         Config {
//!             role: Role::Server,
//!             ..Default::default()
//!         },
//!     )?;
//!
//!     let track = Track {
//!         namespace: vec![Bytes::from_static(b"live")],
//!         name: Bytes::from_static(b"sound"),
//!     };
//!
//!     let (client_end, server_end, app_result) = tokio::join!(client_driver, server_driver, async {
//!         let result: Result<(), Box<dyn std::error::Error>> = async {
//!             let _ = tokio::try_join!(client.peer_setup(), server.peer_setup())?;
//!
//!             let mut sub = client.subscribe(track.clone(), vec![]).await?;
//!             let publisher = server.accept_request().await?;
//!             publisher.accept()?;
//!             assert!(matches!(
//!                 sub.next().await?,
//!                 Some(Event::Message(Message::SubscribeOk { .. }))
//!             ));
//!
//!             let mut writer = publisher
//!                 .open_subgroup(SubgroupHeader {
//!                     track_alias: publisher.alias().expect("assigned on accept").get(),
//!                     group_id: 17,
//!                     subgroup_id: SubgroupId::FirstObject,
//!                     priority: Some(25),
//!                     properties: true,
//!                     end_of_group: false,
//!                     first_object: true,
//!                 })
//!                 .await?;
//!             writer
//!                 .object(
//!                     ObjectHead {
//!                         object_id: 7,
//!                         length: 5,
//!                         properties: PropertyIndex::new::<CoreProperties>(vec![], Scope::Object)?,
//!                         status: ObjectStatus::Normal,
//!                     },
//!                     Bytes::from_static(b"hello"),
//!                 )
//!                 .await?;
//!             writer.finish()?;
//!
//!             let mut reader = client.accept_subgroup().await?;
//!             assert_eq!(reader.track(), &track);
//!             let obj = reader.next().await?.expect("object");
//!             assert_eq!(obj.collect(5).await?, Bytes::from_static(b"hello"));
//!             Ok(())
//!         }
//!         .await;
//!
//!         let code = if result.is_ok() {
//!             SessionCode::NO_ERROR
//!         } else {
//!             SessionCode::INTERNAL_ERROR
//!         };
//!         let close_result = client.close(code, Bytes::new()).await;
//!         result?;
//!         close_result?;
//!         Ok::<(), Box<dyn std::error::Error>>(())
//!     });
//!
//!     app_result?;
//!     assert!(matches!(client_end, SessionEnd::Local));
//!     assert!(matches!(server_end, SessionEnd::Peer { .. }));
//!     Ok(())
//! }
//! ```
#![no_std]
#![feature(impl_trait_in_assoc_type)]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![recursion_limit = "512"]

extern crate alloc;
#[cfg(test)]
extern crate std;

use alloc::{
    boxed::Box,
    collections::{BTreeMap, VecDeque},
    vec,
    vec::Vec,
};
use bytes::Bytes;
use core::{
    future::poll_fn,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
    time::Duration,
};
use mystia_transport::{BidirectionalStream, ReceiveStream, SendStream, SessionEnd, Transport};
use mystia_wire::{
    ErrorScope, WireError,
    datagram::Datagram,
    error_code::{PublishDoneCode, RequestCode, SessionCode as Code, StreamCode},
    kvp::{CoreProperties, KeyValue, PropertyIndex, Scope},
    message::{self, DecodedMessage, Message},
    params::{Parameter, Token},
    stream::{ObjectHead, StreamType, SubgroupHeader},
};
use nitori_clock::MonotonicClock as Clock;
use nitori_io::{PollReadExt, PollWriteExt};
use nitori_sync::{SharedState, Synchronization};
use snafu::Snafu;

#[cfg(feature = "std")]
pub use nitori_sync::MutexSynchronization;
pub use nitori_sync::RefCellSynchronization;
type Shared<Z, V> = <Z as Synchronization>::SharedState<V>;
type Both<T> = BidirectionalStream<<T as Transport>::Receive, <T as Transport>::Send>;
type Task<F> = Pin<Box<F>>;
mod control;
mod data;
mod driver;
mod request;
mod reset;
mod subgroup;
mod wait;
use control::*;
use data::Plane;
pub use driver::SessionDriver;
pub use request::{Event, Request, Track};
use request::{Phase, Record};
pub use subgroup::{ObjectPayload, ObjectPayloadSink, StreamView, SubgroupReader, SubgroupWriter};
use wait::{Effects, Interest};

/// Transport role determines request parity and migration permissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Initiates the connection.
    Client,
    /// Accepts the connection.
    Server,
}
/// Local admission and buffering policy. Timeouts are in milliseconds.
#[derive(Clone, Debug)]
pub struct Config {
    /// Role on the negotiated transport.
    pub role: Role,
    /// Maximum per direction of initiation for requests including late delivery.
    pub requests: usize,
    /// Concurrent updates per stream, nonzero.
    pub updates: usize,
    /// Maximum queued events and pending messages per direction per request.
    pub events: usize,
    /// Limit on concurrent application waits.
    pub waiters: usize,
    /// Maximum resident data streams per direction and streams being classified.
    pub streams: usize,
    /// Maximum unresolved streams and datagrams each.
    pub unknown: usize,
    /// Maximum inbound and outbound datagram queue lengths.
    pub datagrams: usize,
    /// Local message body limit, at least 65535.
    pub message_size: u64,
    /// Maximum object property block length.
    pub property_size: u64,
    /// Setup and incomplete control or request message deadline.
    pub message_timeout: u64,
    /// Lifetime of unassociated data.
    pub alias_timeout: u64,
    /// Minimum time to keep late subscription context.
    pub drain_timeout: u64,
    /// Absolute local bound on late delivery, in milliseconds.
    pub max_drain: u64,
    /// Per-direction datagram storage including decoded indexes.
    pub datagram_bytes: usize,
    /// Per-request event storage including parameter and property indexes.
    pub event_bytes: usize,
    /// Per-track budget for group and subgroup facts and, independently,
    /// for object modes. Active streams and payloads cannot be evicted.
    pub track_entries: usize,
    /// Additional local SETUP options, excluding managed limits.
    pub options: Vec<KeyValue>,
    /// Disallow native QUIC path and authority on WebTransport.
    pub web_transport: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            role: Role::Client,
            requests: 64,
            updates: 4,
            events: 16,
            waiters: 128,
            streams: 64,
            unknown: 8,
            datagrams: 32,
            message_size: 65535,
            property_size: 65535,
            message_timeout: 10000,
            alias_timeout: 500,
            drain_timeout: 1000,
            max_drain: 30_000,
            datagram_bytes: 4 << 20,
            event_bytes: 4 << 20,
            track_entries: 4096,
            options: Vec::new(),
            web_transport: false,
        }
    }
}
mod error;
pub use error::*;
/// Completion of a subgroup handed to the driver by finish().
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery<F> {
    /// The transport confirmed the terminal prefix.
    Committed(mystia_transport::CommittedEnd),
    /// The local deadline was observed first, including simultaneous readiness.
    TimedOut,
    /// The original transport diagnostic is retained in the report.
    Failed(F),
}
/// Delivery result for a physical stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryReport<F> {
    /// Request that opened the subgroup.
    pub request_id: RequestId,
    /// Group in the subgroup header.
    pub group: u64,
    /// Absolute subgroup identifier, if established.
    pub subgroup: Option<u64>,
    /// Outcome at the driver's observation point.
    pub outcome: Delivery<F>,
}
/// Session constructor.
pub struct Session;
/// Cloneable application access to a session.
#[must_use = "retain a handle for application operations"]
pub struct SessionHandle<T: Transport, C: Clock, Z: Synchronization> {
    io: T,
    clock: C,
    shared: Shared<Z, State<T, C, Z>>,
}
impl<T: Transport, C: Clock, Z: Synchronization> Clone for SessionHandle<T, C, Z> {
    fn clone(&self) -> Self {
        Self {
            io: self.io.clone(),
            clock: self.clock.clone(),
            shared: self.shared.clone(),
        }
    }
}
/// Session-wide request identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RequestId(u64);
impl From<u64> for RequestId {
    fn from(value: u64) -> Self {
        Self(value)
    }
}
impl RequestId {
    /// Numeric encoding for the wire interface.
    pub fn get(self) -> u64 {
        self.0
    }
}
/// Publisher-assigned track alias.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TrackAlias(u64);
impl From<u64> for TrackAlias {
    fn from(value: u64) -> Self {
        Self(value)
    }
}
impl TrackAlias {
    /// Numeric encoding for the wire interface.
    pub fn get(self) -> u64 {
        self.0
    }
}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct SlotId(u64);
// A protocol violation survives until the transport boundary. Other close
// decisions (application, timeout, transport) already have a signal.
#[derive(Clone)]
enum CloseCause {
    Signal(Code),
    Protocol(ProtocolError),
}
impl CloseCause {
    fn code(&self) -> Code {
        match self {
            Self::Signal(code) => *code,
            Self::Protocol(source) => source.code(),
        }
    }
}
impl From<Code> for CloseCause {
    fn from(code: Code) -> Self {
        Self::Signal(code)
    }
}
impl From<ProtocolError> for CloseCause {
    fn from(source: ProtocolError) -> Self {
        Self::Protocol(source)
    }
}
impl From<WireError> for CloseCause {
    fn from(source: WireError) -> Self {
        Self::Protocol(ProtocolError::Wire { source })
    }
}

enum Completion<F> {
    TransportEnded,
    CloseFailed(F),
    DriverDropped,
}

struct State<T: Transport, C: Clock, Z: Synchronization> {
    cfg: Config,
    driver_errors: VecDeque<TransportError<T>>,
    deliveries: VecDeque<DeliveryReport<SharedTransportError<T>>>,
    setup: Option<Vec<KeyValue>>,
    sent: bool,
    peer_limit: u64,
    peer_updates: u64,
    generation: u64,
    peer: request::Negotiated,
    retired: Vec<Record<C::Instant, Z>>,
    resetting: usize,
    history: Vec<data::Facts>,
    staging: Vec<data::StagedHistory>,
    goaway: Option<Message>,
    local_goaway: Option<Message>,
    migration: Option<C::Instant>,
    next: Option<RequestId>,
    alias: Option<TrackAlias>,
    records: BTreeMap<RequestId, Record<C::Instant, Z>>,
    peer_ids: BTreeMap<u64, u64>,
    incoming: VecDeque<RequestId>,
    opened: VecDeque<(RequestId, Both<T>)>,
    plane: Plane<T, C::Instant, Z>,
    close: Option<(CloseCause, Bytes)>,
    transport_closing: bool,
    completion: Option<Completion<SharedTransportError<T>>>,
    driver: Option<Waker>,
    wait: wait::Waiters,
}
/// Driver and application handle sharing one session.
#[must_use = "poll the driver while using the session handle"]
pub struct StartedSession<T: Transport, C: Clock + 'static, Z: Synchronization> {
    /// Unique polling right for this session.
    pub driver: SessionDriver<T, C, Z>,
    /// Application access to the live session.
    pub handle: SessionHandle<T, C, Z>,
}
impl Session {
    /// Start a session over a transport that already negotiated moqt-23 and DATAGRAM.
    /// Choose the synchronization family explicitly for all state and diagnostics.
    #[allow(clippy::new_ret_no_self)]
    pub fn new<Z: Synchronization, T: Transport, C: Clock + 'static>(
        io: T,
        clock: C,
        cfg: Config,
    ) -> core::result::Result<StartedSession<T, C, Z>, StartError<T::Error>> {
        Self::validate(&cfg).map_err(|source| StartError::Setup { source })?;
        io.datagram_limits()
            .map_err(|source| StartError::DatagramSupport { source })?;
        let setup = setup_bytes(&cfg).map_err(|source| StartError::Setup { source })?;
        Ok(Self::build(io, clock, cfg, setup))
    }
    fn validate(cfg: &Config) -> Result<(), ConfigError> {
        if cfg.requests == 0 {
            return Err(ConfigError::NoRequests);
        }
        if cfg.streams == 0 {
            return Err(ConfigError::NoStreams);
        }
        if cfg.updates == 0 {
            return Err(ConfigError::NoUpdates);
        }
        if cfg.updates > cfg.events {
            return Err(ConfigError::UpdateBudget {
                source: UpdateBudgetError {
                    updates: cfg.updates,
                    events: cfg.events,
                },
            });
        }
        if cfg.waiters == 0 {
            return Err(ConfigError::NoWaiters);
        }
        if cfg.message_timeout == 0 {
            return Err(ConfigError::MessageTimeout);
        }
        if cfg.alias_timeout == 0 {
            return Err(ConfigError::AliasTimeout);
        }
        if cfg.drain_timeout == 0 {
            return Err(ConfigError::NoDrainTimeout);
        }
        if cfg.drain_timeout > cfg.max_drain {
            return Err(ConfigError::DrainRange);
        }
        if cfg.message_size < 65535 {
            return Err(ConfigError::MessageLimit {
                source: MessageLimitError {
                    limit: cfg.message_size,
                },
            });
        }
        Ok(())
    }
    fn build<Z: Synchronization, T: Transport, C: Clock + 'static>(
        io: T,
        clock: C,
        cfg: Config,
        setup: Bytes,
    ) -> StartedSession<T, C, Z> {
        let next = Some(RequestId(u64::from(cfg.role == Role::Server)));
        let shared = Z::share(State::<T, C, Z> {
            cfg,

            driver_errors: VecDeque::new(),
            deliveries: VecDeque::new(),
            setup: None,
            sent: false,
            peer_limit: 65535,
            peer_updates: 0,
            generation: 0,
            peer: Default::default(),
            retired: vec![],
            resetting: 0,
            history: vec![],
            staging: vec![],
            goaway: None,
            local_goaway: None,
            migration: None,
            next,
            alias: Some(TrackAlias(0)),
            records: BTreeMap::new(),
            peer_ids: BTreeMap::new(),
            incoming: VecDeque::new(),
            opened: VecDeque::new(),
            plane: Plane::default(),
            close: None,
            transport_closing: false,
            completion: None,
            driver: None,
            wait: Default::default(),
        });
        let h = SessionHandle::<T, C, Z> { io, clock, shared };
        StartedSession {
            driver: SessionDriver::start(h.clone(), setup),
            handle: h,
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> State<T, C, Z> {
    fn open(&self) -> Result<(), AdmissionError> {
        if self.transport_closing || self.completion.is_some() || self.close.is_some() {
            Err(AdmissionError::Closed {
                source: ClosedError,
            })
        } else if !self.sent || self.setup.is_none() {
            Err(AdmissionError::NotReady)
        } else {
            Ok(())
        }
    }
    fn kick(&mut self, e: &mut Effects<T, Z>) {
        e.wake(self.driver.take())
    }
    fn protocol_error(&self) -> Option<ProtocolError> {
        match &self.close {
            Some((CloseCause::Protocol(source), _)) => Some(source.clone()),
            _ => None,
        }
    }
    fn record_failure(&mut self, cause: CloseCause) -> bool {
        if self.completion.is_some() || self.close.is_some() {
            return false;
        }
        self.close = Some((cause, Bytes::new()));
        true
    }
    fn fail(&mut self, cause: impl Into<CloseCause>, e: &mut Effects<T, Z>) {
        if self.record_failure(cause.into()) {
            self.kick(e)
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    fn change<V>(&self, op: impl FnOnce(&mut State<T, C, Z>, &mut Effects<T, Z>) -> V) -> V {
        let mut effects = Effects::new();
        let (value, _guard, retired) = self.shared.with(|s| {
            let value = op(s, &mut effects);
            let guard = reset::ResetGuard::acquire(self, s, &mut effects);
            (value, guard, core::mem::take(&mut s.retired))
        });
        // Keep publication blocked across physical resets and reentrant drops.
        // execute consumes effects, so they and retired drop before the guard
        // even on unwind.
        effects.execute(self);
        drop(retired);
        value
    }
    fn after(&self, ms: u64) -> Option<C::Instant> {
        deadline(&self.clock, self.clock.now(), ms)
    }
    /// Wait for both SETUP messages and return the peer options.
    pub async fn peer_setup(&self) -> Result<Vec<KeyValue>, WaitError> {
        self.wait_for(Interest::Setup, |s| {
            s.sent.then(|| s.setup.clone()).flatten()
        })
        .await
    }
    /// Wait for the peer's session migration request.
    pub async fn peer_goaway(&self) -> Result<Message, WaitError> {
        self.wait_for(Interest::Goaway, |s| s.goaway.clone()).await
    }
    /// Ask the peer to migrate. Only servers may specify a URI.
    pub fn send_goaway(&self, uri: Bytes, timeout: u64) -> Result<(), GoawayError> {
        self.change(|s, e| {
            s.open()
                .map_err(|source| GoawayError::Admission { source })?;
            if s.local_goaway.is_some() {
                return Err(GoawayError::AlreadySent);
            }
            if s.cfg.role == Role::Client && !uri.is_empty() {
                return Err(GoawayError::ClientUri);
            }
            let m = Message::Goaway {
                uri: uri.clone(),
                timeout,
            };
            m.frame(s.peer_limit)
                .map_err(|source| GoawayError::Wire { source })?;
            s.local_goaway = Some(m);
            s.kick(e);
            Ok(())
        })
    }
    /// Local close decision or the peer application code once the driver ends.
    /// A decision does not guarantee a successful write. If the driver was
    /// dropped before any decision, this remains `None`. Use [`Self::close`]
    /// for the completion result and any typed protocol violation.
    /// The driver returns the original transport end, including non-application failures.
    pub fn end(&self) -> Option<Code> {
        self.shared.with(|s| s.close.as_ref().map(|v| v.0.code()))
    }
    /// Stop admission and wait until shutdown completes. An earlier peer
    /// violation returns its typed cause. Dropping the driver before transport
    /// completion returns [`CloseError::DriverDropped`], even after a close write.
    pub async fn close(
        &self,
        code: Code,
        reason: Bytes,
    ) -> Result<(), CloseError<SharedTransportError<T>>> {
        if u32::try_from(code.0).is_err() {
            return Err(CloseError::CloseCode {
                source: CloseCodeError { code },
            });
        }
        if reason.len() > 1024 {
            return Err(CloseError::ReasonLength {
                source: ReasonLengthError { size: reason.len() },
            });
        }
        core::str::from_utf8(&reason).map_err(|source| CloseError::ReasonEncoding { source })?;
        let mut ticket = wait::Ticket::new(self, Interest::End);
        loop {
            let mut epoch = 0;
            let result = self.change(|s, e| {
                if let Some(completion) = &s.completion {
                    ticket.consumed = true;
                    return Poll::Ready(match completion {
                        Completion::CloseFailed(failure) => Err(CloseError::CloseFailed {
                            source: failure.clone(),
                        }),
                        Completion::DriverDropped => Err(CloseError::DriverDropped),
                        Completion::TransportEnded => s
                            .protocol_error()
                            .map_or(Ok(()), |source| Err(CloseError::Protocol { source })),
                    });
                }
                // Reserve the observation before committing shutdown. Dropping
                // this ticket later withdraws only the observation.
                ticket
                    .register(s, Interest::End)
                    .map_err(|source| CloseError::WaitLimit { source })?;
                if !s.transport_closing && s.close.is_none() {
                    s.close = Some((code.into(), reason.clone()));
                    s.kick(e);
                }
                epoch = ticket.generation(s);
                Poll::Pending
            });
            if let Poll::Ready(v) = result {
                return v;
            }
            ticket.changed(epoch).await;
        }
    }
}
// Armed before leaving an endpoint slot or component tree incomplete.
// No recovery is attempted after a host callback unwinds.
struct Poison<'a, T: Transport, C: Clock, Z: Synchronization> {
    h: &'a SessionHandle<T, C, Z>,
    armed: bool,
}
impl<'a, T: Transport, C: Clock, Z: Synchronization> Poison<'a, T, C, Z> {
    fn new(h: &'a SessionHandle<T, C, Z>) -> Self {
        Self { h, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for Poison<'_, T, C, Z> {
    fn drop(&mut self) {
        if self.armed {
            self.h.change(|s, e| {
                s.fail(Code::INTERNAL_ERROR, e);
                s.completion.get_or_insert(Completion::DriverDropped);
                s.shutdown(e);
            })
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> State<T, C, Z> {
    fn shutdown(&mut self, e: &mut Effects<T, Z>) {
        self.plane.shutdown(e);
        self.retired
            .extend(core::mem::take(&mut self.records).into_values());
        self.incoming.clear();
        for (_, b) in self.opened.drain(..) {
            e.reset.push((b.send, signal(StreamCode::SESSION_CLOSED)));
            e.stop(b.receive, StreamCode::SESSION_CLOSED);
        }
        e.discard(self.driver.take());
        self.wait.all(e);
    }
}
fn deadline<C: Clock>(clock: &C, at: C::Instant, ms: u64) -> Option<C::Instant> {
    if ms == 0 {
        None
    } else {
        clock.checked_add(at, Duration::from_millis(ms))
    }
}
// Keep the original 64-bit observation in events and terminal handles.
// An unmappable peer code cannot be echoed on a 32-bit transport.
fn signal(code: StreamCode) -> u32 {
    u32::try_from(code.0).unwrap_or(StreamCode::CANCELLED.0 as u32)
}
