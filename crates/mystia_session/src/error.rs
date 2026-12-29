use super::*;
use alloc::sync::Arc;
// SessionError is transport-independent. Erase only the owned diagnostic,
// and recover its type at the originating session's take_failure boundary.
#[cfg(feature = "std")]
type Source = Box<dyn core::any::Any + Send>;
#[cfg(not(feature = "std"))]
type Source = Box<dyn core::any::Any>;
/// Owns one diagnostic shared by all clones. Taking the source or dropping
/// the last clone releases it immediately. No session lookup table is retained.
#[derive(Clone)]
pub struct FailureId {
    owner: Arc<()>,
    key: Arc<()>,
    source: Shared<SyncMode, Option<Source>>,
}
impl FailureId {
    pub(super) fn new<S>(owner: Arc<()>, source: S) -> Self
    where
        S: 'static + DiagnosticBound,
    {
        Self {
            owner,
            key: Arc::new(()),
            source: SyncMode::share(Some(Box::new(source))),
        }
    }
    pub(super) fn take<S: 'static>(&self, owner: &Arc<()>) -> Option<S> {
        if !Arc::ptr_eq(owner, &self.owner) {
            return None;
        }
        let source = self.source.with(Option::take)?;
        source.downcast::<S>().ok().map(|value| *value)
    }
}
impl core::fmt::Debug for FailureId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FailureId").finish_non_exhaustive()
    }
}
impl PartialEq for FailureId {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.key, &other.key)
    }
}
impl Eq for FailureId {}
/// Application-visible failures. The driver returns the original transport end.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
pub enum SessionError {
    /// The alias already names a token.
    DuplicateAlias {
        /// Alias number.
        alias: u64,
    },
    /// No confirmed registration is available on this stream.
    UnknownAlias {
        /// Alias number.
        alias: u64,
    },
    /// An unresolved reference prevents deletion.
    AliasInUse {
        /// Alias number.
        alias: u64,
    },
    /// Multiple parameters resolve to the same token.
    DuplicateToken,
    /// Registration exceeds the peer's byte allowance.
    TokenLimit {
        /// Maximum registered bytes.
        limit: u64,
    },
    /// Range filter allowance exceeded.
    FilterLimit {
        /// Maximum number of ranges.
        limit: u64,
    },
    /// The session cannot send or receive fill fetch streams.
    UnsupportedFill,
    /// The peer settings are not available yet.
    NotReady,
    /// Session admission has stopped.
    Closed,
    /// A monotone identifier space was exhausted.
    Exhausted,
    /// Invalid outbound wire value.
    #[snafu(transparent)]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
    /// Peer or local stream termination.
    Stream {
        /// Application stream code.
        code: StreamCode,
    },
    /// The payload length disagrees with the object header.
    PayloadLength,
    /// No requests.
    NoRequests,
    /// No streams.
    NoStreams,
    /// No waiters.
    NoWaiters,
    /// Message timeout.
    MessageTimeout,
    /// Alias timeout.
    AliasTimeout,
    /// Drain range.
    DrainRange,
    /// Reason encoding.
    ReasonEncoding,
    /// Migration denied.
    MigrationDenied,
    /// No response due.
    NoResponseDue,
    /// Invalid response.
    InvalidResponse,
    /// Update direction.
    UpdateDirection,
    /// NEW_GROUP_REQUEST requires dynamic groups.
    StaticGroups,
    /// Subscriber controlled parameter sent by a publisher.
    SubscriberOnly {
        /// Parameter type.
        id: u64,
    },
    /// Parameter not defined for this request type.
    UpdateParameter {
        /// Parameter type.
        id: u64,
    },
    /// Notification denied.
    NotificationDenied,
    /// Publication ended.
    PublicationEnded,
    /// Alias mismatch.
    AliasMismatch,
    /// Reserved namespace.
    ReservedNamespace,
    /// Not publishing.
    NotPublishing,
    /// Track capacity.
    TrackCapacity,
    /// A competing transport poll owns this track. Retry after it returns.
    TrackBusy,
    /// Duplicate subgroup.
    DuplicateSubgroup,
    /// First object.
    FirstObject,
    /// Outside range.
    OutsideRange,
    /// This SETUP option is derived from configuration.
    ManagedOption {
        /// Absolute key.
        key: u64,
    },
    /// Could not encode the local control limit.
    ControlLimitEncoding,
    /// The encoded control limit is too long.
    ControlLimitLength,
    /// Encode frame.
    EncodeFrame,
    /// Wait limit.
    WaitLimit,
    /// Request limit.
    RequestLimit,
    /// Stream limit.
    StreamLimit,
    /// Command limit.
    CommandLimit,
    /// Datagram limit.
    DatagramLimit,
    /// Datagram bytes.
    DatagramBytes,

    /// Close failed.
    CloseFailed {
        /// Key of the original transport error.
        failure: FailureId,
    },
    /// Open failed.
    OpenFailed {
        /// Key of the original transport error.
        failure: FailureId,
    },
    /// Read failed.
    ReadFailed {
        /// Key of the original transport error.
        failure: FailureId,
    },
    /// Write failed.
    WriteFailed {
        /// Key of the original transport error.
        failure: FailureId,
    },
    /// A stream was reset with an unmapped transport code.
    TransportReset {
        /// Key of the original transport error.
        failure: FailureId,
        /// Original transport signal.
        code: u64,
    },
    /// The peer stopped a stream with an unmapped transport code.
    TransportStop {
        /// Key of the original transport error.
        failure: FailureId,
        /// Original transport signal.
        code: u64,
    },

    /// Peer migrating.
    PeerMigrating,
    /// Datagram shape.
    DatagramShape,
    /// Update budget.
    UpdateBudget {
        /// Updates.
        updates: usize,
        /// Events.
        events: usize,
    },
    /// Message limit.
    MessageLimit {
        /// Limit.
        limit: u64,
    },
    /// Close code.
    CloseCode {
        /// Code.
        code: Code,
    },
    /// Reason length.
    ReasonLength {
        /// Size.
        size: usize,
    },
    /// Payload limit.
    PayloadLimit {
        /// Limit.
        limit: usize,
    },
    /// Update limit.
    UpdateLimit {
        /// Limit.
        limit: u64,
    },
    /// Invalid rejection.
    InvalidRejection {
        /// Code.
        code: RequestCode,
    },
    /// Property limit.
    PropertyLimit {
        /// Limit.
        limit: u64,
    },
    /// Datagram send.
    DatagramSend {
        /// Key of the original transport error.
        failure: FailureId,
        /// Kind.
        kind: mystia_transport::DatagramErrorKind,
        /// Size.
        size: usize,
    },
    /// A remote protocol violation ended the session.
    Protocol {
        /// MOQT close code.
        code: Code,
    },
    /// Explicit largest object predates a published object.
    StaleLargest {
        /// Minimum permitted position.
        minimum: mystia_wire::params::Location,
    },
    /// The subscription was malformed.
    MalformedTrack,
}
/// Session construction can fail before a handle exists to own diagnostics.
#[derive(Debug, Snafu)]
pub enum StartError<E: core::error::Error + 'static> {
    /// Local configuration or SETUP encoding failed.
    #[snafu(transparent)]
    Setup {
        /// Specific validation rule.
        source: SessionError,
    },
    /// Datagram support was absent or the transport already ended.
    #[snafu(display("checking negotiated datagram support failed"))]
    DatagramSupport {
        /// Original transport error, including unsupported versus ended.
        source: mystia_transport::DatagramLimitsError<E>,
    },
}
/// Original failure retained separately from the protocol action.
/// Taking it transfers ownership without imposing Clone on transport errors.
pub enum TransportError<T: Transport> {
    /// Outgoing stream failed to open.
    Open(T::Error),
    /// Close write failed. Shared with the driver completion.
    Close(Arc<T::Error>),
    /// SETUP read failed before validation.
    Setup(<T::Receive as ReceiveStream>::ReadError),
    /// Physical reset failed.
    ResetSend(<T::Send as SendStream>::WriteError),
    /// Physical stop failed.
    StopReceive(<T::Receive as ReceiveStream>::ReadError),

    /// Datagram operation failed.
    Datagram(T::DatagramError),
    /// Failure observing FIN acknowledgement.
    Ack(<T::Send as SendStream>::WriteError),
    /// A request or data stream could not be accepted.
    Accept(T::Error),
    /// Unmapped peer STOP_SENDING signal.
    Stop {
        /// Original transport code.
        code: u64,
        /// Original transport diagnostic.
        source: <T::Send as SendStream>::WriteError,
    },
    /// Unmapped peer RESET_STREAM signal.
    Reset {
        /// Original transport code.
        code: u64,
        /// Original transport diagnostic.
        source: <T::Receive as ReceiveStream>::ReadError,
    },
    /// Incoming stream failed.
    Read(<T::Receive as ReceiveStream>::ReadError),
    /// Outgoing stream failed.
    Write(<T::Send as SendStream>::WriteError),
}

impl<T: Transport> core::fmt::Display for TransportError<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Close(_) => f.write_str("close write failed"),
            Self::Setup(_) => f.write_str("reading SETUP failed"),
            Self::ResetSend(_) => f.write_str("resetting stream failed"),
            Self::StopReceive(_) => f.write_str("stopping stream failed"),
            Self::Open(_) => f.write_str("opening a stream failed"),
            Self::Accept(_) => f.write_str("accepting a stream failed"),
            Self::Datagram(_) => f.write_str("datagram transport failed"),
            Self::Ack(_) => f.write_str("observing subgroup acknowledgement failed"),
            Self::Read(_) => f.write_str("reading a stream failed"),
            Self::Write(_) => f.write_str("writing a stream failed"),
            Self::Reset { code, .. } => write!(f, "transport reset with code {code}"),
            Self::Stop { code, .. } => write!(f, "transport stop with code {code}"),
        }
    }
}
impl<T: Transport> core::fmt::Debug for TransportError<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("TransportError")
            .field("operation", &format_args!("{self}"))
            .field("source", &core::error::Error::source(self))
            .finish()
    }
}
impl<T: Transport> core::error::Error for TransportError<T> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        Some(match self {
            Self::Close(e) => e.as_ref(),
            Self::Setup(e) | Self::StopReceive(e) => e,
            Self::ResetSend(e) => e,
            Self::Open(e) | Self::Accept(e) => e,
            Self::Datagram(e) => e,
            Self::Read(e) | Self::Reset { source: e, .. } => e,
            Self::Write(e) | Self::Stop { source: e, .. } | Self::Ack(e) => e,
        })
    }
}

#[test]
fn last_failure_handle_releases_its_source() {
    let owner = Arc::new(());
    let probe = Arc::new(());
    let id = FailureId::new(owner.clone(), probe.clone());
    let other = id.clone();
    drop(id);
    assert_eq!(Arc::strong_count(&probe), 2);
    assert!(other.take::<Arc<()>>(&Arc::new(())).is_none());
    drop(other);
    assert_eq!(Arc::strong_count(&probe), 1);
}
