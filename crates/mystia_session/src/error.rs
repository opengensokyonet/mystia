use super::*;
use alloc::sync::Arc;

/// A transport failure shared by the driver and all affected observers.
/// Clones retain the same source and compare by identity.
pub struct SharedTransportError<T: Transport>(Arc<TransportError<T>>);
impl<T: Transport> SharedTransportError<T> {
    pub(super) fn new(error: TransportError<T>) -> Self {
        Self(Arc::new(error))
    }
}
impl<T: Transport> AsRef<TransportError<T>> for SharedTransportError<T> {
    fn as_ref(&self) -> &TransportError<T> {
        &self.0
    }
}
impl<T: Transport> Clone for SharedTransportError<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T: Transport> PartialEq for SharedTransportError<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl<T: Transport> Eq for SharedTransportError<T> {}
impl<T: Transport> core::fmt::Debug for SharedTransportError<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Debug::fmt(self.as_ref(), f)
    }
}
impl<T: Transport> core::fmt::Display for SharedTransportError<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Display::fmt(self.as_ref(), f)
    }
}
impl<T: Transport> core::error::Error for SharedTransportError<T> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        core::error::Error::source(self.as_ref())
    }
}
/// Session admission has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("session admission has stopped"))]
pub struct ClosedError;
/// Concurrent session wait limit reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("concurrent session wait limit reached"))]
pub struct WaitLimitError;
/// Request has already been retired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("request has already been retired"))]
pub struct RequestEndedError;
/// No request or update awaits a response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("no request or update awaits a response"))]
pub struct NoResponseDueError;
/// Outbound command queue is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("outbound command queue is full"))]
pub struct CommandLimitError;
/// Identifier space exhausted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("identifier space exhausted"))]
pub struct ExhaustedError;
/// Publication has ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("publication has ended"))]
pub struct PublicationEndedError;
/// Request is not publishing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("request is not publishing"))]
pub struct NotPublishingError;
/// Object is outside the subscribed range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("object is outside the subscribed range"))]
pub struct OutsideRangeError;
/// Subgroup is already open or complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("subgroup is already open or complete"))]
pub struct DuplicateSubgroupError;
/// An object exceeded the configured property block size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("property block exceeds {limit} bytes"))]
pub struct PropertyLimitError {
    /// Limit.
    pub limit: u64,
}
/// The announced largest object predates a committed object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("largest object precedes {minimum:?}"))]
pub struct StaleLargestError {
    /// Minimum permitted position.
    pub minimum: mystia_wire::params::Location,
}
/// A local or peer application signal terminated the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("stream terminated with code {code:?}"))]
pub struct StreamError {
    /// Application stream code.
    pub code: StreamCode,
}
/// The update budget exceeds the event queue capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("{updates} updates exceed the queue capacity of {events} events"))]
pub struct UpdateBudgetError {
    pub(super) updates: usize,
    pub(super) events: usize,
}
impl UpdateBudgetError {
    /// Configured maximum number of updates.
    pub fn updates(&self) -> usize {
        self.updates
    }
    /// Configured event capacity.
    pub fn events(&self) -> usize {
        self.events
    }
}
/// The configured message limit is below the protocol minimum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("message limit {limit} is below 65535"))]
pub struct MessageLimitError {
    pub(super) limit: u64,
}
impl MessageLimitError {
    /// Configured message size in bytes.
    pub fn limit(&self) -> u64 {
        self.limit
    }
}
/// The application close code does not fit the transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("close code {code:?} exceeds the transport range"))]
pub struct CloseCodeError {
    pub(super) code: Code,
}
impl CloseCodeError {
    /// Original application signal.
    pub fn code(&self) -> Code {
        self.code
    }
}
/// The close reason exceeds the transport limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("close reason of {size} bytes exceeds 1024 bytes"))]
pub struct ReasonLengthError {
    pub(super) size: usize,
}
impl ReasonLengthError {
    /// Length of the supplied reason in bytes.
    pub fn size(&self) -> usize {
        self.size
    }
}
mod objects;
mod operations;
pub use objects::*;
pub use operations::*;
/// Session construction can fail before a handle exists to own diagnostics.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum StartError<E: core::error::Error + 'static> {
    /// Local configuration or SETUP encoding failed.
    #[snafu(display("invalid session configuration"))]
    Setup {
        /// Specific validation rule.
        source: ConfigError,
    },
    /// Datagram support was absent or the transport already ended.
    #[snafu(display("checking negotiated datagram support failed"))]
    DatagramSupport {
        /// Original transport error, including unsupported versus ended.
        source: mystia_transport::DatagramLimitsError<E>,
    },
}
/// Original failure retained separately from the protocol action.
/// Observers can share the cause without cloning the underlying error.
#[non_exhaustive]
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

/// An option rejected while validating either endpoint's SETUP.
///
/// Token decoding requires explicit SETUP context.
///
/// ```compile_fail,E0277
/// use mystia_session::SetupError;
/// use mystia_wire::WireError;
/// let _: SetupError = WireError::MalformedAuthToken.into();
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum SetupError {
    /// PATH is forbidden for this role or transport.
    #[snafu(display("PATH is forbidden for this role or transport"))]
    PathForbidden,
    /// AUTHORITY is forbidden for this role or transport.
    #[snafu(display("AUTHORITY is forbidden for this role or transport"))]
    AuthorityForbidden,
    /// Invalid URI path.
    #[snafu(display("invalid URI path"))]
    MalformedPath,
    /// Invalid URI authority.
    #[snafu(display("invalid URI authority"))]
    MalformedAuthority,
    /// An authorization token could not be decoded.
    #[snafu(display("invalid setup token"))]
    Token {
        /// Original encoding failure.
        source: WireError,
    },
    /// Multiple options carry the same token.
    #[snafu(display("multiple options carry the same token"))]
    DuplicateToken,
    /// A client referred to an alias during SETUP.
    #[snafu(display("a client referred to an alias during SETUP"))]
    ClientAlias {
        /// Offending alias.
        alias: u64,
    },
    /// A server referred to an unknown alias during SETUP.
    #[snafu(display("a server referred to an unknown alias during SETUP"))]
    UnknownAlias {
        /// Offending alias.
        alias: u64,
    },
}
impl SetupError {
    fn code(&self) -> Code {
        match self {
            Self::PathForbidden => Code::INVALID_PATH,
            Self::AuthorityForbidden => Code::INVALID_AUTHORITY,
            Self::MalformedPath => Code::MALFORMED_PATH,
            Self::MalformedAuthority => Code::MALFORMED_AUTHORITY,
            Self::Token { source } => wire_code(source),
            Self::DuplicateToken => Code::MALFORMED_AUTH_TOKEN,
            Self::ClientAlias { .. } => Code::ROLE_VIOLATION,
            Self::UnknownAlias { .. } => Code::UNKNOWN_AUTH_TOKEN_ALIAS,
        }
    }
}

/// A peer violation. The close code is derived from the original cause.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum ProtocolError {
    /// Applying SETUP token registrations failed.
    #[snafu(display("SETUP token registration failed"))]
    SetupToken {
        /// Token rule that rejected the registration.
        source: ParameterError,
    },
    /// A peer field cannot be represented on this platform.
    #[snafu(display("field exceeds address space"))]
    FieldSize {
        /// Original conversion failure.
        source: core::num::TryFromIntError,
    },
    /// An automatic control or request reply could not be encoded.
    #[snafu(display("encoding an automatic reply failed"))]
    ControlEncoding {
        /// Original wire failure.
        source: WireError,
    },
    /// The control stream stopped during a write.
    #[snafu(display("control stream stopped with code {code:?}"))]
    ControlStopped {
        /// Stream signal observed before session closure.
        code: StreamCode,
    },
    /// A request update violates the parameter rules.
    #[snafu(display("invalid update parameter {id}"))]
    UpdateParameter {
        /// Absolute parameter key.
        id: u64,
        /// Rejected update rule.
        source: UpdateParameterError,
    },
    /// Decoding or validating an inbound wire value failed.
    #[snafu(display("invalid inbound wire value"))]
    Wire {
        /// Original failure including field identifiers.
        source: WireError,
    },
    /// The peer supplied an invalid SETUP option.
    #[snafu(display("invalid peer setup"))]
    Setup {
        /// Failed option rule.
        source: SetupError,
    },
    /// A control stream was opened twice.
    #[snafu(display("a control stream was opened twice"))]
    DuplicateControl,
    /// A stream ended inside an object.
    #[snafu(display("a stream ended inside an object"))]
    TruncatedObject,
    /// A request stream ended inside a message.
    #[snafu(display("a request stream ended inside a message"))]
    TruncatedMessage,
    /// A track alias was assigned to different tracks.
    #[snafu(display("a track alias was assigned to different tracks"))]
    DuplicateTrackAlias {
        /// Conflicting alias.
        alias: TrackAlias,
    },
    /// The peer used an invalid request identifier.
    #[snafu(display("the peer used an invalid request identifier"))]
    InvalidRequestId {
        /// Offending identifier.
        id: RequestId,
    },
    /// An unexpected message arrived in this state.
    #[snafu(display("an unexpected message arrived in this state"))]
    UnexpectedMessage,
    /// A client supplied a GOAWAY URI.
    #[snafu(display("a client supplied a GOAWAY URI"))]
    ClientGoawayUri,
    /// A request initiator sent GOAWAY on its own stream.
    #[snafu(display("a request initiator sent GOAWAY on its own stream"))]
    InitiatorGoaway,
    /// The subscriber sent a publication notification.
    #[snafu(display("the subscriber sent a publication notification"))]
    SubscriberNotification,
    /// A notification violated the negotiated parameters.
    #[snafu(display("a notification violated the negotiated parameters"))]
    InvalidNotification,
    /// REQUEST_OK included unexpected properties.
    #[snafu(display("REQUEST_OK included unexpected properties"))]
    ResponseProperties,
    /// The peer used a rejection code invalid for the request.
    #[snafu(display("the peer used a rejection code invalid for the request"))]
    InvalidRejection {
        /// Offending rejection.
        code: RequestCode,
    },
    /// PUBLISH_DONE failed to indicate an update failure.
    #[snafu(display("PUBLISH_DONE failed to indicate an update failure"))]
    UpdateStatus,
    /// Too many unanswered updates.
    #[snafu(display("too many unanswered updates"))]
    TooManyUpdates,
    /// Token registration exceeded the advertised zero budget.
    #[snafu(display("token registration exceeded the advertised zero budget"))]
    TokenOverflow,
    /// An authorization token referred to an unknown alias.
    #[snafu(display("an authorization token referred to an unknown alias"))]
    UnknownTokenAlias {
        /// Offending alias.
        alias: u64,
    },
}
fn wire_code(source: &WireError) -> Code {
    match source.scope() {
        ErrorScope::Session(code) => code,
        _ => Code::MALFORMED_MESSAGE,
    }
}
impl ProtocolError {
    /// The MOQT action for this violation.
    pub fn code(&self) -> Code {
        match self {
            Self::Wire { source } => wire_code(source),
            Self::SetupToken {
                source: ParameterError::DuplicateAlias { .. },
            } => Code::DUPLICATE_AUTH_TOKEN_ALIAS,
            Self::SetupToken { .. } => Code::MALFORMED_AUTH_TOKEN,
            Self::FieldSize { .. } => Code::FIELD_LENGTH_EXCEEDED,
            Self::ControlEncoding { .. } => Code::INTERNAL_ERROR,
            Self::ControlStopped { .. } => Code::CLOSED_CONTROL_STREAM,
            Self::UpdateParameter { .. } => Code::INVALID_PARAMETER,
            Self::Setup { source } => source.code(),
            Self::DuplicateControl | Self::InitiatorGoaway | Self::UpdateStatus => {
                Code::PROTOCOL_VIOLATION
            }
            Self::TruncatedObject => Code::TRUNCATED_OBJECT,
            Self::TruncatedMessage => Code::MALFORMED_MESSAGE,
            Self::DuplicateTrackAlias { .. } => Code::DUPLICATE_TRACK_ALIAS,
            Self::InvalidRequestId { .. } => Code::INVALID_REQUEST_ID,
            Self::UnexpectedMessage => Code::UNEXPECTED_MESSAGE,
            Self::ClientGoawayUri | Self::SubscriberNotification => Code::ROLE_VIOLATION,
            Self::InvalidNotification => Code::INVALID_PARAMETER,
            Self::ResponseProperties | Self::InvalidRejection { .. } => Code::INVALID_FIELD,
            Self::TooManyUpdates => Code::TOO_MANY_REQUEST_UPDATES,
            Self::TokenOverflow => Code::AUTH_TOKEN_CACHE_OVERFLOW,
            Self::UnknownTokenAlias { .. } => Code::UNKNOWN_AUTH_TOKEN_ALIAS,
        }
    }
}

impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    /// Read the oldest retained FIN outcome. The last cfg.streams
    /// observations are retained even after their request is retired.
    pub fn take_delivery(&self) -> Option<DeliveryReport<SharedTransportError<T>>> {
        self.shared.with(|s| s.deliveries.pop_front())
    }
    /// Unsolicited driver diagnostics, including SETUP and physical teardown.
    /// Retains the latest cfg.streams entries independently of operation errors.
    pub fn take_driver_failure(&self) -> Option<TransportError<T>> {
        self.shared.with(|s| s.driver_errors.pop_front())
    }
    pub(super) fn report(&self, source: TransportError<T>) {
        drop(self.shared.with(|s| {
            let old = if s.driver_errors.len() >= s.cfg.streams {
                s.driver_errors.pop_front()
            } else {
                None
            };
            s.driver_errors.push_back(source);
            old
        }))
    }
    pub(super) fn bind(&self, source: TransportError<T>) -> SharedTransportError<T> {
        SharedTransportError::new(source)
    }
    pub(super) fn driver_read(
        &self,
        err: <T::Receive as ReceiveStream>::ReadError,
    ) -> ReadError<!> {
        let code = match T::Receive::peer_reset_code(&err) {
            mystia_transport::Observation::Application(n) => {
                return ReadError::Stream {
                    source: StreamError {
                        code: StreamCode(n),
                    },
                };
            }
            mystia_transport::Observation::Transport { code, .. } => Some(code),
            _ => None,
        };
        self.report(if let Some(code) = code {
            TransportError::Reset { code, source: err }
        } else {
            TransportError::Read(err)
        });
        ReadError::Stream {
            source: StreamError {
                code: StreamCode::CANCELLED,
            },
        }
    }
    pub(super) fn read_failure(
        &self,
        err: <T::Receive as ReceiveStream>::ReadError,
    ) -> ReadError<SharedTransportError<T>> {
        match T::Receive::peer_reset_code(&err) {
            mystia_transport::Observation::Application(code) => ReadError::PeerReset {
                code: StreamCode(code),
                source: self.bind(TransportError::Read(err)),
            },
            mystia_transport::Observation::Transport { code, .. } => ReadError::TransportReset {
                code,
                source: self.bind(TransportError::Reset { code, source: err }),
            },
            _ => ReadError::ReadFailed {
                source: self.bind(TransportError::Read(err)),
            },
        }
    }
    pub(super) fn write_failure(
        &self,
        source: <T::Send as SendStream>::WriteError,
    ) -> WriteError<SharedTransportError<T>> {
        match T::Send::peer_stop_code(&source) {
            mystia_transport::Observation::Application(code) => WriteError::PeerStop {
                code: StreamCode(code),
                source: self.bind(TransportError::Write(source)),
            },
            mystia_transport::Observation::Transport { code, .. } => WriteError::TransportStop {
                code,
                source: self.bind(TransportError::Stop { code, source }),
            },
            _ => WriteError::WriteFailed {
                source: self.bind(TransportError::Write(source)),
            },
        }
    }
    pub(super) fn reset_result(
        &self,
        result: core::result::Result<(), <T::Send as SendStream>::WriteError>,
    ) {
        if let Err(source) = result {
            self.change(|s, e| s.fail(Code::INTERNAL_ERROR, e));
            self.report(TransportError::ResetSend(source));
        }
    }
    pub(super) fn stop_result(
        &self,
        result: core::result::Result<(), <T::Receive as ReceiveStream>::ReadError>,
    ) {
        if let Err(source) = result {
            self.change(|s, e| s.fail(Code::INTERNAL_ERROR, e));
            self.report(TransportError::StopReceive(source));
        }
    }
}
