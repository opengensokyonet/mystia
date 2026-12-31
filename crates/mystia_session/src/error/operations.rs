use super::*;
/// Local session configuration and SETUP validation.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ConfigError {
    /// Encoding the configured message limit failed.
    #[snafu(display("encoding the control limit failed"))]
    ControlLimitEncoding {
        /// Original encoder failure.
        source: nitori_io::calls::WriteAllError<!>,
    },
    /// The encoded limit did not fit the SETUP option.
    #[snafu(display("control limit exceeds the option length"))]
    ControlLimitLength {
        /// Original length failure.
        source: mystia_wire::kvp::LengthError,
    },
    /// No requests.
    #[snafu(display("request budget must be positive"))]
    NoRequests,
    /// No streams.
    #[snafu(display("stream budget must be positive"))]
    NoStreams,
    /// No waiters.
    #[snafu(display("waiter budget must be positive"))]
    NoWaiters,
    /// Message timeout.
    #[snafu(display("message timeout must be positive"))]
    MessageTimeout,
    /// Alias timeout.
    #[snafu(display("alias timeout must be positive"))]
    AliasTimeout,
    /// No update may be queued with a zero budget.
    #[snafu(display("update budget must be positive"))]
    NoUpdates,
    /// A zero drain timeout cannot protect late deliveries.
    #[snafu(display("drain timeout must be positive"))]
    NoDrainTimeout,
    /// The configured drain timeout exceeds its maximum.
    #[snafu(display("drain timeout exceeds the configured maximum"))]
    DrainRange,
    /// The update budget exceeds the event queue capacity.
    #[snafu(display("invalid session configuration"))]
    UpdateBudget {
        /// Rejected value and applicable constraint.
        source: UpdateBudgetError,
    },
    /// The configured message limit is below the protocol minimum.
    #[snafu(display("invalid session configuration"))]
    MessageLimit {
        /// Rejected value and applicable constraint.
        source: MessageLimitError,
    },
    /// This SETUP option is derived from configuration.
    #[snafu(display("this SETUP option is derived from configuration"))]
    ManagedOption {
        /// Absolute key.
        key: u64,
    },
    /// The local SETUP options are invalid.
    #[snafu(display("invalid local setup"))]
    LocalSetup {
        /// Failed option rule.
        source: SetupError,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Admission to an established session.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum AdmissionError {
    /// Session admission has stopped.
    #[snafu(display("{source}"))]
    Closed {
        /// Original cause.
        source: ClosedError,
    },
    /// The peer settings are not available yet.
    #[snafu(display("the peer settings are not available yet"))]
    NotReady,
}
/// Waiting for a session or request event.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum WaitError {
    /// Session admission has stopped.
    #[snafu(display("{source}"))]
    Closed {
        /// Original cause.
        source: ClosedError,
    },
    /// Wait limit.
    #[snafu(display("{source}"))]
    WaitLimit {
        /// Original cause.
        source: WaitLimitError,
    },
    /// A remote protocol violation ended the session.
    #[snafu(display("peer protocol violation"))]
    Protocol {
        /// Original violation, before projection to a close code.
        source: ProtocolError,
    },
}
/// Closing a session and observing completion.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum CloseError<F> {
    /// Wait limit.
    #[snafu(display("{source}"))]
    WaitLimit {
        /// Original cause.
        source: WaitLimitError,
    },
    /// The driver stopped before observing the end of the transport.
    #[snafu(display("the driver stopped before observing the end of the transport"))]
    DriverDropped,
    /// The application close code does not fit the transport.
    #[snafu(display("invalid close request"))]
    CloseCode {
        /// Rejected value and applicable constraint.
        source: CloseCodeError,
    },
    /// The close reason exceeds the transport limit.
    #[snafu(display("invalid close request"))]
    ReasonLength {
        /// Rejected value and applicable constraint.
        source: ReasonLengthError,
    },
    /// Reason encoding.
    #[snafu(display("close reason is not UTF-8"))]
    ReasonEncoding {
        /// Byte position of the invalid UTF-8 sequence.
        source: core::str::Utf8Error,
    },
    /// A remote protocol violation ended the session.
    #[snafu(display("peer protocol violation"))]
    Protocol {
        /// Original violation, before projection to a close code.
        source: ProtocolError,
    },
    /// Close failed.
    #[snafu(display("transport close failed"))]
    CloseFailed {
        /// Original transport failure.
        source: F,
    },
}
/// Sending session GOAWAY.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum GoawayError {
    /// Session is unavailable.
    #[snafu(display("session is unavailable"))]
    Admission {
        /// Original cause.
        source: AdmissionError,
    },
    /// The session has already sent GOAWAY.
    #[snafu(display("session GOAWAY was already submitted"))]
    AlreadySent,
    /// Only a server may specify a migration URI.
    #[snafu(display("client GOAWAY cannot specify a URI"))]
    ClientUri,
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Checking authorization tokens and filter ranges.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum ParameterError {
    /// The alias already names a token.
    #[snafu(display("the alias already names a token"))]
    DuplicateAlias {
        /// Alias number.
        alias: u64,
    },
    /// No confirmed registration is available on this stream.
    #[snafu(display("no confirmed registration is available on this stream"))]
    UnknownAlias {
        /// Alias number.
        alias: u64,
    },
    /// An unresolved reference prevents deletion.
    #[snafu(display("an unresolved reference prevents deletion"))]
    AliasInUse {
        /// Alias number.
        alias: u64,
    },
    /// Multiple parameters resolve to the same token.
    #[snafu(display("multiple parameters resolve to the same token"))]
    DuplicateToken,
    /// Registration exceeds the peer's byte allowance.
    #[snafu(display("registration exceeds the peer's byte allowance"))]
    TokenLimit {
        /// Maximum registered bytes.
        limit: u64,
    },
    /// Range filter allowance exceeded.
    #[snafu(display("range filter allowance exceeded"))]
    FilterLimit {
        /// Maximum number of ranges.
        limit: u64,
    },
    /// The session cannot send or receive fill fetch streams.
    #[snafu(display("the session cannot send or receive fill fetch streams"))]
    UnsupportedFill,
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Checking a parameter against the update direction.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum UpdateParameterError {
    /// NEW_GROUP_REQUEST requires dynamic groups.
    #[snafu(display("NEW_GROUP_REQUEST requires dynamic groups"))]
    StaticGroups,
    /// Subscriber controlled parameter sent by a publisher.
    #[snafu(display("subscriber controlled parameter sent by a publisher"))]
    SubscriberOnly {
        /// Parameter type.
        id: u64,
    },
    /// Parameter not defined for this request type.
    #[snafu(display("parameter not defined for this request type"))]
    UpdateParameter {
        /// Parameter type.
        id: u64,
    },
}
/// Accepting a request or answering an update.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum ResponseError {
    /// Session is unavailable.
    #[snafu(display("session is unavailable"))]
    Admission {
        /// Original cause.
        source: AdmissionError,
    },
    /// The request has already been retired.
    #[snafu(display("{source}"))]
    RequestEnded {
        /// Original cause.
        source: RequestEndedError,
    },
    /// No response due.
    #[snafu(display("{source}"))]
    NoResponseDue {
        /// Original cause.
        source: NoResponseDueError,
    },
    /// Command limit.
    #[snafu(display("{source}"))]
    CommandLimit {
        /// Original cause.
        source: CommandLimitError,
    },
    /// A monotone identifier space was exhausted.
    #[snafu(display("{source}"))]
    Exhausted {
        /// Original cause.
        source: ExhaustedError,
    },
    /// REQUEST_OK does not carry response properties.
    #[snafu(display("REQUEST_OK cannot carry properties"))]
    Properties,
    /// An initial REQUEST_OK permits only expiration parameters.
    #[snafu(display("invalid initial REQUEST_OK parameter {id}"))]
    Parameter {
        /// Absolute parameter type.
        id: u64,
    },
    /// Explicit largest object predates a published object.
    #[snafu(display("{source}"))]
    StaleLargest {
        /// Original cause.
        source: StaleLargestError,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
    /// A remote protocol violation ended the session.
    #[snafu(display("peer protocol violation"))]
    Protocol {
        /// Original violation, before projection to a close code.
        source: ProtocolError,
    },
}
/// Rejecting a request or update.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum RejectError {
    /// Session is unavailable.
    #[snafu(display("session is unavailable"))]
    Admission {
        /// Original cause.
        source: AdmissionError,
    },
    /// The request has already been retired.
    #[snafu(display("{source}"))]
    RequestEnded {
        /// Original cause.
        source: RequestEndedError,
    },
    /// No response due.
    #[snafu(display("{source}"))]
    NoResponseDue {
        /// Original cause.
        source: NoResponseDueError,
    },
    /// Invalid rejection.
    #[snafu(display("invalid rejection code {code:?}"))]
    InvalidRejection {
        /// Code.
        code: RequestCode,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Submitting a request update.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum UpdateError {
    /// Session is unavailable.
    #[snafu(display("session is unavailable"))]
    Admission {
        /// Original cause.
        source: AdmissionError,
    },
    /// The request has already been retired.
    #[snafu(display("{source}"))]
    RequestEnded {
        /// Original cause.
        source: RequestEndedError,
    },
    /// Update direction.
    #[snafu(display("request cannot be updated in this direction"))]
    UpdateDirection,
    /// Command limit.
    #[snafu(display("{source}"))]
    CommandLimit {
        /// Original cause.
        source: CommandLimitError,
    },
    /// Update limit.
    #[snafu(display("outstanding update limit {limit} reached"))]
    UpdateLimit {
        /// Limit.
        limit: u64,
    },
    /// A monotone identifier space was exhausted.
    #[snafu(display("{source}"))]
    Exhausted {
        /// Original cause.
        source: ExhaustedError,
    },
    /// Request parameters are invalid.
    #[snafu(display("request parameters are invalid"))]
    Parameters {
        /// Original cause.
        source: ParameterError,
    },
    /// Update parameter is not allowed.
    #[snafu(display("update parameter is not allowed"))]
    Rule {
        /// Original cause.
        source: UpdateParameterError,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Sending a notification or request GOAWAY. The largest-object failure
/// is uninhabited for GOAWAY.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum NotificationError<L> {
    /// Session is unavailable.
    #[snafu(display("session is unavailable"))]
    Admission {
        /// Original cause.
        source: AdmissionError,
    },
    /// The request has already been retired.
    #[snafu(display("{source}"))]
    RequestEnded {
        /// Original cause.
        source: RequestEndedError,
    },
    /// Publication ended.
    #[snafu(display("{source}"))]
    PublicationEnded {
        /// Original cause.
        source: PublicationEndedError,
    },
    /// Command limit.
    #[snafu(display("{source}"))]
    CommandLimit {
        /// Original cause.
        source: CommandLimitError,
    },
    /// Notification denied.
    #[snafu(display("notification is not allowed for this request"))]
    NotificationDenied,
    /// Explicit largest object predates a published object.
    #[snafu(display("largest object predates the published track position"))]
    StaleLargest {
        /// Original cause.
        source: L,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Ending a publication.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum PublishDoneError {
    /// Session is unavailable.
    #[snafu(display("session is unavailable"))]
    Admission {
        /// Original cause.
        source: AdmissionError,
    },
    /// The request has already been retired.
    #[snafu(display("{source}"))]
    RequestEnded {
        /// Original cause.
        source: RequestEndedError,
    },
    /// Publication ended.
    #[snafu(display("{source}"))]
    PublicationEnded {
        /// Original cause.
        source: PublicationEndedError,
    },
}
/// Opening an outgoing request stream. Only PUBLISH can fail the
/// largest-object check, so other request types use an uninhabited `L`.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum OpenRequestError<F, L> {
    /// Session is unavailable.
    #[snafu(display("session is unavailable"))]
    Admission {
        /// Original cause.
        source: AdmissionError,
    },
    /// Waiting for stream credit failed.
    #[snafu(display("waiting for stream credit failed"))]
    Wait {
        /// Original cause.
        source: WaitError,
    },
    /// Peer migrating.
    #[snafu(display("peer is migrating"))]
    PeerMigrating,
    /// Request limit.
    #[snafu(display("request admission limit reached"))]
    RequestLimit,
    /// A monotone identifier space was exhausted.
    #[snafu(display("{source}"))]
    Exhausted {
        /// Original cause.
        source: ExhaustedError,
    },
    /// Reserved namespace.
    #[snafu(display("namespace is reserved for session use"))]
    ReservedNamespace,
    /// Explicit largest object predates a published object.
    #[snafu(display("largest object predates the published track position"))]
    StaleLargest {
        /// Original cause.
        source: L,
    },
    /// Request parameters are invalid.
    #[snafu(display("request parameters are invalid"))]
    Parameters {
        /// Original cause.
        source: ParameterError,
    },
    /// Open failed.
    #[snafu(display("opening a transport stream failed"))]
    OpenFailed {
        /// Original transport failure.
        source: F,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
