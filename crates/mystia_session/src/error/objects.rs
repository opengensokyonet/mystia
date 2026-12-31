use super::*;
/// Validating and recording object history.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum TrackError {
    /// The subscription was malformed.
    #[snafu(display("the subscription was malformed"))]
    MalformedTrack,
    /// Track capacity.
    #[snafu(display("track history is at capacity"))]
    TrackCapacity,
    /// A competing transport poll owns this track. Retry after it returns.
    #[snafu(display("a competing transport poll owns this track. Retry after it returns"))]
    TrackBusy,
    /// The request has already been retired.
    #[snafu(display("{source}"))]
    RequestEnded {
        /// Original cause.
        source: RequestEndedError,
    },
    /// Not publishing.
    #[snafu(display("{source}"))]
    NotPublishing {
        /// Original cause.
        source: NotPublishingError,
    },
}
/// Submitting an object datagram.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum DatagramError<F> {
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
    /// Not publishing.
    #[snafu(display("{source}"))]
    NotPublishing {
        /// Original cause.
        source: NotPublishingError,
    },
    /// Alias mismatch.
    #[snafu(display("datagram alias differs from the request alias"))]
    AliasMismatch,
    /// Outside range.
    #[snafu(display("{source}"))]
    OutsideRange {
        /// Original cause.
        source: OutsideRangeError,
    },
    /// Property limit.
    #[snafu(display("{source}"))]
    PropertyLimit {
        /// Original cause.
        source: PropertyLimitError,
    },
    /// Track validation failed.
    #[snafu(display("track validation failed"))]
    Track {
        /// Original cause.
        source: TrackError,
    },
    /// Datagram shape.
    #[snafu(display("expected an object datagram with valid properties"))]
    DatagramShape,
    /// Datagram limit.
    #[snafu(display("outbound datagram queue is full"))]
    DatagramLimit,
    /// Datagram bytes.
    #[snafu(display("outbound datagram byte budget exceeded"))]
    DatagramBytes,
    /// The transport stopped accepting datagrams.
    #[snafu(display("the transport stopped accepting datagrams"))]
    DatagramEnded,
    /// Publication ended.
    #[snafu(display("{source}"))]
    PublicationEnded {
        /// Original cause.
        source: PublicationEndedError,
    },
    /// A monotone identifier space was exhausted.
    #[snafu(display("{source}"))]
    Exhausted {
        /// Original cause.
        source: ExhaustedError,
    },
    /// Wait limit.
    #[snafu(display("{source}"))]
    WaitLimit {
        /// Original cause.
        source: WaitLimitError,
    },
    /// Datagram send.
    #[snafu(display("sending a {size}-byte datagram failed ({kind:?})"))]
    DatagramSend {
        /// Original transport failure.
        source: F,
        /// Kind.
        kind: mystia_transport::DatagramErrorKind,
        /// Size.
        size: usize,
    },
    /// Peer or local stream termination.
    #[snafu(display("{source}"))]
    Stream {
        /// Original cause.
        source: StreamError,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Reading a subgroup or object payload.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum ReadError<F> {
    /// The peer sent an application reset signal.
    #[snafu(display("peer reset with application code {code:?}"))]
    PeerReset {
        /// Original application code.
        code: StreamCode,
        /// Transport diagnostic carrying the peer signal.
        source: F,
    },
    /// Read failed.
    #[snafu(display("transport stream read failed"))]
    ReadFailed {
        /// Original transport failure.
        source: F,
    },
    /// A stream was reset with an unmapped transport code.
    #[snafu(display("a stream was reset with an unmapped transport code"))]
    TransportReset {
        /// Original transport failure.
        source: F,
        /// Original transport signal.
        code: u64,
    },
    /// Peer or local stream termination.
    #[snafu(display("{source}"))]
    Stream {
        /// Original cause.
        source: StreamError,
    },
    /// A remote protocol violation ended the session.
    #[snafu(display("peer protocol violation"))]
    Protocol {
        /// Original violation, before projection to a close code.
        source: ProtocolError,
    },
}
/// Parsing an object header or draining the previous payload.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum ObjectHeadError<F> {
    /// The stream ended abnormally.
    #[snafu(display("reading the subgroup failed"))]
    Read {
        /// Stream failure, including terminal protocol errors.
        source: ReadError<F>,
    },
    /// Invalid object header.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original property violation.
        source: WireError,
    },
    /// Track validation failed.
    #[snafu(display("track validation failed"))]
    Track {
        /// Original cause.
        source: TrackError,
    },
}
/// Collecting an entire bounded object payload.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum CollectError<F> {
    /// The underlying payload read failed.
    #[snafu(display("reading the object payload failed"))]
    Read {
        /// Underlying stream failure.
        source: ReadError<F>,
    },
    /// Payload limit.
    #[snafu(display("payload exceeds {limit} bytes"))]
    PayloadLimit {
        /// Limit.
        limit: usize,
    },
}
/// Writing a subgroup or object payload.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum WriteError<F> {
    /// The peer sent an application stop signal.
    #[snafu(display("peer stop with application code {code:?}"))]
    PeerStop {
        /// Original application code.
        code: StreamCode,
        /// Transport diagnostic carrying the peer signal.
        source: F,
    },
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
    /// A monotone identifier space was exhausted.
    #[snafu(display("{source}"))]
    Exhausted {
        /// Original cause.
        source: ExhaustedError,
    },
    /// The sending direction of this subgroup has ended.
    #[snafu(display("the sending direction of this subgroup has ended"))]
    WriterEnded,
    /// Peer or local stream termination.
    #[snafu(display("{source}"))]
    Stream {
        /// Original cause.
        source: StreamError,
    },
    /// Write failed.
    #[snafu(display("transport stream write failed"))]
    WriteFailed {
        /// Original transport failure.
        source: F,
    },
    /// The peer stopped a stream with an unmapped transport code.
    #[snafu(display("the peer stopped a stream with an unmapped transport code"))]
    TransportStop {
        /// Original transport failure.
        source: F,
        /// Original transport signal.
        code: u64,
    },
    /// Outside range.
    #[snafu(display("{source}"))]
    OutsideRange {
        /// Original cause.
        source: OutsideRangeError,
    },
    /// Track validation failed.
    #[snafu(display("track validation failed"))]
    Track {
        /// Original cause.
        source: TrackError,
    },
    /// The payload length disagrees with the object header.
    #[snafu(display("the payload length disagrees with the object header"))]
    PayloadLength,
}
/// Encoding and sending an object header and its optional payload.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum ObjectWriteError<F> {
    /// The physical subgroup could not accept the object.
    #[snafu(display("writing the object failed"))]
    Write {
        /// Original writer failure.
        source: WriteError<F>,
    },
    /// Duplicate subgroup.
    #[snafu(display("{source}"))]
    DuplicateSubgroup {
        /// Original cause.
        source: DuplicateSubgroupError,
    },
    /// Property limit.
    #[snafu(display("{source}"))]
    PropertyLimit {
        /// Original cause.
        source: PropertyLimitError,
    },
    /// Invalid outbound wire value.
    #[snafu(display("invalid wire value"))]
    Wire {
        /// Original encoding failure.
        source: WireError,
    },
}
/// Opening a subgroup and writing its header.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
#[non_exhaustive]
pub enum OpenSubgroupError<F> {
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
    /// A monotone identifier space was exhausted.
    #[snafu(display("{source}"))]
    Exhausted {
        /// Original cause.
        source: ExhaustedError,
    },
    /// Not publishing.
    #[snafu(display("{source}"))]
    NotPublishing {
        /// Original cause.
        source: NotPublishingError,
    },
    /// First object.
    #[snafu(display("subgroup continuation lacks a first object"))]
    FirstObject,
    /// Duplicate subgroup.
    #[snafu(display("{source}"))]
    DuplicateSubgroup {
        /// Original cause.
        source: DuplicateSubgroupError,
    },
    /// Publication ended.
    #[snafu(display("{source}"))]
    PublicationEnded {
        /// Original cause.
        source: PublicationEndedError,
    },
    /// Stream limit.
    #[snafu(display("stream admission limit reached"))]
    StreamLimit,
    /// Waiting for stream credit failed.
    #[snafu(display("waiting for stream credit failed"))]
    Wait {
        /// Original cause.
        source: WaitError,
    },
    /// Open failed.
    #[snafu(display("opening a transport stream failed"))]
    OpenFailed {
        /// Original transport failure.
        source: F,
    },
    /// Writing the subgroup header failed.
    #[snafu(display("writing the subgroup header failed"))]
    Header {
        /// Original cause.
        source: WriteError<F>,
    },
}
