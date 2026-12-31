//! Reading fields from already delimited values.
use crate::error_code::{RequestCode, SessionCode};
use crate::{kvp::SequenceError, vi64::VarIntField};
use alloc::vec::Vec;
use bytes::Buf;
use nitori_bytes::SplitTo;
use snafu::Snafu;

/// Recovery at the boundary that detected a wire error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorScope {
    /// Retry the stream header with more input.
    Input,
    /// Close the session.
    Session(SessionCode),
    /// Reject the request after processing its aliases and request ID.
    Request(RequestCode),
    /// Handle a malformed track under §12.1.
    Track,
}
/// A wire failure and its recovery scope.
///
/// The caller must distinguish a property violation from a sequence failure.
///
/// ```compile_fail,E0277
/// use mystia_wire::{WireError, kvp::SequenceError};
/// let _: WireError = SequenceError::OutOfOrder.into();
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum WireError {
    /// A stream header has not arrived in full.
    #[snafu(display("a stream header has not arrived in full"))]
    NeedMore {
        /// Additional bytes needed for the current field.
        missing: u64,
    },
    /// A field extends beyond a complete, bounded value.
    #[snafu(display("a field extends beyond a complete, bounded value"))]
    Truncated {
        /// Byte deficit at the offending field.
        missing: u64,
    },
    /// The bounded object serialization ended inside a field.
    #[snafu(display("the bounded object serialization ended inside a field"))]
    TruncatedObjectField {
        /// Byte deficit at the offending field.
        missing: u64,
    },
    /// A status datagram contained extra bytes.
    #[snafu(display("a status datagram contained extra bytes"))]
    TrailingObjectBytes,
    /// The immutable list ended inside a field (§10.7).
    #[snafu(display("the immutable list ended inside a field (§10.7)"))]
    TruncatedImmutable {
        /// Byte deficit at the offending field.
        missing: u64,
    },
    /// A property violates the track or object rules.
    #[snafu(display("a property violates the track or object rules"))]
    Property {
        /// Property sequence violation.
        source: SequenceError,
    },
    /// A track-scoped name must have at least one byte.
    #[snafu(display("a track-scoped name must have at least one byte"))]
    EmptyTrackName,
    /// A namespace-scoped redirect supplied a track name.
    #[snafu(display("a namespace-scoped redirect supplied a track name"))]
    UnexpectedTrackName,
    /// A server received a redirect to a different URI.
    #[snafu(display("a server received a redirect to a different URI"))]
    RedirectRole,

    /// Unexpected bytes after a complete body.
    #[snafu(display("unexpected bytes after a complete body"))]
    Trailing,
    /// A field exceeded its protocol limit.
    #[snafu(display("a field exceeded its protocol limit"))]
    FieldLengthExceeded,
    /// Addition of a delta overflowed.
    #[snafu(display("addition of a delta overflowed"))]
    DeltaEncodingOverflow,
    /// Unrecognized control message.
    #[snafu(display("unrecognized control message"))]
    UnexpectedMessage {
        /// Raw type.
        id: u64,
    },
    /// Unknown message parameter.
    #[snafu(display("unknown message parameter"))]
    UnknownParameter {
        /// Absolute type.
        id: u64,
    },
    /// Duplicate single-valued parameter.
    #[snafu(display("duplicate single-valued parameter"))]
    DuplicateParameter {
        /// Absolute type.
        id: u64,
    },
    /// The parameter has an invalid value or scope.
    #[snafu(display("the parameter has an invalid value or scope"))]
    InvalidParameter {
        /// Absolute type.
        id: u64,
    },
    /// An invalid range requires a request error.
    #[snafu(display("an invalid range requires a request error"))]
    InvalidFilter,
    /// An authorization token has invalid structure.
    #[snafu(display("an authorization token has invalid structure"))]
    MalformedAuthToken,
    /// A known option has the wrong serialization.
    #[snafu(display("a known option has the wrong serialization"))]
    MalformedKeyValue,
    /// Invalid namespace structure.
    #[snafu(display("invalid namespace structure"))]
    InvalidTrackNamespace,
    /// A reason phrase is not UTF-8.
    #[snafu(display("a reason phrase is not UTF-8"))]
    Reason {
        /// UTF-8 diagnostics.
        source: core::str::Utf8Error,
    },
    /// A mandatory redirect target is missing.
    #[snafu(display("a mandatory redirect target is missing"))]
    MissingRedirect,
    /// A key sequence violates its registry.
    #[snafu(display("invalid key sequence"))]
    Sequence {
        /// Sequence diagnostics.
        source: SequenceError,
    },
    /// Unknown stream or datagram type or invalid flags.
    #[snafu(display("unknown stream or datagram type or invalid flags"))]
    InvalidStreamHeader,
    /// Unknown or inconsistent object status.
    #[snafu(display("unknown or inconsistent object status"))]
    InvalidObjectStatus,
    /// A datagram sets the property flag with zero length.
    #[snafu(display("a datagram sets the property flag with zero length"))]
    EmptyDatagramProperties,
    /// A subgroup disallows properties.
    #[snafu(display("a subgroup disallows properties"))]
    PropertiesDisabled,
    /// An object ID must strictly increase.
    #[snafu(display("an object ID must strictly increase"))]
    ObjectOrder,
    /// Message parameters must be sorted by type.
    #[snafu(display("message parameters must be sorted by type"))]
    ParameterOrder,
}
impl WireError {
    /// Action for an inbound failure. Outbound-only ordering errors are local.
    pub fn scope(&self) -> ErrorScope {
        use SessionCode as S;
        ErrorScope::Session(match self {
            Self::NeedMore { .. } => return ErrorScope::Input,
            Self::Property { .. } | Self::TruncatedImmutable { .. } => return ErrorScope::Track,
            Self::InvalidFilter => return ErrorScope::Request(RequestCode::INVALID_FILTER),
            Self::EmptyTrackName => S::PROTOCOL_VIOLATION,
            Self::UnexpectedTrackName | Self::Reason { .. } => S::INVALID_FIELD,
            Self::RedirectRole => S::ROLE_VIOLATION,
            Self::InvalidTrackNamespace => S::INVALID_TRACK_NAMESPACE,
            Self::MalformedAuthToken => S::MALFORMED_AUTH_TOKEN,
            Self::UnknownParameter { .. }
            | Self::DuplicateParameter { .. }
            | Self::InvalidParameter { .. }
            | Self::ParameterOrder => S::INVALID_PARAMETER,
            Self::MalformedKeyValue => S::MALFORMED_KEY_VALUE,
            Self::DeltaEncodingOverflow => S::DELTA_ENCODING_OVERFLOW,
            Self::FieldLengthExceeded => S::FIELD_LENGTH_EXCEEDED,
            Self::UnexpectedMessage { .. } => S::UNEXPECTED_MESSAGE,
            Self::InvalidObjectStatus => S::INVALID_OBJECT_STATUS,
            Self::InvalidStreamHeader => S::INVALID_STREAM_HEADER,
            Self::TruncatedObjectField { .. }
            | Self::TrailingObjectBytes
            | Self::EmptyDatagramProperties
            | Self::PropertiesDisabled
            | Self::ObjectOrder => S::MALFORMED_OBJECT,
            Self::Truncated { .. }
            | Self::Trailing
            | Self::MissingRedirect
            | Self::Sequence { .. } => S::MALFORMED_MESSAGE,
        })
    }
    pub(crate) fn object(self) -> Self {
        match self {
            Self::Truncated { missing } => Self::TruncatedObjectField { missing },
            Self::Trailing => Self::TrailingObjectBytes,
            other => other,
        }
    }
}
/// Only an unbounded stream may ask for additional input. Commit the cursor
/// once, after the entire header succeeds.
pub(crate) fn header<B: Clone, T>(
    input: &mut B,
    read: impl FnOnce(&mut B) -> Result<T>,
) -> Result<T> {
    let mut cursor = input.clone();
    match read(&mut cursor) {
        Ok(value) => {
            *input = cursor;
            Ok(value)
        }
        Err(WireError::Truncated { missing }) => Err(WireError::NeedMore { missing }),
        Err(e) => Err(e),
    }
}
pub(crate) type Result<T> = core::result::Result<T, WireError>;
pub(crate) fn byte(b: &mut impl Buf) -> Result<u8> {
    if b.has_remaining() {
        Ok(b.get_u8())
    } else {
        Err(WireError::Truncated { missing: 1 })
    }
}
pub(crate) fn take<B: Buf + SplitTo>(b: &mut B, n: u64) -> Result<B> {
    let missing = n.saturating_sub(b.remaining() as u64);
    b.split_to(n.try_into().map_err(|_| WireError::Truncated { missing })?)
        .map_err(|_| WireError::Truncated { missing })
}
pub(crate) fn number(b: &mut impl Buf) -> Result<u64> {
    let first = byte(b)?;
    let width = first.leading_ones() as usize;
    if b.remaining() < width {
        return Err(WireError::Truncated {
            missing: (width - b.remaining()) as u64,
        });
    }
    let mut tail = [0; 8];
    b.copy_to_slice(&mut tail[..width]);
    Ok(VarIntField::from_bytes(first, &tail[..width]).value())
}
pub(crate) fn binary<B: Buf + SplitTo>(b: &mut B, max: u64) -> Result<B> {
    let n = number(b)?;
    if n > max {
        return Err(WireError::FieldLengthExceeded);
    }
    take(b, n)
}
pub(crate) fn end(b: &impl Buf) -> Result<()> {
    if b.has_remaining() {
        Err(WireError::Trailing)
    } else {
        Ok(())
    }
}
pub(crate) fn put(out: &mut Vec<u8>, n: u64) {
    let field = VarIntField::from(n);
    out.extend_from_slice(&field.bytes()[9 - field.width() as usize..])
}
pub(crate) fn append(out: &mut Vec<u8>, b: &impl AsRef<[u8]>) {
    let bytes = b.as_ref();
    put(out, bytes.len() as u64);
    out.extend_from_slice(bytes)
}
pub(crate) const MAX_NAMESPACE_FIELDS: u64 = 32;
pub(crate) const MAX_TRACK_NAME_BYTES: u64 = 4096;

pub(crate) fn namespace<B: Buf + SplitTo>(b: &mut B) -> Result<Vec<B>> {
    let count = number(b)?;
    if count > MAX_NAMESPACE_FIELDS {
        return Err(WireError::InvalidTrackNamespace);
    }
    let mut budget = MAX_TRACK_NAME_BYTES;
    let mut fields = Vec::new();
    for _ in 0..count {
        let field = binary(b, budget)?;
        if !field.has_remaining() {
            return Err(WireError::InvalidTrackNamespace);
        }
        budget -= field.remaining() as u64;
        fields.push(field)
    }
    Ok(fields)
}
pub(crate) fn put_namespace<B: AsRef<[u8]>>(out: &mut Vec<u8>, fields: &[B]) {
    put(out, fields.len() as u64);
    for f in fields {
        append(out, f)
    }
}
