//! Scoped MOQT codes. Unknown and grease values remain representable.
/// Session codes from draft-23.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SessionCode(pub u64);
impl SessionCode {
    /// No error.
    pub const NO_ERROR: Self = Self(0x0);
    /// Internal error.
    pub const INTERNAL_ERROR: Self = Self(0x1);
    /// Unauthorized.
    pub const UNAUTHORIZED: Self = Self(0x2);
    /// Protocol violation.
    pub const PROTOCOL_VIOLATION: Self = Self(0x3);
    /// Invalid request id.
    pub const INVALID_REQUEST_ID: Self = Self(0x4);
    /// Duplicate track alias.
    pub const DUPLICATE_TRACK_ALIAS: Self = Self(0x5);
    /// Malformed key value.
    pub const MALFORMED_KEY_VALUE: Self = Self(0x6);
    /// Invalid path.
    pub const INVALID_PATH: Self = Self(0x8);
    /// Malformed path.
    pub const MALFORMED_PATH: Self = Self(0x9);
    /// Goaway timeout.
    pub const GOAWAY_TIMEOUT: Self = Self(0x10);
    /// Control message timeout.
    pub const CONTROL_MESSAGE_TIMEOUT: Self = Self(0x11);
    /// Data stream timeout.
    pub const DATA_STREAM_TIMEOUT: Self = Self(0x12);
    /// Auth token cache overflow.
    pub const AUTH_TOKEN_CACHE_OVERFLOW: Self = Self(0x13);
    /// Duplicate auth token alias.
    pub const DUPLICATE_AUTH_TOKEN_ALIAS: Self = Self(0x14);
    /// Malformed auth token.
    pub const MALFORMED_AUTH_TOKEN: Self = Self(0x16);
    /// Unknown auth token alias.
    pub const UNKNOWN_AUTH_TOKEN_ALIAS: Self = Self(0x17);
    /// Expired auth token.
    pub const EXPIRED_AUTH_TOKEN: Self = Self(0x18);
    /// Invalid authority.
    pub const INVALID_AUTHORITY: Self = Self(0x19);
    /// Malformed authority.
    pub const MALFORMED_AUTHORITY: Self = Self(0x1A);
    /// Too many request updates.
    pub const TOO_MANY_REQUEST_UPDATES: Self = Self(0x1B);
    /// Invalid stream header.
    pub const INVALID_STREAM_HEADER: Self = Self(0x200);
    /// Malformed object.
    pub const MALFORMED_OBJECT: Self = Self(0x201);
    /// Invalid object status.
    pub const INVALID_OBJECT_STATUS: Self = Self(0x202);
    /// Truncated object.
    pub const TRUNCATED_OBJECT: Self = Self(0x203);
    /// Malformed message.
    pub const MALFORMED_MESSAGE: Self = Self(0x300);
    /// Invalid field.
    pub const INVALID_FIELD: Self = Self(0x301);
    /// Invalid track namespace.
    pub const INVALID_TRACK_NAMESPACE: Self = Self(0x302);
    /// Unexpected message.
    pub const UNEXPECTED_MESSAGE: Self = Self(0x303);
    /// Role violation.
    pub const ROLE_VIOLATION: Self = Self(0x304);
    /// Invalid parameter.
    pub const INVALID_PARAMETER: Self = Self(0x305);
    /// Closed control stream.
    pub const CLOSED_CONTROL_STREAM: Self = Self(0x306);
    /// Delta encoding overflow.
    pub const DELTA_ENCODING_OVERFLOW: Self = Self(0x400);
    /// Field length exceeded.
    pub const FIELD_LENGTH_EXCEEDED: Self = Self(0x401);
}
/// Request codes from draft-23.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RequestCode(pub u64);
impl RequestCode {
    /// A mandatory property is unsupported.
    pub const UNSUPPORTED_EXTENSION: Self = Self(0x33);
    /// Internal error.
    pub const INTERNAL_ERROR: Self = Self(0x0);
    /// Unauthorized.
    pub const UNAUTHORIZED: Self = Self(0x1);
    /// Timeout.
    pub const TIMEOUT: Self = Self(0x2);
    /// Not supported.
    pub const NOT_SUPPORTED: Self = Self(0x3);
    /// Malformed auth token.
    pub const MALFORMED_AUTH_TOKEN: Self = Self(0x4);
    /// Expired auth token.
    pub const EXPIRED_AUTH_TOKEN: Self = Self(0x5);
    /// Going away.
    pub const GOING_AWAY: Self = Self(0x6);
    /// Excessive load.
    pub const EXCESSIVE_LOAD: Self = Self(0x9);
    /// Unavailable.
    pub const UNAVAILABLE: Self = Self(0xA);
    /// Does not exist.
    pub const DOES_NOT_EXIST: Self = Self(0x10);
    /// Invalid range.
    pub const INVALID_RANGE: Self = Self(0x11);
    /// Malformed track.
    pub const MALFORMED_TRACK: Self = Self(0x12);
    /// Uninterested.
    pub const UNINTERESTED: Self = Self(0x20);
    /// Namespace too large.
    pub const NAMESPACE_TOO_LARGE: Self = Self(0x31);
    /// Redirect.
    pub const REDIRECT: Self = Self(0x34);
    /// Conflicting filters.
    pub const CONFLICTING_FILTERS: Self = Self(0x35);
    /// Invalid filter.
    pub const INVALID_FILTER: Self = Self(0x36);
}
/// PublishDone codes from draft-23.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PublishDoneCode(pub u64);
impl PublishDoneCode {
    /// Internal error.
    pub const INTERNAL_ERROR: Self = Self(0x0);
    /// Unauthorized.
    pub const UNAUTHORIZED: Self = Self(0x1);
    /// Track ended.
    pub const TRACK_ENDED: Self = Self(0x2);
    /// Going away.
    pub const GOING_AWAY: Self = Self(0x4);
    /// Too far behind.
    pub const TOO_FAR_BEHIND: Self = Self(0x5);
    /// Expired.
    pub const EXPIRED: Self = Self(0x6);
    /// Expired auth token.
    pub const EXPIRED_AUTH_TOKEN: Self = Self(0x7);
    /// Malformed track.
    pub const MALFORMED_TRACK: Self = Self(0x12);
    /// Update failed.
    pub const UPDATE_FAILED: Self = Self(0x8);
    /// Excessive load.
    pub const EXCESSIVE_LOAD: Self = Self(0x9);
}
/// Stream codes from draft-23.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamCode(pub u64);
impl StreamCode {
    /// Internal error.
    pub const INTERNAL_ERROR: Self = Self(0x0);
    /// Cancelled.
    pub const CANCELLED: Self = Self(0x1);
    /// Delivery timeout.
    pub const DELIVERY_TIMEOUT: Self = Self(0x2);
    /// Session closed.
    pub const SESSION_CLOSED: Self = Self(0x3);
    /// Going away.
    pub const GOING_AWAY: Self = Self(0x4);
    /// Too far behind.
    pub const TOO_FAR_BEHIND: Self = Self(0x5);
    /// Expired auth token.
    pub const EXPIRED_AUTH_TOKEN: Self = Self(0x7);
    /// Excessive load.
    pub const EXCESSIVE_LOAD: Self = Self(0x9);
    /// Malformed track.
    pub const MALFORMED_TRACK: Self = Self(0x12);
}
/// Namespace codes from draft-23.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NamespaceCode(pub u64);
impl NamespaceCode {
    /// Namespace too large.
    pub const NAMESPACE_TOO_LARGE: Self = Self(0x31);
    /// Conflicting filters.
    pub const CONFLICTING_FILTERS: Self = Self(0x35);
}
/// Namespace failures use the request registry on the wire.
impl From<NamespaceCode> for RequestCode {
    fn from(value: NamespaceCode) -> Self {
        Self(value.0)
    }
}
