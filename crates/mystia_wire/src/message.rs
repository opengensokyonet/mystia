//! Control and request messages. FETCH_OK is a contextual REQUEST_OK.
//! Request cancellation uses stream signals. Reserved IDs remain unknown.
use crate::{
    error_code::{PublishDoneCode, RequestCode},
    fields::*,
    kvp::*,
    params::{self, Parameter, Token},
};
use alloc::vec::Vec;
use bytes::{Buf, Bytes};
use nitori_bytes::SplitTo;
mod frame;
mod redirect;
pub use frame::*;
pub use redirect::Redirect;

/// All non-reserved Table 5 types.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u64)]
pub enum MessageType {
    /// Setup message.
    Setup = 0x2f00,
    /// Goaway message.
    Goaway = 0x10,
    /// Subscribe message.
    Subscribe = 3,
    /// SubscribeOk message.
    SubscribeOk = 4,
    /// PublishStateNotify message.
    PublishStateNotify = 0x22,
    /// Publish message.
    Publish = 0x1d,
    /// PublishDone message.
    PublishDone = 11,
    /// Fetch message.
    Fetch = 0x16,
    /// TrackStatus message.
    TrackStatus = 13,
    /// PublishNamespace message.
    PublishNamespace = 6,
    /// SubscribeNamespace message.
    SubscribeNamespace = 0x50,
    /// SubscribeTracks message.
    SubscribeTracks = 0x51,
    /// Namespace message.
    Namespace = 8,
    /// NamespaceDone message.
    NamespaceDone = 14,
    /// PublishSkipped message.
    PublishSkipped = 15,
    /// RequestUpdate message.
    RequestUpdate = 2,
    /// RequestOk message.
    RequestOk = 7,
    /// RequestError message.
    RequestError = 5,
}
impl TryFrom<u64> for MessageType {
    type Error = WireError;
    fn try_from(id: u64) -> Result<Self> {
        Ok(match id {
            0x2f00 => Self::Setup,
            0x10 => Self::Goaway,
            3 => Self::Subscribe,
            4 => Self::SubscribeOk,
            0x22 => Self::PublishStateNotify,
            0x1d => Self::Publish,
            11 => Self::PublishDone,
            0x16 => Self::Fetch,
            13 => Self::TrackStatus,
            6 => Self::PublishNamespace,
            0x50 => Self::SubscribeNamespace,
            0x51 => Self::SubscribeTracks,
            8 => Self::Namespace,
            14 => Self::NamespaceDone,
            15 => Self::PublishSkipped,
            2 => Self::RequestUpdate,
            7 => Self::RequestOk,
            5 => Self::RequestError,
            _ => return Err(WireError::UnexpectedMessage { id }),
        })
    }
}
impl MessageType {
    /// Whether this type may open a request stream, independent of support policy.
    pub fn starts_request(self) -> bool {
        matches!(
            self,
            Self::Subscribe
                | Self::Publish
                | Self::Fetch
                | Self::TrackStatus
                | Self::SubscribeNamespace
                | Self::SubscribeTracks
                | Self::PublishNamespace
        )
    }
}
/// A complete message body. GOAWAY has the same form on both stream kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message<B = Bytes> {
    /// Setup (0x2f00).
    Setup {
        /// Setup options covering the remaining body.
        options: Vec<KeyValue<B>>,
    },
    /// Goaway (0x10).
    Goaway {
        /// New session URI, empty to reuse the current one.
        uri: B,
        /// Migration timeout in milliseconds.
        timeout: u64,
    },
    /// Subscribe (3).
    Subscribe {
        /// Request identifier.
        request_id: u64,
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Track name.
        name: B,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// SubscribeOk (4).
    SubscribeOk {
        /// Track alias.
        alias: u64,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
        /// Indexed track properties or a malformed-track diagnosis (§12.1).
        properties: Result<PropertyIndex<B>>,
    },
    /// PublishStateNotify (0x22).
    PublishStateNotify {
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// Publish (0x1d).
    Publish {
        /// Request identifier.
        request_id: u64,
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Track name.
        name: B,
        /// Track alias.
        alias: u64,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
        /// Indexed track properties or a malformed-track diagnosis (§12.1).
        properties: Result<PropertyIndex<B>>,
    },
    /// PublishDone (11).
    PublishDone {
        /// Publication status.
        status: PublishDoneCode,
        /// Stream count, or the maximum integer if unknown.
        count: u64,
        /// UTF-8 reason phrase.
        reason: B,
    },
    /// Fetch (0x16).
    Fetch {
        /// Request identifier.
        request_id: u64,
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Track name.
        name: B,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// TrackStatus (13).
    TrackStatus {
        /// Request identifier.
        request_id: u64,
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Track name.
        name: B,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// PublishNamespace (6).
    PublishNamespace {
        /// Request identifier.
        request_id: u64,
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// SubscribeNamespace (0x50).
    SubscribeNamespace {
        /// Request identifier.
        request_id: u64,
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// SubscribeTracks (0x51).
    SubscribeTracks {
        /// Request identifier.
        request_id: u64,
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// Namespace (8).
    Namespace {
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// NamespaceDone (14).
    NamespaceDone {
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
    },
    /// PublishSkipped (15).
    PublishSkipped {
        /// Namespace fields, prefix or suffix as specified by the message.
        namespace: Vec<B>,
        /// Track name.
        name: B,
    },
    /// RequestUpdate (2).
    RequestUpdate {
        /// Request identifier.
        request_id: u64,
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
    },
    /// RequestOk (7).
    RequestOk {
        /// Counted message parameters.
        parameters: Vec<Parameter<B>>,
        /// Indexed track properties or a malformed-track diagnosis (§12.1).
        properties: Result<PropertyIndex<B>>,
    },
    /// RequestError (5).
    RequestError {
        /// Request failure code.
        code: RequestCode,
        /// Retry interval.
        retry: u64,
        /// UTF-8 reason phrase.
        reason: B,
        /// Error details occupying the remaining body.
        details: Vec<KeyValue<B>>,
    },
}
/// A complete inbound message. Process request ID and token aliases even
/// when [`Self::diagnostics`] reports a rejected request or malformed track.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct DecodedMessage<B = Bytes> {
    /// Exact body, including invalid properties and original integer widths.
    pub body: B,
    /// All structurally decoded fields.
    pub message: Message<B>,
    /// Request-level filter rejection, independent of property diagnostics.
    pub request_error: Option<WireError>,
}
impl<B> DecodedMessage<B> {
    /// Non-session failures in this message. Each retains its recovery scope.
    pub fn diagnostics(&self) -> impl Iterator<Item = &WireError> {
        let track = match &self.message {
            Message::SubscribeOk { properties, .. }
            | Message::Publish { properties, .. }
            | Message::RequestOk { properties, .. } => properties.as_ref().err(),
            _ => None,
        };
        self.request_error.iter().chain(track)
    }
}
const MAX_REASON_BYTES: u64 = 1024;
const MAX_GOAWAY_URI_BYTES: u64 = 8192;

fn track_properties<B: Buf + SplitTo + Clone>(b: &mut B) -> Result<Result<PropertyIndex<B>>> {
    let entries = decode_list(rest(b)?)?;
    PropertyIndex::with_diagnostics(entries, Scope::Track)
}
fn name_field<B: Buf + SplitTo>(b: &mut B, namespace: &[B]) -> Result<B> {
    let used = namespace.iter().map(|f| f.remaining() as u64).sum::<u64>();
    binary(b, MAX_TRACK_NAME_BYTES - used)
}
fn track_name<B: Buf + SplitTo>(b: &mut B, namespace: &[B]) -> Result<B> {
    let name = name_field(b, namespace)?;
    if !name.has_remaining() {
        return Err(WireError::EmptyTrackName);
    }
    Ok(name)
}
fn rest<B: Buf + SplitTo>(b: &mut B) -> Result<B> {
    let n = b.remaining();
    take(b, n as u64)
}
fn reason<B: Buf + SplitTo + AsRef<[u8]>>(b: &mut B) -> Result<B> {
    let bytes = binary(b, MAX_REASON_BYTES)?;
    core::str::from_utf8(bytes.as_ref()).map_err(|source| WireError::Reason { source })?;
    Ok(bytes)
}
// REQUEST_OK and REQUEST_UPDATE include the union across requests.
// The session can narrow those sets once it knows the originating request.
fn parameters<B: Buf + SplitTo + AsRef<[u8]>>(
    kind: MessageType,
    b: &mut B,
) -> Result<Vec<Parameter<B>>> {
    use MessageType::*;
    let parameters = params::decode(b)?;
    for parameter in &parameters {
        let id = parameter.id();
        let allowed = match kind {
            Subscribe => matches!(id,2..=4|6|17|32..=35|37..=40|50|53),
            SubscribeOk | RequestOk => matches!(id, 8 | 9),
            PublishStateNotify => matches!(id, 9 | 17 | 33),
            Publish => matches!(id, 2 | 3 | 6 | 8 | 9 | 17 | 32..=35 | 54),
            Fetch => matches!(id,3|10|32..=34|37..=40|53),
            TrackStatus => matches!(id, 3 | 53),
            PublishNamespace | SubscribeNamespace => id == 3,
            SubscribeTracks => matches!(id,2|3|6|17|32..=35|37..=41|53),
            RequestUpdate => matches!(id, 2 | 3 | 6 | 17 | 32 | 33 | 35 | 37..=41 | 50 | 52),
            _ => false,
        };
        if !allowed {
            return Err(WireError::InvalidParameter { id });
        }
    }
    Ok(parameters)
}
fn setup<B: Buf + SplitTo + AsRef<[u8]>>(raw: B) -> Result<Vec<KeyValue<B>>> {
    let entries = decode_list(raw)?;
    KvpPayload::<CoreSetupOptions, _>::borrowed(&entries)
        .map_err(|source| WireError::Sequence { source })?;
    control_limit(&entries)?;
    for item in &entries {
        if let KeyValue::Bytes(v) = item
            && u64::from(v.key()) == 3
        {
            Token::decode(v.value().as_ref())?;
        }
    }
    Ok(entries)
}
impl<B> Message<B> {
    /// The Table 5 identifier.
    pub fn kind(&self) -> MessageType {
        match self {
            Self::Setup { .. } => MessageType::Setup,
            Self::Goaway { .. } => MessageType::Goaway,
            Self::Subscribe { .. } => MessageType::Subscribe,
            Self::SubscribeOk { .. } => MessageType::SubscribeOk,
            Self::PublishStateNotify { .. } => MessageType::PublishStateNotify,
            Self::Publish { .. } => MessageType::Publish,
            Self::PublishDone { .. } => MessageType::PublishDone,
            Self::Fetch { .. } => MessageType::Fetch,
            Self::TrackStatus { .. } => MessageType::TrackStatus,
            Self::PublishNamespace { .. } => MessageType::PublishNamespace,
            Self::SubscribeNamespace { .. } => MessageType::SubscribeNamespace,
            Self::SubscribeTracks { .. } => MessageType::SubscribeTracks,
            Self::Namespace { .. } => MessageType::Namespace,
            Self::NamespaceDone { .. } => MessageType::NamespaceDone,
            Self::PublishSkipped { .. } => MessageType::PublishSkipped,
            Self::RequestUpdate { .. } => MessageType::RequestUpdate,
            Self::RequestOk { .. } => MessageType::RequestOk,
            Self::RequestError { .. } => MessageType::RequestError,
        }
    }
}
impl<B: Buf + SplitTo + Clone + AsRef<[u8]>> Message<B> {
    /// Decode an exact body. The enclosing header must first pass its size check.
    /// Cloning the cursor must preserve the original bytes. Each split must
    /// expose the same remaining bytes through its buffer and slice views.
    /// Session violations fail decoding. Inspect [`DecodedMessage::diagnostics`]
    /// before accepting the message, and apply the original request scope and
    /// receiver role to any [`Redirect`] returned by [`Self::redirect`].
    pub fn decode_body(kind: MessageType, body: B) -> Result<DecodedMessage<B>> {
        let mut cursor = body.clone();
        let b = &mut cursor;
        let value = match kind {
            MessageType::Setup => Self::Setup {
                options: setup(rest(b)?)?,
            },
            MessageType::Goaway => Self::Goaway {
                uri: binary(b, MAX_GOAWAY_URI_BYTES)?,
                timeout: number(b)?,
            },
            MessageType::Subscribe => {
                let request_id = number(b)?;
                let namespace = namespace(b)?;
                let name = track_name(b, &namespace)?;
                Self::Subscribe {
                    request_id,
                    namespace,
                    name,
                    parameters: parameters(kind, b)?,
                }
            }
            MessageType::SubscribeOk => Self::SubscribeOk {
                alias: number(b)?,
                parameters: parameters(kind, b)?,
                properties: track_properties(b)?,
            },
            MessageType::PublishStateNotify => Self::PublishStateNotify {
                parameters: parameters(kind, b)?,
            },
            MessageType::Publish => {
                let request_id = number(b)?;
                let namespace = namespace(b)?;
                let name = track_name(b, &namespace)?;
                Self::Publish {
                    request_id,
                    namespace,
                    name,
                    alias: number(b)?,
                    parameters: parameters(kind, b)?,
                    properties: track_properties(b)?,
                }
            }
            MessageType::PublishDone => Self::PublishDone {
                status: PublishDoneCode(number(b)?),
                count: number(b)?,
                reason: reason(b)?,
            },
            MessageType::Fetch => {
                let request_id = number(b)?;
                let namespace = namespace(b)?;
                let name = track_name(b, &namespace)?;
                Self::Fetch {
                    request_id,
                    namespace,
                    name,
                    parameters: parameters(kind, b)?,
                }
            }
            MessageType::TrackStatus => {
                let request_id = number(b)?;
                let namespace = namespace(b)?;
                let name = track_name(b, &namespace)?;
                Self::TrackStatus {
                    request_id,
                    namespace,
                    name,
                    parameters: parameters(kind, b)?,
                }
            }
            MessageType::PublishNamespace => Self::PublishNamespace {
                request_id: number(b)?,
                namespace: namespace(b)?,
                parameters: parameters(kind, b)?,
            },
            MessageType::SubscribeNamespace => Self::SubscribeNamespace {
                request_id: number(b)?,
                namespace: namespace(b)?,
                parameters: parameters(kind, b)?,
            },
            MessageType::SubscribeTracks => Self::SubscribeTracks {
                request_id: number(b)?,
                namespace: namespace(b)?,
                parameters: parameters(kind, b)?,
            },
            MessageType::Namespace => Self::Namespace {
                namespace: namespace(b)?,
                parameters: parameters(kind, b)?,
            },
            MessageType::NamespaceDone => Self::NamespaceDone {
                namespace: namespace(b)?,
            },
            MessageType::PublishSkipped => {
                let namespace = namespace(b)?;
                let name = track_name(b, &namespace)?;
                Self::PublishSkipped { namespace, name }
            }
            MessageType::RequestUpdate => Self::RequestUpdate {
                request_id: number(b)?,
                parameters: parameters(kind, b)?,
            },
            MessageType::RequestOk => Self::RequestOk {
                parameters: parameters(kind, b)?,
                properties: track_properties(b)?,
            },
            MessageType::RequestError => Self::RequestError {
                code: RequestCode(number(b)?),
                retry: number(b)?,
                reason: reason(b)?,
                details: decode_list(rest(b)?)?,
            },
        };
        end(b)?;
        value.redirect()?;
        let request_error = match &value {
            Self::Subscribe { parameters, .. }
            | Self::Publish { parameters, .. }
            | Self::Fetch { parameters, .. }
            | Self::SubscribeTracks { parameters, .. }
            | Self::RequestUpdate { parameters, .. } => {
                match params::validate_filters(parameters) {
                    Ok(()) => None,
                    Err(e @ WireError::InvalidFilter) => Some(e),
                    Err(e) => return Err(e),
                }
            }
            _ => None,
        };
        Ok(DecodedMessage {
            body,
            message: value,
            request_error,
        })
    }
}
impl<B: AsRef<[u8]>> Message<B> {
    /// Serialize and validate a complete body before exposing any bytes to a sink.
    pub fn encode_body(&self) -> Result<Bytes> {
        let mut bytes = Vec::new();
        let out = &mut bytes;
        match self {
            Self::Setup { options } => {
                write_list(out, options)?;
            }
            Self::Goaway { uri, timeout } => {
                append(out, uri);
                put(out, *timeout);
            }
            Self::Subscribe {
                request_id,
                namespace,
                name,
                parameters,
            } => {
                put(out, *request_id);
                put_namespace(out, namespace);
                append(out, name);
                params::write(out, parameters, false)?;
            }
            Self::SubscribeOk {
                alias,
                parameters,
                properties,
            } => {
                put(out, *alias);
                params::write(out, parameters, false)?;
                write_list(out, properties.as_ref().map_err(Clone::clone)?.entries())?;
            }
            Self::PublishStateNotify { parameters } => {
                params::write(out, parameters, false)?;
            }
            Self::Publish {
                request_id,
                namespace,
                name,
                alias,
                parameters,
                properties,
            } => {
                put(out, *request_id);
                put_namespace(out, namespace);
                append(out, name);
                put(out, *alias);
                params::write(out, parameters, false)?;
                write_list(out, properties.as_ref().map_err(Clone::clone)?.entries())?;
            }
            Self::PublishDone {
                status,
                count,
                reason,
            } => {
                put(out, status.0);
                put(out, *count);
                append(out, reason);
            }
            Self::Fetch {
                request_id,
                namespace,
                name,
                parameters,
            } => {
                put(out, *request_id);
                put_namespace(out, namespace);
                append(out, name);
                params::write(out, parameters, false)?;
            }
            Self::TrackStatus {
                request_id,
                namespace,
                name,
                parameters,
            } => {
                put(out, *request_id);
                put_namespace(out, namespace);
                append(out, name);
                params::write(out, parameters, false)?;
            }
            Self::PublishNamespace {
                request_id,
                namespace,
                parameters,
            } => {
                put(out, *request_id);
                put_namespace(out, namespace);
                params::write(out, parameters, false)?;
            }
            Self::SubscribeNamespace {
                request_id,
                namespace,
                parameters,
            } => {
                put(out, *request_id);
                put_namespace(out, namespace);
                params::write(out, parameters, false)?;
            }
            Self::SubscribeTracks {
                request_id,
                namespace,
                parameters,
            } => {
                put(out, *request_id);
                put_namespace(out, namespace);
                params::write(out, parameters, false)?;
            }
            Self::Namespace {
                namespace,
                parameters,
            } => {
                put_namespace(out, namespace);
                params::write(out, parameters, false)?;
            }
            Self::NamespaceDone { namespace } => {
                put_namespace(out, namespace);
            }
            Self::PublishSkipped { namespace, name } => {
                put_namespace(out, namespace);
                append(out, name);
            }
            Self::RequestUpdate {
                request_id,
                parameters,
            } => {
                put(out, *request_id);
                params::write(out, parameters, false)?;
            }
            Self::RequestOk {
                parameters,
                properties,
            } => {
                params::write(out, parameters, false)?;
                write_list(out, properties.as_ref().map_err(Clone::clone)?.entries())?;
            }
            Self::RequestError {
                code,
                retry,
                reason,
                details,
            } => {
                put(out, code.0);
                put(out, *retry);
                append(out, reason);
                write_list(out, details)?;
            }
        }
        let decoded = Message::decode_body(self.kind(), bytes.as_slice())?;
        if let Some(error) = decoded.diagnostics().next() {
            return Err(error.clone());
        }
        Ok(bytes.into())
    }
}
