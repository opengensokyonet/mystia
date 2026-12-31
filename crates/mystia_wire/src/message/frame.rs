use super::{DecodedMessage, Message, MessageType};
use crate::{
    WireError, fields,
    kvp::{KeyValue, MAX_CONTROL_MESSAGE_SIZE},
    params,
    vi64::{ReadVarIntError, VarIntField},
};
use bytes::{BufMut, Bytes, BytesMut};
use core::future::{Ready, ready};
use nitori_call::{OnAccess, ReceiverAccess};
use nitori_codec::{BoundedPayload, DecodeFrom, DecodeOn, DecodeToEndError, PayloadError};
use nitori_io::{ByteLength, Read, ReadExt, Value};
use nitori_tlv::{ReadHeaderError, TlvHeader};
use snafu::{ResultExt, Snafu};

/// Default maximum body length before SETUP.
pub const DEFAULT_MAX_CONTROL_MESSAGE_SIZE: u64 = 65535;
/// Header fields retain their original widths until both have been read.
pub type Header = TlvHeader<VarIntField, VarIntField>;
/// Failure reading a bounded message.
///
/// A wire failure requires an explicit message-reading context.
///
/// ```compile_fail,E0277
/// use mystia_wire::{WireError, message::ReadMessageError};
/// let _: ReadMessageError<core::fmt::Error> = WireError::EmptyTrackName.into();
/// ```
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ReadMessageError<E> {
    /// A raw header field failed.
    #[snafu(display("a raw header field failed"))]
    Header {
        /// Progress and underlying source.
        source: ReadHeaderError<ReadVarIntError<E>, ReadVarIntError<E>, !, Header>,
    },
    /// The outer payload failed, ended early, or continued past the message.
    #[snafu(display("the outer payload failed, ended early, or continued past the message"))]
    Payload {
        /// Bounded payload diagnostics.
        source: DecodeToEndError<PayloadError<E, u64>, u64>,
    },
    /// The body violates the negotiated wire format.
    #[snafu(display("invalid control message body"))]
    Wire {
        /// Specific violation.
        source: WireError,
    },
}
// The end of a self-delimiting message occupies no bytes. Let the payload
// check its own remaining count without probing or consuming the next byte.
struct End;
impl<S: ReceiverAccess<Family: Read>> DecodeOn<&mut S> for End {
    type Error = <S::Family as Read>::Error;
    type DecodingOn = Ready<Result<Self, Self::Error>>;
    fn decode_on(_: &mut S) -> Self::DecodingOn {
        ready(Ok(Self))
    }
}

// Retain the exact wire bytes, including non-minimal integers. Bound every
// read by the current field so an invalid suffix stays on the source.
struct Body<S> {
    payload: BoundedPayload<S, u64>,
    bytes: BytesMut,
}

impl<S: ReceiverAccess<Family = F>, F: Read<Metadata = ()>> Body<S> {
    async fn append(&mut self, mut count: u64) -> Result<(), ReadMessageError<F::Error>> {
        let remaining = self.payload.remaining();
        if count > remaining {
            return Err(ReadMessageError::Wire {
                source: WireError::Truncated {
                    missing: count - remaining,
                },
            });
        }
        while count != 0 {
            let room = count.limit(self.bytes.remaining_mut());
            if room == 0 {
                return Err(ReadMessageError::Wire {
                    source: WireError::FieldLengthExceeded,
                });
            }
            let segment = self
                .payload
                .read(&mut (&mut self.bytes).limit(room))
                .await
                .map_err(|source| ReadMessageError::Payload {
                    source: DecodeToEndError::Value { source },
                })?
                .ok_or(WireError::Truncated { missing: count })
                .context(read_message_error::WireSnafu)?;
            count -= segment.count.get() as u64;
        }
        Ok(())
    }

    async fn number(&mut self) -> Result<u64, ReadMessageError<F::Error>> {
        let start = self.bytes.len();
        self.append(1).await?;
        let first = self.bytes[start];
        self.append(first.leading_ones().into()).await?;
        Ok(VarIntField::from_bytes(first, &self.bytes[start + 1..]).value())
    }

    async fn binary(&mut self, max: u64) -> Result<u64, ReadMessageError<F::Error>> {
        let length = self.number().await?;
        if length > max {
            return Err(ReadMessageError::Wire {
                source: WireError::FieldLengthExceeded,
            });
        }
        self.append(length).await?;
        Ok(length)
    }

    async fn namespace(&mut self) -> Result<u64, ReadMessageError<F::Error>> {
        let count = self.number().await?;
        if count > fields::MAX_NAMESPACE_FIELDS {
            return Err(ReadMessageError::Wire {
                source: WireError::InvalidTrackNamespace,
            });
        }
        let mut budget = fields::MAX_TRACK_NAME_BYTES;
        for _ in 0..count {
            let length = self.binary(budget).await?;
            if length == 0 {
                return Err(ReadMessageError::Wire {
                    source: WireError::InvalidTrackNamespace,
                });
            }
            budget -= length;
        }
        Ok(budget)
    }

    // The only counted values are FILL_PARAMETERS and TRACK_NAMESPACE_PREFIX.
    // For other values, retry just this parameter after the entire deficit
    // arrives. The number of fields is bounded independently of list length.
    async fn parameter(&mut self, id: u64) -> Result<(), ReadMessageError<F::Error>> {
        if id == 52 {
            self.namespace().await?;
            return Ok(());
        }
        let start = self.bytes.len();
        loop {
            let parsed = params::parameter_value(&mut &self.bytes[start..], id).map(drop);
            match parsed {
                Err(WireError::Truncated { missing }) => self.append(missing).await?,
                Err(error) => return Err(ReadMessageError::Wire { source: error }),
                Ok(()) => return Ok(()),
            }
        }
    }

    async fn parameters(&mut self) -> Result<(), ReadMessageError<F::Error>> {
        let mut id = 0;
        for i in 0..self.number().await? {
            id = params::parameter_id(id, self.number().await?, false, i == 0)
                .context(read_message_error::WireSnafu)?;
            if id == 35 {
                let mut child = 0;
                for j in 0..self.number().await? {
                    child = params::parameter_id(child, self.number().await?, true, j == 0)
                        .context(read_message_error::WireSnafu)?;
                    self.parameter(child).await?;
                }
            } else {
                self.parameter(id).await?;
            }
        }
        Ok(())
    }

    async fn read(
        mut self,
        kind: MessageType,
    ) -> Result<DecodedMessage, ReadMessageError<F::Error>> {
        use MessageType::*;
        match kind {
            // Options, properties and error details occupy the entire suffix.
            Setup | SubscribeOk | Publish | RequestOk | RequestError => {
                self.append(self.payload.remaining()).await?;
            }
            Goaway => {
                self.binary(super::MAX_GOAWAY_URI_BYTES).await?;
                self.number().await?;
            }
            PublishDone => {
                self.number().await?;
                self.number().await?;
                self.binary(super::MAX_REASON_BYTES).await?;
            }
            NamespaceDone | PublishSkipped => {
                let budget = self.namespace().await?;
                if kind == PublishSkipped {
                    self.binary(budget).await?;
                }
            }
            Subscribe | Fetch | TrackStatus => {
                self.number().await?;
                let budget = self.namespace().await?;
                if self.binary(budget).await? == 0 {
                    return Err(ReadMessageError::Wire {
                        source: WireError::EmptyTrackName,
                    });
                }
                self.parameters().await?;
            }
            PublishNamespace | SubscribeNamespace | SubscribeTracks | Namespace => {
                if kind != Namespace {
                    self.number().await?;
                }
                self.namespace().await?;
                self.parameters().await?;
            }
            RequestUpdate | PublishStateNotify => {
                if kind == RequestUpdate {
                    self.number().await?;
                }
                self.parameters().await?;
            }
        }
        let decoded = Message::decode_body(kind, self.bytes.freeze())
            .context(read_message_error::WireSnafu)?;
        self.payload
            .decode_to_end::<End, OnAccess>()
            .await
            .map_err(|source| ReadMessageError::Payload { source })?;
        Ok(decoded)
    }
}
/// Check the negotiated body limit before interpreting even a reserved type.
pub fn classify(header: &Header, limit: u64) -> Result<MessageType, WireError> {
    if header.length.value.value() > limit {
        return Err(WireError::FieldLengthExceeded);
    }
    header.r#type.value.value().try_into()
}
/// Read exactly one frame. Discard the stream on cancellation after progress.
/// A self-delimiting body followed by extra bytes inside its declared length
/// returns [`DecodeToEndError::Unread`] and leaves those bytes on the source.
pub async fn read_message<S: ReceiverAccess<Family: Read<Metadata = ()>>>(
    mut io: S,
    limit: u64,
) -> Result<DecodedMessage, ReadMessageError<<S::Family as Read>::Error>> {
    let header = Header::decode_from(&mut io)
        .await
        .map_err(|source| ReadMessageError::Header { source })?;
    read_body(io, header, limit).await
}
/// Continue a message after its header, including a SETUP whose type served
/// as the unidirectional stream discriminator. The same cancellation and
/// unread-tail rules apply as for [`read_message`].
pub async fn read_body<S: ReceiverAccess<Family: Read<Metadata = ()>>>(
    io: S,
    header: Header,
    limit: u64,
) -> Result<DecodedMessage, ReadMessageError<<S::Family as Read>::Error>> {
    let kind = classify(&header, limit).context(read_message_error::WireSnafu)?;
    Body {
        payload: BoundedPayload::new(io, header.length.value.value()),
        bytes: BytesMut::new(),
    }
    .read(kind)
    .await
}
/// Resolve option 0x09 and require exactly one complete vi64.
pub fn control_limit<B: AsRef<[u8]>>(options: &[KeyValue<B>]) -> Result<u64, WireError> {
    for v in options {
        if let KeyValue::Bytes(v) = v
            && v.key() == MAX_CONTROL_MESSAGE_SIZE
        {
            let mut raw = v.value().as_ref();
            let limit =
                crate::fields::number(&mut raw).map_err(|_| WireError::MalformedKeyValue)?;
            if limit < DEFAULT_MAX_CONTROL_MESSAGE_SIZE || !raw.is_empty() {
                return Err(WireError::MalformedKeyValue);
            }
            return Ok(limit);
        }
    }
    Ok(DEFAULT_MAX_CONTROL_MESSAGE_SIZE)
}
impl<B: AsRef<[u8]>> Message<B> {
    /// Prepare a bounded TLV for EncodeInto, checking the peer's limit first.
    pub fn frame(
        &self,
        limit: u64,
    ) -> Result<nitori_tlv::Tlv<VarIntField, VarIntField, Bytes>, WireError> {
        let payload = self.encode_body()?;
        let length = payload.len() as u64;
        if length > limit {
            return Err(WireError::FieldLengthExceeded);
        }
        Ok(nitori_tlv::Tlv {
            header: Header {
                r#type: Value {
                    value: (self.kind() as u64).into(),
                    metadata: (),
                },
                length: Value {
                    value: length.into(),
                    metadata: (),
                },
            },
            payload,
        })
    }
}
