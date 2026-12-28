use super::{DecodedMessage, Message, MessageType};
use crate::{
    Binary, WireError,
    kvp::{KeyValue, MAX_CONTROL_MESSAGE_SIZE},
    vi64::{ReadVarIntError, VarIntField},
};
use alloc::vec::Vec;
use bytes::Bytes;
use nitori_call::{OnAccess, ReceiverAccess};
use nitori_codec::{BoundedPayload, DecodeFrom, DecodeOn, DecodeToEndError, PayloadError};
use nitori_io::{Read, ReadExt, Value};
use nitori_tlv::{ReadHeaderError, TlvHeader};
use snafu::Snafu;

/// Default maximum body length before SETUP.
pub const DEFAULT_MAX_CONTROL_MESSAGE_SIZE: u64 = 65535;
/// Header fields retain their original widths until both have been read.
pub type Header = TlvHeader<VarIntField, VarIntField>;
/// Failure reading a bounded message.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ReadMessageError<E> {
    /// A raw header field failed.
    Header {
        /// Progress and underlying source.
        source: ReadHeaderError<ReadVarIntError<E>, ReadVarIntError<E>, !, Header>,
    },
    /// The outer payload was truncated or failed.
    Payload {
        /// Bounded payload diagnostics.
        source: DecodeToEndError<PayloadError<E, u64>, u64>,
    },
    /// The body violates the negotiated wire format.
    #[snafu(transparent)]
    Wire {
        /// Specific violation.
        source: WireError,
    },
}
struct Body(Bytes);
impl<'x, S: ReceiverAccess<Family: Read<Metadata = ()>>> DecodeOn<&'x mut S> for Body {
    type Error = <S::Family as Read>::Error;
    type DecodingOn = impl Future<Output = Result<Self, Self::Error>>;
    fn decode_on(io: &'x mut S) -> Self::DecodingOn {
        async move {
            let mut data = Vec::new();
            let mut buf = [0u8; 2048];
            while let Some(segment) = io.read(&mut &mut buf[..]).await? {
                data.extend_from_slice(&buf[..segment.count.get()])
            }
            Ok(Self(data.into()))
        }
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
/// as the unidirectional stream discriminator.
pub async fn read_body<S: ReceiverAccess<Family: Read<Metadata = ()>>>(
    io: S,
    header: Header,
    limit: u64,
) -> Result<DecodedMessage, ReadMessageError<<S::Family as Read>::Error>> {
    let kind = classify(&header, limit)?;
    let mut payload = BoundedPayload::new(io, header.length.value.value());
    let Body(bytes) = payload
        .decode_to_end::<Body, OnAccess>()
        .await
        .map_err(|source| ReadMessageError::Payload { source })?;
    Ok(Message::decode_body(kind, bytes)?)
}
/// Resolve option 0x09 and require exactly one complete vi64.
pub fn control_limit<B: Binary>(options: &[KeyValue<B>]) -> Result<u64, WireError> {
    for v in options {
        if let KeyValue::Bytes(v) = v
            && v.key() == MAX_CONTROL_MESSAGE_SIZE
        {
            let mut raw = v.value().clone();
            let limit =
                crate::fields::number(&mut raw).map_err(|_| WireError::MalformedKeyValue)?;
            if limit < DEFAULT_MAX_CONTROL_MESSAGE_SIZE || !raw.as_ref().is_empty() {
                return Err(WireError::MalformedKeyValue);
            }
            return Ok(limit);
        }
    }
    Ok(DEFAULT_MAX_CONTROL_MESSAGE_SIZE)
}
impl<B: Binary> Message<B> {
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
