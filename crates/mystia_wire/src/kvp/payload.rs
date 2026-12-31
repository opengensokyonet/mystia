//! Validated sequences and bounded encoding.
use super::*;
use crate::vi64::VarInt;
use nitori_codec::{
    EncodeInto, EncodeOn,
    payload::{EncodePayloadError, encode_payload},
};
use nitori_io::{Combine, Write, adapters::WriteLimit, calls::WriteAllError};

/// Rejection of a sequence before writing its first byte.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(module)]
pub enum SequenceError {
    /// Keys must not decrease.
    #[snafu(display("keys must not decrease"))]
    OutOfOrder,
    /// A single-valued key occurred twice.
    #[snafu(display("a single-valued key occurred twice"))]
    Duplicate {
        /// Repeated absolute key.
        key: u64,
    },
    /// Sequence would exceed the wire length range.
    #[snafu(display("sequence would exceed the wire length range"))]
    LengthOverflow,
    /// A known property was used in the wrong context.
    #[snafu(display("a known property was used in the wrong context"))]
    WrongScope {
        /// Offending key.
        key: u64,
    },
    /// Immutable properties must not contain another immutable list.
    #[snafu(display("immutable properties must not contain another immutable list"))]
    NestedImmutable,
}
/// A validated ordered sequence.
///
/// Shared and consuming iteration must yield the same keys in the same
/// order with identical encoded lengths, including after interior mutations.
/// Encoding asserts that successive keys still admit an unsigned delta.
/// Other changes can invalidate the cached length or the encoded output.
///
/// A borrowed slice works for borrowable bytes. Pass an owned container
/// for non-cloneable streaming chunks. An ordered set deduplicates according to its ordering
/// and may lose repeatable properties.
pub struct KvpPayload<L: Registry, C> {
    values: C,
    length: u64,
    slots: L::Slots,
}
impl<L: Registry, C> KvpPayload<L, C> {
    /// Inspect the original sequence.
    pub fn values(&self) -> &C {
        &self.values
    }
    /// Flat per-part index over the original sequence.
    pub fn slots(&self) -> &L::Slots {
        &self.slots
    }
    /// Validate once without measuring any source again.
    pub fn new<B>(values: C) -> Result<Self, SequenceError>
    where
        for<'a> &'a C: IntoIterator<Item = &'a KeyValue<B>>,
    {
        let (length, slots) = Self::validate(&values)?;
        Ok(Self {
            length,
            slots,
            values,
        })
    }
    fn validate<'a, B: 'a>(
        values: impl IntoIterator<Item = &'a KeyValue<B>>,
    ) -> Result<(u64, L::Slots), SequenceError> {
        let () = L::VALID;
        let mut slots = L::slots();
        let mut length = 0u64;
        let mut prev = 0;
        for (i, v) in values.into_iter().enumerate() {
            let key = v.key();
            let delta = key.checked_sub(prev).ok_or(SequenceError::OutOfOrder)?;
            if i != 0 && delta == 0 && L::rule(key).is_some_and(|r| !r.repeatable) {
                return Err(SequenceError::Duplicate { key });
            }
            let size = match v {
                KeyValue::Integer(_, n) => u64::from(VarInt(*n).width()),
                KeyValue::Bytes(b) => {
                    u64::from(VarInt(b.length.into()).width()) + u64::from(b.length)
                }
            };
            length = length
                .checked_add(u64::from(VarInt(delta).width()) + size)
                .ok_or(SequenceError::LengthOverflow)?;
            L::record(&mut slots, key, i);
            prev = key;
        }
        Ok((length, slots))
    }
}
impl<'a, L: Registry, B> KvpPayload<L, &'a [KeyValue<B>]> {
    /// Validate a slice for borrowed encoding.
    pub fn borrowed(values: &'a [KeyValue<B>]) -> Result<Self, SequenceError> {
        let (length, slots) = Self::validate(values)?;
        Ok(Self {
            length,
            slots,
            values,
        })
    }
}
impl<L: Registry, C> KnownLen for KvpPayload<L, C> {
    type Length = u64;
    fn known_len(&self) -> u64 {
        self.length
    }
}

/// Failure writing a checked sequence. Accepted bytes stay written.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum WriteEntryError<E, P> {
    /// A delta or second header field failed.
    #[snafu(display("a delta or second header field failed"))]
    Header {
        /// Sink failure.
        source: WriteAllError<E>,
    },
    /// The encoder failed or did not write its declared length.
    #[snafu(display("the encoder failed or did not write its declared length"))]
    Payload {
        /// Bounded encoder failure.
        source: EncodePayloadError<P, u16>,
    },
}
/// Convert a consumed sequence element to its encoding representation.
pub trait Entry {
    /// The bytes passed to the bounded encoder.
    type Payload;
    /// Preserve the validated key and length.
    fn into_entry(self) -> KeyValue<Self::Payload>;
}
impl<B> Entry for KeyValue<B> {
    type Payload = B;
    fn into_entry(self) -> Self {
        self
    }
}
impl<'a, B: AsRef<[u8]>> Entry for &'a KeyValue<B> {
    type Payload = &'a [u8];
    fn into_entry(self) -> KeyValue<Self::Payload> {
        match self {
            KeyValue::Integer(k, n) => KeyValue::Integer(*k, *n),
            KeyValue::Bytes(v) => KeyValue::Bytes(ByteValue {
                key: v.key,
                length: v.length,
                value: v.value.as_ref(),
            }),
        }
    }
}
impl<
    'x,
    L: Registry,
    C: IntoIterator<Item: Entry>,
    S: ReceiverAccess<Family: Write<(), Report: Combine>>,
    O,
    E,
> EncodeOn<&'x mut S> for KvpPayload<L, C>
where
    <C::Item as Entry>::Payload:
        for<'a, 'b> EncodeInto<WriteLimit<&'a mut S, u16, &'b mut u16>, Output = O, Error = E>,
{
    type Output = ();
    type Error = WriteEntryError<<S::Family as Write<()>>::Error, E>;
    type EncodingOn = impl Future<Output = Result<(), Self::Error>>;
    fn encode_on(self, io: &'x mut S) -> Self::EncodingOn {
        async move {
            let mut prev = 0;
            for item in self.values {
                let item = item.into_entry();
                let key = item.key();
                let field = match &item {
                    KeyValue::Integer(_, v) => *v,
                    KeyValue::Bytes(b) => u64::from(b.length),
                };
                // Construction checked order. A contract violation must not
                // turn a decreasing key into a valid smaller delta.
                let delta = key.checked_sub(prev).expect("validated KVP order changed");
                for v in [delta, field] {
                    VarInt(v)
                        .encode_into(&mut *io)
                        .await
                        .map_err(|source| WriteEntryError::Header { source })?;
                }
                if let KeyValue::Bytes(b) = item {
                    encode_payload(&mut *io, b.length, b.value)
                        .await
                        .map_err(|source| WriteEntryError::Payload { source })?;
                }
                prev = key;
            }
            Ok(())
        }
    }
}
