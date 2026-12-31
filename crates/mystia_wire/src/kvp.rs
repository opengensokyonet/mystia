//! Delta-coded key/value sequences (§8.3). Only object properties use an
//! additional length. Setup options, error details and track properties
//! occupy the remainder of the enclosing message.
use bytes::{Buf, Bytes};
use nitori_bytes::SplitTo;
use nitori_call::ReceiverAccess;
use nitori_io::{AtEnd, ExactLen, ExactLenExt, KnownLen};
use snafu::Snafu;

mod stream;
pub use stream::{DecodedKeyValue, KvpStream, ReadEntryError, ValuePayload};

/// A codec result with the size of its object property block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WithPropertySize<T> {
    /// Encoded bytes or decoded value.
    pub value: T,
    /// Wire bytes excluding the length prefix, zero for an absent block.
    pub property_size: u64,
}

/// An absolute key and its value use different representations for each parity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyValue<B = Bytes> {
    /// Even absolute key and integer.
    Integer(EvenKey, u64),
    /// A checked key, length and opaque value.
    Bytes(ByteValue<B>),
}
/// Length-checked bytes. The value has no mutable accessor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteValue<B> {
    key: OddKey,
    length: u16,
    value: B,
}
impl<B> ByteValue<B> {
    /// Original bytes, including any non-minimal encodings.
    pub fn value(&self) -> &B {
        &self.value
    }
    /// Length checked at construction.
    pub fn length(&self) -> u16 {
        self.length
    }
    /// Odd absolute key.
    pub fn key(&self) -> OddKey {
        self.key
    }
}
/// A key had the wrong parity for its value.
#[derive(Debug, Snafu)]
pub enum KeyError {
    /// Integer keys must be even.
    #[snafu(display("integer keys must be even"))]
    ExpectedEven {
        /// Rejected raw key.
        key: u64,
    },
    /// Binary keys must be odd.
    #[snafu(display("binary keys must be odd"))]
    ExpectedOdd {
        /// Rejected raw key.
        key: u64,
    },
}
macro_rules! key {
    ($name:ident,$err:ident,$parity:literal,$doc:literal) => {
        #[doc=$doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(u64);
        impl TryFrom<u64> for $name {
            type Error = KeyError;
            fn try_from(key: u64) -> Result<Self, Self::Error> {
                if key & 1 == $parity {
                    Ok(Self(key))
                } else {
                    Err(KeyError::$err { key })
                }
            }
        }
        impl From<$name> for u64 {
            fn from(key: $name) -> u64 {
                key.0
            }
        }
    };
}
key!(
    EvenKey,
    ExpectedEven,
    0,
    "An even absolute key for an integer."
);
key!(
    OddKey,
    ExpectedOdd,
    1,
    "An odd absolute key for a byte sequence."
);
/// The immutable property list.
pub const IMMUTABLE_PROPERTIES: OddKey = OddKey(11);
/// Setup option carrying one complete vi64 in a length-prefixed field.
pub const MAX_CONTROL_MESSAGE_SIZE: OddKey = OddKey(9);

/// A binary value could not be measured or exceeded the wire limit.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum LengthError<E = !> {
    /// Measuring the source failed.
    #[snafu(display("measuring the source failed"))]
    Measure {
        /// Source error.
        source: E,
    },
    /// The byte count exceeds 65535.
    #[snafu(display("the byte count exceeds 65535"))]
    TooLong,
}
impl<B> KeyValue<B> {
    /// The absolute key before differencing.
    pub fn key(&self) -> u64 {
        match self {
            Self::Integer(k, _) => k.0,
            Self::Bytes(b) => b.key.0,
        }
    }
    /// Check and cache the encoded length of an in-memory value.
    pub fn bytes(key: OddKey, value: B) -> Result<Self, LengthError>
    where
        B: KnownLen,
        B::Length: TryInto<u16>,
    {
        let length = value
            .known_len()
            .try_into()
            .map_err(|_| LengthError::TooLong)?;
        Ok(Self::Bytes(ByteValue { key, length, value }))
    }
    /// Measure a streaming value without consuming it. Keep its length stable until encoding.
    pub async fn measured(
        key: OddKey,
        mut value: B,
    ) -> Result<Self, LengthError<<B::Family as AtEnd>::RemainderError>>
    where
        B: ReceiverAccess<Family: ExactLen<Length: TryInto<u16>>>,
    {
        let length = value
            .remaining_len()
            .await
            .map_err(|source| LengthError::Measure { source })?
            .try_into()
            .map_err(|_| LengthError::TooLong)?;
        Ok(Self::Bytes(ByteValue { key, length, value }))
    }
}
mod registry;
pub use registry::*;
mod payload;
pub use payload::*;
mod properties;
pub use properties::PropertyIndex;

use crate::{
    WireError,
    fields::{append, number, put, take},
};
use alloc::vec::Vec;
/// Decode one complete, already bounded list, starting at absolute key zero.
pub fn decode_list<B: Buf + SplitTo>(raw: B) -> Result<Vec<KeyValue<B>>, WireError> {
    let mut entries = Vec::new();
    decode_list_into(raw, &mut entries)?;
    Ok(entries)
}
// Retain complete entries on failure so a bounded inner list can check
// its prefix before assigning a recovery scope to a truncated suffix.
fn decode_list_into<B: Buf + SplitTo>(
    mut raw: B,
    entries: &mut Vec<KeyValue<B>>,
) -> Result<(), WireError> {
    let mut key = 0u64;
    while raw.has_remaining() {
        key = key
            .checked_add(number(&mut raw)?)
            .ok_or(WireError::DeltaEncodingOverflow)?;
        let n = number(&mut raw)?;
        entries.push(if key.is_multiple_of(2) {
            KeyValue::Integer(EvenKey(key), n)
        } else {
            let length = n.try_into().map_err(|_| WireError::FieldLengthExceeded)?;
            KeyValue::Bytes(ByteValue {
                key: OddKey(key),
                length,
                value: take(&mut raw, n)?,
            })
        });
    }
    Ok(())
}
// Object property blocks carry a length prefix on both delivery paths.
pub(crate) fn write_properties<B: AsRef<[u8]>>(
    out: &mut Vec<u8>,
    items: &[KeyValue<B>],
) -> Result<u64, WireError> {
    let mut block = Vec::new();
    write_list(&mut block, items)?;
    append(out, &block);
    Ok(block.len() as u64)
}

pub(crate) fn write_list<B: AsRef<[u8]>>(
    out: &mut Vec<u8>,
    items: &[KeyValue<B>],
) -> Result<(), WireError> {
    let mut prev = 0;
    for entry in items {
        let key = entry.key();
        put(
            out,
            key.checked_sub(prev).ok_or(WireError::Sequence {
                source: SequenceError::OutOfOrder,
            })?,
        );
        match entry {
            KeyValue::Integer(_, n) => put(out, *n),
            KeyValue::Bytes(b) => {
                if b.value.as_ref().len() != usize::from(b.length) {
                    return Err(WireError::MalformedKeyValue);
                }
                append(out, &b.value)
            }
        }
        prev = key;
    }
    Ok(())
}
