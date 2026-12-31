//! MOQT variable-length integers (§8.1). All representable widths are legal.
use nitori_call::ReceiverAccess;
use nitori_codec::{DecodeFrom, DecodeOn, EncodeInto, EncodeOn};
use nitori_io::{
    Combine, KnownLen, Read, Write,
    calls::{ReadArrayError, ReadArrayExt, WriteAllError, WriteAllExt},
};
use snafu::Snafu;

/// A number written in the shortest representation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct VarInt(pub u64);

/// A field retaining the original encoding width, even for a non-minimal encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct VarIntField<T = u64> {
    value: T,
    width: u8,
}

impl VarInt {
    /// Minimum byte count, including the prefix.
    pub const fn width(self) -> u8 {
        let bits = 64 - self.0.leading_zeros();
        if bits == 0 {
            1
        } else if bits > 56 {
            9
        } else {
            bits.div_ceil(7) as u8
        }
    }
}
impl From<u64> for VarIntField {
    fn from(value: u64) -> Self {
        Self {
            value,
            width: VarInt(value).width(),
        }
    }
}
impl<T: Copy> VarIntField<T> {
    /// Decoded value without its encoding.
    pub const fn value(&self) -> T {
        self.value
    }
    /// Actual byte count.
    pub const fn width(&self) -> u8 {
        self.width
    }
}
impl VarIntField {
    /// Test canonicality without rejecting valid longer forms on input.
    pub const fn is_minimal(self) -> bool {
        VarInt(self.value).width() == self.width
    }
    pub(crate) fn bytes(self) -> [u8; 9] {
        let mut buf = [0; 9];
        buf[1..].copy_from_slice(&self.value.to_be_bytes());
        let n = self.width as usize;
        buf[9 - n] |= (!0u16 << (9 - n)) as u8;
        buf
    }
    pub(crate) fn from_bytes(first: u8, rest: &[u8]) -> Self {
        let mut value = (first & (0x7fu16 >> rest.len()) as u8) as u64;
        for &b in rest {
            value = (value << 8) | u64::from(b)
        }
        Self {
            value,
            width: rest.len() as u8 + 1,
        }
    }
}
impl KnownLen for VarIntField {
    type Length = u8;
    fn known_len(&self) -> u8 {
        self.width
    }
}
impl KnownLen for VarInt {
    type Length = u8;
    fn known_len(&self) -> u8 {
        self.width()
    }
}
impl nitori_tlv::PayloadLen for VarIntField {
    type Length = u64;
    fn payload_len(&self) -> u64 {
        self.value
    }
}
impl nitori_tlv::TypeField for VarIntField {
    type Raw = Self;
    type Error = !;
    fn to_raw(&self) -> Self {
        *self
    }
    fn try_from_raw(raw: Self) -> Result<Self, !> {
        Ok(raw)
    }
}

/// A source failed while reading one byte of an integer.
#[derive(Debug, Snafu)]
#[snafu(display("integer read failed after {completed} bytes"))]
pub struct ReadVarIntError<E> {
    /// Number of complete bytes before this failure. Zero permits boundary EOF.
    pub completed: u8,
    /// Distinguishes normal EOF from a host error.
    pub source: ReadArrayError<E>,
}
impl<'x, S: ReceiverAccess<Family: Read<Metadata = ()>>> DecodeOn<&'x mut S> for VarIntField {
    type Error = ReadVarIntError<<S::Family as Read>::Error>;
    type DecodingOn = impl Future<Output = Result<Self, Self::Error>>;
    fn decode_on(io: &'x mut S) -> Self::DecodingOn {
        async move {
            let mut buf = [0; 9];
            let mut count = 1;
            let mut i = 0;
            while i < count {
                buf[i] = io
                    .read_array::<1>()
                    .await
                    .map_err(|source| ReadVarIntError {
                        completed: i as u8,
                        source,
                    })?
                    .value[0];
                if i == 0 {
                    count = 1 + buf[0].leading_ones() as usize
                }
                i += 1;
            }
            Ok(Self::from_bytes(buf[0], &buf[1..count]))
        }
    }
}
impl<'x, S: ReceiverAccess<Family: Read<Metadata = ()>>> DecodeOn<&'x mut S> for VarInt {
    type Error = ReadVarIntError<<S::Family as Read>::Error>;
    type DecodingOn = impl Future<Output = Result<Self, Self::Error>>;
    fn decode_on(io: &'x mut S) -> Self::DecodingOn {
        async move { Ok(Self(VarIntField::decode_from(io).await?.value)) }
    }
}
impl<'x, S: ReceiverAccess<Family: Write<(), Report: Combine>>> EncodeOn<&'x mut S>
    for VarIntField
{
    type Output = <S::Family as Write<()>>::Report;
    type Error = WriteAllError<<S::Family as Write<()>>::Error>;
    type EncodingOn = impl Future<Output = Result<Self::Output, Self::Error>>;
    fn encode_on(self, io: &'x mut S) -> Self::EncodingOn {
        async move {
            io.write_all(&self.bytes()[9 - self.width as usize..], ())
                .await
        }
    }
}
impl<'x, S: ReceiverAccess<Family: Write<(), Report: Combine>>> EncodeOn<&'x mut S> for VarInt {
    type Output = <S::Family as Write<()>>::Report;
    type Error = WriteAllError<<S::Family as Write<()>>::Error>;
    type EncodingOn = impl Future<Output = Result<Self::Output, Self::Error>>;
    fn encode_on(self, io: &'x mut S) -> Self::EncodingOn {
        async move { VarIntField::from(self.0).encode_into(io).await }
    }
}

// The Direct family derives AtEnd and ExactLen from KnownLen.
nitori_call::direct_receiver!(impl [] for VarInt);
nitori_call::direct_receiver!(impl [] for VarIntField<u64>);

/// Consume a complete integer prefix, leaving the cursor unchanged on short input.
pub fn decode_prefix(input: &mut (impl bytes::Buf + Clone)) -> Result<u64, crate::WireError> {
    crate::fields::header(input, |cursor| crate::fields::number(cursor))
}
