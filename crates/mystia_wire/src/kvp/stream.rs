//! A single cursor for completed headers and possibly abandoned payloads.
use super::*;
use crate::vi64::{ReadVarIntError, VarIntField};
use core::marker::PhantomData;
use nitori_call::{
    AccessPlan, Lent, ProvideAccess, ReceiverFamily, ViewProjection, project_access,
};
use nitori_codec::{
    BoundedPayload, DecodeFrom, DecodeOn, PayloadError, PayloadLimit, Poisonable, PoisonableError,
    Whole,
    staged::{MaybeKeepsIo, MaybeMapIo},
};
use nitori_io::{AtEndExt, Combine, Read, Skip, Value};

/// A bounded KVP sequence. Decode through a mutable reference to preserve
/// the cursor across integer values and EOF. Consuming decode returns the
/// cursor only for byte entries. A failed advance permanently poisons it.
pub struct KvpStream<I> {
    io: Poisonable<I>,
    // Poisonable guards partially consumed Whole headers. A complete
    // header can also fail semantic checks after Whole has committed.
    prev_key: Option<u64>,
    limit: PayloadLimit<u16>,
}
impl<I> KvpStream<I> {
    /// Start a new sequence with a zero delta base.
    pub fn new(io: I) -> Self {
        Self {
            io: Poisonable::new(io),
            prev_key: Some(0),
            limit: PayloadLimit::new(0),
        }
    }
    /// Give up the sequence without draining it.
    pub fn into_inner(self) -> I {
        self.io.into_inner()
    }
    // Only a completed Whole header grants a payload loan. The persistent
    // limit owns payload failures, independently of header poisoning.
    fn payload(&mut self) -> BoundedPayload<&mut I, u16, &mut PayloadLimit<u16>> {
        BoundedPayload::borrowing(self.io.get_mut(), &mut self.limit)
    }
}
/// Access family hiding the raw byte cursor from sequence users.
pub struct Sequence<F>(PhantomData<F>);
impl<F: ReceiverFamily> ReceiverFamily for Sequence<F> {
    type ReceiverView<'a>
        = F::ReceiverView<'a>
    where
        Self: 'a;
}
struct Projection;
impl<F: ReceiverFamily> ViewProjection<F> for Projection {
    type State = [(); 0];
    type Family = Sequence<F>;
    fn project<'a>(view: F::ReceiverView<'a>, _: &'a mut [(); 0]) -> F::ReceiverView<'a>
    where
        F: 'a,
        Self::Family: 'a,
    {
        view
    }
}
impl<I: ReceiverAccess> ProvideAccess for KvpStream<I> {
    type AccessFamily = Sequence<Lent<<Poisonable<I> as ReceiverAccess>::Family>>;
    type Lentness = I::Lentness;
    fn access_plan<'a>(
        &'a mut self,
    ) -> impl AccessPlan<'a, Family = Self::AccessFamily, Lentness = Self::Lentness> {
        project_access::<_, Projection>(&mut self.io, &mut [])
    }
}
/// The owner of a binary entry. Each loan advances the sequence's one limit.
pub struct ValuePayload<S>(S);
impl<I> ValuePayload<&mut KvpStream<I>> {
    /// Borrow just the remaining payload. Dropping the loan does not rewind it.
    pub fn borrow_payload(&mut self) -> BoundedPayload<&mut I, u16, &mut PayloadLimit<u16>> {
        self.0.payload()
    }
}
/// Entry header metadata for the delta and second field, respectively.
pub struct DecodedKey<K, M> {
    key: K,
    width: u8,
    metadata: M,
}
impl<K, M> DecodedKey<K, M> {
    /// Absolute key.
    pub fn key(&self) -> &K {
        &self.key
    }
    /// Original width of the delta.
    pub fn delta_width(&self) -> u8 {
        self.width
    }
    /// Read metadata for the delta.
    pub fn metadata(&self) -> &M {
        &self.metadata
    }
}
/// A staged entry. Only a byte value keeps the IO.
pub enum DecodedKeyValue<S, M = ()> {
    /// An immediately available integer.
    Integer(DecodedKey<EvenKey, M>, Value<VarIntField, M>),
    /// The declared length and a view into the same cursor.
    Bytes(
        DecodedKey<OddKey, M>,
        Value<VarIntField, M>,
        ValuePayload<S>,
    ),
}
impl<S, M> MaybeMapIo for DecodedKeyValue<S, M> {
    type Io = S;
    type With<U> = DecodedKeyValue<U, M>;
    fn maybe_map_io<U>(self, f: impl FnOnce(S) -> U) -> Self::With<U> {
        match self {
            Self::Integer(k, v) => DecodedKeyValue::Integer(k, v),
            Self::Bytes(k, v, p) => DecodedKeyValue::Bytes(k, v, ValuePayload(f(p.0))),
        }
    }
}
struct Header<M> {
    delta: Value<VarIntField, M>,
    field: Value<VarIntField, M>,
}
impl<'x, S: ReceiverAccess<Family: Read<Metadata = M>>, M: Combine> DecodeOn<&'x mut S>
    for Header<M>
{
    type Error = ReadVarIntError<<S::Family as Read>::Error>;
    type DecodingOn = impl Future<Output = Result<Self, Self::Error>>;
    fn decode_on(io: &'x mut S) -> Self::DecodingOn {
        async move {
            Ok(Self {
                delta: Value::decode_from(&mut *io).await?,
                field: Value::decode_from(io).await?,
            })
        }
    }
}
/// A failure at the sequence boundary or in the entry header.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ReadEntryError<E, R> {
    /// A previous entry failed. The sequence cannot resume.
    #[snafu(display("a previous entry failed. The sequence cannot resume"))]
    Poisoned,
    /// Unable to discard an abandoned byte value.
    #[snafu(display("unable to discard an abandoned byte value"))]
    Skip {
        /// Payload failure.
        source: PayloadError<PoisonableError<E>, u16>,
    },
    /// The source could not determine the end of the sequence.
    #[snafu(display("the source could not determine the end of the sequence"))]
    Boundary {
        /// Source failure.
        source: PoisonableError<R>,
    },
    /// An interrupted or malformed header.
    #[snafu(display("an interrupted or malformed header"))]
    Header {
        /// Integer failure.
        source: ReadVarIntError<PoisonableError<E>>,
    },
    /// The delta exceeded the remaining key space.
    #[snafu(display("the delta exceeded the remaining key space"))]
    DeltaOverflow,
    /// The declared length exceeded 65535.
    #[snafu(display("the declared length exceeded 65535"))]
    TooLong,
}
async fn advance<I, F, M, S>(
    s: &mut KvpStream<I>,
) -> Result<MaybeKeepsIo<Option<DecodedKeyValue<S, M>>>, ReadEntryError<F::Error, F::RemainderError>>
where
    I: ReceiverAccess<Family = F>,
    F: Skip<Metadata = M> + AtEnd,
    M: Combine,
{
    let Some(previous) = s.prev_key else {
        return Err(ReadEntryError::Poisoned);
    };
    let result = read_entry::<I, F, M, S>(s, previous).await;
    if result.is_err() {
        s.prev_key = None;
    }
    result
}
async fn read_entry<I, F, M, S>(
    s: &mut KvpStream<I>,
    previous: u64,
) -> Result<MaybeKeepsIo<Option<DecodedKeyValue<S, M>>>, ReadEntryError<F::Error, F::RemainderError>>
where
    I: ReceiverAccess<Family = F>,
    F: Skip<Metadata = M> + AtEnd,
    M: Combine,
{
    s.limit
        .skip_to_end(&mut s.io)
        .await
        .map_err(|source| ReadEntryError::Skip { source })?;
    if s.io
        .at_end()
        .await
        .map_err(|source| ReadEntryError::Boundary { source })?
    {
        return Ok(MaybeKeepsIo::new(|_| None));
    }
    let Whole(Header { delta, field }) = Whole::<Header<M>>::decode_from(&mut s.io)
        .await
        .map_err(|source| ReadEntryError::Header { source })?;
    let key = previous
        .checked_add(delta.value.value())
        .ok_or(ReadEntryError::DeltaOverflow)?;
    let width = delta.value.width();
    let metadata = delta.metadata;
    let entry: MaybeKeepsIo<Option<DecodedKeyValue<S, M>>> = if key.is_multiple_of(2) {
        MaybeKeepsIo::new(|_| {
            Some(DecodedKeyValue::Integer(
                DecodedKey {
                    key: EvenKey(key),
                    width,
                    metadata,
                },
                field,
            ))
        })
    } else {
        let len = field
            .value
            .value()
            .try_into()
            .map_err(|_| ReadEntryError::TooLong)?;
        s.limit = PayloadLimit::new(len);
        MaybeKeepsIo::new(|io| {
            Some(DecodedKeyValue::Bytes(
                DecodedKey {
                    key: OddKey(key),
                    width,
                    metadata,
                },
                field,
                ValuePayload(io),
            ))
        })
    };
    s.prev_key = Some(key);
    Ok(entry)
}
impl<'x, 's, I: ReceiverAccess<Family = F>, F: Skip<Metadata = M> + AtEnd, M: Combine>
    DecodeOn<&'x mut &'s mut KvpStream<I>> for Option<DecodedKeyValue<&'s mut KvpStream<I>, M>>
{
    type Error = ReadEntryError<F::Error, F::RemainderError>;
    type Decoded = MaybeKeepsIo<Self>;
    type DecodingOn = impl Future<Output = Result<Self::Decoded, Self::Error>>;
    fn decode_on(s: &'x mut &'s mut KvpStream<I>) -> Self::DecodingOn {
        advance::<I, F, M, &'s mut KvpStream<I>>(s)
    }
}
impl<'x, I: ReceiverAccess<Family = F>, F: Skip<Metadata = M> + AtEnd, M: Combine>
    DecodeOn<&'x mut KvpStream<I>> for Option<DecodedKeyValue<KvpStream<I>, M>>
{
    type Error = ReadEntryError<F::Error, F::RemainderError>;
    type Decoded = MaybeKeepsIo<Self>;
    type DecodingOn = impl Future<Output = Result<Self::Decoded, Self::Error>>;
    fn decode_on(s: &'x mut KvpStream<I>) -> Self::DecodingOn {
        advance::<I, F, M, KvpStream<I>>(s)
    }
}
impl<I> ValuePayload<KvpStream<I>> {
    /// Borrow the remaining bytes from an owned cursor.
    pub fn borrow_payload(&mut self) -> BoundedPayload<&mut I, u16, &mut PayloadLimit<u16>> {
        self.0.payload()
    }
    /// Recover the cursor. Its next decode will drain any unread bytes.
    pub fn into_stream(self) -> KvpStream<I> {
        self.0
    }
}
