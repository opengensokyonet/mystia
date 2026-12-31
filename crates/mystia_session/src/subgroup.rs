use super::*;
use bytes::Buf;
mod payload;
use core::num::NonZeroUsize;
use data::{Limits, Slot, Terminal, Writer};
use mystia_wire::stream::SubgroupId;
use nitori_call::{AccessPlan, AtHand, Direct, DirectAccess, ProvideAccess, family_receiver};
use nitori_codec::{
    DecodeFrom, DecodeOn, EncodeInto, EncodeOn,
    staged::{MapIo, MaybeKeepsIo},
};
use nitori_io::{Write, WriteSegment};
use payload::Host;

type HeadResult<T, V> = Result<V, ObjectHeadError<SharedTransportError<T>>>;
type PayloadResult<T, V> = Result<V, ReadError<SharedTransportError<T>>>;

/// Persistent per-stream framing state, lent only for a single poll.
#[derive(Default)]
struct Cursor {
    previous: Option<u64>,
    remaining: u64,
    input: Input,
    boundary: HeadBoundary,
}
// Locate the last header byte without decoding or allocating a property
// index on partial input. Only the wire decoder commits semantic fields.
#[derive(Default)]
struct HeadBoundary {
    offset: usize,
    field: HeadField,
}
#[derive(Default)]
enum HeadField {
    #[default]
    Delta,
    PropertySize,
    Properties(usize),
    Length,
    Status,
}
impl HeadBoundary {
    fn decode(
        &mut self,
        buf: &mut Vec<u8>,
        properties: bool,
        mut previous: Option<u64>,
        limit: u64,
    ) -> Result<ObjectHead, WireError> {
        use HeadField::*;
        loop {
            if let Properties(size) = self.field {
                let available = buf.len() - self.offset;
                if available < size {
                    return Err(WireError::NeedMore {
                        missing: (size - available) as u64,
                    });
                }
                self.offset += size;
                self.field = Length;
            }
            let mut tail = &buf[self.offset..];
            let value = mystia_wire::vi64::decode_prefix(&mut tail)?;
            self.field = match self.field {
                Delta => {
                    if previous.is_some_and(|id| value >= u64::MAX - id) {
                        return Err(WireError::DeltaEncodingOverflow);
                    }
                    if properties { PropertySize } else { Length }
                }
                PropertySize => {
                    if value > limit {
                        return Err(WireError::FieldLengthExceeded);
                    }
                    let Ok(n) = usize::try_from(value) else {
                        return Err(WireError::FieldLengthExceeded);
                    };
                    Properties(n)
                }
                Properties(_) => unreachable!("property bytes consumed before integer"),
                Length if value == 0 => Status,
                Length | Status => break,
            };
            self.offset = buf.len() - tail.len();
        }
        *self = Self::default();
        ObjectHead::decode(
            &mut Bytes::from(core::mem::take(buf)),
            properties,
            &mut previous,
            limit,
        )
    }
}
#[test]
fn fragmented_head_keeps_field_progress() {
    let mut boundary = HeadBoundary::default();
    let mut buf = Vec::new();
    // Non-minimal vi64 widths are valid. Empty properties, zero length,
    // normal status. No prefix may consume the backing allocation.
    for (i, byte) in [0x80, 7, 0x80, 0, 0x80, 0, 0x80, 0].into_iter().enumerate() {
        buf.push(byte);
        let result = boundary.decode(&mut buf, true, None, 64);
        if i < 7 {
            assert!(matches!(result, Err(WireError::NeedMore { .. })));
            assert_eq!(boundary.offset, i.div_ceil(2) * 2);
            assert_eq!(buf.len(), i + 1);
        } else {
            assert_eq!(result.unwrap().object_id, 7);
            assert!(buf.is_empty());
        }
    }
}
#[test]
fn fragmented_property_body_is_skipped_as_one_field() {
    let mut boundary = HeadBoundary::default();
    // One odd key and a byte string, followed by a one-byte payload length.
    // Leave the bytes in the same allocation across all partial polls.
    let mut buf = Vec::with_capacity(70);
    let base = buf.as_ptr();
    for byte in [1, 66, 1, 64]
        .into_iter()
        .chain(core::iter::repeat_n(42, 64))
    {
        buf.push(byte);
        assert!(matches!(
            boundary.decode(&mut buf, true, None, 66),
            Err(WireError::NeedMore { .. })
        ));
        if (2..68).contains(&buf.len()) {
            assert_eq!(boundary.offset, 2);
            assert!(matches!(boundary.field, HeadField::Properties(66)));
        }
        assert_eq!(buf.as_ptr(), base);
    }
    buf.push(1);
    let result = boundary.decode(&mut buf, true, None, 66).unwrap();
    assert_eq!(result.length, 1);
    assert_eq!(result.properties.entries().len(), 1);
}
#[test]
fn rejected_head_field_does_not_advance_the_boundary() {
    for (mut buf, previous, offset, expected) in [
        (
            vec![1],
            Some(u64::MAX - 1),
            0,
            WireError::DeltaEncodingOverflow,
        ),
        (vec![0, 2], None, 1, WireError::FieldLengthExceeded),
    ] {
        let mut boundary = HeadBoundary::default();
        for _ in 0..2 {
            assert_eq!(
                boundary.decode(&mut buf, true, previous, 1).unwrap_err(),
                expected
            );
            assert_eq!(boundary.offset, offset);
        }
    }
}

/// Metadata access for staged codec calls. This is a poll-local snapshot.
/// Only payload operations borrow the physical stream and enforce the
/// persistent cursor. Their executor withdraws its registration on drop. Changing the view cannot
/// change the decoder, the payload bound or the physical endpoint.
pub struct StreamView {
    header: SubgroupHeader,
}
impl StreamView {
    /// Header of the stream being accessed.
    pub fn header(&self) -> SubgroupHeader {
        self.header
    }
}
macro_rules! access {
    ($name:ident) => {
        impl<T: Transport, C: Clock, Z: Synchronization> ProvideAccess for $name<T, C, Z> {
            type AccessFamily = Direct<StreamView>;
            type Lentness = AtHand;
            fn access_plan<'a>(
                &'a mut self,
            ) -> impl AccessPlan<'a, Family = Self::AccessFamily, Lentness = AtHand> {
                self.view.0.header = self.header;
                self.view.access_plan()
            }
        }
    };
}
access!(SubgroupReader);
access!(SubgroupWriter);
struct Registration<T: Transport, C: Clock, Z: Synchronization> {
    h: SessionHandle<T, C, Z>,
    key: SlotId,
    write: bool,
}
impl<T: Transport, C: Clock, Z: Synchronization> Registration<T, C, Z> {
    fn new(h: &SessionHandle<T, C, Z>, key: SlotId, write: bool) -> Self {
        Self {
            h: h.clone(),
            key,
            write,
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for Registration<T, C, Z> {
    fn drop(&mut self) {
        drop(self.h.shared.with(|s| {
            if self.write {
                s.plane.writers.get_mut(&self.key)?.slot.waiter.take()
            } else {
                s.plane.readers.get_mut(&self.key)?.slot.waiter.take()
            }
        }))
    }
}
use data::TerminalError;
fn reset_code<Z: Synchronization, E: TerminalError + Clone>(t: &Terminal<Z, E>) -> u32 {
    signal(ended(t).signal().unwrap_or(StreamCode::CANCELLED))
}
fn ended<Z: Synchronization, E: TerminalError + Clone>(t: &Terminal<Z, E>) -> E {
    t.0.with(|err| {
        err.clone()
            .unwrap_or_else(|| E::terminated(StreamCode::CANCELLED))
    })
}
/// One physical incoming subgroup with a snapshot of its subscription context.
#[must_use = "dropping the reader stops the subgroup"]
pub struct SubgroupReader<T: Transport, C: Clock, Z: Synchronization> {
    h: SessionHandle<T, C, Z>,
    key: SlotId,
    terminal: data::ReaderTerminal<T, Z>,
    cursor: Cursor,
    view: DirectAccess<StreamView>,
    header: SubgroupHeader,
    track: Track,
    requests: Vec<RequestId>,
    priority: u8,
    subgroup: Option<u64>,
    eof: bool,
}
impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    /// Accept the next physical subgroup whose alias is established.
    pub async fn accept_subgroup(&self) -> Result<SubgroupReader<T, C, Z>, WaitError> {
        let mut h = Some(self.clone());
        self.wait_for(Interest::Subgroup, |s| {
            let (&key, r) = s
                .plane
                .readers
                .iter_mut()
                .find(|(_, r)| !r.claimed && !r.unknown)?;
            let header = r.header;
            let requests: Vec<_> = s
                .records
                .iter()
                .filter_map(|(&id, v)| {
                    (v.receiving() && v.alias == Some(TrackAlias(header.track_alias))).then_some(id)
                })
                .collect();
            let record = &s.records[requests.first()?];
            let track = record.track.clone()?;
            let priority = header.priority.unwrap_or(record.priority);
            let subgroup = match header.subgroup_id {
                SubgroupId::Zero => Some(0),
                SubgroupId::FirstObject => None,
                SubgroupId::Explicit(n) => Some(n),
            };
            r.claimed = true;
            Some(SubgroupReader {
                h: h.take()?,
                key,
                terminal: r.slot.terminal.clone(),
                cursor: Cursor::default(),
                view: DirectAccess(StreamView { header }),
                header,
                track,
                requests,
                priority,
                subgroup,
                eof: false,
            })
        })
        .await
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for SubgroupReader<T, C, Z> {
    fn drop(&mut self) {
        self.h
            .change(|s, e| s.plane.stop(self.key, StreamCode::CANCELLED, e))
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SubgroupReader<T, C, Z> {
    /// Physical header as received.
    pub fn header(&self) -> SubgroupHeader {
        self.header
    }
    /// Full track name.
    pub fn track(&self) -> &Track {
        &self.track
    }
    /// Requests associated with the alias at acceptance.
    pub fn requests(&self) -> &[RequestId] {
        &self.requests
    }
    /// Priority after inheritance.
    pub fn priority(&self) -> u8 {
        self.priority
    }
    /// Absolute subgroup ID, available after the first head for implicit IDs.
    pub fn subgroup_id(&self) -> Option<u64> {
        self.subgroup
    }
    fn borrow<V>(
        &mut self,
        cx: &mut Context<'_>,
        op: impl FnOnce(
            &mut T::Receive,
            &mut Cursor,
            &mut Context<'_>,
            &SessionHandle<T, C, Z>,
        ) -> Poll<PayloadResult<T, V>>,
    ) -> Poll<PayloadResult<T, V>> {
        let (target, relay) = data::Registration::pair(cx);
        let mut fresh = Some(target);
        let cx = &mut Context::from_waker(&relay);
        let mut rx = self
            .h
            .change(|s, e| {
                let slot = &mut s.plane.readers.get_mut(&self.key)?.slot;
                e.retired_io
                    .extend(core::mem::replace(&mut slot.waiter, fresh.take()));
                slot.io.take()
            })
            .ok_or_else(|| self.terminal.read_end())?;
        let mut poison = Poison::new(&self.h);
        let v = op(&mut rx, &mut self.cursor, cx, &self.h);
        if let Poll::Ready(Err(
            error @ (ReadError::Stream { .. }
            | ReadError::TransportReset { .. }
            | ReadError::PeerReset { .. }),
        )) = &v
        {
            // A peer RESET ends the physical stream. Keep the diagnostic on
            // the handle, releasing the borrowed endpoint and waiter outside
            // the session. A revocation during the poll already set its cause.
            let retired = self.h.shared.with(|s| s.plane.readers.remove(&self.key));
            poison.disarm();
            if retired.is_none() {
                return Poll::Ready(Err(self.terminal.read_end()));
            }
            self.terminal
                .0
                .with(|t| *t = Some(data::ReaderEnd::Final(error.clone())));
            return v;
        }
        let mut io = Some(rx);
        self.h.change(|s, e| {
            if let Some(r) = s.plane.readers.get_mut(&self.key) {
                r.slot.io = io.take();
                if v.is_ready() {
                    e.retired_io.extend(r.slot.waiter.take())
                }
            }
        });
        poison.disarm();
        if let Some(mut rx) = io {
            let error = self.terminal.read_end();
            let code = error.signal().unwrap_or(StreamCode::CANCELLED);
            self.h.stop_result(rx.stop_sending(signal(code)));
            return Poll::Ready(Err(error));
        }
        v
    }
    fn fail(&mut self, source: ProtocolError) -> ReadError<SharedTransportError<T>> {
        self.eof = true;
        self.cursor.remaining = 0;
        self.h.change(|s, e| {
            s.fail(source.clone(), e);
            s.plane.stop(self.key, StreamCode::SESSION_CLOSED, e);
        });
        ReadError::Protocol { source }
    }
    async fn chunk(&mut self, max: NonZeroUsize) -> PayloadResult<T, Option<Bytes>> {
        let _wait = Registration::new(&self.h, self.key, false);
        poll_fn(|cx| self.poll_chunk(cx, max)).await
    }
    fn poll_chunk(
        &mut self,
        cx: &mut Context<'_>,
        max: NonZeroUsize,
    ) -> Poll<PayloadResult<T, Option<Bytes>>> {
        let n = self.cursor.remaining.min(max.get() as u64);
        let Some(n) = NonZeroUsize::new(n as usize) else {
            return Poll::Ready(Ok(None));
        };
        let data = core::task::ready!(self.borrow(cx, |rx, _, cx, h| {
            Pin::new(rx).poll_read_chunk(cx, n).map(|r| {
                r.map(|seg| seg.map(|v| v.chunk))
                    .map_err(|err| h.read_failure(err))
            })
        }))?;
        let Some(data) = data else {
            return Poll::Ready(Err(self.fail(ProtocolError::TruncatedObject)));
        };
        self.cursor.remaining -= data.len() as u64;
        if self.cursor.remaining == 0 {
            self.h.shared.with(|s| {
                if let Some(r) = s.plane.readers.get_mut(&self.key) {
                    r.active = None;
                }
            });
        }
        Poll::Ready(Ok(Some(data)))
    }
    fn observe(
        &self,
        id: u64,
        status: mystia_wire::stream::ObjectStatus,
        fin: bool,
        active: bool,
        gaps: data::Gaps,
    ) -> HeadResult<T, ()> {
        let a = TrackAlias(self.header.track_alias);
        self.h.change(|s, e| {
            let owner = s
                .records
                .iter()
                .find_map(|(&n, r)| (r.receiving() && r.alias == Some(a)).then_some(n))
                .ok_or(ObjectHeadError::Track {
                    source: TrackError::RequestEnded {
                        source: RequestEndedError,
                    },
                })?;
            let object = data::Object {
                gaps,
                location: mystia_wire::params::Location {
                    group: self.header.group_id,
                    object: id,
                },
                subgroup: self.subgroup.or(Some(id)),
                priority: self.priority,
                start: data::StreamStart::from_header(
                    self.cursor.previous.is_none(),
                    self.header.first_object,
                    data::TimeoutOverrides::default(),
                ),
                status,
                group_end: fin && self.header.end_of_group,
                fin,
            };
            if let Some(reader) = s.plane.readers.get_mut(&self.key) {
                reader.active = active.then_some(object.location);
                reader.subgroup = object.subgroup
            }
            let result = s.facts(owner, object, true);
            if result == Err(TrackError::MalformedTrack) {
                s.malformed(a, e)
            }
            if result == Err(TrackError::TrackCapacity) {
                s.plane.stop(self.key, StreamCode::EXCESSIVE_LOAD, e)
            }
            result.map_err(|source| ObjectHeadError::Track { source })
        })
    }
    async fn head(&mut self) -> HeadResult<T, Option<ObjectHead>> {
        if self.eof {
            return Ok(None);
        }
        while self.cursor.remaining != 0 {
            self.chunk(NonZeroUsize::MAX)
                .await
                .map_err(|source| ObjectHeadError::Read { source })?;
        }
        let limit = self.h.shared.with(|s| s.cfg.property_size);
        let props = self.header.properties;
        let _wait = Registration::new(&self.h, self.key, false);
        let result = poll_fn(|cx| {
            self.borrow(cx, |rx, c, cx, h| {
                c.input
                    .poll(
                        rx,
                        cx,
                        |err| h.read_failure(err),
                        |buf| c.boundary.decode(buf, props, c.previous, limit),
                    )
                    .map(|input| match input {
                        Err(InputFailure::Read(error)) => Err(error),
                        other => Ok(other),
                    })
            })
        })
        .await
        .map_err(|source| ObjectHeadError::Read { source })?;
        match result {
            Ok(Some(head)) => {
                self.observe(
                    head.object_id,
                    head.status,
                    false,
                    head.length != 0,
                    data::Gaps::read(&head.properties),
                )?;
                self.subgroup.get_or_insert(head.object_id);
                self.cursor.previous = Some(head.object_id);
                self.cursor.remaining = head.length;
                Ok(Some(head))
            }
            Ok(None) if self.cursor.input.started() => Err(ObjectHeadError::Read {
                source: self.fail(ProtocolError::TruncatedObject),
            }),
            Ok(None) => {
                if let Some(id) = self.cursor.previous {
                    self.observe(
                        id,
                        mystia_wire::stream::ObjectStatus::Normal,
                        true,
                        false,
                        data::Gaps::default(),
                    )?
                }
                self.eof = true;
                drop(self.h.shared.with(|s| s.plane.readers.remove(&self.key)));
                Ok(None)
            }
            Err(InputFailure::Size(source)) => Err(ObjectHeadError::Read {
                source: self.fail(ProtocolError::FieldSize { source }),
            }),
            Err(InputFailure::Wire(source)) if source.scope() == ErrorScope::Track => {
                self.h
                    .change(|s, e| s.malformed(TrackAlias(self.header.track_alias), e));
                Err(ObjectHeadError::Wire { source })
            }
            Err(InputFailure::Wire(source)) => Err(ObjectHeadError::Read {
                source: self.fail(ProtocolError::Wire { source }),
            }),
            Err(InputFailure::Read(source)) => Err(ObjectHeadError::Read { source }),
        }
    }
    /// Drain an abandoned payload and decode one head. None denotes clean FIN.
    pub async fn next(&mut self) -> HeadResult<T, Option<ObjectPayload<&mut Self>>> {
        Option::<ObjectPayload<&mut Self>>::decode_from(self).await
    }
}
/// A decoded head and a bounded payload. Drop to skip the remainder on next read.
#[must_use = "dropping the payload skips its remainder"]
pub struct ObjectPayload<S> {
    /// Absolute ID, status, property index and declared length.
    pub head: ObjectHead,
    io: Host<S>,
}
impl<S> MapIo for ObjectPayload<S> {
    type Io = S;
    type With<U> = ObjectPayload<U>;
    fn map_io<U>(self, f: impl FnOnce(S) -> U) -> Self::With<U> {
        ObjectPayload {
            head: self.head,
            io: Host(f(self.io.0)),
        }
    }
}
impl<'x, 'a, T: Transport, C: Clock, Z: Synchronization>
    DecodeOn<&'x mut &'a mut SubgroupReader<T, C, Z>>
    for Option<ObjectPayload<&'a mut SubgroupReader<T, C, Z>>>
{
    type Error = ObjectHeadError<SharedTransportError<T>>;
    type Decoded = MaybeKeepsIo<Self>;
    type DecodingOn = impl Future<Output = HeadResult<T, Self::Decoded>>;
    fn decode_on(io: &'x mut &'a mut SubgroupReader<T, C, Z>) -> Self::DecodingOn {
        async move {
            let head = io.head().await?;
            Ok(MaybeKeepsIo::new(|io| {
                head.map(|head| ObjectPayload { head, io: Host(io) })
            }))
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> ObjectPayload<&mut SubgroupReader<T, C, Z>> {
    /// Read at most one chunk without crossing the payload boundary.
    pub async fn read_chunk(&mut self, max: NonZeroUsize) -> PayloadResult<T, Option<Bytes>> {
        self.io.0.chunk(max).await
    }
    /// Collect the remaining payload up to an explicit application limit.
    pub async fn collect(
        mut self,
        limit: usize,
    ) -> Result<Bytes, CollectError<SharedTransportError<T>>> {
        if self.io.0.cursor.remaining > limit as u64 {
            return Err(CollectError::PayloadLimit { limit });
        }
        let mut out = Vec::new();
        while let Some(chunk) = self
            .read_chunk(NonZeroUsize::MAX)
            .await
            .map_err(|source| CollectError::Read { source })?
        {
            out.extend_from_slice(&chunk)
        }
        Ok(out.into())
    }
}

mod writer;
pub use writer::{ObjectPayloadSink, SubgroupWriter};
