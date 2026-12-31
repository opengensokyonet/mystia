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

/// Persistent per-stream framing state, lent only for a single poll.
#[derive(Default)]
struct Cursor {
    previous: Option<u64>,
    remaining: u64,
    input: Input,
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
fn reset_code<T: Transport, Z: Synchronization>(t: &Terminal<Z, Diagnostic<T, Z>>) -> u32 {
    match ended(t) {
        SessionError::Stream { code } => signal(code),
        _ => signal(StreamCode::CANCELLED),
    }
}
fn ended<T: Transport, Z: Synchronization>(
    t: &Terminal<Z, Diagnostic<T, Z>>,
) -> SessionError<Diagnostic<T, Z>> {
    t.0.with(|err| {
        err.clone().unwrap_or(SessionError::Stream {
            code: StreamCode::CANCELLED,
        })
    })
}

/// One physical incoming subgroup with a snapshot of its subscription context.
pub struct SubgroupReader<T: Transport, C: Clock, Z: Synchronization> {
    h: SessionHandle<T, C, Z>,
    key: SlotId,
    terminal: Terminal<Z, Diagnostic<T, Z>>,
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
    pub async fn accept_subgroup(&self) -> SessionResult<T, Z, SubgroupReader<T, C, Z>> {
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
        ) -> Poll<SessionResult<T, Z, V>>,
    ) -> Poll<SessionResult<T, Z, V>> {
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
            .ok_or_else(|| ended(&self.terminal))?;
        let mut poison = Poison::new(&self.h);
        let v = op(&mut rx, &mut self.cursor, cx, &self.h);
        if let Poll::Ready(Err(
            error @ (SessionError::Stream { .. } | SessionError::TransportReset { .. }),
        )) = &v
        {
            // A peer RESET ends the physical stream. Keep the diagnostic on
            // the handle, releasing the borrowed endpoint and waiter outside
            // the session. A revocation during the poll already set its cause.
            let retired = self.h.shared.with(|s| s.plane.readers.remove(&self.key));
            poison.disarm();
            if retired.is_none() {
                return Poll::Ready(Err(ended(&self.terminal)));
            }
            self.terminal.0.with(|t| *t = Some(error.clone()));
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
            self.h
                .stop_result(rx.stop_sending(reset_code(&self.terminal)));
            return Poll::Ready(Err(ended(&self.terminal)));
        }
        v
    }
    fn fail(&self, source: ProtocolError) -> SessionError<Diagnostic<T, Z>> {
        self.h.change(|s, e| s.fail(source.clone(), e));
        SessionError::Protocol { source }
    }
    async fn chunk(&mut self, max: NonZeroUsize) -> SessionResult<T, Z, Option<Bytes>> {
        let _wait = Registration::new(&self.h, self.key, false);
        poll_fn(|cx| self.poll_chunk(cx, max)).await
    }
    fn poll_chunk(
        &mut self,
        cx: &mut Context<'_>,
        max: NonZeroUsize,
    ) -> Poll<SessionResult<T, Z, Option<Bytes>>> {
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
    ) -> SessionResult<T, Z, ()> {
        let a = TrackAlias(self.header.track_alias);
        self.h.change(|s, e| {
            let owner = s
                .records
                .iter()
                .find_map(|(&n, r)| (r.receiving() && r.alias == Some(a)).then_some(n))
                .ok_or(SessionError::RequestEnded)?;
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
            if result == Err(SessionError::MalformedTrack) {
                s.malformed(a, e)
            }
            if result == Err(SessionError::TrackCapacity) {
                s.plane.stop(self.key, StreamCode::EXCESSIVE_LOAD, e)
            }
            result
        })
    }
    async fn head(&mut self) -> SessionResult<T, Z, Option<ObjectHead>> {
        if self.eof {
            return Ok(None);
        }
        while self.cursor.remaining != 0 {
            self.chunk(NonZeroUsize::MAX).await?;
        }
        let limit = self.h.shared.with(|s| s.cfg.property_size);
        let props = self.header.properties;
        let _wait = Registration::new(&self.h, self.key, false);
        let result = poll_fn(|cx| {
            self.borrow(cx, |rx, c, cx, h| {
                c.input.poll(
                    rx,
                    cx,
                    |err| h.read_failure(err),
                    |b| {
                        // One contiguous backing store retains the original
                        // immutable list and all slices indexed within it.
                        let mut prev = c.previous;
                        ObjectHead::decode(&mut Bytes::copy_from_slice(b), props, &mut prev, limit)
                    },
                )
            })
        })
        .await;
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
            Ok(None) if self.cursor.input.started() => {
                Err(self.fail(ProtocolError::TruncatedObject))
            }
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
            Err(SessionError::Wire { source }) if source.scope() == ErrorScope::Track => {
                self.h
                    .change(|s, e| s.malformed(TrackAlias(self.header.track_alias), e));
                Err(SessionError::MalformedTrack)
            }
            Err(SessionError::Wire { source }) => Err(self.fail(ProtocolError::Wire { source })),
            Err(err) => Err(err),
        }
    }
    /// Drain an abandoned payload and decode one head. None denotes clean FIN.
    pub async fn next(&mut self) -> SessionResult<T, Z, Option<ObjectPayload<&mut Self>>> {
        Option::<ObjectPayload<&mut Self>>::decode_from(self).await
    }
}
/// A decoded head and a bounded payload. Drop to skip the remainder on next read.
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
    type Error = SessionError<Diagnostic<T, Z>>;
    type Decoded = MaybeKeepsIo<Self>;
    type DecodingOn = impl Future<Output = SessionResult<T, Z, Self::Decoded>>;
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
    pub async fn read_chunk(&mut self, max: NonZeroUsize) -> SessionResult<T, Z, Option<Bytes>> {
        self.io.0.chunk(max).await
    }
    /// Collect the remaining payload up to an explicit application limit.
    pub async fn collect(mut self, limit: usize) -> SessionResult<T, Z, Bytes> {
        if self.io.0.cursor.remaining > limit as u64 {
            return Err(SessionError::PayloadLimit { limit });
        }
        let mut out = Vec::new();
        while let Some(chunk) = self.read_chunk(NonZeroUsize::MAX).await? {
            out.extend_from_slice(&chunk)
        }
        Ok(out.into())
    }
}

mod writer;
pub use writer::{ObjectPayloadSink, SubgroupWriter};
