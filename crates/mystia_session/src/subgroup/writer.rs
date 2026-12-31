use super::*;
use data::Position;
// Declared before taking an endpoint. Returning a poll or unwinding drops
// any detached endpoint before allowing a concurrent DONE to pass.
struct Loan<'a, T: Transport, C: Clock, Z: Synchronization> {
    h: &'a SessionHandle<T, C, Z>,
    owner: RequestId,
}
impl<'a, T: Transport, C: Clock, Z: Synchronization> Loan<'a, T, C, Z> {
    fn acquire(h: &'a SessionHandle<T, C, Z>, owner: RequestId) -> SessionResult<T, Z, Self> {
        h.shared.with(|s| {
            s.open()?;
            let r = s
                .records
                .get_mut(&owner)
                .ok_or(SessionError::RequestEnded)?;
            r.in_flight = r.in_flight.checked_add(1).ok_or(SessionError::Exhausted)?;
            Ok(Self { h, owner })
        })
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for Loan<'_, T, C, Z> {
    fn drop(&mut self) {
        self.h.change(|s, e| {
            if let Some(r) = s.records.get_mut(&self.owner) {
                r.in_flight -= 1;
                if r.in_flight == 0 && r.phase == Phase::Finishing {
                    s.kick(e)
                }
            }
        })
    }
}
/// Revocable sending end. An unfinished writer resets the stream on drop.
pub struct SubgroupWriter<T: Transport, C: Clock, Z: Synchronization> {
    pub(super) h: SessionHandle<T, C, Z>,
    pub(super) key: SlotId,
    terminal: Terminal<Z, Diagnostic<T, Z>>,
    cursor: Cursor,
    pub(super) view: DirectAccess<StreamView>,
    pub(super) header: SubgroupHeader,
    sender: Limits,
    owner: RequestId,
    complete: bool,
    subgroup: Option<u64>,
}
impl<T: Transport, C: Clock, Z: Synchronization> Request<T, C, Z> {
    /// Open one subgroup for this publication. The alias must match this request.
    /// Revocation while waiting for credit returns [`SessionError::PublicationEnded`].
    /// A temporary pause returns [`SessionError::NotPublishing`].
    pub async fn open_subgroup(
        &self,
        header: SubgroupHeader,
    ) -> SessionResult<T, Z, SubgroupWriter<T, C, Z>> {
        let explicit = match header.subgroup_id {
            SubgroupId::Zero => Some(0),
            SubgroupId::Explicit(n) => Some(n),
            SubgroupId::FirstObject => None,
        };
        let check = |s: &mut State<T, C, Z>| {
            s.open()?;
            let r = s
                .records
                .get(&self.id)
                .filter(|r| r.generation == self.generation)
                .ok_or(SessionError::RequestEnded)?;
            if !r.publishing() || r.alias != Some(TrackAlias(header.track_alias)) {
                return Err(SessionError::NotPublishing);
            }
            let sender = if header.first_object {
                r.sender
            } else {
                explicit
                    .and_then(|n| s.subgroup_overrides(self.id, header.group_id, n))
                    .ok_or(SessionError::FirstObject)?
                    .resolve(r.sender)
            };
            Ok((sender, header.priority.unwrap_or(r.priority)))
        };
        let unique = |s: &State<T, C, Z>| {
            if explicit.is_some_and(|n| {
                s.records[&self.id]
                    .completed
                    .contains(&(header.group_id, n))
            }) {
                return Err(SessionError::DuplicateSubgroup);
            }
            if explicit.is_some()
                && s.plane.writers.values().any(|v| {
                    v.owner == self.id && v.group == header.group_id && v.subgroup == explicit
                })
            {
                return Err(SessionError::DuplicateSubgroup);
            }
            Ok(())
        };
        self.h.shared.with(|s| {
            check(s)?;
            unique(s)
        })?;
        let mut opening = pin!(self.h.io.open_unidirectional());
        let mut revoked = pin!(self.h.wait_for(Interest::Revoke(self.id), |s| {
            // Let wait_for report session shutdown even after it removes all records.
            s.open().ok()?;
            match s
                .records
                .get(&self.id)
                .filter(|r| r.generation == self.generation)
            {
                Some(r) if r.publishing() => None,
                Some(r) if r.live() && r.paused => Some(SessionError::NotPublishing),
                _ => Some(SessionError::PublicationEnded),
            }
        }));
        let (opening_loan, opened) = poll_fn(|cx| {
            if let Poll::Ready(result) = revoked.as_mut().poll(cx) {
                return Poll::Ready(Err(result?));
            }
            let loan = Loan::acquire(&self.h, self.id)?;
            self.h.shared.with(check)?;
            opening.as_mut().poll(cx).map(|v| {
                v.map(|tx| (loan, tx))
                    .map_err(|source| self.h.open_failure(source))
            })
        })
        .await?;
        let mut tx = Some(opened);
        let registered = self.h.change(|s, e| {
            if let Some(r) = s.records.get_mut(&self.id) {
                r.streams.opened()
            }
            let (sender, priority) = check(s)?;
            unique(s)?;
            let p = &mut s.plane;
            if p.writers.len() >= s.cfg.streams {
                let (&id, old) = p
                    .writers
                    .iter()
                    .max_by_key(|(_, w)| w.slot.priority)
                    .unwrap();
                if old.slot.priority < priority {
                    return Err(SessionError::StreamLimit);
                }
                p.reset(id, StreamCode::EXCESSIVE_LOAD, e);
            }
            let key = p.allocate()?;
            let slot = Slot::new(
                tx.take().expect("single transfer of newly opened writer"),
                priority,
            );
            let terminal = slot.terminal.clone();
            p.writers.insert(
                key,
                Writer {
                    slot,
                    owner: self.id,
                    position: Position::Idle,
                    expires: None,
                    group: header.group_id,
                    subgroup: explicit,
                    stage: data::WriteStage::Open,
                },
            );
            Ok((key, terminal, sender))
        });
        if let Some(mut orphan) = tx {
            self.h
                .reset_result(orphan.reset(signal(StreamCode::CANCELLED)));
            self.h.shared.with(|s| {
                if let Some(r) = s.records.get_mut(&self.id) {
                    r.streams = request::StreamCount::Unknown
                }
            });
        }
        let (key, terminal, sender) = registered?;
        drop(opening_loan);
        let mut w = SubgroupWriter {
            h: self.h.clone(),
            key,
            terminal,
            cursor: Cursor::default(),
            view: DirectAccess(StreamView { header }),
            header,
            sender,
            owner: self.id,
            complete: false,
            subgroup: explicit,
        };
        w.raw(Bytes::from(header.encode())).await?;
        Ok(w)
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for SubgroupWriter<T, C, Z> {
    fn drop(&mut self) {
        if !self.complete {
            self.h
                .change(|s, e| s.plane.reset(self.key, StreamCode::CANCELLED, e))
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SubgroupWriter<T, C, Z> {
    fn write<B: Buf + ?Sized>(
        &mut self,
        cx: &mut Context<'_>,
        bytes: &mut B,
    ) -> Poll<SessionResult<T, Z, Option<WriteSegment<()>>>> {
        let (target, relay) = data::Registration::pair(cx);
        let mut fresh = Some(target);
        let cx = &mut Context::from_waker(&relay);
        let now = self.h.clock.now();
        let _loan = Loan::acquire(&self.h, self.owner)
            .map_err(|err| self.terminal.0.with(|t| t.clone()).unwrap_or(err))?;
        let (mut tx, reservation) = self.h.change(|s, e| {
            s.open()?;
            let w = s
                .plane
                .writers
                .get(&self.key)
                .ok_or_else(|| ended(&self.terminal))?;
            if w.expires.is_some_and(|at| at <= now)
                || !s.records.get(&self.owner).is_some_and(Record::publishing)
            {
                let code = if w.expires.is_some_and(|at| at <= now) {
                    StreamCode::DELIVERY_TIMEOUT
                } else {
                    StreamCode::CANCELLED
                };
                s.plane.reset(self.key, code, e);
                return Err(SessionError::Stream { code });
            }
            let reservation = match w.position {
                Position::Excluded => return Err(SessionError::OutsideRange),
                Position::Start(o) | Position::Prefix(o)
                    if !s.records[&self.owner].allows(w.group, o.location.object) =>
                {
                    return Err(SessionError::OutsideRange);
                }
                Position::Start(o) => Some((o, s.reserve_object(self.owner, o)?)),
                _ => None,
            };
            let w = s.plane.writers.get_mut(&self.key).unwrap();
            e.retired_io
                .extend(core::mem::replace(&mut w.slot.waiter, fresh.take()));
            Ok((
                w.slot.io.take().ok_or_else(|| ended(&self.terminal))?,
                reservation,
            ))
        })?;
        let mut poison = Poison::new(&self.h);
        let result = Pin::new(&mut tx).poll_write(cx, bytes, &()).map(|r| {
            r.map(|v| {
                v.map(|seg| WriteSegment {
                    count: seg.count,
                    report: (),
                })
            })
            .map_err(|err| self.h.write_failure(err))
        });
        let mut io = Some(tx);
        let progress = matches!(result, Poll::Ready(Ok(Some(_))));
        self.h.change(|s, e| {
            if let Some((o, reservation)) = reservation {
                s.settle_io(reservation, progress, e);
                if progress && let Some(w) = s.plane.writers.get_mut(&self.key) {
                    if matches!(w.position, Position::Excluded) {
                        s.plane.reset(self.key, StreamCode::CANCELLED, e)
                    } else {
                        w.position = Position::Prefix(o)
                    }
                }
            }
            if let Some(w) = s.plane.writers.get_mut(&self.key) {
                w.slot.io = io.take();
                if result.is_ready() {
                    e.retired_io.extend(w.slot.waiter.take())
                }
            }
        });
        poison.disarm();
        if let Some(mut tx) = io {
            self.h.reset_result(tx.reset(reset_code(&self.terminal)));
            if !matches!(result, Poll::Ready(Ok(Some(_)))) {
                return Poll::Ready(Err(ended(&self.terminal)));
            }
        }
        result
    }
    async fn raw(&mut self, mut b: Bytes) -> SessionResult<T, Z, ()> {
        let _wait = Registration::new(&self.h, self.key, true);
        while !b.is_empty() {
            poll_fn(|cx| self.write(cx, &mut b))
                .await?
                .ok_or(SessionError::WriterEnded)?;
        }
        Ok(())
    }
    fn clear(&self) {
        self.h.shared.with(|s| {
            if let Some(w) = s.plane.writers.get_mut(&self.key) {
                w.expires = None;
                w.position = Position::Idle;
            }
        })
    }
    fn ensure_writable(&self) -> SessionResult<T, Z, ()> {
        if self.complete {
            return Err(SessionError::WriterEnded);
        }
        if let Some(err) = self.terminal.0.with(|t| t.clone()) {
            return Err(err);
        }
        if self.cursor.remaining != 0 {
            return Err(SessionError::PayloadLength);
        }
        Ok(())
    }
    fn abandon_payload(&mut self) {
        if self.cursor.remaining != 0 {
            self.h.change(|s, e| {
                s.plane.reset(self.key, StreamCode::CANCELLED, e);
                s.kick(e);
            });
        }
    }
    /// Submit a complete head and begin its delivery clock immediately.
    /// Dropping the returned sink with bytes outstanding resets this subgroup.
    pub fn begin(
        &mut self,
        head: ObjectHead,
    ) -> impl Future<Output = SessionResult<T, Z, ObjectPayloadSink<&mut Self>>> {
        let at = self.h.clock.now();
        async move {
            let host = Begin(head, at).encode_into(self).await?;
            Ok(ObjectPayloadSink(host, |io| io.abandon_payload()))
        }
    }
    /// Send a complete object from any contiguous or segmented byte buffer.
    /// Cancelling after any header progress resets an unfinished object stream.
    pub fn object(
        &mut self,
        head: ObjectHead,
        mut payload: impl Buf,
    ) -> impl Future<Output = SessionResult<T, Z, ()>> {
        let length = head.length;
        let start = self.begin(head);
        async move {
            if length != payload.remaining() as u64 {
                return Err(SessionError::PayloadLength);
            }
            let mut sink = start.await?;
            let _wait = Registration::new(&sink.0.0.h, sink.0.0.key, true);
            while payload.has_remaining() {
                poll_fn(|cx| Pin::new(&mut sink).poll_write(cx, &mut payload, &()))
                    .await?
                    .ok_or(SessionError::WriterEnded)?;
            }
            Ok(())
        }
    }
    /// Submit FIN and transfer ACK observation and timeout enforcement to the driver.
    /// A busy track leaves the writer open for retry. After success the
    /// writer is closed and the driver owns the endpoint.
    pub fn finish(&mut self) -> SessionResult<T, Z, ()> {
        self.ensure_writable()?;
        let now = self.h.clock.now();
        let _loan = Loan::acquire(&self.h, self.owner)
            .map_err(|err| self.terminal.0.with(|t| t.clone()).unwrap_or(err))?;
        let (mut tx, ms, reservation, final_object) = self.h.shared.with(|s| {
            s.open()?;
            let w = s
                .plane
                .writers
                .get(&self.key)
                .filter(|w| w.slot.io.is_some())
                .ok_or_else(|| ended(&self.terminal))?;
            let final_object = self.cursor.previous.map(|object| data::Object {
                gaps: data::Gaps::default(),
                location: mystia_wire::params::Location {
                    group: self.header.group_id,
                    object,
                },
                subgroup: self.subgroup,
                priority: w.slot.priority,
                start: data::StreamStart::NotStart,
                status: mystia_wire::stream::ObjectStatus::Normal,
                group_end: self.header.end_of_group,
                fin: true,
            });
            let ms = self
                .sender
                .combine(
                    s.records
                        .get(&self.owner)
                        .ok_or_else(|| ended(&self.terminal))?
                        .receiver,
                )
                .subgroup;
            let reservation = final_object
                .map(|o| s.reserve_object(self.owner, o))
                .transpose()?;
            let w = s.plane.writers.get_mut(&self.key).unwrap();
            Ok::<_, SessionError<Diagnostic<T, Z>>>((
                w.slot
                    .io
                    .take()
                    .expect("endpoint verified under the same lock"),
                ms,
                reservation,
                final_object,
            ))
        })?;
        let mut poison = Poison::new(&self.h);
        let result = tx.finish();
        if let Some(reservation) = reservation {
            self.h
                .change(|s, e| s.settle_io(reservation, result.is_ok(), e))
        }
        poison.disarm();
        if let Err(source) = result {
            let failure = self.h.write_failure(source);
            self.h.reset_result(tx.reset(signal(StreamCode::CANCELLED)));
            self.h
                .change(|s, e| s.plane.reset(self.key, StreamCode::CANCELLED, e));
            self.complete = true;
            return Err(failure);
        }
        let mut io = Some(tx);
        let at = deadline(&self.h.clock, now, ms);
        let result = self.h.change(|s, e| {
            let w = s
                .plane
                .writers
                .get_mut(&self.key)
                .ok_or_else(|| ended(&self.terminal))?;
            w.stage = data::WriteStage::Finished;
            w.expires = at;
            w.slot.io = io.take();
            if let Some(v) = final_object
                && let Some(n) = v.subgroup
                && let Some(r) = s.records.get_mut(&self.owner)
            {
                if r.completed.len() >= s.cfg.track_entries {
                    r.completed.pop_front();
                }
                r.completed.push_back((v.location.group, n));
            }
            self.complete = true;
            s.kick(e);
            Ok(())
        });
        if let Some(mut tx) = io {
            self.h.reset_result(tx.reset(reset_code(&self.terminal)));
        }
        result
    }
}
struct HeadWrite<T: Transport, C: Clock, Z: Synchronization> {
    h: SessionHandle<T, C, Z>,
    key: SlotId,
    previous: Option<u64>,
    bytes: Bytes,
    initial: usize,
    complete: bool,
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for HeadWrite<T, C, Z> {
    fn drop(&mut self) {
        if self.complete {
            return;
        }
        self.h.change(|s, e| {
            if self.bytes.len() != self.initial {
                s.plane.reset(self.key, StreamCode::CANCELLED, e)
            } else if let Some(w) = s.plane.writers.get_mut(&self.key) {
                w.expires = None;
                w.position = Position::Idle;
                w.subgroup = self.previous;
                e.retired_io.extend(w.slot.waiter.take());
            }
            s.kick(e);
        })
    }
}
struct Begin<I>(ObjectHead, I);
impl<'x, 'a, T: Transport, C: Clock, Z: Synchronization>
    EncodeOn<&'x mut &'a mut SubgroupWriter<T, C, Z>> for Begin<C::Instant>
{
    type Output = Host<&'a mut SubgroupWriter<T, C, Z>>;
    type Error = SessionError<Diagnostic<T, Z>>;
    type Encoded = MaybeKeepsIo<Self::Output>;
    type EncodingOn = impl Future<Output = SessionResult<T, Z, Self::Encoded>>;
    fn encode_on(self, io: &'x mut &'a mut SubgroupWriter<T, C, Z>) -> Self::EncodingOn {
        async move {
            io.ensure_writable()?;
            let Begin(head, at) = self;
            let c = &io.cursor;
            let encoded = head.encode_with_property_size(io.header.properties, c.previous)?;
            let bytes = encoded.value;
            // §5.2 shares only explicit first-object properties across subscriptions.
            let overrides = if c.previous.is_none() && io.header.first_object {
                io.h.shared
                    .with(|s| {
                        s.subgroup_overrides(
                            io.owner,
                            io.header.group_id,
                            io.subgroup.unwrap_or(head.object_id),
                        )
                    })
                    .unwrap_or_else(|| data::TimeoutOverrides::read(&head.properties))
            } else {
                data::TimeoutOverrides::default()
            };
            let sender = overrides.resolve(io.sender);
            let receiver =
                io.h.shared
                    .with(|s| s.records.get(&io.owner).map(|r| r.receiver))
                    .ok_or_else(|| ended(&io.terminal))?;
            let expires = deadline(&io.h.clock, at, sender.combine(receiver).object);
            let group = io.header.group_id;
            let subgroup = io.subgroup.or(Some(head.object_id));
            let first = c.previous.is_none();
            io.h.change(|s, e| {
                s.open()?;
                s.cfg.check_property_size(encoded.property_size)?;
                let w = s
                    .plane
                    .writers
                    .get(&io.key)
                    .ok_or_else(|| ended(&io.terminal))?;
                let r = s.records.get(&io.owner).ok_or(SessionError::RequestEnded)?;
                if first && subgroup.is_some_and(|n| r.completed.contains(&(group, n))) {
                    return Err(SessionError::DuplicateSubgroup);
                }
                if !r.allows(group, head.object_id) {
                    return Err(SessionError::OutsideRange);
                }
                if s.plane.writers.iter().any(|(&key, w)| {
                    key != io.key
                        && w.owner == io.owner
                        && w.group == group
                        && w.subgroup == subgroup
                }) {
                    return Err(SessionError::DuplicateSubgroup);
                }
                let object = data::Object {
                    gaps: data::Gaps::read(&head.properties),
                    location: mystia_wire::params::Location {
                        group,
                        object: head.object_id,
                    },
                    subgroup,
                    priority: w.slot.priority,
                    start: data::StreamStart::from_header(first, io.header.first_object, overrides),
                    status: head.status,
                    group_end: false,
                    fin: false,
                };
                s.facts(io.owner, object, false)?;
                let w = s.plane.writers.get_mut(&io.key).unwrap();
                w.expires = expires;
                w.position = Position::Start(object);
                w.subgroup = subgroup;
                s.kick(e);
                Ok(())
            })?;
            let mut guard = HeadWrite {
                h: io.h.clone(),
                key: io.key,
                previous: io.subgroup,
                initial: bytes.len(),
                bytes: Bytes::from(bytes),
                complete: false,
            };
            while !guard.bytes.is_empty() {
                poll_fn(|cx| io.write(cx, &mut guard.bytes))
                    .await?
                    .ok_or(SessionError::WriterEnded)?;
            }
            guard.complete = true;
            io.sender = sender;
            io.subgroup = subgroup;
            io.cursor.previous = Some(head.object_id);
            io.cursor.remaining = head.length;
            if head.length == 0 {
                io.clear()
            }
            Ok(MaybeKeepsIo::new(Host))
        }
    }
}
// Only the staged codec can replace the IO. Once attached, the sink owns
// cancellation for the entire payload, independently of individual writes.
impl<S> MapIo for Host<S> {
    type Io = S;
    type With<U> = Host<U>;
    fn map_io<U>(self, f: impl FnOnce(S) -> U) -> Self::With<U> {
        Host(f(self.0))
    }
}
/// Bounded streaming sink supporting nitori_io writes and codec payloads.
/// Dropping an incomplete sink resets the physical subgroup. Cancelling a
/// single write while retaining the sink leaves the remaining payload writable.
pub struct ObjectPayloadSink<S>(pub(super) Host<S>, fn(&mut S));
impl<S> Drop for ObjectPayloadSink<S> {
    fn drop(&mut self) {
        (self.1)(&mut self.0.0);
    }
}

impl<T: Transport, C: Clock, Z: Synchronization> Write<()> for Host<&mut SubgroupWriter<T, C, Z>> {
    type Error = SessionError<Diagnostic<T, Z>>;
    type Report = ();
    fn poll_write<'v, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        src: &mut B,
        _: &(),
    ) -> Poll<nitori_io::WriteResult<Self, ()>>
    where
        Self: 'v,
    {
        let io = &mut *host.get_pin_mut().get_mut().0;
        if src.remaining() as u64 > io.cursor.remaining {
            return Poll::Ready(Err(SessionError::PayloadLength));
        }
        let before = src.remaining();
        let result = io.write(cx, src);
        io.cursor.remaining -= (before - src.remaining()) as u64;
        if io.cursor.remaining == 0 {
            io.clear()
        }
        result
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> ObjectPayloadSink<&mut SubgroupWriter<T, C, Z>> {
    /// Poll a raw write. The caller owns the polling lifetime. Use
    /// write() or the codec executor for operation-scoped cancellation.
    pub fn poll_write<B: Buf + ?Sized>(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &mut B,
        options: &(),
    ) -> Poll<SessionResult<T, Z, Option<WriteSegment<()>>>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, src, options)
    }
    /// Send one application chunk, respecting the remaining declared length.
    pub async fn write(&mut self, mut bytes: Bytes) -> SessionResult<T, Z, ()> {
        let _wait = Registration::new(&self.0.0.h, self.0.0.key, true);
        while !bytes.is_empty() {
            poll_fn(|cx| Pin::new(&mut *self).poll_write(cx, &mut bytes, &()))
                .await?
                .ok_or(SessionError::WriterEnded)?;
        }
        Ok(())
    }
}
