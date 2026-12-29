use super::*;
#[derive(PartialEq, Eq)]
enum SendPhase {
    Queued,
    Committing,
    Cancelled,
}
enum Receipt {
    Submitting,
    Waiting,
    Committed(Result<()>),
    Cancelled,
}
struct Out<I, Z: Synchronization> {
    id: SlotId,
    owner: RequestId,
    phase: SendPhase,
    object: Object,
    bytes: Bytes,
    expiry: Option<I>,
    result: Shared<Z, Receipt>,
}
struct In<I> {
    alias: TrackAlias,
    packet: Datagram,
    charge: usize,
    expires: Option<I>,
    unknown: bool,
}
pub(crate) struct Packets<I, Z: Synchronization> {
    out: VecDeque<Out<I, Z>>,
    incoming: VecDeque<In<I>>,
}
impl<I, Z: Synchronization> Default for Packets<I, Z> {
    fn default() -> Self {
        Self {
            out: VecDeque::new(),
            incoming: VecDeque::new(),
        }
    }
}
impl<I, Z: Synchronization> Packets<I, Z> {
    pub fn cancel<T: Transport>(
        &mut self,
        id: RequestId,
        wait: &mut wait::Waiters,
        e: &mut Effects<T, Z>,
    ) {
        self.out.retain_mut(|p| {
            if p.owner != id {
                return true;
            }
            if p.phase != SendPhase::Queued {
                p.phase = SendPhase::Cancelled;
                return true;
            }
            p.result.with(|r| *r = Receipt::Cancelled);
            wait.signal(Interest::Send(p.id), e);
            false
        })
    }
    pub fn shutdown<T: Transport>(&mut self, e: &mut Effects<T, Z>) {
        e.packets.extend(self.incoming.drain(..).map(|p| p.packet));
        self.out.clear();
    }
    pub fn forget<T: Transport>(&mut self, alias: TrackAlias, e: &mut Effects<T, Z>) {
        let mut kept = VecDeque::with_capacity(self.incoming.len());
        while let Some(item) = self.incoming.pop_front() {
            if item.alias == alias {
                e.packets.push(item.packet);
            } else {
                kept.push_back(item);
            }
        }
        self.incoming = kept;
    }
    pub fn ready(&self) -> bool {
        self.incoming.iter().any(|p| !p.unknown)
    }
}
impl<T: Transport, I, Z: Synchronization> Plane<T, I, Z> {
    pub(crate) fn withdraw(&mut self, key: SlotId) {
        self.packets.out.retain_mut(|p| {
            if p.id != key {
                return true;
            }
            if p.phase == SendPhase::Queued {
                return false;
            }
            p.phase = SendPhase::Cancelled;
            true
        })
    }
}
fn property_size(mut b: &[u8]) -> Result<u64> {
    let flags = decode_prefix(&mut b)?;
    if flags & 1 == 0 {
        return Ok(0);
    }
    decode_prefix(&mut b)?;
    decode_prefix(&mut b)?;
    if flags & 4 == 0 {
        decode_prefix(&mut b)?;
    }
    if flags & 8 == 0 {
        b = b.get(1..).ok_or(SessionError::DatagramShape)?
    }
    Ok(decode_prefix(&mut b)?)
}
impl<T: Transport, C: Clock, Z: Synchronization> Request<T, C, Z> {
    /// Submit an object. Dropping the future withdraws a queued packet.
    /// Once a send poll begins its outcome is authoritative.
    pub fn send_datagram(&self, d: Datagram) -> impl Future<Output = Result<()>> {
        let started = self.h.clock.now();
        self.submit(d, started)
    }
    async fn submit(&self, d: Datagram, started: C::Instant) -> Result<()> {
        let Datagram::Object {
            track_alias,
            group_id,
            object_id,
            properties: Ok(props),
            ..
        } = &d
        else {
            return Err(SessionError::DatagramShape);
        };
        let bytes = Bytes::from(d.encode()?);
        let timeout = self
            .h
            .shared
            .with(|s| {
                let r = s.records.get(&self.id)?;
                let mut limits = r.sender;
                limits.properties(props);
                let l = limits.combine(r.receiver);
                Some(smaller(l.object, l.subgroup))
            })
            .ok_or(SessionError::Closed)?;
        let expiry = deadline(&self.h.clock, started, timeout);
        let result = Z::share(Receipt::Waiting);
        let mut ticket = wait::Ticket {
            h: &self.h,
            key: Interest::Opening,
            id: None,
            consumed: false,
        };
        let props_size = property_size(&bytes)?;
        poll_fn(|cx| {
            let mut fresh = Some(cx.waker().clone());
            self.h.change(|s, e| {
                if let Some(v) = result.with(|r| match r {
                    Receipt::Committed(v) => Some(v.clone()),
                    Receipt::Cancelled => Some(Err(SessionError::Closed)),
                    Receipt::Waiting | Receipt::Submitting => None,
                }) {
                    ticket.consumed = true;
                    return Poll::Ready(v);
                }
                if !result.with(|v| matches!(v, Receipt::Submitting)) {
                    s.open()?;
                }
                if ticket.id.is_none() {
                    let r = s
                        .records
                        .get(&self.id)
                        .filter(|r| r.generation == self.generation)
                        .ok_or(SessionError::Closed)?;
                    if !r.publishing() {
                        return Poll::Ready(Err(SessionError::NotPublishing));
                    }
                    if r.alias != Some(TrackAlias(*track_alias)) {
                        return Poll::Ready(Err(SessionError::AliasMismatch));
                    }
                    if !r.allows(*group_id, *object_id) {
                        return Poll::Ready(Err(SessionError::OutsideRange));
                    }
                    if props_size > s.cfg.property_size {
                        return Poll::Ready(Err(SessionError::PropertyLimit {
                            limit: s.cfg.property_size,
                        }));
                    }
                    s.facts(self.id, Object::packet(&d).unwrap(), false)?;
                    let q = &s.plane.packets.out;
                    if q.len() >= s.cfg.datagrams {
                        return Poll::Ready(Err(SessionError::DatagramLimit));
                    }
                    let fixed = core::mem::size_of::<Out<C::Instant, Z>>();
                    if q.iter()
                        .map(|p| p.bytes.len())
                        .chain(core::iter::once(bytes.len()))
                        .try_fold(0usize, |a, n| a.checked_add(n)?.checked_add(fixed))
                        .is_none_or(|n| n > s.cfg.datagram_bytes)
                    {
                        return Poll::Ready(Err(SessionError::DatagramBytes));
                    }
                    let id = SlotId(s.plane.next);
                    let next = id.0.checked_add(1).ok_or(SessionError::Exhausted)?;
                    ticket.key = Interest::Send(id);
                    s.wait
                        .register(&mut ticket.id, ticket.key, &mut fresh, s.cfg.waiters, e)?;
                    s.plane.next = next;
                    s.plane.packets.out.push_back(Out {
                        id,
                        owner: self.id,
                        phase: SendPhase::Queued,
                        object: Object::packet(&d).unwrap(),
                        bytes: bytes.clone(),
                        expiry,
                        result: result.clone(),
                    });
                    s.kick(e)
                } else {
                    s.wait
                        .register(&mut ticket.id, ticket.key, &mut fresh, s.cfg.waiters, e)?;
                }
                Poll::Pending
            })
        })
        .await
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    /// Receive a validated object datagram on a known alias.
    pub async fn receive_datagram(&self) -> Result<Datagram> {
        self.wait_for(Interest::Packet, |s| {
            let q = &mut s.plane.packets.incoming;
            let i = q.iter().position(|p| !p.unknown)?;
            q.remove(i).map(|p| p.packet)
        })
        .await
    }
}
impl<T: Transport, C: Clock> Data<T, C> {
    pub(super) fn packets<Z: Synchronization>(
        &mut self,
        h: &SessionHandle<T, C, Z>,
        cx: &mut Context<'_>,
        next: &mut Option<C::Instant>,
    ) -> core::result::Result<(), Code> {
        let now = h.clock.now();
        h.change(|s, e| {
            s.plane.packets.out.retain(|p| {
                if due(p.expiry, now, next) {
                    p.result.with(|r| {
                        *r = Receipt::Committed(Err(SessionError::Stream {
                            code: StreamCode::DELIVERY_TIMEOUT,
                        }))
                    });
                    s.wait.signal(Interest::Send(p.id), e);
                    false
                } else {
                    true
                }
            });
            let mut incoming = core::mem::take(&mut s.plane.packets.incoming);
            while let Some(mut p) = incoming.pop_front() {
                if due(p.expires, now, next) {
                    e.packets.push(p.packet);
                    continue;
                }
                if p.unknown
                    && s.records
                        .values()
                        .any(|r| r.receiving() && r.alias == Some(p.alias))
                {
                    if !s.observe_packet(&p.packet, e) {
                        e.packets.push(p.packet);
                        continue;
                    }
                    p.expires = None;
                    p.unknown = false;
                    s.wait.signal(Interest::Packet, e);
                }
                s.plane.packets.incoming.push_back(p)
            }
        });
        let rx = Pin::new(&mut self.rx).view();
        if let Poll::Ready(result) =
            <T::Datagrams as Receiver>::Family::poll_receive_item(pin!(rx), cx)
        {
            let item = result
                .map_err(|source| {
                    h.report(TransportError::Datagram(source));
                    Code::INTERNAL_ERROR
                })?
                .ok_or(Code::INTERNAL_ERROR)?;
            cx.waker().wake_by_ref();
            let size = item.value.len();
            let props_len = property_size(&item.value);
            let packet = Datagram::decode(item.value).map_err(violation)?;
            if let Datagram::Object {
                track_alias: alias,
                ref properties,
                ..
            } = packet
            {
                let alias = TrackAlias(alias);
                let expires = h.after(h.shared.with(|s| s.cfg.alias_timeout));
                let malformed = properties.is_err();
                h.change(|s, e| {
                    if malformed {
                        s.malformed(alias, e);
                        return;
                    }
                    let known = s
                        .records
                        .values()
                        .any(|r| r.receiving() && r.alias == Some(alias));
                    if known && !s.observe_packet(&packet, e) {
                        return;
                    }
                    let Ok(prop) = props_len else { return };
                    if prop > s.cfg.property_size {
                        return;
                    }
                    let Some(charge) = properties
                        .as_ref()
                        .ok()
                        .and_then(PropertyIndex::index_bytes)
                        .and_then(|n| n.checked_add(size))
                        .and_then(|n| n.checked_add(core::mem::size_of::<In<C::Instant>>()))
                    else {
                        return;
                    };
                    let q = &mut s.plane.packets.incoming;
                    if q.iter()
                        .try_fold(charge, |a, p| a.checked_add(p.charge))
                        .is_none_or(|n| n > s.cfg.datagram_bytes)
                    {
                        return;
                    }
                    if q.len() >= s.cfg.datagrams
                        || !known
                            && (s.plane.rejected.iter().any(|v| v.0 == alias)
                                || q.iter().filter(|p| p.unknown).count() >= s.cfg.unknown)
                    {
                        return;
                    }
                    let expires = if known { None } else { expires };
                    q.push_back(In {
                        alias,
                        packet: packet.clone(),
                        charge,
                        expires,
                        unknown: !known,
                    });
                    if known {
                        s.wait.signal(Interest::Packet, e)
                    }
                });
            }
        }
        let now = h.clock.now();
        let send = h.change(|s, e| {
            s.open().ok()?;
            let p = s.plane.packets.out.front_mut()?;
            let owner = p.owner;
            if !s.records.get(&owner).is_some_and(|r| {
                r.publishing() && r.allows(p.object.location.group, p.object.location.object)
            }) || due(p.expiry, now, next)
            {
                let error = if due(p.expiry, now, next) {
                    SessionError::Stream {
                        code: StreamCode::DELIVERY_TIMEOUT,
                    }
                } else {
                    SessionError::NotPublishing
                };
                p.result.with(|v| *v = Receipt::Committed(Err(error)));
                s.wait.signal(Interest::Send(p.id), e);
                s.plane.packets.out.pop_front();
                s.kick(e);
                return None;
            }
            let Some(count) = s.records.get(&owner)?.in_flight.checked_add(1) else {
                p.result
                    .with(|v| *v = Receipt::Committed(Err(SessionError::Exhausted)));
                s.wait.signal(Interest::Send(p.id), e);
                s.plane.packets.out.pop_front();
                s.kick(e);
                return None;
            };
            let object = p.object;
            let reservation = match s.reserve_object(owner, object) {
                Ok(v) => v,
                Err(error) => {
                    let p = s.plane.packets.out.pop_front()?;
                    p.result.with(|v| *v = Receipt::Committed(Err(error)));
                    s.wait.signal(Interest::Send(p.id), e);
                    s.kick(e);
                    return None;
                }
            };
            let p = s.plane.packets.out.front_mut()?;
            let r = s.records.get_mut(&owner)?;
            r.in_flight = count;
            p.phase = SendPhase::Committing;
            p.result.with(|v| *v = Receipt::Submitting);
            Some((p.id, p.bytes.clone(), owner, reservation))
        });
        if let Some((id, bytes, owner, reservation)) = send {
            let size = bytes.len();
            let mut slot = Some(Value {
                value: bytes,
                metadata: &(),
            });
            let tx = Pin::new(&mut self.tx).view();
            let outcome =
                match <T::Datagrams as Receiver>::Family::poll_send_item(pin!(tx), cx, &mut slot) {
                    Poll::Pending => None,
                    Poll::Ready(Ok(Some(_))) => Some(Ok(())),
                    Poll::Ready(Ok(None)) => Some(Err(SessionError::Closed)),
                    Poll::Ready(Err(source)) => {
                        let kind = T::classify_datagram_error(&source);
                        let failure = h.bind(TransportError::Datagram(source));
                        Some(Err(SessionError::DatagramSend {
                            kind,
                            size,
                            failure,
                        }))
                    }
                };
            // A reentrant cancellation can leave the queue as sole owner
            // of the receipt. Keep its diagnostic alive until after unlock.
            let mut retired = None;
            let mut outcome = outcome;
            let more = h.change(|s, e| {
                s.settle_io(reservation, matches!(outcome, Some(Ok(()))), e);
                if let Some(r) = s.records.get_mut(&owner) {
                    r.in_flight -= 1
                }
                let Some(p) = s.plane.packets.out.front_mut().filter(|p| p.id == id) else {
                    return false;
                };
                if outcome.is_none() && p.phase != SendPhase::Cancelled && s.close.is_none() {
                    p.result.with(|v| *v = Receipt::Waiting);
                    p.phase = SendPhase::Queued;
                    return false;
                }
                let p = s.plane.packets.out.pop_front().unwrap();
                p.result.with(|r| {
                    *r = outcome
                        .take()
                        .map_or(Receipt::Cancelled, Receipt::Committed)
                });
                retired = Some(p.result);
                s.wait.signal(Interest::Send(id), e);
                true
            });
            drop(retired);
            if more {
                cx.waker().wake_by_ref()
            }
        }
        Ok(())
    }
}
