use super::*;
use alloc::sync::Arc;
use driver::due;
use mystia_wire::vi64::decode_prefix;
use nitori_call::Receiver;
use nitori_io::{ReceiveItem, SendItem, Value};
mod packet;
mod track;
pub(super) use packet::Packets;
pub(crate) use track::{Facts, Gaps, Object, StagedHistory, StreamStart};

impl Config {
    pub(crate) fn check_property_size(&self, size: u64) -> Result<(), PropertyLimitError> {
        if size > self.property_size {
            return Err(PropertyLimitError {
                limit: self.property_size,
            });
        }
        Ok(())
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct Limits {
    pub object: u64,
    pub subgroup: u64,
}
fn smaller(a: u64, b: u64) -> u64 {
    if a == 0 || b == 0 { a.max(b) } else { a.min(b) }
}
const PUBLISHER_PRIORITY: u64 = 14;
const OBJECT_TIMEOUT: u64 = 2;
const SUBGROUP_TIMEOUT: u64 = 6;
fn value(p: &PropertyIndex, key: u64) -> Option<u64> {
    match p.get(key).next() {
        Some(KeyValue::Integer(_, v)) => Some(*v),
        _ => None,
    }
}
pub(super) fn priority(p: &PropertyIndex) -> u8 {
    value(p, PUBLISHER_PRIORITY).unwrap_or(128) as u8
}
// An explicit zero disables the publisher timeout. Only absence inherits it.
#[derive(Default, Clone, Copy)]
pub(super) struct TimeoutOverrides {
    object: Option<u64>,
    subgroup: Option<u64>,
}
impl TimeoutOverrides {
    pub fn read(p: &PropertyIndex) -> Self {
        Self {
            object: value(p, OBJECT_TIMEOUT),
            subgroup: value(p, SUBGROUP_TIMEOUT),
        }
    }
    pub fn resolve(self, track: Limits) -> Limits {
        Limits {
            object: self.object.unwrap_or(track.object),
            subgroup: self.subgroup.unwrap_or(track.subgroup),
        }
    }
}
impl Limits {
    pub fn properties(&mut self, p: &PropertyIndex) {
        *self = TimeoutOverrides::read(p).resolve(*self);
    }
    pub fn update(&mut self, p: &[Parameter], paused: &mut bool) {
        for v in p {
            match v {
                Parameter::ObjectDeliveryTimeout(n) => self.object = *n,
                Parameter::SubgroupDeliveryTimeout(n) => self.subgroup = *n,
                Parameter::Paused(n) => *paused = *n != 0,
                _ => (),
            }
        }
    }
    pub fn combine(self, b: Self) -> Self {
        Self {
            object: smaller(self.object, b.object),
            subgroup: smaller(self.subgroup, b.subgroup),
        }
    }
    pub fn longest(self) -> u64 {
        self.object.max(self.subgroup)
    }
}
pub(crate) trait TerminalError {
    fn terminated(code: StreamCode) -> Self;
    fn signal(&self) -> Option<StreamCode>;
}
macro_rules! terminal {
    ($name:ident) => {
        impl<F> TerminalError for $name<F> {
            fn terminated(code: StreamCode) -> Self {
                Self::Stream {
                    source: StreamError { code },
                }
            }
            fn signal(&self) -> Option<StreamCode> {
                if let Self::Stream { source } = self {
                    Some(source.code)
                } else {
                    None
                }
            }
        }
    };
}
terminal!(ReadError);
terminal!(WriteError);
pub(super) struct Terminal<Z: Synchronization, F>(pub Shared<Z, Option<F>>);
impl<Z: Synchronization, F> Clone for Terminal<Z, F> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
// The transport can retain its poll waker until the next poll. Only the
// session slot owns the application registration, so dropping a future
// immediately releases it even when no further IO occurs.
pub(super) struct Registration {
    target: Waker,
    notified: core::sync::atomic::AtomicBool,
}
struct Relay(alloc::sync::Weak<Registration>);
impl alloc::task::Wake for Relay {
    fn wake(self: Arc<Self>) {
        if let Some(v) = self.0.upgrade() {
            v.notify()
        }
    }
}
impl Registration {
    pub fn pair(cx: &Context<'_>) -> (Arc<Self>, Waker) {
        let v = Arc::new(Self {
            target: cx.waker().clone(),
            notified: false.into(),
        });
        let w = Waker::from(Arc::new(Relay(Arc::downgrade(&v))));
        (v, w)
    }
    pub fn notify(&self) {
        if !self
            .notified
            .swap(true, core::sync::atomic::Ordering::AcqRel)
        {
            self.target.wake_by_ref()
        }
    }
}
pub(super) struct Slot<S, Z: Synchronization, F> {
    pub io: Option<S>,
    pub terminal: Terminal<Z, F>,
    pub waiter: Option<Arc<Registration>>,
    pub priority: u8,
}
impl<S, Z: Synchronization, F> Slot<S, Z, F> {
    pub fn new(io: S, priority: u8) -> Self {
        Self {
            io: Some(io),
            terminal: Terminal(Z::share(None)),
            waiter: None,
            priority,
        }
    }
    fn end<T: Transport>(self, cause: F, e: &mut Effects<T, Z>) -> Option<S> {
        self.terminal.0.with(|v| *v = Some(cause));
        e.notify_io.extend(self.waiter);
        self.io
    }
}
// A claimed reader may observe a terminal cause while the evicted
// endpoint is checked outside the session borrow. The first observation
// commits the local signal if the transport check has not completed yet.
pub(super) enum ReaderEnd<F> {
    Evicting,
    Final(ReadError<F>),
}
pub(super) type ReaderTerminal<T, Z> = Terminal<Z, ReaderEnd<SharedTransportError<T>>>;

impl<F> ReaderEnd<F> {
    fn finalize(&mut self, observed: &mut Option<ReadError<F>>) {
        if matches!(self, Self::Evicting) {
            *self = Self::Final(
                observed
                    .take()
                    .unwrap_or_else(|| ReadError::terminated(StreamCode::EXCESSIVE_LOAD)),
            );
        }
    }
}
impl<Z: Synchronization, F: Clone> Terminal<Z, ReaderEnd<F>> {
    pub fn settle_eviction(&self, mut observed: Option<ReadError<F>>) {
        // A losing diagnostic must drop after releasing the terminal borrow.
        self.0.with(|end| {
            if let Some(end) = end {
                end.finalize(&mut observed);
            }
        });
    }
    pub fn read_end(&self) -> ReadError<F> {
        self.0.with(|end| {
            let Some(end) = end else {
                return ReadError::terminated(StreamCode::CANCELLED);
            };
            end.finalize(&mut None);
            match end {
                ReaderEnd::Final(error) => error.clone(),
                ReaderEnd::Evicting => unreachable!("eviction finalized under the same borrow"),
            }
        })
    }
}
pub(super) struct Reader<T: Transport, I, Z: Synchronization> {
    pub slot: Slot<T::Receive, Z, ReaderEnd<SharedTransportError<T>>>,
    pub header: SubgroupHeader,
    pub subgroup: Option<u64>,
    pub active: Option<mystia_wire::params::Location>,
    pub claimed: bool,
    pub expires: Option<I>,
    pub unknown: bool,
}
#[derive(Clone, Copy)]
pub(super) enum Position {
    Idle,
    Start(Object),
    Prefix(Object),
    Excluded,
}
pub(super) struct Writer<T: Transport, I, Z: Synchronization> {
    pub slot: Slot<T::Send, Z, WriteError<SharedTransportError<T>>>,
    pub owner: RequestId,
    pub position: Position,
    pub expires: Option<I>,
    pub group: u64,
    pub subgroup: Option<u64>,
    pub stage: WriteStage<T, Z>,
}
pub(super) enum WriteStage<T: Transport, Z: Synchronization> {
    Open,
    Finished,
    Polling,
    Waiting(PendingAck<T, Z>),
}
pub(super) struct Plane<T: Transport, I, Z: Synchronization> {
    next: u64,
    pub readers: BTreeMap<SlotId, Reader<T, I, Z>>,
    pub writers: BTreeMap<SlotId, Writer<T, I, Z>>,
    rejected: VecDeque<(TrackAlias, Option<I>)>,
    packets: Packets<I, Z, SharedTransportError<T>>,
}
impl<T: Transport, I, Z: Synchronization> Default for Plane<T, I, Z> {
    fn default() -> Self {
        Self {
            next: 0,
            readers: BTreeMap::new(),
            writers: BTreeMap::new(),
            rejected: VecDeque::new(),
            packets: Packets::default(),
        }
    }
}
impl<T: Transport, I, Z: Synchronization> Plane<T, I, Z> {
    pub fn allocate(&mut self) -> Result<SlotId, ExhaustedError> {
        let id = self.next;
        self.next = id.checked_add(1).ok_or(ExhaustedError)?;
        Ok(SlotId(id))
    }
    pub fn stop(&mut self, id: SlotId, c: StreamCode, e: &mut Effects<T, Z>) {
        if let Some(r) = self.readers.remove(&id)
            && let Some(rx) = r.slot.end(ReaderEnd::Final(ReadError::terminated(c)), e)
        {
            e.stop(rx, c);
        }
    }
    fn evict(&mut self, id: SlotId, e: &mut Effects<T, Z>) {
        let Some(r) = self.readers.remove(&id) else {
            return;
        };
        let mut slot = r.slot;
        if r.claimed
            && let Some(rx) = slot.io.take()
        {
            slot.terminal.0.with(|v| *v = Some(ReaderEnd::Evicting));
            e.notify_io.extend(slot.waiter);
            e.evict(rx, slot.terminal);
        } else if let Some(rx) = slot.end(
            ReaderEnd::Final(ReadError::terminated(StreamCode::EXCESSIVE_LOAD)),
            e,
        ) {
            e.stop(rx, StreamCode::EXCESSIVE_LOAD)
        }
    }
    pub fn reset(&mut self, id: SlotId, c: StreamCode, e: &mut Effects<T, Z>) {
        if let Some(w) = self.writers.remove(&id) {
            if let Some(tx) = w.slot.end(WriteError::terminated(c), e) {
                e.reset.push((tx, signal(c)))
            }
            if let WriteStage::Waiting(task) = w.stage {
                e.acks.push(task)
            }
        }
    }
    pub fn shutdown(&mut self, e: &mut Effects<T, Z>) {
        while let Some(&id) = self.readers.keys().next() {
            self.stop(id, StreamCode::SESSION_CLOSED, e)
        }
        while let Some(&id) = self.writers.keys().next() {
            self.reset(id, StreamCode::SESSION_CLOSED, e)
        }
        self.packets.shutdown(e)
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> State<T, C, Z> {
    pub(crate) fn refilter(&mut self, owner: RequestId, e: &mut Effects<T, Z>) {
        let Some(r) = self.records.get(&owner) else {
            return;
        };
        let mut reset = vec![];
        for (&key, w) in &mut self.plane.writers {
            if w.owner != owner {
                continue;
            }
            match w.position {
                Position::Start(o) if !r.allows(w.group, o.location.object) => {
                    w.position = Position::Excluded;
                    w.expires = None;
                    e.notify_io.extend(w.slot.waiter.take())
                }
                Position::Prefix(o) if !r.allows(w.group, o.location.object) => reset.push(key),
                _ => (),
            }
        }
        for key in reset {
            self.plane.reset(key, StreamCode::CANCELLED, e)
        }
    }
    fn delivered(
        &mut self,
        id: SlotId,
        outcome: Delivery<SharedTransportError<T>>,
        e: &mut Effects<T, Z>,
    ) {
        if let Some(w) = self.plane.writers.get(&id) {
            if self.deliveries.len() >= self.cfg.streams {
                e.deliveries.extend(self.deliveries.pop_front());
            }
            self.deliveries.push_back(DeliveryReport {
                request_id: w.owner,
                group: w.group,
                subgroup: w.subgroup,
                outcome,
            });
        }
    }
    pub fn stop_data(&mut self, id: RequestId, c: StreamCode, e: &mut Effects<T, Z>) {
        let alias = self
            .records
            .get(&id)
            .filter(|r| !r.publisher)
            .and_then(|r| r.alias);
        self.detach(id, alias, c, e)
    }
    pub fn detach(
        &mut self,
        id: RequestId,
        alias: Option<TrackAlias>,
        c: StreamCode,
        e: &mut Effects<T, Z>,
    ) {
        let p = &mut self.plane;
        let done = self
            .records
            .get(&id)
            .is_some_and(|r| r.phase == Phase::Finishing);
        let ids: Vec<_> = p
            .writers
            .iter()
            .filter_map(|(&i, w)| {
                (w.owner == id && (!done || matches!(w.stage, WriteStage::Open))).then_some(i)
            })
            .collect();
        for i in ids {
            p.reset(i, c, e)
        }
        p.packets.cancel(id, &mut self.wait, e);
        self.wait.signal(Interest::Revoke(id), e);
        if let Some(a) = alias
            && !self
                .records
                .iter()
                .any(|(&k, r)| k != id && r.receiving() && r.alias == Some(a))
        {
            let ids: Vec<_> = p
                .readers
                .iter()
                .filter_map(|(&i, r)| (r.header.track_alias == a.0).then_some(i))
                .collect();
            for i in ids {
                p.stop(i, c, e)
            }
            p.packets.forget(a, e);
            if self.records.contains_key(&id) && !p.rejected.iter().any(|v| v.0 == a) {
                if p.rejected.len() >= self.cfg.requests {
                    p.rejected.pop_front();
                }
                p.rejected.push_back((a, None));
            }
        }
    }
    fn promote_readers(
        &mut self,
        now: C::Instant,
        next: &mut Option<C::Instant>,
        e: &mut Effects<T, Z>,
    ) {
        let mut expired = vec![];
        for (&id, reader) in self.plane.readers.iter_mut().filter(|(_, r)| r.unknown) {
            if due(reader.expires, now, next) {
                expired.push(id);
                continue;
            }
            if let Some(r) = self
                .records
                .values()
                .find(|r| r.receiving() && r.alias == Some(TrackAlias(reader.header.track_alias)))
            {
                reader.slot.priority = reader.header.priority.unwrap_or(r.priority);
                reader.expires = None;
                reader.unknown = false;
                self.wait.signal(Interest::Subgroup, e)
            }
        }
        for id in expired {
            self.plane.stop(id, StreamCode::CANCELLED, e)
        }
    }
    fn receive(
        &mut self,
        header: SubgroupHeader,
        rx: T::Receive,
        now: C::Instant,
        expires: Option<C::Instant>,
        e: &mut Effects<T, Z>,
    ) {
        // Only live streams compete for admission. Schedule deadlines after
        // the last admission, when the set of surviving readers is known.
        self.promote_readers(now, &mut None, e);
        let alias = TrackAlias(header.track_alias);
        let known = self
            .records
            .values()
            .find(|r| r.receiving() && r.alias == Some(alias));
        let priority = header
            .priority
            .unwrap_or_else(|| known.map_or(128, |r| r.priority));
        let p = &mut self.plane;
        if known.is_none() && (p.rejected.iter().any(|v| v.0 == alias) || self.cfg.unknown == 0) {
            e.stop(rx, StreamCode::CANCELLED);
            return;
        }
        let over_unknown =
            known.is_none() && p.readers.values().filter(|r| r.unknown).count() >= self.cfg.unknown;
        if over_unknown || p.readers.len() >= self.cfg.streams {
            let lowest = p
                .readers
                .iter()
                .filter(|(_, r)| !over_unknown || r.unknown)
                .max_by_key(|(_, r)| r.slot.priority);
            if let Some((&id, r)) = lowest
                && r.slot.priority >= priority
            {
                p.evict(id, e)
            } else {
                e.stop(rx, StreamCode::EXCESSIVE_LOAD);
                return;
            }
        }
        let Ok(id) = p.allocate() else {
            e.stop(rx, StreamCode::EXCESSIVE_LOAD);
            return;
        };
        p.readers.insert(
            id,
            Reader {
                subgroup: None,
                header,
                slot: Slot::new(rx, priority),
                active: None,
                claimed: false,
                unknown: known.is_none(),
                expires: if known.is_some() { None } else { expires },
            },
        );
        if known.is_some() {
            self.wait.signal(Interest::Subgroup, e)
        }
    }
    pub fn malformed(&mut self, alias: TrackAlias, e: &mut Effects<T, Z>) {
        let Some(track) = self
            .records
            .values()
            .find(|r| r.receiving() && r.alias == Some(alias))
            .and_then(|r| r.track.clone())
        else {
            return;
        };
        self.malformed_track(&Some(track), e)
    }
    pub fn malformed_track(&mut self, track: &Option<Track>, e: &mut Effects<T, Z>) {
        // Section 12.1 applies to the track, even if the publisher assigned
        // different physical aliases to concurrent subscriptions.
        let ids: Vec<_> = self
            .records
            .iter()
            .filter_map(|(&id, r)| {
                (!r.publisher
                    && r.track.is_some()
                    && &r.track == track
                    && !matches!(r.phase, Phase::Cancel(_)))
                .then_some(id)
            })
            .collect();
        for id in ids {
            if self.records[&id].retained() {
                self.remove(id, Some(StreamCode::MALFORMED_TRACK), e)
            } else {
                self.records.get_mut(&id).unwrap().phase =
                    Phase::Cancel(StreamCode::MALFORMED_TRACK);
                self.stop_data(id, StreamCode::MALFORMED_TRACK, e);
            }
        }
        self.kick(e)
    }
}
trait AcceptTask<T: Transport> {
    type Future: Future<Output = core::result::Result<T::Receive, T::Error>>;
    fn start(io: T) -> Self::Future;
}
impl<T: Transport> AcceptTask<T> for () {
    type Future = impl Future<Output = core::result::Result<T::Receive, T::Error>>;
    fn start(io: T) -> Self::Future {
        async move { io.accept_unidirectional().await }
    }
}
type Accept<T> = <() as AcceptTask<T>>::Future;
fn accept<T: Transport>(io: T) -> Accept<T> {
    <() as AcceptTask<T>>::start(io)
}
enum Kind {
    Unknown,
    Known(StreamType),
}
struct Pending<R, I> {
    rx: R,
    kind: Kind,
    input: Input,
    at: Option<I>,
}
pub(super) type PendingAck<T, Z> = Task<Ack<<T as Transport>::Send, Z, SharedTransportError<T>>>;
pub(super) trait AckTask<W: SendStream, Z: Synchronization, F> {
    type Future: Future<
        Output = core::result::Result<mystia_transport::CommittedEnd, W::WriteError>,
    >;
    fn start(tx: W, terminal: Terminal<Z, WriteError<F>>) -> Self::Future;
}
impl<W: SendStream, Z: Synchronization, F> AckTask<W, Z, F> for () {
    type Future =
        impl Future<Output = core::result::Result<mystia_transport::CommittedEnd, W::WriteError>>;
    fn start(mut tx: W, terminal: Terminal<Z, WriteError<F>>) -> Self::Future {
        async move {
            let reset = {
                let mut f = pin!(tx.all_data_committed());
                poll_fn(|cx| {
                    if let Some(code) = terminal.0.with(|t| match t {
                        Some(WriteError::Stream {
                            source: StreamError { code },
                        }) => Some(*code),
                        _ => None,
                    }) {
                        return Poll::Ready(Err(code));
                    }
                    f.as_mut().poll(cx).map(Ok)
                })
                .await
            };
            match reset {
                Ok(v) => v,
                Err(code) => {
                    tx.reset(signal(code))?;
                    Ok(mystia_transport::CommittedEnd::Reset {
                        code: signal(code),
                        app_offset: 0,
                    })
                }
            }
        }
    }
}
pub(super) type Ack<W, Z, F> = <() as AckTask<W, Z, F>>::Future;
fn ack<W: SendStream, Z: Synchronization, F>(
    tx: W,
    terminal: Terminal<Z, WriteError<F>>,
) -> Ack<W, Z, F> {
    <() as AckTask<W, Z, F>>::start(tx, terminal)
}
pub(super) struct Data<T: Transport, C: Clock> {
    accept: Task<Accept<T>>,
    pending: Vec<Pending<T::Receive, C::Instant>>,

    rx: T::Datagrams,
    tx: T::Datagrams,
}
impl<T: Transport, C: Clock> Data<T, C> {
    pub fn new<Z: Synchronization>(h: &SessionHandle<T, C, Z>) -> Self {
        Self {
            accept: Box::pin(accept(h.io.clone())),
            pending: vec![],

            rx: h.io.datagrams(),
            tx: h.io.datagrams(),
        }
    }
    pub fn poll<Z: Synchronization>(
        &mut self,
        h: &SessionHandle<T, C, Z>,
        cx: &mut Context<'_>,
        ctrl: &mut Control<T, C>,
        next: &mut Option<C::Instant>,
    ) -> core::result::Result<(), CloseCause> {
        let (limit, timeout, alias) = h
            .shared
            .with(|s| (s.cfg.streams, s.cfg.message_timeout, s.cfg.alias_timeout));
        let now = h.clock.now();
        let alias_expiry = deadline(&h.clock, now, alias);
        for _ in 0..16 {
            let Poll::Ready(rx) = self.accept.as_mut().poll(cx) else {
                break;
            };
            self.accept = Box::pin(accept(h.io.clone()));
            if self.pending.len() >= limit {
                let mut old = self.pending.remove(0);
                h.stop_result(old.rx.stop_sending(signal(StreamCode::EXCESSIVE_LOAD)));
            }
            self.pending.push(Pending {
                rx: rx.map_err(|source| {
                    h.report(TransportError::Accept(source));
                    Code::INTERNAL_ERROR
                })?,
                kind: Kind::Unknown,
                input: Input::default(),
                at: h.after(timeout),
            });
            cx.waker().wake_by_ref();
            if self.pending.len() >= limit {
                break;
            }
        }
        let mut i = 0;
        while i < self.pending.len() {
            let p = &mut self.pending[i];
            if matches!(p.kind, Kind::Unknown) {
                match p.input.poll(
                    &mut p.rx,
                    cx,
                    |err| h.driver_read(err),
                    |b| StreamType::try_from(decode_prefix(&mut b.as_slice())?),
                ) {
                    Poll::Pending => {}
                    Poll::Ready(Ok(Some(kind))) => p.kind = Kind::Known(kind),
                    Poll::Ready(Err(InputFailure::Size(source))) => {
                        return Err(ProtocolError::FieldSize { source }.into());
                    }
                    Poll::Ready(Err(InputFailure::Wire(source))) => {
                        return Err(source.into());
                    }
                    _ => {
                        self.pending.remove(i);
                        continue;
                    }
                }
            }
            match p.kind {
                Kind::Known(StreamType::Setup) => {
                    ctrl.attach(|| self.pending.remove(i).rx)?;
                    h.change(|s, e| s.kick(e));
                    cx.waker().wake_by_ref();
                    continue;
                }
                Kind::Known(StreamType::Fetch) => {
                    h.stop_result(
                        self.pending
                            .remove(i)
                            .rx
                            .stop_sending(signal(StreamCode::CANCELLED)),
                    );
                    continue;
                }
                Kind::Known(StreamType::Padding) => {
                    let mut buf = [0; 2048];
                    match Pin::new(&mut p.rx).poll_read(cx, &mut &mut buf[..]) {
                        Poll::Pending => (),
                        Poll::Ready(Ok(Some(_))) => cx.waker().wake_by_ref(),
                        _ => {
                            self.pending.remove(i);
                            continue;
                        }
                    }
                    i += 1;
                    continue;
                }
                Kind::Known(StreamType::Subgroup(flags)) => {
                    match p.input.poll(
                        &mut p.rx,
                        cx,
                        |err| h.driver_read(err),
                        |b| SubgroupHeader::decode(flags, &mut b.as_slice()),
                    ) {
                        Poll::Ready(Ok(Some(header))) => {
                            let rx = self.pending.remove(i).rx;
                            h.change(|s, e| s.receive(header, rx, now, alias_expiry, e));
                            continue;
                        }
                        Poll::Ready(Err(InputFailure::Size(source))) => {
                            return Err(ProtocolError::FieldSize { source }.into());
                        }
                        Poll::Ready(Err(InputFailure::Wire(source))) => {
                            return Err(source.into());
                        }
                        Poll::Ready(_) => {
                            self.pending.remove(i);
                            continue;
                        }
                        Poll::Pending => (),
                    }
                }
                Kind::Unknown => (),
            }
            if due(p.at, now, next) {
                h.stop_result(
                    self.pending
                        .remove(i)
                        .rx
                        .stop_sending(signal(StreamCode::CANCELLED)),
                );
            } else {
                i += 1
            }
        }
        // Lend each ACK operation for one poll. Even after FIN the slot
        // remains revocable. Release or reset it outside the session lock.
        // At or after the deadline, timeout wins even if the ACK is now
        // readable. The transport supplies no earlier observation timestamp.
        let ids = h.shared.with(|s| {
            s.plane
                .writers
                .iter()
                .filter_map(|(&id, w)| (!matches!(w.stage, WriteStage::Open)).then_some(id))
                .collect::<Vec<_>>()
        });
        for id in ids {
            let now = h.clock.now();
            let Some(mut task) = h.change(|s, e| {
                let w = s.plane.writers.get_mut(&id)?;
                if due(w.expires, now, next) {
                    s.delivered(id, Delivery::TimedOut, e);
                    s.plane.reset(id, StreamCode::DELIVERY_TIMEOUT, e);
                    return None;
                }
                match core::mem::replace(&mut w.stage, WriteStage::Polling) {
                    WriteStage::Finished => w
                        .slot
                        .io
                        .take()
                        .map(|tx| Box::pin(ack(tx, w.slot.terminal.clone()))),
                    WriteStage::Waiting(task) => Some(task),
                    _ => None,
                }
            }) else {
                continue;
            };
            let mut poison = Poison::new(h);
            match task.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    let outcome = match result {
                        Ok(end) => Delivery::Committed(end),
                        Err(source) => Delivery::Failed(h.bind(TransportError::Ack(source))),
                    };
                    let mut outcome = Some(outcome);
                    drop(h.change(|s, e| {
                        if s.plane.writers.contains_key(&id) {
                            s.delivered(id, outcome.take().unwrap(), e);
                        }
                        s.plane.writers.remove(&id)
                    }));
                }
                Poll::Pending => h.change(|s, e| {
                    if let Some(w) = s.plane.writers.get_mut(&id) {
                        w.stage = WriteStage::Waiting(task)
                    } else {
                        e.acks.push(task)
                    }
                }),
            }
            poison.disarm();
        }
        h.change(|s, e| {
            s.promote_readers(now, next, e);
            let p = &mut s.plane;
            let known = |a| {
                s.records
                    .values()
                    .any(|r| r.receiving() && r.alias == Some(a))
            };
            p.rejected.retain_mut(|(a, at)| {
                if at.is_none() {
                    *at = alias_expiry
                }
                !known(*a) && !due(*at, now, next)
            });
            let mut remove = vec![];
            for (&id, w) in &mut p.writers {
                if due(w.expires, now, next) {
                    remove.push(id)
                }
            }
            for id in remove {
                p.reset(id, StreamCode::DELIVERY_TIMEOUT, e)
            }
        });
        self.packets(h, cx, now, alias_expiry, next)
    }
}

#[cfg(test)]
mod acknowledgement;
