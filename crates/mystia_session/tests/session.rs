//! Deterministic endpoint tests. Driver turns require a real wake.
use bytes::Bytes;
use mystia_session::*;
use mystia_transport::{Observation, ReceiveStream, SendStream, StreamDirection, Transport};
use mystia_transport_memory as mem;
type Io = mem::MemoryTransport<RefCellSynchronization>;
type MemoryReceive = mem::MemoryReceive<RefCellSynchronization>;
type MemorySend = mem::MemorySend<RefCellSynchronization>;
use mystia_wire::{
    datagram::*, error_code::*, kvp::*, message::Message as M, params::Parameter as P, stream::*,
};
use nitori_clock::MonotonicClock;
use nitori_codec::prelude::*;
use nitori_io::{PollReadExt, PollWriteExt};
use std::{
    future::Future,
    num::NonZeroUsize,
    pin::{Pin, pin},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

#[path = "session/gaps.rs"]
mod gaps;
#[path = "session/protocol.rs"]
mod protocol;
#[path = "session/windows.rs"]
mod windows;
#[derive(Default, Clone)]
struct Clock(Arc<Mutex<Time>>);
#[derive(Default)]
struct Time {
    now: Duration,
    next: usize,
    timers: std::collections::BTreeMap<usize, (Duration, Waker)>,
    replaced: AtomicUsize,
    panic_on_add: bool,
}
struct Sleep(Clock, Duration, usize);
impl Drop for Sleep {
    fn drop(&mut self) {
        let old = self.0.0.lock().unwrap().timers.remove(&self.2);
        drop(old)
    }
}
impl Future for Sleep {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let w = cx.waker().clone();
        let mut t = self.0.0.lock().unwrap();
        if t.now >= self.1 {
            return Poll::Ready(());
        }
        let old = t.timers.insert(self.2, (self.1, w));
        if old.is_some() {
            t.replaced.fetch_add(1, Ordering::SeqCst);
        }
        drop(t);
        drop(old);
        Poll::Pending
    }
}
impl MonotonicClock for Clock {
    type Instant = Duration;
    type Sleep = Sleep;
    fn now(&self) -> Duration {
        self.0.lock().unwrap().now
    }
    fn checked_add(&self, at: Duration, by: Duration) -> Option<Duration> {
        let panic = std::mem::take(&mut self.0.lock().unwrap().panic_on_add);
        assert!(!panic, "injected driver unwind");
        at.checked_add(by)
    }
    fn sleep_until(&self, at: Duration) -> Sleep {
        let mut t = self.0.lock().unwrap();
        t.next = t.next.checked_add(1).unwrap();
        Sleep(self.clone(), at, t.next)
    }
    fn timer_granularity(&self) -> Duration {
        Duration::from_millis(1)
    }
}
impl Clock {
    fn advance(&self, ms: u64) {
        let due = {
            let mut t = self.0.lock().unwrap();
            t.now += Duration::from_millis(ms);
            let now = t.now;
            t.timers
                .extract_if(.., |_, (at, _)| *at <= now)
                .collect::<Vec<_>>()
        };
        for (_, (_, w)) in due {
            w.wake()
        }
    }
}
#[derive(Default)]
struct Flag(AtomicUsize, AtomicUsize);
impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn once<F: Future>(f: F) -> Poll<F::Output> {
    pin!(f).poll(&mut Context::from_waker(Waker::noop()))
}
#[track_caller]
fn ready<F: Future>(f: F) -> F::Output {
    match once(f) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("unexpected pending"),
    }
}
type Handle = SessionHandle<Io, Clock, RefCellSynchronization>;
type Req = Request<Io, Clock, RefCellSynchronization>;
struct End {
    io: Io,
    h: Handle,
    d: SessionDriver<Io, Clock, RefCellSynchronization>,
    wake: Arc<Flag>,
    done: bool,
}
impl End {
    fn new(io: Io, c: Clock, cfg: Config) -> Self {
        let StartedSession {
            driver: d,
            handle: h,
        } = Session::new::<RefCellSynchronization, _, _>(io.clone(), c, cfg).unwrap();
        Self {
            io,
            h,
            d,
            wake: Arc::new(Flag(1.into(), 0.into())),
            done: false,
        }
    }
    fn turn(&mut self) -> bool {
        if self.done || self.wake.0.swap(0, Ordering::SeqCst) == 0 {
            return false;
        }
        let w = Waker::from(self.wake.clone());
        self.done = Pin::new(&mut self.d)
            .poll(&mut Context::from_waker(&w))
            .is_ready();
        true
    }
    fn pump(&mut self) {
        for _ in 0..512 {
            if !self.turn() {
                return;
            }
        }
        panic!("driver spins: {:?}", self.h.end())
    }
}
struct Pair {
    a: End,
    b: End,
    clock: Clock,
}
impl Pair {
    fn new(mem: mem::Config, cfg: Config) -> Self {
        let pair = mem::pair::<RefCellSynchronization>(mem);
        let clock = Clock::default();
        let a = End::new(pair.first, clock.clone(), cfg.clone());
        let b = End::new(
            pair.second,
            clock.clone(),
            Config {
                role: Role::Server,
                ..cfg
            },
        );
        let mut pair = Self { a, b, clock };
        pair.pump();
        for end in [&pair.a, &pair.b] {
            let opts = ready(end.h.peer_setup()).unwrap();
            assert_eq!(opts[..2], [integer(4, 0), integer(6, 0)]);
        }
        pair
    }
    fn pump(&mut self) {
        for _ in 0..1024 {
            if !(self.a.turn() | self.b.turn()) {
                return;
            }
        }
        panic!("driver spins")
    }
    fn subscribe(&mut self, p: Vec<P>) -> (Req, Req) {
        let mut client = ready(self.a.h.subscribe(track(), p)).unwrap();
        self.pump();
        let server = ready(self.b.h.accept_request()).unwrap();
        server.accept().unwrap();
        self.pump();
        assert!(matches!(
            ready(client.next()).unwrap(),
            Some(Event::Message(M::SubscribeOk { .. }))
        ));
        (client, server)
    }
}
fn b(v: &'static [u8]) -> Bytes {
    Bytes::from_static(v)
}
fn track() -> Track {
    Track {
        namespace: vec![b(b"live")],
        name: b(b"sound"),
    }
}
fn integer(k: u64, v: u64) -> KeyValue {
    KeyValue::Integer(k.try_into().unwrap(), v)
}
fn props(scope: Scope, entries: Vec<KeyValue>) -> PropertyIndex {
    PropertyIndex::new::<CoreProperties>(entries, scope).unwrap()
}
fn track_props() -> PropertyIndex {
    props(Scope::Track, vec![])
}
fn head(id: u64, length: u64) -> ObjectHead {
    ObjectHead {
        object_id: id,
        length,
        properties: props(Scope::Object, vec![]),
        status: ObjectStatus::Normal,
    }
}
fn header(alias: u64) -> SubgroupHeader {
    SubgroupHeader {
        track_alias: alias,
        group_id: 17,
        subgroup_id: SubgroupId::FirstObject,
        priority: Some(25),
        properties: true,
        end_of_group: false,
        first_object: true,
    }
}
fn packet(alias: u64) -> Datagram {
    Datagram::Object {
        track_alias: alias,
        group_id: 37,
        object_id: 4,
        priority: Some(2),
        properties: Ok(props(Scope::Object, vec![])),
        content: Content::Object {
            payload: b(b"data"),
            end_of_group: false,
        },
    }
}
fn open(r: &Req) -> SubgroupWriter<Io, Clock, RefCellSynchronization> {
    ready(r.open_subgroup(header(r.alias().unwrap().get()))).unwrap()
}
fn pair() -> Pair {
    Pair::new(Default::default(), Default::default())
}

#[test]
fn duplex_and_streaming() {
    let mut p = Pair::new(
        mem::Config {
            fragment: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        },
        Default::default(),
    );
    let (sub, publisher) = p.subscribe(vec![]);
    let mut offer = ready(p.a.h.publish(track(), vec![], track_props())).unwrap();
    p.pump();
    let accepted = ready(p.b.h.accept_request()).unwrap();
    accepted.accept().unwrap();
    p.pump();
    assert!(matches!(
        ready(offer.next()),
        Ok(Some(Event::Message(M::RequestOk { .. })))
    ));
    assert_eq!(sub.id().get(), 0);
    assert_eq!(offer.id().get(), 2);
    let mut w = open(&publisher);
    let mut first = head(7, 6);
    let immutable = b(&[0x80, 2, 5]);
    first.properties = props(
        Scope::Object,
        vec![KeyValue::bytes(IMMUTABLE_PROPERTIES, immutable.clone()).unwrap()],
    );
    {
        let mut sink = ready(w.begin(first.clone())).unwrap();
        ready(sink.write(b(b"abc"))).unwrap();
        ready(sink.write(b(b"def"))).unwrap();
    }
    ready(w.object(head(12, 3), b(b"end"))).unwrap();
    w.finish().unwrap();
    p.pump();
    let mut r = ready(p.a.h.accept_subgroup()).unwrap();
    assert_eq!(r.track(), &track());
    assert_eq!(r.priority(), 25);
    assert_eq!(r.requests(), &[sub.id()]);
    assert_eq!(r.header().group_id, 17);
    {
        let mut obj = ready(r.next()).unwrap().unwrap();
        assert_eq!(obj.head, first);
        assert_eq!(
            ready(obj.read_chunk(NonZeroUsize::MIN)).unwrap(),
            Some(b(b"a"))
        );
    }
    assert_eq!(r.subgroup_id(), Some(7));
    let obj = ready(r.next()).unwrap().unwrap();
    assert_eq!(obj.head.object_id, 12);
    assert_eq!(ready(obj.collect(3)).unwrap(), b(b"end"));
    assert!(ready(r.next()).unwrap().is_none());
    let d = packet(offer.alias().unwrap().get());
    let mut f = pin!(offer.send_datagram(d.clone()));
    assert!(once(&mut f).is_pending());
    p.pump();
    ready(f).unwrap();
    assert_eq!(ready(p.b.h.receive_datagram()).unwrap(), d);
}
#[test]
fn update_credit_notify_and_failure() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            updates: 1,
            ..Default::default()
        },
    );
    let (mut sub, mut tx) = p.subscribe(vec![]);
    let mut w = open(&tx);
    assert_eq!(
        sub.update(vec![P::SubscriberPriority(7)]),
        Ok(RequestId::from(2))
    );
    assert_eq!(
        sub.update(vec![]),
        Err(UpdateError::UpdateLimit { limit: 1 })
    );
    p.pump();
    assert!(matches!(
        ready(tx.next()),
        Ok(Some(Event::Message(M::RequestUpdate { request_id: 2, .. })))
    ));
    tx.notify(vec![]).unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::PublishStateNotify { .. })))
    ));
    assert_eq!(
        sub.update(vec![]),
        Err(UpdateError::UpdateLimit { limit: 1 })
    );
    tx.accept().unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::RequestOk { .. })))
    ));
    assert_eq!(sub.update(vec![]), Ok(RequestId::from(4)));
    p.pump();
    assert!(matches!(
        ready(tx.next()),
        Ok(Some(Event::Message(M::RequestUpdate { request_id: 4, .. })))
    ));
    tx.reject(RequestCode::UNAUTHORIZED).unwrap();
    p.pump();
    assert!(matches!(
        ready(w.object(head(0, 0), Bytes::new())),
        Err(ObjectWriteError::Write {
            source: WriteError::Stream { .. }
        })
    ));
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::RequestError {
            code: RequestCode::UNAUTHORIZED,
            ..
        })))
    ));
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::PublishDone {
            status: PublishDoneCode::UPDATE_FAILED,
            count: 1,
            ..
        })))
    ));
    assert!(sub.alias().is_some());
    p.clock.advance(1001);
    p.pump();
    assert_eq!(sub.alias(), None)
}
#[test]
fn independent_namespace_announcements() {
    let mut p = pair();
    let ns = track().namespace;
    let mut a = ready(p.a.h.publish_namespace(ns.clone(), vec![])).unwrap();
    let c = ready(p.a.h.publish_namespace(ns.clone(), vec![])).unwrap();
    p.pump();
    let mut x = ready(p.b.h.accept_request()).unwrap();
    let y = ready(p.b.h.accept_request()).unwrap();
    x.accept().unwrap();
    y.accept().unwrap();
    assert_eq!(
        x.accept(),
        Err(ResponseError::NoResponseDue {
            source: NoResponseDueError
        })
    );
    p.pump();
    assert_eq!(p.b.h.announcements(&ns), 2);
    c.cancel();
    p.pump();
    assert_eq!(p.b.h.announcements(&ns), 1);
    a.update(vec![P::AuthorizationToken(b(&[3, 0, 7]))])
        .unwrap();
    p.pump();
    assert!(matches!(
        ready(x.next()),
        Ok(Some(Event::Message(M::RequestUpdate { .. })))
    ));
    x.reject(RequestCode::UNAUTHORIZED).unwrap();
    p.pump();
    assert_eq!(p.b.h.announcements(&ns), 0);
    assert!(matches!(
        ready(a.next()),
        Ok(Some(Event::Message(M::RequestOk { .. })))
    ));
    assert!(matches!(
        ready(a.next()),
        Ok(Some(Event::Message(M::RequestError { .. })))
    ));
}
#[test]
fn reject_early_and_reclaim() {
    let mut p = pair();
    let mut offer = ready(p.a.h.publish(track(), vec![], track_props())).unwrap();
    let mut writer = open(&offer);
    ready(writer.object(head(1, 3), b(b"foo"))).unwrap();
    p.pump();
    assert!(once(p.b.h.accept_subgroup()).is_pending());
    let r = ready(p.b.h.accept_request()).unwrap();
    r.uninterested().unwrap();
    p.pump();
    assert!(matches!(
        ready(offer.next()),
        Ok(Some(Event::Message(M::RequestError {
            code: RequestCode::UNINTERESTED,
            ..
        })))
    ));
    assert!(matches!(
        ready(writer.object(head(2, 0), Bytes::new())),
        Err(ObjectWriteError::Write {
            source: WriteError::Stream { .. }
        })
    ));
    assert_eq!(p.a.io.outstanding(StreamDirection::Unidirectional), 1);
    let another = ready(p.a.h.publish(track(), vec![], track_props())).unwrap();
    assert_eq!(another.alias().map(TrackAlias::get), Some(1));
}
#[test]
fn migration_deadlines() {
    let mut p = pair();
    let (mut sub, tx) = p.subscribe(vec![]);
    tx.send_goaway(Bytes::new(), 5).unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::Goaway { timeout: 5, .. })))
    ));
    p.clock.advance(6);
    p.pump();
    assert_eq!(tx.alias(), None);
    assert_eq!(p.b.h.end(), None);
    let (_sub, _tx) = p.subscribe(vec![]);
    p.b.h.send_goaway(b(b"moqt://other"), 10).unwrap();
    p.pump();
    assert!(matches!(
        ready(p.a.h.peer_goaway()),
        Ok(M::Goaway { timeout: 10, .. })
    ));
    p.clock.advance(11);
    p.pump();
    assert_eq!(p.b.h.end(), Some(SessionCode::GOAWAY_TIMEOUT))
}

#[test]
fn invalid_request_consumes_neither_credit_nor_id() {
    let mut p = pair();
    let mut bad = track();
    bad.name = Bytes::new();
    assert!(matches!(
        ready(p.a.h.publish(bad, vec![], track_props())),
        Err(OpenRequestError::Wire { .. })
    ));
    assert_eq!(p.a.io.outstanding(StreamDirection::Bidirectional), 0);
    let req = ready(p.a.h.publish(track(), vec![], track_props())).unwrap();
    assert_eq!((req.id().get(), req.alias().unwrap().get()), (0, 0));
    p.pump();
    let peer = ready(p.b.h.accept_request()).unwrap();
    assert_eq!(peer.id().get(), 0);
    peer.accept().unwrap();
    p.pump();
    use mystia_wire::params::Location;
    req.notify(vec![P::LargestObject(Location {
        group: 8,
        object: 1,
    })])
    .unwrap();
    let before = p.a.io.outstanding(StreamDirection::Bidirectional);
    assert!(matches!(
        ready(p.a.h.publish(
            track(),
            vec![P::LargestObject(Location {
                group: 8,
                object: 0
            })],
            track_props()
        )),
        Err(OpenRequestError::StaleLargest { .. })
    ));
    assert_eq!(p.a.io.outstanding(StreamDirection::Bidirectional), before);
    let next = ready(p.a.h.publish(track(), vec![], track_props())).unwrap();
    assert_eq!((next.id(), next.alias()), (2.into(), Some(1.into())));
}
#[test]
fn peer_close_waits_for_driver_completion() {
    let mut p = Pair::new(
        mem::Config {
            manual_close: true,
            ..Default::default()
        },
        Default::default(),
    );
    let h = p.a.h.clone();
    let mut closing = pin!(h.close(SessionCode::UNAUTHORIZED, b(b"bye")));
    assert!(once(&mut closing).is_pending());
    p.pump();
    assert!(once(&mut closing).is_pending());
    p.a.io.advance_close();
    p.pump();
    assert!(once(&mut closing).is_pending());
    p.a.io.advance_close();
    p.pump();
    ready(closing).unwrap();
    assert_eq!(p.b.h.end(), Some(SessionCode::UNAUTHORIZED));
    assert!(p.a.done && p.b.done)
}

#[path = "session/commit.rs"]
mod commit;
#[path = "session/lifecycle.rs"]
mod lifecycle;

#[path = "session/synchronization.rs"]
mod synchronization;
