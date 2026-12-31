use super::*;
use alloc::{sync::Arc, task::Wake};
use core::marker::PhantomData;
use core::sync::atomic::{AtomicU8, Ordering};

const CONTROL: u8 = 1;
const REQUEST: u8 = 2;
const NAMESPACE: u8 = 4;
const DATA: u8 = 8;
const TIMER: u8 = 16;
const ALL: u8 = CONTROL | REQUEST | NAMESPACE | DATA;

struct Ready {
    mask: Arc<AtomicU8>,
    bits: u8,
    host: Waker,
}
impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if self.mask.fetch_or(self.bits, Ordering::AcqRel) == 0 {
            self.host.wake_by_ref()
        }
    }
}
fn route(cx: &Context<'_>, mask: &Arc<AtomicU8>, bits: u8) -> Waker {
    Waker::from(Arc::new(Ready {
        mask: mask.clone(),
        bits,
        host: cx.waker().clone(),
    }))
}
// Keep a stable registration per component until the executor moves the
// driver to a different task. Repeated scans only clone the routed wakers.
struct Routes {
    task: Waker,
    application: Waker,
    timer: Waker,
    control: Waker,
    request: Waker,
    namespace: Waker,
    data: Waker,
}
impl Routes {
    fn new(cx: &Context<'_>, mask: &Arc<AtomicU8>) -> Self {
        Self {
            task: cx.waker().clone(),
            application: route(cx, mask, ALL),
            timer: route(cx, mask, TIMER),
            control: route(cx, mask, CONTROL),
            request: route(cx, mask, REQUEST),
            namespace: route(cx, mask, NAMESPACE),
            data: route(cx, mask, DATA),
        }
    }
}
use data::Data;
use nitori_driver::{
    component::{ArgsOf, Build, Component, Part, PartList},
    composition,
    driver::{Driver, ViewField},
    export_needs,
    host::{DriverClaim, DriverHost},
    id::Numbered,
    need::{Mut, Pos, View},
    part,
    structure::{KeyAddress, NodeKind},
};
use nitori_driver_timer::{TimerCallPriority, TimerTable};
use nitori_hetero::{List, list, list::List0, list_pat};
use nitori_sync::Exclusive;
use request::{Namespaces, Requests};

#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy)]
struct TimerLevel;
impl TimerCallPriority for TimerLevel {
    const TIMER_CALL: Self = Self;
}
#[derive(Numbered)]
struct Root;
impl NodeKind for Root {
    type Children = List0;
}

struct Work<Tag, S>(Option<S>, PhantomData<Tag>, bool);
impl<Tag: Numbered, S> Numbered for Work<Tag, S> {
    type Number = Tag::Number;
}
#[export_needs]
impl<Tag: Numbered + 'static, S: 'static, A: Part<L>, L: PartList<L>> Build<A, L, Root>
    for Work<Tag, S>
{
    type BuildNeeds = List![];
    fn build<P: Pos>(
        _: &mut (),
        _: &A::Args,
        _: &ArgsOf<L>,
        _: View<'_, Self::BuildNeeds, P>,
    ) -> Self {
        Self(None, PhantomData, false)
    }
}
#[export_needs]
impl<Tag: Numbered + 'static, S: 'static, A: Part<L>, L: PartList<L>> Component<A, L, Root>
    for Work<Tag, S>
{
    type Needs = Mut<Self>;
    fn wake<P: Pos>(slot: View<'_, Self::Needs, P>) {
        slot.2 = true
    }
}

macro_rules! part_of_session {
    ($part:ident,$tag:ident,$state:ident) => {
        #[derive(Numbered)]
        struct $tag;
        struct $part<T, C>(PhantomData<fn() -> (T, C)>);
        impl<T, C> Numbered for $part<T, C> {
            type Number = <$tag as Numbered>::Number;
        }
        part! {
            impl<T: Transport,C: Clock+'static,L> Part<L> for $part<T,C> {
                type Args=();
                components [Root: [Work<$tag,$state<T,C>>]];
            }
        }
    };
}
part_of_session!(ControlPart, ControlTag, Control);
part_of_session!(SubscriptionPart, SubscriptionTag, Requests);
part_of_session!(PublishNamespacePart, NamespaceTag, Namespaces);
part_of_session!(DataPlanePart, DataTag, Data);
struct Tree<T, C>(PhantomData<fn() -> (T, C)>);
composition! {
    impl<T:Transport,C:Clock+'static> for Tree<T,C>: Root,C,TimerLevel;
    parts [ControlPart<T,C>,SubscriptionPart<T,C>,PublishNamespacePart<T,C>,nitori_driver_timer::Part<Tree<T,C>>,DataPlanePart<T,C>];
    views { RootView for Root; }
}
trait EndingTask<T: Transport> {
    type Future: Future<Output = SessionEnd<T::Error>>;
    fn start(io: T) -> Self::Future;
}
impl<T: Transport> EndingTask<T> for () {
    type Future = impl Future<Output = SessionEnd<T::Error>>;
    fn start(io: T) -> Self::Future {
        async move { io.ended().await }
    }
}
type Ending<T> = <() as EndingTask<T>>::Future;
fn ending<T: Transport>(io: T) -> Ending<T> {
    <() as EndingTask<T>>::start(io)
}
trait ClosingTask<T: Transport> {
    type Future: Future<Output = core::result::Result<(), T::Error>>;
    fn start(io: T, code: Code, reason: Bytes) -> Self::Future;
}
impl<T: Transport> ClosingTask<T> for () {
    type Future = impl Future<Output = core::result::Result<(), T::Error>>;
    fn start(io: T, code: Code, reason: Bytes) -> Self::Future {
        async move { io.close(code.0 as u32, reason).await }
    }
}
type Closing<T> = <() as ClosingTask<T>>::Future;
fn closing<T: Transport>(io: T, code: Code, reason: Bytes) -> Closing<T> {
    <() as ClosingTask<T>>::start(io, code, reason)
}

type Host<T, C> = DriverHost<Tree<T, C>, ()>;
type Claim<T, C> = DriverClaim<Exclusive<Host<T, C>>, Tree<T, C>, ()>;

/// The sole owner of live protocol tasks. Dropping it revokes application access.
/// The driver resolves to a transport SessionEnd. A failed close shares its
/// original error with the application close operation through an Arc.
#[must_use = "poll the driver alongside the underlying transport"]
pub struct SessionDriver<T: Transport, C: Clock + 'static, Z: Synchronization> {
    h: SessionHandle<T, C, Z>,
    tree: Option<Claim<T, C>>,
    ready: Arc<AtomicU8>,
    host: Option<Routes>,
    end: Task<Ending<T>>,
    close: Option<Task<Closing<T>>>,
}
impl<T: Transport, C: Clock + 'static, Z: Synchronization> Unpin for SessionDriver<T, C, Z> {}

impl<T: Transport, C: Clock + 'static, Z: Synchronization> SessionDriver<T, C, Z> {
    pub(super) fn start(h: SessionHandle<T, C, Z>, setup: Bytes) -> Self {
        let mut tree =
            Driver::<Tree<T, C>>::new(h.clock.clone(), (), list![(), (), (), (), ()], TimerLevel);
        tree.operate(&KeyAddress::here(), |mut v| {
            ViewField::<Work<ControlTag, Control<T, C>>>::field_mut(&mut v).0 =
                Some(Control::new(&h, setup));
            ViewField::<Work<SubscriptionTag, Requests<T, C>>>::field_mut(&mut v).0 =
                Some(Requests::new(&h));
            ViewField::<Work<NamespaceTag, Namespaces<T, C>>>::field_mut(&mut v).0 =
                Some(Namespaces::default());
            ViewField::<Work<DataTag, Data<T, C>>>::field_mut(&mut v).0 = Some(Data::new(&h));
        })
        .unwrap()
        .unwrap();
        Self {
            tree: Some(
                DriverHost::claim(Exclusive::new(DriverHost::new(tree, ())))
                    .expect("fresh live tree"),
            ),
            ready: Arc::new(AtomicU8::new(ALL)),
            host: None,
            end: Box::pin(ending(h.io.clone())),
            h,
            close: None,
        }
    }
    // The tree is exclusively owned. No application state borrow spans
    // component I/O, timer polling, or release of the host transaction.
    fn drive(&mut self, mut mask: u8) -> Result<(), CloseCause> {
        let h = &self.h;
        let claim = self.tree.as_mut().expect("live session");
        let routes = self.host.as_ref().expect("registered driver");
        let timer = routes.timer.clone();
        let fired = claim.transact_claim(|tx| {
            let _ = tx.poll(Waker::noop().clone());
            let mut deadlines = [None; 4];
            tx.operate(&KeyAddress::here(), |v| {
                let list_pat![control, requests, namespaces, data] = v.into_fields::<List![
                    Work<ControlTag,Control<T,C>>,Work<SubscriptionTag,Requests<T,C>>,
                    Work<NamespaceTag,Namespaces<T,C>>,Work<DataTag,Data<T,C>>
                ]>();
                macro_rules! component {
                    ($slot:ident,$bit:ident) => {
                        if core::mem::take(&mut $slot.2) {
                            mask |= $bit;
                        }
                        let $slot = $slot.0.as_mut().expect("initialized session component");
                    };
                }
                component!(control, CONTROL);
                component!(requests, REQUEST);
                component!(namespaces, NAMESPACE);
                component!(data, DATA);
                if mask & CONTROL != 0 {
                    let w = &routes.control;
                    control.poll(h, &mut Context::from_waker(w), &mut deadlines[0])?;
                    // SETUP completion releases request admission.
                    mask |= REQUEST;
                }
                if h.shared.with(|s| s.open().is_ok()) {
                    if mask & REQUEST != 0 {
                        let w = &routes.request;
                        requests.poll(
                            h,
                            &mut Context::from_waker(w),
                            namespaces,
                            &mut deadlines[1],
                        )?;
                        // Classification can transfer a pipe or bind an alias.
                        mask |= NAMESPACE | DATA;
                    }
                    if mask & NAMESPACE != 0 {
                        let w = &routes.namespace;
                        namespaces.poll(h, &mut Context::from_waker(w), &mut deadlines[2])?;
                    }
                }
                if mask & DATA != 0 {
                    h.expire(&mut deadlines[3])?;
                    let w = &routes.data;
                    data.poll(h, &mut Context::from_waker(w), control, &mut deadlines[3])?;
                }
                Ok::<(), CloseCause>(())
            })
            .expect("live exclusive tree")
            .expect("root exists")?;
            tx.operate(&KeyAddress::here(), |mut v| {
                macro_rules! arm {
                    ($i:literal,$bit:ident,$tag:ident,$ty:ident) => {
                        if mask & $bit != 0 {
                            let w = ViewField::<Work<$tag, $ty<T, C>>>::waker(&v);
                            let table = ViewField::<TimerTable<C, TimerLevel>>::field_mut(&mut v);
                            if let Some(at) = deadlines[$i] {
                                table.set(at, &w, TimerLevel)
                            } else {
                                table.clear(&w)
                            }
                        }
                    };
                }
                arm!(0, CONTROL, ControlTag, Control);
                arm!(1, REQUEST, SubscriptionTag, Requests);
                arm!(2, NAMESPACE, NamespaceTag, Namespaces);
                arm!(3, DATA, DataTag, Data);
            })
            .expect("live exclusive tree")
            .expect("root exists");
            let _ = tx.poll(timer);
            // A timer can already have fired during rearming.
            let fired = tx
                .operate(&KeyAddress::here(), |v| {
                    ViewField::<Work<ControlTag, Control<T, C>>>::field(&v).2
                        || ViewField::<Work<SubscriptionTag, Requests<T, C>>>::field(&v).2
                        || ViewField::<Work<NamespaceTag, Namespaces<T, C>>>::field(&v).2
                        || ViewField::<Work<DataTag, Data<T, C>>>::field(&v).2
                })
                .expect("live exclusive tree")
                .expect("root exists");
            Ok::<_, CloseCause>(fired)
        })?;
        if fired {
            routes.timer.wake_by_ref()
        }
        Ok(())
    }
    fn shutdown(&mut self, mut completion: Option<Completion<SharedTransportError<T>>>) {
        self.h.change(|s, e| {
            if s.completion.is_none() {
                s.completion = completion.take();
            }
            s.shutdown(e);
        });
        self.end_tree();
    }
    fn end_tree(&mut self) {
        if let Some(mut tree) = self.tree.take() {
            tree.transact(|tx| tx.end())
        }
    }
}
impl<T: Transport, C: Clock + 'static, Z: Synchronization> Future for SessionDriver<T, C, Z> {
    type Output = SessionEnd<Arc<T::Error>>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut guard = PollGuard {
            driver: self.get_mut(),
            armed: true,
        };
        let poll = guard.driver.poll_session(cx);
        guard.armed = false;
        poll
    }
}
struct PollGuard<'a, T: Transport, C: Clock + 'static, Z: Synchronization> {
    driver: &'a mut SessionDriver<T, C, Z>,
    armed: bool,
}
impl<T: Transport, C: Clock + 'static, Z: Synchronization> Drop for PollGuard<'_, T, C, Z> {
    fn drop(&mut self) {
        if self.armed {
            self.driver.h.change(|s, e| {
                s.record_failure(Code::INTERNAL_ERROR.into());
                s.completion.get_or_insert(Completion::DriverDropped);
                s.shutdown(e);
            });
            self.driver.end_tree();
        }
    }
}
impl<T: Transport, C: Clock + 'static, Z: Synchronization> SessionDriver<T, C, Z> {
    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<SessionEnd<Arc<T::Error>>> {
        if let Some(close) = &mut self.close
            && let Poll::Ready(result) = close.as_mut().poll(cx)
        {
            self.close = None;
            if let Err(err) = result {
                let source = Arc::new(err);
                let failure = self.h.bind(TransportError::Close(source.clone()));
                self.shutdown(Some(Completion::CloseFailed(failure)));
                return Poll::Ready(SessionEnd::Failed(source));
            }
        }
        Poll::Pending
    }
    fn poll_session(&mut self, cx: &mut Context<'_>) -> Poll<SessionEnd<Arc<T::Error>>> {
        let d = self;
        if d.host
            .as_ref()
            .is_none_or(|w| !w.task.will_wake(cx.waker()))
        {
            d.host = Some(Routes::new(cx, &d.ready));
            d.ready.fetch_or(ALL, Ordering::Release);
        }
        if d.h.shared.with(|s| s.completion.is_some()) {
            d.shutdown(None);
            return Poll::Ready(SessionEnd::Local);
        }
        let closing_started = d.close.is_some();
        if closing_started && let Poll::Ready(end) = d.poll_close(cx) {
            return Poll::Ready(end);
        }
        if let Poll::Ready(end) = d.end.as_mut().poll(cx) {
            let cause: (CloseCause, Bytes) = match &end {
                SessionEnd::Peer {
                    signal: mystia_transport::Observation::Application(c),
                    reason,
                } => (Code(*c).into(), reason.clone()),
                SessionEnd::Local => (Code::NO_ERROR.into(), Bytes::new()),
                _ => (Code::INTERNAL_ERROR.into(), Bytes::new()),
            };
            let old = d.h.shared.with(|s| {
                if matches!(end, SessionEnd::Peer { .. })
                    && !matches!(s.close, Some((CloseCause::Protocol(_), _)))
                {
                    s.close.replace(cause.clone())
                } else {
                    s.close.get_or_insert_with(|| cause.clone());
                    None
                }
            });
            drop(old);
            d.shutdown(Some(Completion::TransportEnded));
            use mystia_transport::Observation;
            return Poll::Ready(match end {
                SessionEnd::Local => SessionEnd::Local,
                SessionEnd::Failed(e) => SessionEnd::Failed(Arc::new(e)),
                SessionEnd::Peer { reason, signal } => SessionEnd::Peer {
                    reason,
                    signal: match signal {
                        Observation::Application(n) => Observation::Application(n),
                        Observation::Transport { code, source } => Observation::Transport {
                            code,
                            source: Arc::new(source),
                        },
                        Observation::Failed(e) => Observation::Failed(Arc::new(e)),
                    },
                },
            });
        }
        // A peer close can precede delivery of SessionEnd. During this
        // interval stream failures are consequences of transport shutdown.
        if d.tree.is_some() && d.h.io.close_state() != mystia_transport::CloseState::Open {
            d.h.shared.with(|s| s.transport_closing = true);
            d.shutdown(None);
        }
        if d.tree.is_some() {
            // One scan per host turn. A partial frame write schedules a
            // continuation, leaving a turn for crossing peer messages before
            // a subsequent write can finish and retire the request stream.
            let mask = d.ready.swap(0, Ordering::AcqRel) & ALL;
            let mut w = Some(
                d.host
                    .as_ref()
                    .expect("registered driver")
                    .application
                    .clone(),
            );
            let run = d.h.change(|s, e| {
                e.discard(core::mem::replace(&mut s.driver, w.take()));
                s.close.is_none()
            });
            if run && let Err(cause) = d.drive(mask) {
                d.h.shared.with(|s| s.record_failure(cause));
            }
            if let Some((cause, reason)) = d.h.shared.with(|s| s.close.clone()) {
                d.shutdown(None);
                d.close = Some(Box::pin(closing(d.h.io.clone(), cause.code(), reason)));
            }
        }
        if !closing_started && d.close.is_some() {
            return d.poll_close(cx);
        }
        Poll::Pending
    }
}
impl<T: Transport, C: Clock + 'static, Z: Synchronization> Drop for SessionDriver<T, C, Z> {
    fn drop(&mut self) {
        self.shutdown(Some(Completion::DriverDropped))
    }
}
pub(super) fn due<I: Copy + Ord>(at: Option<I>, now: I, next: &mut Option<I>) -> bool {
    if let Some(at) = at {
        if at <= now {
            return true;
        }
        if next.is_none_or(|other| at < other) {
            *next = Some(at)
        }
    }
    false
}
