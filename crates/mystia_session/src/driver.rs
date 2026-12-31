use super::*;
use alloc::{sync::Arc, task::Wake};
use core::marker::PhantomData;
use core::sync::atomic::{AtomicU8, Ordering};

const CONTROL: u8 = 1;
const REQUEST: u8 = 2;
const NAMESPACE: u8 = 4;
const DATA: u8 = 8;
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
        self.mask.fetch_or(self.bits, Ordering::Release);
        self.host.wake_by_ref()
    }
}
fn route(cx: &Context<'_>, mask: &Arc<AtomicU8>, bits: u8) -> Waker {
    Waker::from(Arc::new(Ready {
        mask: mask.clone(),
        bits,
        host: cx.waker().clone(),
    }))
}
use data::Data;
use nitori_driver::{
    component::{ArgsOf, Build, Component, Part, PartList},
    composition,
    driver::{Driver, OuterWake, ViewField},
    export_needs,
    id::Numbered,
    need::{Mut, Pos, View},
    part,
    structure::{KeyAddress, NodeKind},
};
use nitori_driver_timer::{TimerCallPriority, TimerTable};
use nitori_hetero::{List, list, list::List0};
use request::{Namespaces, Requests};

#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy)]
enum Priority {
    Data,
    Timer,
    Request,
    Control,
}
impl TimerCallPriority for Priority {
    const TIMER_CALL: Self = Self::Timer;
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
    impl<T:Transport,C:Clock+'static> for Tree<T,C>: Root,C,Priority;
    parts [ControlPart<T,C>,SubscriptionPart<T,C>,PublishNamespacePart<T,C>,nitori_driver_timer::Part<Tree<T,C>>,DataPlanePart<T,C>];
    views { RootView for Root; }
}
type Ending<T: Transport> = impl Future<Output = SessionEnd<T::Error>>;
#[define_opaque(Ending)]
fn ending<T: Transport>(io: T) -> Ending<T> {
    async move { io.ended().await }
}
type Closing<T: Transport> = impl Future<Output = core::result::Result<(), T::Error>>;
#[define_opaque(Closing)]
fn closing<T: Transport>(io: T, code: Code, reason: Bytes) -> Closing<T> {
    async move { io.close(code.0 as u32, reason).await }
}

/// The sole owner of live protocol tasks. Dropping it revokes application access.
/// The driver resolves to a transport SessionEnd. A failed close shares its
/// original error with the application close operation through an Arc.
#[must_use = "poll the driver alongside the underlying transport"]
pub struct SessionDriver<T: Transport, C: Clock + 'static, Z: Synchronization> {
    h: SessionHandle<T, C, Z>,
    tree: Option<Driver<Tree<T, C>>>,
    ready: Arc<AtomicU8>,
    host: Option<Waker>,
    end: Task<Ending<T>>,
    close: Option<Task<Closing<T>>>,
}
impl<T: Transport, C: Clock + 'static, Z: Synchronization> Unpin for SessionDriver<T, C, Z> {}

impl<T: Transport, C: Clock + 'static, Z: Synchronization> SessionDriver<T, C, Z> {
    pub(super) fn start(h: SessionHandle<T, C, Z>, setup: Bytes) -> Self {
        let mut tree = Driver::<Tree<T, C>>::new(
            h.clock.clone(),
            (),
            list![(), (), (), (), ()],
            Priority::Data,
        );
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
            tree: Some(tree),
            ready: Arc::new(AtomicU8::new(ALL)),
            host: None,
            end: Box::pin(ending(h.io.clone())),
            h,
            close: None,
        }
    }
    fn step(&mut self, cx: &mut Context<'_>) -> core::result::Result<(), Code> {
        let h = &self.h;
        let mut outer = OuterWake::new();
        let tree = self.tree.as_mut().ok_or(Code::INTERNAL_ERROR)?;
        let mut poison = Poison::new(h);
        let mut d = tree.with_deferred_wake(&mut outer);
        let root = KeyAddress::here();
        // The following internal wakes are consumed synchronously. Do not
        // signal the previous host registration just for this scheduling pass.
        let _ = d.poll(Waker::noop().clone());
        let scheduled = self.ready.swap(0, Ordering::Acquire);
        d.operate(&root, |v| {
            macro_rules! schedule {
                ($bit:ident,$tag:ident,$ty:ident,$priority:ident) => {
                    if scheduled & $bit != 0 {
                        v.wakes.wake(
                            &ViewField::<Work<$tag, $ty<T, C>>>::waker(&v),
                            Priority::$priority,
                        );
                    }
                };
            }
            schedule!(CONTROL, ControlTag, Control, Control);
            schedule!(REQUEST, SubscriptionTag, Requests, Request);
            schedule!(NAMESPACE, NamespaceTag, Namespaces, Request);
            schedule!(DATA, DataTag, Data, Data);
        })
        .map_err(|_| Code::INTERNAL_ERROR)?
        .ok_or(Code::INTERNAL_ERROR)?;
        let _ = d.poll(Waker::noop().clone());
        let work = d
            .operate(&root, |mut v| {
                let mut mask = 0;
                macro_rules! take {
                    ($bit:ident,$tag:ident,$ty:ident) => {{
                        let slot = ViewField::<Work<$tag, $ty<T, C>>>::field_mut(&mut v);
                        if core::mem::take(&mut slot.2) {
                            mask |= $bit
                        }
                        slot.0.take()
                    }};
                }
                let jobs = (
                    take!(CONTROL, ControlTag, Control),
                    take!(REQUEST, SubscriptionTag, Requests),
                    take!(NAMESPACE, NamespaceTag, Namespaces),
                    take!(DATA, DataTag, Data),
                );
                (mask, jobs)
            })
            .map_err(|_| Code::INTERNAL_ERROR)?
            .ok_or(Code::INTERNAL_ERROR)?;
        let (
            mut mask,
            (Some(mut control), Some(mut requests), Some(mut namespaces), Some(mut data)),
        ) = work
        else {
            return Err(Code::INTERNAL_ERROR);
        };
        let mut guard = Poison::new(h);
        let mut deadlines = [None; 4];
        let result = (|| {
            if mask & CONTROL != 0 {
                let w = route(cx, &self.ready, CONTROL);
                control.poll(h, &mut Context::from_waker(&w), &mut deadlines[0])?;
                // SETUP completion releases request admission.
                mask |= REQUEST;
            }
            if h.shared.with(|s| s.open().is_ok()) {
                if mask & REQUEST != 0 {
                    let w = route(cx, &self.ready, REQUEST);
                    requests.poll(
                        h,
                        &mut Context::from_waker(&w),
                        &mut namespaces,
                        &mut deadlines[1],
                    )?;
                    // Classification can transfer a pipe or bind an alias.
                    mask |= NAMESPACE | DATA;
                }
                if mask & NAMESPACE != 0 {
                    let w = route(cx, &self.ready, NAMESPACE);
                    namespaces.poll(h, &mut Context::from_waker(&w), &mut deadlines[2])?;
                }
            }
            if mask & DATA != 0 {
                h.expire(&mut deadlines[3])?;
                let w = route(cx, &self.ready, DATA);
                data.poll(
                    h,
                    &mut Context::from_waker(&w),
                    &mut control,
                    &mut deadlines[3],
                )?;
            }
            Ok::<(), CloseCause>(())
        })();
        if let Err(cause) = result {
            h.change(|s, e| {
                s.fail(cause, e);
                s.shutdown(e)
            });
            guard.disarm();
            poison.disarm();
            return Ok(());
        }
        d.operate(&root, |mut v| {
            macro_rules! arm {
                ($i:literal,$bit:ident,$tag:ident,$ty:ident,$priority:ident) => {
                    if mask & $bit != 0 {
                        let w = ViewField::<Work<$tag, $ty<T, C>>>::waker(&v);
                        let table = ViewField::<TimerTable<C, Priority>>::field_mut(&mut v);
                        if let Some(at) = deadlines[$i] {
                            table.set(at, &w, Priority::$priority)
                        } else {
                            table.clear(&w)
                        }
                    }
                };
            }
            arm!(0, CONTROL, ControlTag, Control, Control);
            arm!(1, REQUEST, SubscriptionTag, Requests, Request);
            arm!(2, NAMESPACE, NamespaceTag, Namespaces, Request);
            arm!(3, DATA, DataTag, Data, Timer);
            ViewField::<Work<ControlTag, Control<T, C>>>::field_mut(&mut v).0 = Some(control);
            ViewField::<Work<SubscriptionTag, Requests<T, C>>>::field_mut(&mut v).0 =
                Some(requests);
            ViewField::<Work<NamespaceTag, Namespaces<T, C>>>::field_mut(&mut v).0 =
                Some(namespaces);
            ViewField::<Work<DataTag, Data<T, C>>>::field_mut(&mut v).0 = Some(data);
        })
        .map_err(|_| Code::INTERNAL_ERROR)?
        .ok_or(Code::INTERNAL_ERROR)?;
        let _ = d.poll(cx.waker().clone());
        // A clock can advance after the last scan but before the timer
        // call arms. A fired entry must cause another complete scan.
        let fired = d
            .operate(&root, |v| {
                ViewField::<Work<ControlTag, Control<T, C>>>::field(&v).2
                    || ViewField::<Work<SubscriptionTag, Requests<T, C>>>::field(&v).2
                    || ViewField::<Work<NamespaceTag, Namespaces<T, C>>>::field(&v).2
                    || ViewField::<Work<DataTag, Data<T, C>>>::field(&v).2
            })
            .map_err(|_| Code::INTERNAL_ERROR)?
            .ok_or(Code::INTERNAL_ERROR)?;
        guard.disarm();
        poison.disarm();
        if fired {
            cx.waker().wake_by_ref()
        }
        Ok(())
    }
    fn shutdown(&mut self, mut completion: Option<Completion<Diagnostic<T, Z>>>) {
        self.h.change(|s, e| {
            if s.completion.is_none() {
                s.completion = completion.take();
            }
            s.shutdown(e);
        });
        if let Some(mut tree) = self.tree.take() {
            drop(tree.take_ended())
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
            self.driver.h.change(|s, e| s.fail(Code::INTERNAL_ERROR, e));
            self.driver.shutdown(Some(Completion::DriverDropped))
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
        if d.host.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
            d.host = Some(cx.waker().clone());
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
            let mut w = Some(route(cx, &d.ready, ALL));
            let run = d.h.change(|s, e| {
                e.retired
                    .extend(core::mem::replace(&mut s.driver, w.take()));
                s.close.is_none()
            });
            if run && let Err(code) = d.step(cx) {
                d.h.change(|s, e| s.fail(code, e))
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
