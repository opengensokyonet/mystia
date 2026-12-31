//! Wait registrations. Only stream creation and acceptance are single-slot
//! events. Poll-based IO follows the per-handle broadcast contract.
use super::*;
use alloc::sync::Arc;
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Event {
    Open(usize, usize),
    Accept(usize, usize),
    Credit(usize, usize),
    Shutdown,
    Read(u64, usize),
    Write(u64, usize),
    Stop(u64, usize),
    Ack(u64, usize),
    Datagram(usize),
}
pub(super) struct Registration {
    key: Arc<()>,
    event: Event,
    waker: Option<Waker>,
}
#[derive(Default)]
pub(super) struct Deferred {
    wake: nitori_sync::wakes::Wakes,
    pub bytes: Vec<Bytes>,
}
pub(super) fn change<T>(
    shared: &impl SharedState<State = State>,
    op: impl FnOnce(&mut State, &mut Deferred) -> T,
) -> T {
    let mut done = Deferred::default();
    let result = shared.with(|state| op(state, &mut done));
    done.wake.flush();
    result
}
impl State {
    fn available(&self, event: Event) -> bool {
        matches!(self.shutdown, Shutdown::Open)
            && match event {
                Event::Open(side, d) => self.credit(side, d),
                Event::Accept(side, d) => !self.sides[side].incoming[d].is_empty(),
                _ => false,
            }
    }
    pub(super) fn one(&mut self, event: Event, done: &mut Deferred) {
        for r in &mut self.waiters {
            if r.event == event {
                if let Some(w) = r.waker.take() {
                    done.wake.wake(w)
                }
                break;
            }
        }
    }
    pub(super) fn broadcast(&mut self, event: Event, done: &mut Deferred) {
        self.broadcast_matching(|e| e == event, done)
    }
    pub(super) fn broadcast_matching(
        &mut self,
        matches: impl Fn(Event) -> bool,
        done: &mut Deferred,
    ) {
        self.waiters.retain_mut(|r| {
            if !matches(r.event) {
                return true;
            }
            if let Some(task) = r.waker.take() {
                done.wake.wake(task)
            }
            false
        })
    }
    pub(super) fn wake_all(&mut self, done: &mut Deferred) {
        for w in self.waiters.drain(..).filter_map(|r| r.waker) {
            done.wake.wake(w)
        }
    }
}
pub(super) struct Wait<Z: Synchronization> {
    shared: Shared<Z>,
    event: Event,
    key: Arc<()>,
}
impl<Z: Synchronization> Wait<Z> {
    pub(super) fn new(shared: &Shared<Z>, event: Event) -> Self {
        Self {
            shared: shared.clone(),
            event,
            key: Arc::new(()),
        }
    }
    pub(super) fn remove(&self, s: &mut State, done: &mut Deferred) -> bool {
        if let Some(i) = s
            .waiters
            .iter()
            .position(|r| Arc::ptr_eq(&r.key, &self.key))
            && let Some(r) = s.waiters.remove(i)
        {
            let notified = r.waker.is_none();
            if let Some(old) = r.waker {
                done.wake.discard(old)
            }
            return notified;
        }
        false
    }
    pub(super) fn poll<T>(
        &mut self,
        cx: &Context<'_>,
        op: impl FnOnce(&mut State, &mut Deferred) -> Poll<T>,
    ) -> Poll<T> {
        let mut fresh = Some(cx.waker().clone());
        change(&self.shared, |s, done| {
            let result = op(s, done);
            if result.is_pending() {
                if let Some(slot) = s
                    .waiters
                    .iter_mut()
                    .find(|r| Arc::ptr_eq(&r.key, &self.key))
                {
                    if let Some(old) = core::mem::replace(&mut slot.waker, fresh.take()) {
                        done.wake.discard(old)
                    }
                } else {
                    s.waiters.push_back(Registration {
                        key: self.key.clone(),
                        event: self.event,
                        waker: fresh.take(),
                    })
                }
            } else if self.remove(s, done) && s.available(self.event) {
                s.one(self.event, done)
            }
            result
        })
    }
}
impl<Z: Synchronization> Drop for Wait<Z> {
    fn drop(&mut self) {
        change(&self.shared, |s, done| {
            if self.remove(s, done) && s.available(self.event) {
                s.one(self.event, done)
            }
        })
    }
}
