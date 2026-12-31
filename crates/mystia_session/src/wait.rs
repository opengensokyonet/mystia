use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Interest {
    Setup,
    Opening,
    Goaway,
    End,
    Request,
    Subgroup,
    Packet,
    Event(RequestId),
    Send(SlotId),
    Revoke(RequestId),
}
struct Entry {
    id: u64,
    key: Interest,
    waker: Option<Waker>,
}
#[derive(Default)]
pub(super) struct Waiters {
    next: u64,
    queue: VecDeque<Entry>,
}
impl Waiters {
    pub fn register<T: Transport, Z: Synchronization>(
        &mut self,
        ticket: &mut Option<u64>,
        key: Interest,
        fresh: &mut Option<Waker>,
        max: usize,
        e: &mut Effects<T, Z>,
    ) -> SessionResult<T, Z, ()> {
        if let Some(id) = *ticket {
            let row = self
                .queue
                .iter_mut()
                .find(|r| r.id == id)
                .expect("only dropping the owning ticket removes its wait entry");
            e.retired
                .extend(core::mem::replace(&mut row.waker, fresh.take()));
        } else {
            if self.queue.len() >= max {
                return Err(SessionError::WaitLimit);
            }
            let id = self.next;
            self.next = id.checked_add(1).ok_or(SessionError::Exhausted)?;
            self.queue.push_back(Entry {
                id,
                key,
                waker: fresh.take(),
            });
            *ticket = Some(id)
        }
        Ok(())
    }
    pub fn signal<T: Transport, Z: Synchronization>(
        &mut self,
        key: Interest,
        e: &mut Effects<T, Z>,
    ) {
        for row in self.queue.iter_mut().filter(|r| r.key == key) {
            if let Some(w) = row.waker.take() {
                e.wake(Some(w));
                if matches!(
                    key,
                    Interest::Request | Interest::Packet | Interest::Subgroup
                ) {
                    break;
                }
            }
        }
    }
    pub fn all<T: Transport, Z: Synchronization>(&mut self, e: &mut Effects<T, Z>) {
        for row in &mut self.queue {
            e.wake(row.waker.take())
        }
    }
}
pub(super) struct Ticket<'a, T: Transport, C: Clock, Z: Synchronization> {
    pub h: &'a SessionHandle<T, C, Z>,
    pub key: Interest,
    pub id: Option<u64>,
    pub consumed: bool,
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for Ticket<'_, T, C, Z> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        self.h.change(|s, e| {
            if let Some(i) = s.wait.queue.iter().position(|r| r.id == id) {
                let old = s.wait.queue.remove(i).unwrap().waker;
                if !self.consumed
                    && let Interest::Send(key) = self.key
                {
                    s.plane.withdraw(key);
                    s.kick(e);
                }
                let relay = !self.consumed
                    && old.is_none()
                    && match self.key {
                        Interest::Request => !s.incoming.is_empty(),
                        Interest::Packet => s.plane.has_packet(),
                        Interest::Subgroup => s.plane.has_reader(),
                        _ => false,
                    };
                e.retired.extend(old);
                if relay {
                    s.wait.signal(self.key, e)
                }
            }
        });
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    pub(super) async fn wait_for<V>(
        &self,
        key: Interest,
        mut get: impl FnMut(&mut State<T, C, Z>) -> Option<V>,
    ) -> SessionResult<T, Z, V> {
        let mut ticket = Ticket {
            h: self,
            key,
            id: None,
            consumed: false,
        };
        poll_fn(|cx| {
            let mut fresh = Some(cx.waker().clone());
            self.change(|s, e| {
                if let Some(v) = get(s) {
                    ticket.consumed = true;
                    return Poll::Ready(Ok(v));
                }
                if s.completion.is_some() || s.transport_closing || s.close.is_some() {
                    return Poll::Ready(Err(s.protocol_error().unwrap_or(SessionError::Closed)));
                }
                s.wait
                    .register(&mut ticket.id, key, &mut fresh, s.cfg.waiters, e)?;
                Poll::Pending
            })
        })
        .await
    }
}
// Individual guards keep later wake obligations alive if an earlier wake unwinds.
struct Notify(Option<Waker>);
impl Drop for Notify {
    fn drop(&mut self) {
        if let Some(w) = self.0.take() {
            w.wake()
        }
    }
}
pub(super) struct Effects<T: Transport, Z: Synchronization> {
    pub acks: Vec<data::PendingAck<T, Z>>,
    pub reset: Vec<(T::Send, u32)>,
    pub stop: Vec<(T::Receive, u32)>,
    pub parameters: Vec<Vec<Parameter>>,
    pub commands: Vec<request::Command>,
    pub packets: Vec<Datagram>,
    pub deliveries: Vec<DeliveryReport<Diagnostic<T, Z>>>,
    pub retired: Vec<Waker>,
    pub retired_io: Vec<alloc::sync::Arc<data::Registration>>,
    pub notify_io: Vec<alloc::sync::Arc<data::Registration>>,
    notify: Vec<Notify>,
}
impl<T: Transport, Z: Synchronization> Effects<T, Z> {
    pub fn new() -> Self {
        Self {
            reset: vec![],
            acks: vec![],
            stop: vec![],
            parameters: vec![],
            commands: vec![],
            packets: vec![],
            deliveries: vec![],
            retired: vec![],
            retired_io: vec![],
            notify_io: vec![],
            notify: vec![],
        }
    }
    pub fn wake(&mut self, w: Option<Waker>) {
        if w.is_some() {
            self.notify.push(Notify(w))
        }
    }
}
impl<T: Transport, Z: Synchronization> Effects<T, Z> {
    pub fn execute<C: Clock>(mut self, h: &SessionHandle<T, C, Z>) {
        for mut ack in self.acks.drain(..) {
            // Its terminal flag was installed before the task was removed.
            let aborted = ack.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            match aborted {
                Poll::Ready(result) => h.reset_result(result.map(|_| ())),
                Poll::Pending => h.change(|s, e| s.fail(Code::INTERNAL_ERROR, e)),
            }
        }
        for (mut tx, code) in self.reset.drain(..) {
            h.reset_result(tx.reset(code));
        }
        for (mut rx, code) in self.stop.drain(..) {
            h.stop_result(rx.stop_sending(code));
        }
        for target in self.notify_io.drain(..) {
            target.notify()
        }
    }
}
