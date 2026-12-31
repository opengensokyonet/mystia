use super::*;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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
use nitori_sync::{MutState, Turn, TurnQueue, Wait, WaitQueue, wakes::Wakes};

// One stable projection per live interest. A ticket holds the bucket alive
// until its intrusive nodes have detached, even across session shutdown.
#[derive(Default)]
pub(super) struct Bucket {
    queue: WaitQueue,
    turns: TurnQueue,
    generation: u64,
    users: usize,
}
impl Bucket {
    fn notify(&mut self, wakes: &mut Wakes) {
        self.generation = self
            .generation
            .checked_add(1)
            .expect("internal notification counter exhausted");
        self.queue.wake_all(wakes)
    }
}
#[derive(Default)]
pub(super) struct Waiters {
    count: usize,
    buckets: BTreeMap<Interest, Bucket>,
}
impl Waiters {
    pub fn signal<T: Transport, Z: Synchronization>(
        &mut self,
        key: Interest,
        e: &mut Effects<T, Z>,
    ) {
        if let Some(bucket) = self.buckets.get_mut(&key) {
            bucket.notify(&mut e.notify)
        }
    }
    pub fn all<T: Transport, Z: Synchronization>(&mut self, e: &mut Effects<T, Z>) {
        for bucket in self.buckets.values_mut() {
            bucket.turns.close(&mut e.notify);
            bucket.notify(&mut e.notify);
        }
    }
}
pub(super) struct Ticket<'a, T: Transport, C: Clock, Z: Synchronization> {
    h: &'a SessionHandle<T, C, Z>,
    key: Interest,
    registered: bool,
    pub consumed: bool,
}
impl<T: Transport, C: Clock, Z: Synchronization> MutState for Ticket<'_, T, C, Z> {
    type State = Bucket;
    fn with_mut<R>(&mut self, op: impl FnOnce(&mut Bucket) -> R) -> R {
        self.with(op)
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SharedState for Ticket<'_, T, C, Z> {
    fn with<R>(&self, op: impl FnOnce(&mut Bucket) -> R) -> R {
        self.h
            .shared
            .with(|s| op(s.wait.buckets.get_mut(&self.key).expect("live ticket")))
    }
}
impl<'a, T: Transport, C: Clock, Z: Synchronization> Ticket<'a, T, C, Z> {
    pub fn new(h: &'a SessionHandle<T, C, Z>, key: Interest) -> Self {
        Self {
            h,
            key,
            registered: false,
            consumed: false,
        }
    }
    pub fn register(
        &mut self,
        s: &mut State<T, C, Z>,
        key: Interest,
    ) -> Result<(), WaitLimitError> {
        if !self.registered {
            if s.wait.count >= s.cfg.waiters {
                return Err(WaitLimitError);
            }
            self.key = key;
            s.wait.buckets.entry(key).or_default().users += 1;
            s.wait.count += 1;
            self.registered = true;
        }
        Ok(())
    }
    pub async fn changed(&self, generation: u64) {
        let mut wait = pin!(Wait::new(self, |b| &mut b.queue));
        poll_fn(|cx| wait.as_mut().poll_if(cx, |b| b.generation == generation)).await;
    }
    pub fn generation(&self, s: &State<T, C, Z>) -> u64 {
        s.wait.buckets[&self.key].generation
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for Ticket<'_, T, C, Z> {
    fn drop(&mut self) {
        if !self.registered {
            return;
        }
        self.h.change(|s, e| {
            s.wait.count -= 1;
            let b = s.wait.buckets.get_mut(&self.key).expect("live ticket");
            b.users -= 1;
            if b.users == 0 {
                s.wait.buckets.remove(&self.key);
            }
            if !self.consumed
                && let Interest::Send(id) = self.key
            {
                s.plane.withdraw(id);
                s.kick(e)
            }
        })
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    pub(super) async fn wait_for<V>(
        &self,
        key: Interest,
        mut get: impl FnMut(&mut State<T, C, Z>) -> Option<V>,
    ) -> Result<V, WaitError> {
        let single = matches!(
            key,
            Interest::Request | Interest::Packet | Interest::Subgroup
        );
        let mut ticket = Ticket::new(self, key);
        let first = self.shared.with(|s| {
            if (!single || !s.wait.buckets.contains_key(&key))
                && let Some(v) = get(s)
            {
                return Ok(Some(v));
            }
            if s.completion.is_some() || s.transport_closing || s.close.is_some() {
                return Err(s.protocol_error().map_or(
                    WaitError::Closed {
                        source: ClosedError,
                    },
                    |source| WaitError::Protocol { source },
                ));
            }
            ticket
                .register(s, key)
                .map_err(|source| WaitError::WaitLimit { source })?;
            Ok(None)
        })?;
        if let Some(v) = first {
            return Ok(v);
        }
        // Only the front consumer registers for data. Cancellation of a
        // granted turn passes the right to recheck to exactly one successor.
        let mut turn = pin!(Turn::new(&ticket, |b| &mut b.turns));
        let _grant = if single {
            turn.as_mut().acquire().await
        } else {
            None
        };
        loop {
            let next = self.shared.with(|s| {
                if let Some(v) = get(s) {
                    return Ok(Ok(v));
                }
                if s.completion.is_some() || s.transport_closing || s.close.is_some() {
                    return Err(s.protocol_error().map_or(
                        WaitError::Closed {
                            source: ClosedError,
                        },
                        |source| WaitError::Protocol { source },
                    ));
                }
                Ok(Err(ticket.generation(s)))
            })?;
            match next {
                Ok(v) => return Ok(v),
                Err(epoch) => ticket.changed(epoch).await,
            }
        }
    }
}
enum Stop<T: Transport, Z: Synchronization> {
    Signal {
        rx: T::Receive,
        code: StreamCode,
    },
    Evict {
        rx: T::Receive,
        terminal: data::ReaderTerminal<T, Z>,
    },
}

pub(super) struct Effects<T: Transport, Z: Synchronization> {
    pub acks: Vec<data::PendingAck<T, Z>>,
    pub reset: Vec<(T::Send, u32)>,
    stop: Vec<Stop<T, Z>>,
    pub parameters: Vec<Vec<Parameter>>,
    pub commands: Vec<request::Command>,
    pub packets: Vec<Datagram>,
    pub deliveries: Vec<DeliveryReport<SharedTransportError<T>>>,
    pub retired_io: Vec<alloc::sync::Arc<data::Registration>>,
    pub notify_io: Vec<alloc::sync::Arc<data::Registration>>,
    notify: Wakes,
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
            retired_io: vec![],
            notify_io: vec![],
            notify: Wakes::new(),
        }
    }
    pub fn has_teardown(&self) -> bool {
        !(self.reset.is_empty() && self.acks.is_empty() && self.stop.is_empty())
    }
    pub fn stop(&mut self, rx: T::Receive, code: StreamCode) {
        self.stop.push(Stop::Signal { rx, code })
    }
    pub fn evict(&mut self, rx: T::Receive, terminal: data::ReaderTerminal<T, Z>) {
        self.stop.push(Stop::Evict { rx, terminal })
    }
    pub fn discard(&mut self, w: Option<Waker>) {
        if let Some(w) = w {
            self.notify.discard(w)
        }
    }
    pub fn wake(&mut self, w: Option<Waker>) {
        if let Some(w) = w {
            self.notify.wake(w)
        }
    }
}
impl<T: Transport, Z: Synchronization> Effects<T, Z> {
    pub fn execute<C: Clock>(mut self, h: &SessionHandle<T, C, Z>) {
        let mut steps = nitori_sync::unwinding::Steps::new();
        for mut ack in self.acks.drain(..) {
            steps.run(move || {
                // Its terminal flag was installed before the task was removed.
                let aborted = ack.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                match aborted {
                    Poll::Ready(result) => h.reset_result(result.map(|_| ())),
                    Poll::Pending => h.change(|s, e| s.fail(Code::INTERNAL_ERROR, e)),
                }
            });
        }
        for (mut tx, code) in self.reset.drain(..) {
            steps.run(move || h.reset_result(tx.reset(code)));
        }
        for stop in self.stop.drain(..) {
            match stop {
                Stop::Signal { mut rx, code } => {
                    steps.run(move || h.stop_result(rx.stop_sending(signal(code))))
                }
                Stop::Evict { mut rx, terminal } => {
                    // An empty read consumes no bytes and can surface a RESET
                    // already delivered before local priority eviction. Never
                    // wait for a future signal or synthesize a peer error.
                    steps.run(|| {
                        let mut cx = Context::from_waker(Waker::noop());
                        let observed =
                            match Pin::new(&mut rx).poll_read(&mut cx, &mut &mut [0u8; 0][..]) {
                                Poll::Ready(Err(source)) => {
                                    match T::Receive::peer_reset_code(&source) {
                                        mystia_transport::Observation::Failed(_) => {
                                            h.report(TransportError::Read(source));
                                            None
                                        }
                                        _ => Some(h.read_failure(source)),
                                    }
                                }
                                _ => None,
                            };
                        terminal.settle_eviction(observed);
                    });
                    steps.run(move || {
                        h.stop_result(rx.stop_sending(signal(StreamCode::EXCESSIVE_LOAD)))
                    });
                }
            }
        }
        for target in self.notify_io.drain(..) {
            steps.run(move || target.notify())
        }
        steps.run(|| self.notify.flush());
        steps.finish();
    }
}
