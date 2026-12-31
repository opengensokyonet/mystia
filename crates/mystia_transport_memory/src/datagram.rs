use super::*;
use core::pin::Pin;
use nitori_call::family_receiver;
use nitori_io::{ReceiveItem, SendItem, Value};
/// An independent datagram poll handle. Dropping it revokes the pending read.
#[must_use = "retain the datagram endpoint to exchange packets"]
pub struct MemoryDatagrams<Z: Synchronization> {
    side: usize,
    wait: Wait<Z>,
    shared: Shared<Z>,
}
family_receiver!(impl [Z: Synchronization] for MemoryDatagrams<Z>);
impl<Z: Synchronization> Unpin for MemoryDatagrams<Z> {}
impl<Z: Synchronization> MemoryDatagrams<Z> {
    pub(super) fn new(t: &MemoryTransport<Z>) -> Self {
        Self {
            side: t.side,
            wait: Wait::<Z>::new(&t.shared, Event::Datagram(t.side)),
            shared: t.shared.clone(),
        }
    }
}
impl<Z: Synchronization> MemoryTransport<Z> {
    /// Change the peer capacity observed by this endpoint on subsequent sends.
    pub fn set_datagram_limits(&self, limits: Option<DatagramLimits>) {
        self.shared.with(|s| s.sides[self.side].limits = limits)
    }
    /// Drop the next accepted outgoing datagram.
    pub fn drop_next_datagram(&self) {
        self.shared.with(|s| s.sides[self.side].drop_next = true)
    }
    /// Place subsequent arrivals at the front of this endpoint's queue.
    pub fn reverse_datagrams(&self, reverse: bool) {
        self.shared.with(|s| s.sides[self.side].reverse = reverse)
    }
}
fn charge(n: usize) -> Option<usize> {
    n.checked_add(size_of::<Bytes>())
}
impl<Z: Synchronization> ReceiveItem for MemoryDatagrams<Z> {
    type Item = Bytes;
    type Metadata = ();
    type Error = MemoryError;
    fn poll_receive_item<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Value<Bytes, ()>>>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        this.wait.poll(cx, |s, _| {
            s.open()?;
            let side = &mut s.sides[this.side];
            let Some(value) = side.packets.pop_front() else {
                return Poll::Pending;
            };
            side.charge -= value.len() + size_of::<Bytes>();
            if side.packets.is_empty() {
                side.packets = VecDeque::new()
            }
            Poll::Ready(Ok(Some(Value {
                value,
                metadata: (),
            })))
        })
    }
}
impl<Z: Synchronization> SendItem<Bytes, ()> for MemoryDatagrams<Z> {
    type Report = ();
    type Error = MemoryError;
    fn poll_send_item<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        _: &mut Context<'_>,
        slot: &mut Option<Value<Bytes, &()>>,
    ) -> Poll<Result<Option<()>>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        Poll::Ready(wait::change(&this.shared, |s, done| {
            s.open()?;
            let Some(item) = slot.as_ref() else {
                return Ok(None);
            };
            let sender = &mut s.sides[this.side];
            let limit = sender.limits.ok_or(MemoryError::DatagramUnsupported)?.peer;
            if item.value.len() > limit {
                return Err(MemoryError::TooLarge { limit });
            }
            let discard = core::mem::take(&mut sender.drop_next);
            let receiver = &mut s.sides[1 - this.side];
            if discard {
                if let Some(item) = slot.take() {
                    done.bytes.push(item.value)
                }
                return Ok(Some(()));
            }
            let available = s.config.datagram_budget - receiver.charge;
            let cost = charge(item.value.len())
                .filter(|cost| *cost <= available)
                .ok_or(MemoryError::QueueFull { available })?;
            if let Some(item) = slot.take() {
                receiver.charge += cost;
                if receiver.reverse {
                    receiver.packets.push_front(item.value)
                } else {
                    receiver.packets.push_back(item.value)
                }
                s.broadcast(Event::Datagram(1 - this.side), done);
            }
            Ok(Some(()))
        }))
    }
}
