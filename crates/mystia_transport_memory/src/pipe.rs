use super::*;
use bytes::{Buf, BufMut};
use core::{num::NonZeroUsize, pin::Pin};
use nitori_call::family_receiver;
use nitori_io::{ChunkSegment, Read, ReadChunk, ReadSegment, Skip, Write, WriteSegment};
use wait::change;

#[derive(Default)]
pub(super) struct Pipe {
    buffer: VecDeque<u8>,
    written: u64,
    stop: Option<PeerCode>,
    reset: Option<PeerCode>,
    pub end: Option<CommittedEnd>,
    pub acked: bool,
}
impl Pipe {
    fn writable(&self) -> Result<()> {
        if let Some(code) = self.stop {
            return Err(MemoryError::Stopped { code });
        }
        if self.end.is_some() {
            return Err(MemoryError::Finished);
        }
        Ok(())
    }
    fn stop(&mut self, code: PeerCode) {
        self.stop.get_or_insert(code);
        self.buffer = VecDeque::new();
    }
}
struct Half<Z: Synchronization> {
    shared: Shared<Z>,
    id: u64,
    side: usize,
    sender: bool,
    wait: Wait<Z>,
}
impl<Z: Synchronization> Half<Z> {
    fn new(t: &MemoryTransport<Z>, id: u64, sender: bool) -> Self {
        let side = if sender { t.side } else { 1 - t.side };
        let event = if sender {
            Event::Write(id, side)
        } else {
            Event::Read(id, side)
        };
        Self {
            shared: t.shared.clone(),
            id,
            side,
            sender,
            wait: Wait::<Z>::new(&t.shared, event),
        }
    }
    fn stop(&self, code: PeerCode) -> Result<()> {
        let (id, side) = (self.id, self.side);
        change(&self.shared, |s, done| {
            let pipe = s.pipe(id, side)?;
            if pipe.stop.is_some() || pipe.end.is_some() && pipe.buffer.is_empty() {
                return Ok(());
            }
            let discarded = pipe.buffer.len();
            pipe.stop(code);
            s.release(side, discarded, done);
            s.broadcast(Event::Stop(id, side), done);
            s.broadcast(Event::Write(id, side), done);
            s.broadcast(Event::Read(id, side), done);
            Ok(())
        })
    }
    fn reset(&self, code: PeerCode, offset: u64, local: u32) -> Result<()> {
        let (id, side) = (self.id, self.side);
        change(&self.shared, |s, done| {
            if core::mem::take(&mut s.sides[side].fail_reset) {
                return Err(MemoryError::ResetRefused);
            }
            let auto = !s.config.manual_ack;
            let p = s.pipe(id, side)?;
            if p.acked || p.reset.is_some() {
                return Ok(());
            }
            if offset > p.written {
                return Err(MemoryError::InvalidOffset);
            }
            let buffered = p.buffer.len();
            let consumed = p.written - p.buffer.len() as u64;
            p.buffer.truncate(offset.saturating_sub(consumed) as usize);
            p.buffer.shrink_to_fit();
            p.reset = Some(code);
            p.end = Some(CommittedEnd::Reset {
                code: local,
                app_offset: offset,
            });
            p.acked = auto;
            let discarded = buffered - p.buffer.len();
            s.release(side, discarded, done);
            s.broadcast(Event::Read(id, side), done);
            s.broadcast(Event::Stop(id, side), done);
            s.broadcast(Event::Write(id, side), done);
            if auto {
                s.broadcast(Event::Ack(id, side), done)
            }
            Ok(())
        })
    }
}
impl State {
    // Only the full-to-writable transition can unblock another stream.
    // All writers recheck both limits before committing any bytes.
    fn release(&mut self, side: usize, n: usize, done: &mut Deferred) {
        let before = self.sides[side].buffered;
        self.sides[side].buffered -= n;
        if n > 0 && self.config.connection_window == Some(before) {
            self.broadcast_matching(
                |e| matches!(e, Event::Write(_, sender) if sender == side),
                done,
            );
        }
    }
    fn pipe(&mut self, id: u64, side: usize) -> Result<&mut Pipe> {
        self.open()?;
        Ok(&mut self
            .streams
            .get_mut(&id)
            .ok_or(MemoryError::Finished)?
            .pipes[side])
    }
}
impl<Z: Synchronization> Drop for Half<Z> {
    fn drop(&mut self) {
        let (id, side) = (self.id, self.side);
        change(&self.shared, |s, done| {
            self.wait.remove(s, done);
            let Some(stream) = s.streams.get_mut(&id) else {
                return;
            };
            let p = &mut stream.pipes[side];
            let buffered = p.buffer.len();
            if self.sender && p.end.is_none() {
                p.reset = Some(PeerCode::Application(0));
                p.buffer = VecDeque::new();
            } else if !self.sender && (p.end.is_none() || !p.buffer.is_empty()) {
                p.stop(PeerCode::Application(0));
            }
            let discarded = buffered - p.buffer.len();
            stream.halves -= 1;
            if stream.halves == 0 {
                let (creator, d) = (stream.initiator, stream.dir);
                debug_assert!(stream.pipes.iter().all(|p| p.buffer.is_empty()));
                s.streams.remove(&id);
                s.sides[creator].used[d] -= 1;
                s.one(Event::Open(creator, d), done);
                s.broadcast(Event::Credit(creator, d), done);
            }
            s.release(side, discarded, done);
            s.broadcast(Event::Read(id, side), done);
            s.broadcast(Event::Write(id, side), done);
            s.broadcast(Event::Stop(id, side), done)
        })
    }
}
/// Exclusive read cursor. Drop abandons unread data and signals the peer.
#[must_use = "read or stop the receiving stream"]
pub struct MemoryReceive<Z: Synchronization>(Half<Z>);
family_receiver!(impl [Z: Synchronization] for MemoryReceive<Z>);
impl<Z: Synchronization> Unpin for MemoryReceive<Z> {}
impl<Z: Synchronization> MemoryReceive<Z> {
    pub(super) fn new(t: &MemoryTransport<Z>, id: u64) -> Self {
        Self(Half::new(t, id, false))
    }
    /// Inject a STOP_SENDING, including an unmapped transport code.
    pub fn inject_stop(&self, code: PeerCode) -> Result<()> {
        self.0.stop(code)
    }
    fn take(&mut self, cx: &Context<'_>, max: usize) -> Poll<Result<Option<Bytes>>> {
        let Half { wait, id, side, .. } = &mut self.0;
        wait.poll(cx, |s, done| {
            let fragment = s.config.fragment.get();
            let pipe = s.pipe(*id, *side)?;
            if pipe.stop.is_some() {
                return Poll::Ready(Err(MemoryError::Finished));
            }
            if pipe.buffer.is_empty() {
                if let Some(code) = pipe.reset {
                    return Poll::Ready(Err(MemoryError::Reset { code }));
                }
                if pipe.end.is_some() {
                    return Poll::Ready(Ok(None));
                }
                if max > 0 {
                    return Poll::Pending;
                }
            }
            let n = max.min(fragment).min(pipe.buffer.len());
            let data = Bytes::from(pipe.buffer.drain(..n).collect::<Vec<_>>());
            if pipe.buffer.is_empty() {
                pipe.buffer = VecDeque::new()
            }
            if n > 0 {
                s.release(*side, n, done);
                s.broadcast(Event::Write(*id, *side), done)
            }
            Poll::Ready(Ok(Some(data)))
        })
    }
}
impl<Z: Synchronization> Read for MemoryReceive<Z> {
    type Metadata = ();
    type Error = MemoryError;
    fn poll_read<'v, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        dst: &mut B,
    ) -> Poll<nitori_io::ReadResult<Self>>
    where
        Self: 'v,
    {
        let data = core::task::ready!(host.get_pin_mut().get_mut().take(cx, dst.remaining_mut()))?;
        Poll::Ready(Ok(data.and_then(|data| {
            let count = NonZeroUsize::new(data.len())?;
            dst.put_slice(&data);
            Some(ReadSegment {
                count,
                metadata: (),
            })
        })))
    }
}
impl<Z: Synchronization> ReadChunk for MemoryReceive<Z> {
    type Chunk = Bytes;
    fn poll_read_chunk<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        maximum: NonZeroUsize,
    ) -> Poll<nitori_io::ChunkResult<Self>>
    where
        Self: 'v,
    {
        host.get_pin_mut()
            .get_mut()
            .take(cx, maximum.get())
            .map_ok(|v| {
                v.map(|chunk| ChunkSegment {
                    chunk,
                    metadata: (),
                })
            })
    }
}
impl<Z: Synchronization> Skip for MemoryReceive<Z> {
    fn poll_skip<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        max: usize,
    ) -> Poll<Result<Option<usize>>>
    where
        Self: 'v,
    {
        host.get_pin_mut()
            .get_mut()
            .take(cx, max)
            .map_ok(|v| v.map(|b| b.len()))
    }
}
impl<Z: Synchronization> ReceiveStream for MemoryReceive<Z> {
    type ReadError = MemoryError;
    fn stop_sending(&mut self, code: u32) -> Result<()> {
        self.inject_stop(PeerCode::Application(code.into()))
    }
    fn peer_reset_code(e: &MemoryError) -> Observation<&MemoryError> {
        match e {
            MemoryError::Reset { code } => code.observe(e),
            _ => Observation::Failed(e),
        }
    }
}
/// Sending direction. Drop before a terminal signal simulates a zero-code reset.
#[must_use = "finish or reset the sending stream"]
pub struct MemorySend<Z: Synchronization>(Half<Z>);
family_receiver!(impl [Z: Synchronization] for MemorySend<Z>);
impl<Z: Synchronization> Unpin for MemorySend<Z> {}
impl<Z: Synchronization> MemorySend<Z> {
    pub(super) fn new(t: &MemoryTransport<Z>, id: u64) -> Self {
        Self(Half::new(t, id, true))
    }
    /// Inject a peer-visible reset with a raw transport or application code.
    pub fn inject_reset(&self, code: PeerCode) -> Result<()> {
        self.0.reset(code, 0, 0)
    }
}
impl<Z: Synchronization> Write<()> for MemorySend<Z> {
    type Error = MemoryError;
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
        let Half { wait, id, side, .. } = &mut host.get_pin_mut().get_mut().0;
        let bytes = src.chunk();
        let result = wait.poll(cx, |s, done| {
            let (window, fragment) = (s.config.window, s.config.fragment.get());
            let shared = s.config.connection_window.unwrap_or(usize::MAX) - s.sides[*side].buffered;
            let p = s.pipe(*id, *side)?;
            p.writable()?;
            if bytes.is_empty() {
                return Poll::Ready(Ok(None));
            }
            let n = bytes
                .len()
                .min(fragment)
                .min(window - p.buffer.len())
                .min(shared);
            let Some(count) = NonZeroUsize::new(n) else {
                return Poll::Pending;
            };
            p.written = p
                .written
                .checked_add(n as u64)
                .ok_or(MemoryError::OffsetOverflow)?;
            p.buffer.extend(&bytes[..n]);
            s.sides[*side].buffered += n;
            s.broadcast(Event::Read(*id, *side), done);
            Poll::Ready(Ok(Some(WriteSegment { count, report: () })))
        });
        if let Poll::Ready(Ok(Some(segment))) = &result {
            src.advance(segment.count.get())
        }
        result
    }
}
impl<Z: Synchronization> SendStream for MemorySend<Z> {
    type WriteError = MemoryError;
    type AllDataCommitted<'a> = impl Future<Output = Result<CommittedEnd>> + 'a;
    type Stopped<'a> = impl Future<Output = Observation<MemoryError>> + 'a;
    fn finish(&mut self) -> Result<()> {
        let (id, side) = (self.0.id, self.0.side);
        change(&self.0.shared, |s, done| {
            let auto = !s.config.manual_ack;
            if core::mem::take(&mut s.sides[side].fail_finish) {
                return Err(MemoryError::FinishRefused);
            }
            let p = s.pipe(id, side)?;
            p.writable()?;
            p.end = Some(CommittedEnd::Fin);
            p.acked = auto;
            s.broadcast(Event::Read(id, side), done);
            s.broadcast(Event::Stop(id, side), done);
            s.broadcast(Event::Write(id, side), done);
            if auto {
                s.broadcast(Event::Ack(id, side), done)
            }
            Ok(())
        })
    }
    fn reset(&mut self, code: u32) -> Result<()> {
        self.0.reset(PeerCode::Application(code.into()), 0, code)
    }
    fn peer_stop_code(e: &MemoryError) -> Observation<&MemoryError> {
        match e {
            MemoryError::Stopped { code } => code.observe(e),
            _ => Observation::Failed(e),
        }
    }
    fn all_data_committed(&self) -> Self::AllDataCommitted<'_> {
        async move {
            let (id, side) = (self.0.id, self.0.side);
            let mut wait = Wait::<Z>::new(&self.0.shared, Event::Ack(id, side));
            poll_fn(|cx| {
                wait.poll(cx, |s, _| {
                    if core::mem::take(&mut s.sides[side].fail_ack) {
                        return Poll::Ready(Err(MemoryError::AckFailed));
                    }
                    let p = s.pipe(id, side)?;
                    if let Some(end) = p.end
                        && p.acked
                    {
                        Poll::Ready(Ok(end))
                    } else {
                        Poll::Pending
                    }
                })
            })
            .await
        }
    }
    fn stopped(&self) -> Self::Stopped<'_> {
        async move {
            let (id, side) = (self.0.id, self.0.side);
            let mut wait = Wait::<Z>::new(&self.0.shared, Event::Stop(id, side));
            poll_fn(|cx| {
                wait.poll(cx, |s, _| match s.pipe(id, side) {
                    Err(e) => Poll::Ready(Observation::Failed(e)),
                    Ok(p) => {
                        if let Some(code) = p.stop {
                            Poll::Ready(code.observe(MemoryError::Stopped { code }))
                        } else if p.end.is_some() {
                            Poll::Ready(Observation::Failed(MemoryError::Finished))
                        } else {
                            Poll::Pending
                        }
                    }
                })
            })
            .await
        }
    }
}
impl<Z: Synchronization> ReliableReset for MemorySend<Z> {
    fn supports_reliable_reset(&self) -> bool {
        self.0.shared.with(|s| s.config.reliable_reset)
    }
    fn reset_at(&mut self, code: u32, offset: u64) -> Result<()> {
        if !self.supports_reliable_reset() {
            return Err(MemoryError::ResetUnsupported);
        }
        self.0
            .reset(PeerCode::Application(code.into()), offset, code)
    }
}
