//! Bounded payload as an independent codec source.
use super::*;
use bytes::BufMut;
use nitori_io::{ChunkSegment, Read, ReadChunk, ReadSegment};

use nitori_call::{
    BoundCall, CallExecutor, Emitter, Operation, ReceiverFamily, ReceiverSlot, RootOperation, Start,
};
/// Receiver confined to a payload operation.
pub struct Host<S>(pub(super) S);
family_receiver!(impl [S] for Host<S>);

/// Carries the cancellation guard from execution to the operation future.
pub struct Scoped<Op, T: Transport, C: Clock, Z: Synchronization>(Op, Registration<T, C, Z>);
impl<F: ReceiverFamily, Op: Operation<F>, T: Transport, C: Clock, Z: Synchronization> Operation<F>
    for Scoped<Op, T, C, Z>
{
    type Output = <Op as Operation<F>>::Output;
    type Yield = <Op as Operation<F>>::Yield;
}
impl<'s, F: ReceiverFamily, Op: RootOperation<F>, T: Transport, C: Clock, Z: Synchronization>
    Start<'s, ReceiverSlot<'s, F>> for Scoped<Op, T, C, Z>
{
    type Fut = impl Future<Output = <Op as Operation<F>>::Output>;
    fn start(
        self,
        slot: ReceiverSlot<'s, F>,
        emitter: Emitter<'s, <Op as Operation<F>>::Yield>,
    ) -> Self::Fut {
        let Scoped(op, guard) = self;
        async move {
            let _guard = guard;
            op.start(slot, emitter).await
        }
    }
}
macro_rules! executor {
    ($payload:ident,$stream:ident,$field:tt,$write:literal) => {
        impl<'h, T: Transport, C: Clock, Z: Synchronization> CallExecutor
            for $payload<&'h mut $stream<T, C, Z>>
        {
            type Receivers = Host<&'h mut $stream<T, C, Z>>;
            type Execution<'a, Op>
                = BoundCall<'a, Self::Receivers, Scoped<Op, T, C, Z>>
            where
                Self: 'a,
                Op: RootOperation<Self::Receivers> + 'a;
            fn execute<'a, Op>(self: Pin<&'a mut Self>, op: Op) -> Self::Execution<'a, Op>
            where
                Op: RootOperation<Self::Receivers> + 'a,
            {
                let io = &mut self.get_mut().$field;
                let guard = Registration::new(&io.0.h, io.0.key, $write);
                Pin::new(io).execute(Scoped(op, guard))
            }
        }
    };
}
executor!(ObjectPayload, SubgroupReader, io, false);
executor!(ObjectPayloadSink, SubgroupWriter, 0, true);
impl<T: Transport, C: Clock, Z: Synchronization> Read for Host<&mut SubgroupReader<T, C, Z>> {
    type Metadata = ();
    type Error = ReadError<SharedTransportError<T>>;
    fn poll_read<'a, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
        dst: &mut B,
    ) -> Poll<nitori_io::ReadResult<Self>>
    where
        Self: 'a,
    {
        let Some(max) = NonZeroUsize::new(dst.remaining_mut()) else {
            return Poll::Ready(Ok(None));
        };
        let reader = &mut *host.get_pin_mut().get_mut().0;
        reader.poll_chunk(cx, max).map_ok(|chunk| {
            chunk.and_then(|b| {
                let count = NonZeroUsize::new(b.len())?;
                dst.put_slice(&b);
                Some(ReadSegment {
                    count,
                    metadata: (),
                })
            })
        })
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> ReadChunk for Host<&mut SubgroupReader<T, C, Z>> {
    type Chunk = Bytes;
    fn poll_read_chunk<'a>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
        max: NonZeroUsize,
    ) -> Poll<nitori_io::ChunkResult<Self>>
    where
        Self: 'a,
    {
        let reader = &mut *host.get_pin_mut().get_mut().0;
        reader.poll_chunk(cx, max).map_ok(|chunk| {
            chunk.map(|chunk| ChunkSegment {
                chunk,
                metadata: (),
            })
        })
    }
}
