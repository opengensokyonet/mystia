use super::*;
use core::future::{Ready, ready};
use mystia_transport::{CommittedEnd, Observation};
use mystia_transport_memory::MemoryError;
use nitori_call::family_receiver;
use nitori_io::Write;

struct Broken;
family_receiver!(impl [] for Broken);
impl Write<()> for Broken {
    type Report = ();
    type Error = MemoryError;
    fn poll_write<'a, B: bytes::Buf + ?Sized>(
        _: Pin<&mut Self::ReceiverView<'a>>,
        _: &mut Context<'_>,
        _: &mut B,
        _: &(),
    ) -> Poll<nitori_io::WriteResult<Self, ()>>
    where
        Self: 'a,
    {
        unreachable!("only the acknowledgement is polled")
    }
}
impl SendStream for Broken {
    type WriteError = MemoryError;
    type AllDataCommitted<'a> = Ready<core::result::Result<CommittedEnd, MemoryError>>;
    type Stopped<'a> = Ready<Observation<MemoryError>>;
    fn finish(&mut self) -> core::result::Result<(), MemoryError> {
        Ok(())
    }
    fn reset(&mut self, _: u32) -> core::result::Result<(), MemoryError> {
        Ok(())
    }
    fn peer_stop_code(err: &MemoryError) -> Observation<&MemoryError> {
        Observation::Failed(err)
    }
    fn all_data_committed(&self) -> Self::AllDataCommitted<'_> {
        ready(Err(MemoryError::Finished))
    }
    fn stopped(&self) -> Self::Stopped<'_> {
        ready(Observation::Failed(MemoryError::Finished))
    }
}
#[test]
fn ack_does_not_erase_the_original_failure() {
    let terminal =
        Terminal::<RefCellSynchronization, WriteError<!>>(RefCellSynchronization::share(None));
    let mut task = core::pin::pin!(ack(Broken, terminal));
    assert!(matches!(
        task.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(MemoryError::Finished))
    ))
}
