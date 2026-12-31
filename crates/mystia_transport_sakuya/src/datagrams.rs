//! Per-operation reader and writer. A receive wait belongs to this reader.
use super::AdmissionError;
use bytes::Bytes;
use core::{
    pin::{Pin, pin},
    task::{Context, Poll},
};
use nitori_call::{Receiver, family_receiver};
use nitori_io::{ReceiveItem, SendItem, Value};
use sakuya_connection_datagram::application::{
    DatagramSend, DatagramWriter, Datagrams, SendDatagramError,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Dropping this handle unregisters its reader. Send reports remain the
/// original sakuya tickets and receives retain their handshake metadata.
#[must_use = "use the handle for datagram IO or drop it to withdraw a pending read"]
pub struct SakuyaDatagrams<L: Datagrams> {
    pub(crate) closing: Arc<AtomicBool>,
    pub(crate) receiver: Option<L::Reader>,
    pub(crate) sender: DatagramWriter<L::SendCapability>,
}
impl<L: Datagrams> core::fmt::Debug for SakuyaDatagrams<L> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SakuyaDatagrams")
            .field("receiving", &self.receiver.is_some())
            .finish_non_exhaustive()
    }
}
family_receiver!(impl [L: Datagrams] for SakuyaDatagrams<L>);
nitori_io::declare_capabilities!(for [L: Datagrams] SakuyaDatagrams<L>, inner L::Reader {
    Read: none,
    ReadChunk: none,
    Skip: none,
    AtEnd: none,
    ExactLen: none,
    Write: none,
    WriteLent: none,
    Flush: none,
    ReceiveItem: own,
    SendItem: own,
});
impl<L: Datagrams> ReceiveItem for SakuyaDatagrams<L> {
    type Error = AdmissionError<SendDatagramError<L::CloseCause>>;
    type Item = Bytes;
    type Metadata = <L::Reader as ReceiveItem>::Metadata;
    fn poll_receive_item<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Value<Bytes, Self::Metadata>>, Self::Error>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        if this.closing.load(Ordering::Acquire) {
            // A ready poll also withdraws a previously pending lower read.
            drop(this.receiver.take());
            return Poll::Ready(Err(AdmissionError::Closing));
        }
        let inner = Pin::new(this.receiver.as_mut().expect("reader retained until close")).view();
        L::Reader::poll_receive_item(pin!(inner), cx).map_err(|source| AdmissionError::Quic {
            source: SendDatagramError::LayerEnded { source },
        })
    }
}
impl<L: Datagrams> SendItem<Bytes, ()> for SakuyaDatagrams<L> {
    type Error = AdmissionError<SendDatagramError<L::CloseCause>>;
    type Report = <L::SendCapability as DatagramSend>::Ticket;
    fn poll_send_item<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        value: &mut Option<Value<Bytes, &()>>,
    ) -> Poll<Result<Option<Self::Report>, Self::Error>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        if this.closing.load(Ordering::Acquire) {
            return Poll::Ready(Err(AdmissionError::Closing));
        }
        let inner = Pin::new(&mut this.sender).view();
        <DatagramWriter<L::SendCapability> as SendItem<Bytes, ()>>::poll_send_item(
            pin!(inner),
            cx,
            value,
        )
        .map_err(|source| AdmissionError::Quic { source })
    }
}
