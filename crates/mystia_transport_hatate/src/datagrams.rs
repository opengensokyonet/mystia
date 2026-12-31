use super::{Failure, LayerError, driver};
use bytes::Bytes;
use core::{
    pin::{Pin, pin},
    task::{Context, Poll},
};
use hatate_connection::quic::SendDatagramError as Quic;
use hatate_connection_datagram::SendHttpDatagramError as Http;
use hatate_connection_web_transport::{
    WebTransportConnection, WtDatagramReceiver, WtDatagramSender,
};
use mystia_transport::{CloseState, DatagramErrorKind as Kind};
use nitori_call::{Receiver, family_receiver};
use nitori_io::{ReceiveItem, SendItem, Value};

type Closing<S> = Pin<Box<nitori_sync::Wait<driver::Shared<Failure<S>>>>>;

/// An independently cancellable WT reader and sender, retaining HTTP
/// datagram metadata. A blocked receive pins one extra registration on
/// the heap so even a flow-controlled CONNECT close interrupts it. Dropping
/// the handle withdraws both waits.
#[must_use = "retain the handle for the duration of the datagram operation"]
pub struct HatateDatagrams<S: WebTransportConnection> {
    pub(crate) receiver: Option<WtDatagramReceiver<S>>,
    pub(crate) closing: Option<Closing<S>>,
    pub(crate) sender: WtDatagramSender<S>,
    pub(crate) state: driver::Shared<Failure<S>>,
}
impl<S: WebTransportConnection> core::fmt::Debug for HatateDatagrams<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("HatateDatagrams")
            .field("receiving", &self.receiver.is_some())
            .field("waiting", &self.closing.is_some())
            .finish_non_exhaustive()
    }
}
family_receiver!(impl [S: WebTransportConnection] for HatateDatagrams<S>);
nitori_io::declare_capabilities!(for [S: WebTransportConnection] HatateDatagrams<S>, inner WtDatagramReceiver<S> {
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
impl<S: WebTransportConnection> ReceiveItem for HatateDatagrams<S> {
    type Item = Bytes;
    type Metadata = <WtDatagramReceiver<S> as ReceiveItem>::Metadata;
    type Error = Http<LayerError<S>>;
    fn poll_receive_item<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Value<Bytes, Self::Metadata>>, Self::Error>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        if driver::phase(&this.state) == CloseState::Open {
            let result = {
                let receiver = this.receiver.as_mut().expect("reader retained until close");
                let view = Pin::new(receiver).view();
                WtDatagramReceiver::<S>::poll_receive_item(pin!(view), cx)
                    .map_err(|source| Http::WithoutSemantics { source })
            };
            if result.is_ready() {
                this.closing = None;
                return result;
            }
            // A close between the two registrations seals the queue, so
            // this poll returns ready even if the wake already happened.
            let closing = this
                .closing
                .get_or_insert_with(|| Box::pin(driver::admission(&this.state)));
            if closing.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
        }
        this.closing = None;
        drop(this.receiver.take());
        Poll::Ready(Ok(None))
    }
}
impl<S: WebTransportConnection> SendItem<Bytes, ()> for HatateDatagrams<S> {
    type Report = ();
    type Error = Http<LayerError<S>>;
    fn poll_send_item<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        value: &mut Option<Value<Bytes, &()>>,
    ) -> Poll<Result<Option<()>, Self::Error>>
    where
        Self: 'v,
    {
        let this = host.get_pin_mut().get_mut();
        if driver::phase(&this.state) != CloseState::Open {
            return Poll::Ready(Err(Http::SendSideClosed));
        }
        let view = Pin::new(&mut this.sender).view();
        WtDatagramSender::<S>::poll_send_item(pin!(view), cx, value)
    }
}
pub(super) fn classify<E>(error: &Http<E>) -> Kind {
    match error {
        Http::TooLarge { .. }
        | Http::Layer {
            source: Quic::TooLarge { .. },
        } => Kind::TooLarge,
        Http::NotNegotiated
        | Http::Layer {
            source: Quic::NotSupportedByPeer,
        } => Kind::NotSupported,
        Http::Layer {
            source: Quic::QueueFull,
        } => Kind::QueueFull,
        Http::ConnectionEnded { .. }
        | Http::WithoutSemantics { .. }
        | Http::SendSideClosed
        | Http::Layer {
            source: Quic::LayerEnded { .. },
        } => Kind::SessionEnded,
        Http::SettingsPending => Kind::Other,
    }
}
