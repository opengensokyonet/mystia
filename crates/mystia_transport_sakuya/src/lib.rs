//! MOQT on an established sakuya QUIC layer. Keep driving the connection
//! separately. Configure its application error as [`ApplicationCloseError`]
//! (or a lossless wrapper), and include the DATAGRAM part. Advertising a
//! nonzero receive limit and enabling reliable resets remain host decisions.
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![feature(impl_trait_in_assoc_type)]

use bytes::Bytes;
use core::{
    error::Error,
    marker::PhantomData,
    pin::pin,
    task::{Context, Poll, Waker},
};
use mystia_transport::{
    BidirectionalStream, CloseState, DatagramErrorKind, DatagramLimits, DatagramLimitsError,
    Observation, ReceiveStream, SendStream, SessionEnd, StreamCredit, StreamDirection, Transport,
};
use nitori_sync::IntoShared;
use sakuya_connection::{
    connection_driver::ConnectionComposition,
    prelude::{
        AcceptStreams, CloseLayerConnection, ConnectionCloseCause, EstablishedLayerEnded,
        LocalSend, OpenStreams, StreamCredit as Credit,
    },
    shared::{ConnectionState, SharedState},
    v1::{
        application_handles::{
            connection::LayerSelectionOf,
            established_layer::{EstablishedLayerHandle, LayerSelection},
            stream::StreamWriter,
        },
        close::{ApplicationClose, LocalCloseCause},
    },
};
use sakuya_connection_datagram::application::{Datagrams, SendDatagramError};
use sakuya_connection_reset_stream_at::PeerResetStreamAt;
use sakuya_stream_reset_stream_at::send::ConfirmedResetAt;
use sakuya_stream_v1::connection::{CloseReason, ImmediateClose, LayerEnd, LayerEndedError};
use sakuya_var_int::VarInt;
use sakuya_wire_v1::{application_error::ApplicationErrorCode, stream_id::Directionality};
use snafu::Snafu;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// A transport operation was refused locally or failed in sakuya.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum AdmissionError<E> {
    /// An application close was already requested through this adapter.
    #[snafu(display("QUIC application close already requested"))]
    Closing,
    /// The lower operation failed.
    #[snafu(display("QUIC operation failed"))]
    Quic {
        /// The original operation or layer failure.
        source: E,
    },
}

// A close request is recorded before the connection driver retires the
// layer. Check on every poll, including waits that started before close.
// Retiring the layer wakes all lower stream and credit waiters.
async fn admitted<T, E>(
    closing: &AtomicBool,
    work: impl Future<Output = Result<T, E>>,
) -> Result<T, AdmissionError<E>> {
    let mut work = pin!(work);
    core::future::poll_fn(|cx| {
        if closing.load(Ordering::Acquire) {
            return Poll::Ready(Err(AdmissionError::Closing));
        }
        work.as_mut()
            .poll(cx)
            .map_err(|source| AdmissionError::Quic { source })
    })
    .await
}

mod datagrams;
mod streams;
pub use datagrams::SakuyaDatagrams;
pub use streams::{SakuyaReceive, SakuyaSend, SendStreamError};

/// The application close supplied to sakuya. The reason is opaque.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
#[snafu(display("MOQT closed the connection with code {code}"))]
pub struct ApplicationCloseError {
    code: u32,
    reason: Bytes,
}
impl ApplicationClose for ApplicationCloseError {
    fn code(&self) -> ApplicationErrorCode {
        application_code(self.code)
    }
    fn reason_phrase(&self) -> Bytes {
        self.reason.clone()
    }
}
fn application_code(code: u32) -> ApplicationErrorCode {
    ApplicationErrorCode::new(VarInt::from_u32(code))
}

/// No ALPN was selected or the selected protocol was not MOQT draft 23.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
#[snafu(display("expected QUIC ALPN moqt-23"))]
pub struct AlpnError;

/// A cloneable handle to one MOQT layer, including its datagram queues.
/// Choose `R` explicitly for the independent writer observation slots.
/// Use [`nitori_sync::LocalShare`] for local streams, [`nitori_sync::SendShare`]
/// for movable writers, or [`nitori_sync::SyncShare`] for shared references.
/// The host keeps driving QUIC after the layer ends, including retransmission
/// and draining. Written indicates a local application close at layer end.
#[must_use = "retain this handle to operate the QUIC layer"]
pub struct SakuyaTransport<L, R> {
    share: PhantomData<fn() -> R>,
    layer: L,
    closing: Arc<AtomicBool>,
}

impl<L: Clone, R> Clone for SakuyaTransport<L, R> {
    fn clone(&self) -> Self {
        Self {
            layer: self.layer.clone(),
            closing: self.closing.clone(),
            share: PhantomData,
        }
    }
}
impl<L, R> core::fmt::Debug for SakuyaTransport<L, R> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SakuyaTransport")
            .field("close_requested", &self.closing.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}
impl<S: SharedState + Clone + ConnectionState, R> SakuyaTransport<EstablishedLayerHandle<S>, R>
where
    LayerSelectionOf<<S::Composition as ConnectionComposition>::Choices>: LayerSelection,
{
    /// Bind to the handshake selection of this exact layer. A peer omitting
    /// DATAGRAM can still use streams. Query its current limits through
    /// [`Transport::datagram_limits`].
    pub fn new(layer: EstablishedLayerHandle<S>) -> Result<Self, AlpnError> {
        if !layer
            .application_protocol()
            .is_some_and(|p| p.name().as_ref() == b"moqt-23")
        {
            return Err(AlpnError);
        }
        Ok(Self {
            layer,
            share: PhantomData,
            closing: Arc::default(),
        })
    }
}

type Failure<L> = AdmissionError<LayerEndedError<<L as ConnectionCloseCause>::CloseCause>>;
type Writer<L> = StreamWriter<<L as OpenStreams>::SendStream>;
type Tx<L, Q> = SakuyaSend<<Writer<L> as IntoShared<Q>>::Shared>;
type Rx<L> = SakuyaReceive<<L as OpenStreams>::ReceiveStream>;
type Both<L, Q> = BidirectionalStream<Rx<L>, Tx<L, Q>>;

// Plain stream sets have no peer parameter to query.
trait ResetSupport<L> {
    fn supported(layer: &L) -> bool;
}
impl<L> ResetSupport<L> for ApplicationErrorCode {
    fn supported(_: &L) -> bool {
        false
    }
}
impl<L: PeerResetStreamAt> ResetSupport<L> for ConfirmedResetAt {
    fn supported(layer: &L) -> bool {
        layer.peer_supports_reset_stream_at().unwrap_or(false)
    }
}
fn sender<L: OpenStreams, Q>(layer: &L, writer: Writer<L>) -> Tx<L, Q>
where
    Writer<L>: IntoShared<Q>,
    <L::SendStream as LocalSend>::Reset: ResetSupport<L>,
{
    SakuyaSend {
        writer: IntoShared::<Q>::into_shared(writer),
        reliable: <L::SendStream as LocalSend>::Reset::supported(layer),
    }
}

type End<C> = SessionEnd<AdmissionError<LayerEndedError<C>>>;
fn outcome<E, H, A, R>(
    end: LayerEnd<LocalCloseCause<E, H, A, R>>,
) -> End<LocalCloseCause<E, H, A, R>> {
    match &end {
        LayerEnd::ConnectionClosed(CloseReason::Local(cause))
            if matches!(cause.as_ref(), LocalCloseCause::Application(_)) =>
        {
            SessionEnd::Local
        }
        LayerEnd::ConnectionClosed(CloseReason::Peer(close)) => match close {
            ImmediateClose::Application(c) => SessionEnd::Peer {
                signal: Observation::Application(c.code.get().get()),
                reason: c.reason_phrase.clone(),
            },
            ImmediateClose::Transport(c) => SessionEnd::Peer {
                signal: Observation::Transport {
                    code: c.code.get().get(),
                    source: AdmissionError::Quic {
                        source: LayerEndedError::new(end.clone()),
                    },
                },
                reason: c.reason_phrase.clone(),
            },
        },
        _ => SessionEnd::Failed(AdmissionError::Quic {
            source: LayerEndedError::new(end),
        }),
    }
}

impl<L, E, H, A, R, Q: 'static> Transport for SakuyaTransport<L, Q>
where
    L: OpenStreams<CloseCause = LocalCloseCause<E, H, A, R>>
        + AcceptStreams<
            SendStream = <L as OpenStreams>::SendStream,
            ReceiveStream = <L as OpenStreams>::ReceiveStream,
        > + EstablishedLayerEnded
        + CloseLayerConnection<ApplicationError: From<ApplicationCloseError>>
        + Datagrams
        + Clone
        + 'static,
    LocalCloseCause<E, H, A, R>: Error + 'static,
    Writer<L>: IntoShared<Q>,
    <<L as OpenStreams>::SendStream as LocalSend>::Reset: ResetSupport<L>,
    Rx<L>: ReceiveStream,
    Tx<L, Q>: SendStream,
{
    type Error = Failure<L>;
    type Receive = Rx<L>;
    type Send = Tx<L, Q>;
    type DatagramError = AdmissionError<SendDatagramError<L::CloseCause>>;
    type Datagrams = SakuyaDatagrams<L>;
    type OpenUnidirectional<'a> = impl Future<Output = Result<Tx<L, Q>, Failure<L>>> + 'a;
    type AcceptUnidirectional<'a> = impl Future<Output = Result<Rx<L>, Failure<L>>> + 'a;
    type OpenBidirectional<'a> = impl Future<Output = Result<Both<L, Q>, Failure<L>>> + 'a;
    type AcceptBidirectional<'a> = impl Future<Output = Result<Both<L, Q>, Failure<L>>> + 'a;
    type Ended<'a> = impl Future<Output = SessionEnd<Failure<L>>> + 'a;
    type Close<'a> = impl Future<Output = Result<(), Failure<L>>> + 'a;
    fn open_unidirectional(&self) -> Self::OpenUnidirectional<'_> {
        async move {
            Ok(sender::<L, Q>(
                &self.layer,
                admitted(&self.closing, self.layer.open_uni()).await?,
            ))
        }
    }
    fn accept_unidirectional(&self) -> Self::AcceptUnidirectional<'_> {
        async move {
            Ok(SakuyaReceive(
                admitted(&self.closing, self.layer.accept_uni()).await?,
            ))
        }
    }
    fn open_bidirectional(&self) -> Self::OpenBidirectional<'_> {
        async move {
            let (tx, rx) = admitted(&self.closing, self.layer.open_bi()).await?;
            Ok(BidirectionalStream {
                receive: SakuyaReceive(rx),
                send: sender::<L, Q>(&self.layer, tx),
            })
        }
    }
    fn accept_bidirectional(&self) -> Self::AcceptBidirectional<'_> {
        async move {
            let (tx, rx) = admitted(&self.closing, self.layer.accept_bi()).await?;
            Ok(BidirectionalStream {
                receive: SakuyaReceive(rx),
                send: sender::<L, Q>(&self.layer, tx),
            })
        }
    }
    fn datagrams(&self) -> Self::Datagrams {
        SakuyaDatagrams {
            sender: self.layer.datagram_writer(),
            receiver: Some(self.layer.datagram_reader()),
            closing: self.closing.clone(),
        }
    }
    fn datagram_limits(&self) -> Result<DatagramLimits, DatagramLimitsError<Self::Error>> {
        let limits = self
            .layer
            .datagram_writer()
            .datagram_limits()
            .map_err(|source| DatagramLimitsError::Ended {
                source: AdmissionError::Quic { source },
            })?;
        if self.closing.load(Ordering::Acquire) {
            return Err(DatagramLimitsError::Ended {
                source: AdmissionError::Closing,
            });
        }
        limits
            .map(|limits| DatagramLimits {
                guaranteed: limits.guaranteed,
                peer: limits.peer,
            })
            .ok_or(DatagramLimitsError::Unsupported)
    }
    fn classify_datagram_error(error: &Self::DatagramError) -> DatagramErrorKind {
        let AdmissionError::Quic { source } = error else {
            return DatagramErrorKind::SessionEnded;
        };
        match source {
            SendDatagramError::LayerEnded { .. } => DatagramErrorKind::SessionEnded,
            SendDatagramError::NotSupportedByPeer => DatagramErrorKind::NotSupported,
            SendDatagramError::TooLarge { .. } => DatagramErrorKind::TooLarge,
            SendDatagramError::QueueFull => DatagramErrorKind::QueueFull,
        }
    }
    fn close(&self, code: u32, reason: Bytes) -> Self::Close<'_> {
        async move {
            // A late close must not mask the original layer failure on any clone.
            if let Poll::Ready(end) =
                pin!(self.layer.ended()).poll(&mut Context::from_waker(Waker::noop()))
            {
                return Err(AdmissionError::Quic {
                    source: LayerEndedError::new(end),
                });
            }
            let cause = ApplicationCloseError { code, reason }.into();
            if self.closing.swap(true, Ordering::AcqRel) {
                return Err(AdmissionError::Closing);
            }
            self.layer.close_connection(cause);
            let end = self.layer.ended().await;
            match &end {
                LayerEnd::ConnectionClosed(CloseReason::Local(cause))
                    if matches!(cause.as_ref(), LocalCloseCause::Application(_)) =>
                {
                    Ok(())
                }
                _ => Err(AdmissionError::Quic {
                    source: LayerEndedError::new(end),
                }),
            }
        }
    }
    fn close_state(&self) -> CloseState {
        // The layer records the first close synchronously. QUIC packet delivery
        // and draining belong to the host's connection driver.
        match pin!(self.layer.ended()).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Pending if self.closing.load(Ordering::Acquire) => CloseState::Closing,
            Poll::Pending => CloseState::Open,
            Poll::Ready(end) => match outcome(end) {
                SessionEnd::Local => CloseState::Written,
                _ => CloseState::Ended,
            },
        }
    }
    fn ended(&self) -> Self::Ended<'_> {
        async move { outcome(self.layer.ended().await) }
    }
}

fn direction(d: StreamDirection) -> Directionality {
    match d {
        StreamDirection::Bidirectional => Directionality::Bidirectional,
        StreamDirection::Unidirectional => Directionality::Unidirectional,
    }
}
impl<L: Credit + 'static, Q: 'static> StreamCredit for SakuyaTransport<L, Q>
where
    Self: Transport<Error = Failure<L>>,
{
    type WaitForCredit<'a> = impl Future<Output = Result<(), Self::Error>> + 'a;
    fn can_open(&self, d: StreamDirection) -> Result<bool, Self::Error> {
        let available = self
            .layer
            .can_open(direction(d))
            .map_err(|source| AdmissionError::Quic { source })?;
        if self.closing.load(Ordering::Acquire) {
            return Err(AdmissionError::Closing);
        }
        Ok(available)
    }
    fn wait_for_credit(&self, d: StreamDirection) -> Self::WaitForCredit<'_> {
        admitted(&self.closing, self.layer.wait_for_credit(direction(d)))
    }
}
