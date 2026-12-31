//! MOQT on an established draft-17 hatate WebTransport session.
//! The host supplies the handshake result, runs the returned driver alongside
//! HTTP/3 and QUIC, and chooses a timeout for waiting for the peer's FIN.
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![feature(impl_trait_in_assoc_type)]

use bytes::Bytes;
use core::error::Error;
use hatate_connection::{
    LayerOf, RequestStreamRole, SharedConnection,
    error::SharedBidirectionalStreamError,
    quic::{self, QuicLayer, RequirePrefix},
};
use hatate_connection_datagram::{DatagramLimitsAccess, SendHttpDatagramError};
use hatate_connection_web_transport::{self as wt, WebTransportConnection};
use mystia_transport::{
    BidirectionalStream, CloseState, DatagramErrorKind, DatagramLimits, DatagramLimitsError,
    SessionEnd, StreamCredit, StreamDirection, Transport,
};
use snafu::Snafu;
use std::sync::Arc;

mod datagrams;
mod driver;
mod streams;
pub use datagrams::HatateDatagrams;
pub use driver::HatateTransportDriver;
pub use streams::{HatateReceive, HatateSend, SendStreamError};

type Layer<S> = LayerOf<<S as SharedConnection>::Choices>;
type LayerError<S> = <Layer<S> as QuicLayer>::Error;
type PrefixError<S> = <<Layer<S> as QuicLayer>::SendStream as RequirePrefix>::PrefixError;
type Failure<S> = TransportError<
    LayerError<S>,
    PrefixError<S>,
    quic::ReceiveError<Layer<S>>,
    quic::SendError<Layer<S>>,
>;
type Both<S> = BidirectionalStream<HatateReceive<S>, HatateSend<S>>;

/// The completed handshake did not select this protocol stack.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Snafu)]
pub enum NegotiationError {
    /// The outer WebTransport version differs.
    #[snafu(display("expected WebTransport draft-17"))]
    Draft,
    /// WT-Protocol was absent or selected another protocol.
    #[snafu(display("expected WT-Protocol moqt-23"))]
    Protocol,
}

/// Session operations retain the original layer, prefix and CONNECT errors.
/// Terminal errors are shared between all observers.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum TransportError<L, P, R, W> {
    /// New operations are no longer admitted.
    #[snafu(display("WebTransport session is closing"))]
    Closing,
    /// The resident driver terminated.
    #[snafu(display("WebTransport session ended ({end:?})"))]
    Ended {
        /// Final hatate state.
        end: wt::SessionEnd,
    },
    /// CONNECT delivery or flow control failed.
    #[snafu(display("cannot read WebTransport session events"))]
    Event {
        /// Original event failure.
        source: wt::NextEventError<R>,
    },
    /// The close capsule or FIN could not be sent.
    #[snafu(display("cannot close WebTransport session"))]
    Close {
        /// Original close failure.
        source: wt::CloseSessionError<W>,
    },
    /// The reason is not UTF-8.
    #[snafu(display("invalid UTF-8 in WebTransport close reason"))]
    Encoding {
        /// Invalid sequence position.
        source: core::str::Utf8Error,
    },
    /// The UTF-8 reason exceeds the capsule limit.
    #[snafu(display("WebTransport close reason too long"))]
    Length {
        /// Invalid message length.
        source: iku_web_transport::ApplicationErrorMessageTooLongError,
    },
    /// The layer or session refused credit inspection.
    #[snafu(display("cannot obtain WebTransport stream credit"))]
    Credit {
        /// Original refusal.
        source: wt::StreamAccessError<L>,
    },
    /// A unidirectional stream could not be opened.
    #[snafu(display("cannot open a unidirectional WebTransport stream"))]
    Unidirectional {
        /// Original refusal.
        source: wt::OpenError<L, wt::SharedUnidirectionalStreamError, P>,
    },
    /// A bidirectional stream could not be opened.
    #[snafu(display("cannot open a bidirectional WebTransport stream"))]
    Bidirectional {
        /// Original refusal.
        source: wt::OpenError<L, SharedBidirectionalStreamError, P>,
    },
    /// Incoming stream delivery stopped.
    #[snafu(display("cannot accept WebTransport stream"))]
    Accept {
        /// Original refusal.
        source: wt::StreamsEndedError,
    },
    /// HTTP datagram limits are no longer available.
    #[snafu(display("cannot query HTTP datagram limits"))]
    Limits {
        /// Underlying layer or connection failure.
        source: hatate_connection_datagram::DatagramLimitsError<L>,
    },
}

/// Cloneable operations on one established WebTransport session.
/// The underlying QUIC layer must support [`quic::StreamCredit`] for the
/// synchronous session liveness check in [`Transport::close_state`].
/// The driver owns the closing capsule after admission. A dropped close
/// future only cancels that caller’s wait. The final peer or driver result
/// remains available through [`Transport::ended`]. If the peer completes
/// shutdown before an admitted write starts, the reply FIN satisfies the
/// close and [`Transport::close_state`] reports [`CloseState::Ended`].
/// Only a successful local close write yields [`CloseState::Written`].
#[must_use = "retain this handle to open streams or close the session"]
pub struct HatateTransport<S: WebTransportConnection> {
    session: wt::SharedSession<S>,
    state: driver::Shared<Failure<S>>,
}
impl<S: WebTransportConnection> core::fmt::Debug for HatateTransport<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("HatateTransport")
            .field("session", &self.session.id())
            .field("phase", &driver::phase(&self.state))
            .finish_non_exhaustive()
    }
}
impl<S: WebTransportConnection> Clone for HatateTransport<S> {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            state: self.state.clone(),
        }
    }
}

impl<S: WebTransportConnection + 'static> HatateTransport<S> {
    /// Take over all roles of the same established session. Pass the negotiated
    /// draft number and the decoded WT-Protocol response value from CONNECT.
    /// hatate does not retain those headers in the running handles. Passing
    /// unrelated values would invalidate the handshake check. Rejection drops
    /// the supplied session and its driver.
    #[allow(clippy::type_complexity)]
    pub fn new<R: RequestStreamRole, Y: wt::SessionStorage<S, R>>(
        running: wt::RunningSession<S, R, Y>,
        draft: u8,
        protocol: Option<&iku_web_transport::SelectedProtocol>,
    ) -> Result<
        (
            Self,
            HatateTransportDriver<impl Future<Output = ()> + use<S, R, Y>>,
        ),
        NegotiationError,
    > {
        if draft != 17 {
            return Err(NegotiationError::Draft);
        }
        if protocol.map(|value| value.protocol().as_str()) != Some("moqt-23") {
            return Err(NegotiationError::Protocol);
        }
        let state = driver::Shared::default();
        let wt::RunningSession {
            session,
            reader,
            writer,
            driver,
        } = running;
        let task = driver::start(state.clone(), driver, reader, writer);
        Ok((Self { session, state }, task))
    }
}

fn both<S: WebTransportConnection>(
    stream: quic::BidirectionalStream<wt::Receive<S>, wt::Send<S>>,
) -> Both<S> {
    BidirectionalStream {
        receive: HatateReceive(Some(stream.receive)),
        send: HatateSend::new(stream.send),
    }
}
impl<S: WebTransportConnection + 'static> Transport for HatateTransport<S>
where
    LayerError<S>: Error + 'static,
    Layer<S>: quic::StreamCredit,
    HatateReceive<S>: mystia_transport::ReceiveStream,
{
    type Error = Arc<Failure<S>>;
    type Receive = HatateReceive<S>;
    type Send = HatateSend<S>;
    type DatagramError = SendHttpDatagramError<LayerError<S>>;
    type Datagrams = HatateDatagrams<S>;
    type OpenUnidirectional<'a> = impl Future<Output = Result<Self::Send, Self::Error>> + 'a;
    type AcceptUnidirectional<'a> = impl Future<Output = Result<Self::Receive, Self::Error>> + 'a;
    type OpenBidirectional<'a> = impl Future<Output = Result<Both<S>, Self::Error>> + 'a;
    type AcceptBidirectional<'a> = impl Future<Output = Result<Both<S>, Self::Error>> + 'a;
    type Close<'a> = impl Future<Output = Result<(), Self::Error>> + 'a;
    type Ended<'a> = impl Future<Output = SessionEnd<Self::Error>> + 'a;

    fn open_unidirectional(&self) -> Self::OpenUnidirectional<'_> {
        async move {
            driver::admit(&self.state, self.session.open_unidirectional())
                .await?
                .map(HatateSend::new)
                .map_err(|source| Arc::new(TransportError::Unidirectional { source }))
        }
    }
    fn open_bidirectional(&self) -> Self::OpenBidirectional<'_> {
        async move {
            driver::admit(&self.state, self.session.open_bidirectional())
                .await?
                .map(both)
                .map_err(|source| Arc::new(TransportError::Bidirectional { source }))
        }
    }
    fn accept_unidirectional(&self) -> Self::AcceptUnidirectional<'_> {
        async move {
            driver::admit(&self.state, self.session.accept_unidirectional())
                .await?
                .map(|receive| HatateReceive(Some(receive)))
                .map_err(|source| Arc::new(TransportError::Accept { source }))
        }
    }
    fn accept_bidirectional(&self) -> Self::AcceptBidirectional<'_> {
        async move {
            driver::admit(&self.state, self.session.accept_bidirectional())
                .await?
                .map(both)
                .map_err(|source| Arc::new(TransportError::Accept { source }))
        }
    }
    fn datagrams(&self) -> Self::Datagrams {
        HatateDatagrams {
            sender: self.session.datagram_sender().clone(),
            receiver: Some(self.session.datagram_receiver().clone()),
            closing: None,
            state: self.state.clone(),
        }
    }
    fn classify_datagram_error(error: &Self::DatagramError) -> DatagramErrorKind {
        datagrams::classify(error)
    }
    fn datagram_limits(&self) -> Result<DatagramLimits, DatagramLimitsError<Self::Error>> {
        driver::open(&self.state).map_err(|source| DatagramLimitsError::Ended { source })?;
        self.session
            .datagram_sender()
            .limits()
            .map_err(|source| DatagramLimitsError::Ended {
                source: Arc::new(TransportError::Limits { source }),
            })?
            .map(|l| DatagramLimits {
                guaranteed: l.guaranteed,
                peer: l.peer,
            })
            .ok_or(DatagramLimitsError::Unsupported)
    }
    fn close(&self, code: u32, reason: Bytes) -> Self::Close<'_> {
        driver::close(&self.state, code, reason)
    }
    fn close_state(&self) -> CloseState {
        // A close capsule retires the streams immediately. CONNECT FIN and
        // the final close details can arrive later. Lack of credit alone
        // (Ok(false)) never implies shutdown.
        let phase = driver::phase(&self.state);
        if phase == CloseState::Open
            && self
                .session
                .can_open(wt::StreamDirection::Unidirectional)
                .is_err()
        {
            CloseState::Ended
        } else {
            phase
        }
    }
    fn ended(&self) -> Self::Ended<'_> {
        driver::ended(&self.state)
    }
}

fn direction(d: StreamDirection) -> wt::StreamDirection {
    match d {
        StreamDirection::Bidirectional => wt::StreamDirection::Bidirectional,
        StreamDirection::Unidirectional => wt::StreamDirection::Unidirectional,
    }
}
impl<S: WebTransportConnection + 'static> StreamCredit for HatateTransport<S>
where
    Self: Transport<Error = Arc<Failure<S>>>,
    Layer<S>: quic::StreamCredit,
{
    type WaitForCredit<'a> = impl Future<Output = Result<(), Self::Error>> + 'a;
    fn can_open(&self, d: StreamDirection) -> Result<bool, Self::Error> {
        driver::open(&self.state)?;
        self.session
            .can_open(direction(d))
            .map_err(|source| Arc::new(TransportError::Credit { source }))
    }
    fn wait_for_credit(&self, d: StreamDirection) -> Self::WaitForCredit<'_> {
        async move {
            driver::admit(&self.state, self.session.wait_for_credit(direction(d)))
                .await?
                .map_err(|source| Arc::new(TransportError::Credit { source }))
        }
    }
}
