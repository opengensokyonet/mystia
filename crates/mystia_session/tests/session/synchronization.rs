use super::*;
use mystia_transport::{
    BidirectionalStream, CloseState, DatagramErrorKind, DatagramLimits, DatagramLimitsError,
    SessionEnd,
};
use std::{
    future::{Pending, Ready, pending},
    rc::Rc,
};

#[derive(Debug, snafu::Snafu)]
#[snafu(display("local transport failed"))]
struct LocalError {
    original: Rc<mem::MemoryError>,
}

#[derive(Clone)]
struct LocalTransport {
    io: Io,
    failure: Rc<mem::MemoryError>,
}

type Both = BidirectionalStream<MemoryReceive, MemorySend>;

impl Transport for LocalTransport {
    type Error = LocalError;
    type Receive = MemoryReceive;
    type Send = MemorySend;
    type DatagramError = mem::MemoryError;
    type Datagrams = <Io as Transport>::Datagrams;
    type OpenUnidirectional<'a> = Pending<Result<MemorySend, Self::Error>>;
    type AcceptUnidirectional<'a> = Pending<Result<MemoryReceive, Self::Error>>;
    type OpenBidirectional<'a> = Pending<Result<Both, Self::Error>>;
    type AcceptBidirectional<'a> = Pending<Result<Both, Self::Error>>;
    type Close<'a> = Ready<Result<(), Self::Error>>;
    type Ended<'a> = Pending<SessionEnd<Self::Error>>;

    fn classify_datagram_error(error: &Self::DatagramError) -> DatagramErrorKind {
        Io::classify_datagram_error(error)
    }
    fn datagrams(&self) -> Self::Datagrams {
        self.io.datagrams()
    }
    fn datagram_limits(&self) -> Result<DatagramLimits, DatagramLimitsError<Self::Error>> {
        Ok(self.io.datagram_limits().unwrap())
    }
    fn open_unidirectional(&self) -> Self::OpenUnidirectional<'_> {
        pending()
    }
    fn accept_unidirectional(&self) -> Self::AcceptUnidirectional<'_> {
        pending()
    }
    fn open_bidirectional(&self) -> Self::OpenBidirectional<'_> {
        pending()
    }
    fn accept_bidirectional(&self) -> Self::AcceptBidirectional<'_> {
        pending()
    }
    fn close(&self, _: u32, _: Bytes) -> Self::Close<'_> {
        std::future::ready(Err(LocalError {
            original: self.failure.clone(),
        }))
    }
    fn close_state(&self) -> CloseState {
        self.io.close_state()
    }
    fn ended(&self) -> Self::Ended<'_> {
        pending()
    }
}

#[test]
fn local_session_retains_non_send_transport_error() {
    let failure = Rc::new(mem::MemoryError::Exhausted);
    let io = LocalTransport {
        io: mem::pair::<RefCellSynchronization>(Default::default()).first,
        failure: failure.clone(),
    };
    let StartedSession {
        mut driver,
        handle: h,
    } = Session::new::<RefCellSynchronization, _, _>(io, Clock::default(), Config::default())
        .unwrap();
    assert!(once(&mut driver).is_pending());
    let mut close = pin!(h.close(SessionCode::NO_ERROR, Bytes::new()));
    assert!(once(&mut close).is_pending());
    let SessionEnd::Failed(source) = ready(&mut driver) else {
        panic!("missing driver failure");
    };
    assert!(Rc::ptr_eq(&source.original, &failure));
    let Err(CloseError::CloseFailed { source: id }) = ready(close) else {
        panic!("missing close diagnostic");
    };
    let TransportError::Close(source) = id.as_ref() else {
        panic!("missing original error");
    };
    assert!(Rc::ptr_eq(&source.original, &failure));
    assert!(core::error::Error::source(&id).unwrap().is::<LocalError>());
}

#[cfg(feature = "std")]
#[test]
fn mutex_session_and_diagnostics_can_cross_threads() {
    fn assert_send<T: Send>(_: &T) {}
    fn assert_send_sync<T: Send + Sync>(_: &T) {}
    let io = mem::pair::<MutexSynchronization>(mem::Config {
        manual_close: true,
        ..Default::default()
    });
    let StartedSession {
        mut driver,
        handle: h,
    } = Session::new::<MutexSynchronization, _, _>(io.first, Clock::default(), Config::default())
        .unwrap();
    assert_send(&driver);
    assert_send_sync(&h);
    assert_send_sync(&h.take_delivery());
    let mut close = pin!(h.close(SessionCode::NO_ERROR, Bytes::new()));
    assert_send(&close);
    assert!(once(&mut close).is_pending());
    assert!(once(&mut driver).is_pending());
    io.second.inject_failure().unwrap();
    let SessionEnd::Failed(source) = ready(&mut driver) else {
        panic!("expected interrupted close");
    };
    let Err(CloseError::CloseFailed { source: failure }) = ready(close) else {
        panic!("missing close diagnostic");
    };
    let token = failure.clone();
    let taken = std::thread::spawn(move || token).join().unwrap();
    assert!(matches!(taken.as_ref(), TransportError::Close(err) if Arc::ptr_eq(&source, err)));
    assert_eq!(failure, taken);
}

#[test]
fn invalid_configuration_keeps_both_budget_measurements() {
    let io = mem::pair::<RefCellSynchronization>(Default::default());
    let config = Config {
        updates: 5,
        events: 2,
        ..Default::default()
    };
    let Err(StartError::Setup {
        source: ConfigError::UpdateBudget { source },
    }) = Session::new::<RefCellSynchronization, _, _>(io.first, Clock::default(), config)
    else {
        panic!("expected invalid update budget")
    };
    assert_eq!(source.updates(), 5);
    assert_eq!(source.events(), 2);
    assert_eq!(
        source.to_string(),
        "5 updates exceed the queue capacity of 2 events"
    );
}
