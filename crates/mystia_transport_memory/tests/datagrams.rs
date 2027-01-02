//! Datagram queue limits, loss, reordering, and shutdown in the in-memory transport.

use bytes::Bytes;
use mystia_transport::*;
use mystia_transport_memory::*;
use nitori_call::Receiver;
use nitori_io::{ReceiveItem, SendItem, Value};
use std::{
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
};
#[test]
fn capacity_loss_reordering_and_close() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config::default());
    let mut tx = a.datagrams();
    let mut rx = b.datagrams();
    let mut cx = Context::from_waker(Waker::noop());
    let mut send = |bytes: Bytes| {
        let mut item = Some(Value {
            value: bytes,
            metadata: &(),
        });
        let r = MemoryDatagrams::poll_send_item(pin!(Pin::new(&mut tx).view()), &mut cx, &mut item);
        assert_eq!(item.is_none(), matches!(r, Poll::Ready(Ok(Some(())))));
        r
    };
    a.set_datagram_limits(None);
    assert_eq!(
        send(Bytes::new()),
        Poll::Ready(Err(MemoryError::DatagramUnsupported))
    );
    assert!(matches!(
        a.datagram_limits(),
        Err(DatagramLimitsError::Unsupported)
    ));
    a.set_datagram_limits(Some(DatagramLimits {
        guaranteed: 0,
        peer: 0,
    }));
    assert_eq!(
        send(Bytes::from_static(b"x")),
        Poll::Ready(Err(MemoryError::TooLarge { limit: 0 }))
    );
    assert_eq!(send(Bytes::new()), Poll::Ready(Ok(Some(()))));
    a.set_datagram_limits(Some(DatagramLimits {
        guaranteed: 0,
        peer: 1,
    }));
    a.drop_next_datagram();
    assert_eq!(send(Bytes::from_static(b"x")), Poll::Ready(Ok(Some(()))));
    b.reverse_datagrams(true);
    assert_eq!(send(Bytes::from_static(b"y")), Poll::Ready(Ok(Some(()))));
    let mut receive = || {
        MemoryDatagrams::poll_receive_item(
            pin!(Pin::new(&mut rx).view()),
            &mut Context::from_waker(Waker::noop()),
        )
    };
    for bytes in [Bytes::from_static(b"y"), Bytes::new()] {
        let Poll::Ready(Ok(Some(v))) = receive() else {
            panic!()
        };
        assert_eq!(v.value, bytes)
    }
    assert!(receive().is_pending());
    assert!(matches!(
        pin!(b.close(0, Bytes::new())).poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(()))
    ));
    assert!(matches!(
        a.datagram_limits(),
        Err(DatagramLimitsError::Ended { .. })
    ));
    let error = MemoryError::Closed {
        source: CloseError::Signal {
            code: PeerCode::Application(0),
            reason: Bytes::new(),
        },
    };
    assert_eq!(send(Bytes::new()), Poll::Ready(Err(error.clone())));
    assert!(matches!(receive(),Poll::Ready(Err(e)) if e==error));
}

#[test]
fn queue_full_preserves_item_and_errors_are_classifiable() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        datagram_budget: size_of::<Bytes>(),
        ..Config::default()
    });
    let mut tx = a.datagrams();
    let mut rx = b.datagrams();
    let mut cx = Context::from_waker(Waker::noop());
    let mut item = Some(Value {
        value: Bytes::new(),
        metadata: &(),
    });
    let mut send = |slot: &mut Option<Value<Bytes, &()>>| {
        MemoryDatagrams::poll_send_item(pin!(Pin::new(&mut tx).view()), &mut cx, slot)
    };
    assert_eq!(send(&mut item), Poll::Ready(Ok(Some(()))));
    item = Some(Value {
        value: Bytes::new(),
        metadata: &(),
    });
    let Poll::Ready(Err(error)) = send(&mut item) else {
        panic!()
    };
    assert!(item.is_some());
    assert_eq!(error, MemoryError::QueueFull { available: 0 });
    assert!(matches!(
        MemoryDatagrams::poll_receive_item(
            pin!(Pin::new(&mut rx).view()),
            &mut Context::from_waker(Waker::noop())
        ),
        Poll::Ready(Ok(Some(_)))
    ));
    assert_eq!(send(&mut item), Poll::Ready(Ok(Some(()))));
    for (error, expected) in [
        (error, DatagramErrorKind::QueueFull),
        (
            MemoryError::TooLarge { limit: 4 },
            DatagramErrorKind::TooLarge,
        ),
        (
            MemoryError::DatagramUnsupported,
            DatagramErrorKind::NotSupported,
        ),
        (
            MemoryError::Closed {
                source: CloseError::InjectedFailure,
            },
            DatagramErrorKind::SessionEnded,
        ),
        (MemoryError::OffsetOverflow, DatagramErrorKind::Other),
    ] {
        assert_eq!(
            MemoryTransport::<RefCellSynchronization>::classify_datagram_error(&error),
            expected
        );
    }
}
