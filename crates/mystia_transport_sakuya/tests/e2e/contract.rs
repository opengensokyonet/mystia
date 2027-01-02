//! The same public transport contract and full MOQT exchange on both stacks.
use bytes::Bytes;
use core::{
    future::poll_fn,
    num::NonZeroUsize,
    pin::{Pin, pin},
    task::{Context, Waker},
};
use mystia_session::{Config, Event, RefCellSynchronization, Role, Session, Track};
use mystia_transport::{
    CloseState, CommittedEnd, Observation, ReceiveStream, ReliableReset, SendStream, SessionEnd,
    StreamCredit, StreamDirection, Transport,
};
use mystia_wire::{
    datagram::{Content, Datagram},
    error_code::SessionCode,
    kvp::{CoreProperties, PropertyIndex, Scope},
    message::Message,
    stream::{ObjectHead, ObjectStatus, SubgroupHeader, SubgroupId},
};
use nitori_clock_tokio::TokioClock;
use nitori_io::{PollReadExt, PollWriteExt};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::Wake,
};

#[derive(Default)]
struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
// Keep the positive wake test independent of any incidental driver wake.
struct Signal(std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        let sender = self.0.lock().unwrap().take();
        if let Some(sender) = sender {
            let _ = sender.send(());
        }
    }
}
fn cancel(wait: impl Future) -> Arc<Count> {
    let count = Arc::new(Count::default());
    {
        let waker = Waker::from(count.clone());
        assert!(
            pin!(wait)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }
    assert_eq!(
        Arc::strong_count(&count),
        1,
        "cancelled task still retained"
    );
    count
}
pub(super) async fn write_one<W: SendStream>(writer: &mut W) -> Result<(), W::WriteError> {
    let mut bytes = &b"x"[..];
    let sent = poll_fn(|cx| Pin::new(&mut *writer).poll_write(cx, &mut bytes, &())).await?;
    assert_eq!(sent.unwrap().count.get(), 1);
    Ok(())
}
pub(super) async fn read_one<R: ReceiveStream>(
    reader: &mut R,
) -> Result<Option<Bytes>, R::ReadError> {
    poll_fn(|cx| Pin::new(&mut *reader).poll_read_chunk(cx, NonZeroUsize::MIN))
        .await
        .map(|v| v.map(|s| s.chunk))
}

/// Exercises stream credit, cancellation, data transfer, and reset signaling.
pub async fn streams<A: StreamCredit<Send: ReliableReset>, B: Transport>(client: &A, server: &B) {
    for direction in [
        StreamDirection::Bidirectional,
        StreamDirection::Unidirectional,
    ] {
        assert!(client.can_open(direction).unwrap());
        client.wait_for_credit(direction).await.unwrap();
    }
    cancel(async {
        use nitori_io::ReceiveItemHostExt as _;
        let mut datagrams = server.datagrams();
        let _ = datagrams.receive_item_unpin().await;
    });
    cancel(server.accept_bidirectional());
    cancel(server.accept_unidirectional());
    let mut opened = client.open_bidirectional().await.unwrap();
    write_one(&mut opened.send).await.unwrap();
    let mut accepted = server.accept_bidirectional().await.unwrap();
    assert_eq!(
        read_one(&mut accepted.receive).await.unwrap(),
        Some(Bytes::from_static(b"x"))
    );
    let count = cancel(accepted.send.stopped());
    let code = 0xfedc_ba98;
    {
        let mut stopped = pin!(accepted.send.stopped());
        let (sent, notified) = tokio::sync::oneshot::channel();
        let signal = Waker::from(Arc::new(Signal(std::sync::Mutex::new(Some(sent)))));
        assert!(
            stopped
                .as_mut()
                .poll(&mut Context::from_waker(&signal))
                .is_pending()
        );
        opened.receive.stop_sending(code).unwrap();
        opened.receive.stop_sending(0).unwrap();
        notified
            .await
            .expect("idle STOP_SENDING observer must wake");
        assert!(matches!(stopped.await,Observation::Application(n) if n==u64::from(code)));
    }
    assert_eq!(count.0.load(Ordering::SeqCst), 0);
    let error = write_one(&mut accepted.send).await.unwrap_err();
    assert!(
        matches!(B::Send::peer_stop_code(&error),Observation::Application(n) if n==u64::from(code))
    );
    opened.send.finish().unwrap();
    cancel(opened.send.all_data_committed());
    assert_eq!(read_one(&mut accepted.receive).await.unwrap(), None);
    assert_eq!(
        opened.send.all_data_committed().await.unwrap(),
        CommittedEnd::Fin
    );
    opened.send.reset(7).unwrap();

    for offset in [0, 1] {
        let mut writer = client.open_unidirectional().await.unwrap();
        assert!(writer.supports_reliable_reset());
        let code = if offset == 0 { 0 } else { u32::MAX };
        if offset == 0 {
            writer.reset(code).unwrap();
        } else {
            write_one(&mut writer).await.unwrap();
            writer.reset_at(code, offset).unwrap();
        }
        let mut reader = server.accept_unidirectional().await.unwrap();
        if offset > 0 {
            assert_eq!(
                read_one(&mut reader).await.unwrap(),
                Some(Bytes::from_static(b"x"))
            );
        }
        let error = read_one(&mut reader).await.unwrap_err();
        assert!(
            matches!(B::Receive::peer_reset_code(&error),Observation::Application(n) if n==u64::from(code))
        );
        reader.stop_sending(5).unwrap();
        assert_eq!(
            writer.all_data_committed().await.unwrap(),
            CommittedEnd::Reset {
                code,
                app_offset: offset
            }
        );
    }
}

pub(super) async fn rejected_datagram<T: Transport>(
    transport: &T,
    size: usize,
    expected: mystia_transport::DatagramErrorKind,
) {
    use nitori_call::Receiver;
    use nitori_io::{SendItem, Value};
    let mut handle = transport.datagrams();
    let mut slot = Some(Value {
        value: Bytes::from(vec![0; size]),
        metadata: &(),
    });
    let result = poll_fn(|cx| {
        let view = Pin::new(&mut handle).view();
        <T::Datagrams as Receiver>::Family::poll_send_item(pin!(view), cx, &mut slot)
    })
    .await;
    let Err(source) = result else {
        panic!("unexpected datagram acceptance")
    };
    assert_eq!(T::classify_datagram_error(&source), expected);
    assert_eq!(slot.unwrap().value.len(), size);
}

/// Runs a MOQT subscription over both subgroup streams and datagrams.
pub async fn moqt<A: Transport, B: Transport>(a: A, b: B, web_transport: bool) {
    let limits = a.datagram_limits().unwrap();
    assert!(limits.guaranteed > 0 && limits.peer >= limits.guaranteed);
    rejected_datagram(
        &a,
        limits.peer + 1,
        mystia_transport::DatagramErrorKind::TooLarge,
    )
    .await;
    let client = Session::new::<RefCellSynchronization, _, _>(
        a.clone(),
        TokioClock,
        Config {
            web_transport,
            ..Default::default()
        },
    )
    .unwrap();
    let server = Session::new::<RefCellSynchronization, _, _>(
        b.clone(),
        TokioClock,
        Config {
            role: Role::Server,
            web_transport,
            ..Default::default()
        },
    )
    .unwrap();
    let reason = Bytes::from_static("完成".as_bytes());
    let (local, remote, ()) = tokio::join!(client.driver, server.driver, async {
        let client = client.handle;
        let server = server.handle;
        let (left, right) = tokio::join!(client.peer_setup(), server.peer_setup());
        let options = left.unwrap();
        assert_eq!(options, right.unwrap());
        assert!(options.len() >= 2);

        let track = Track {
            namespace: vec![Bytes::from_static(b"live")],
            name: Bytes::from_static(b"sound"),
        };
        let mut sub = client.subscribe(track.clone(), vec![]).await.unwrap();
        let publisher = server.accept_request().await.unwrap();
        publisher.accept().unwrap();
        assert!(matches!(
            sub.next().await.unwrap(),
            Some(Event::Message(Message::SubscribeOk { .. }))
        ));
        let track_alias = publisher.alias().unwrap().get();
        let mut writer = publisher
            .open_subgroup(SubgroupHeader {
                track_alias,
                group_id: 17,
                subgroup_id: SubgroupId::FirstObject,
                priority: Some(25),
                properties: true,
                end_of_group: false,
                first_object: true,
            })
            .await
            .unwrap();
        let properties = || PropertyIndex::new::<CoreProperties>(vec![], Scope::Object).unwrap();
        let head = ObjectHead {
            object_id: 7,
            length: 6,
            properties: properties(),
            status: ObjectStatus::Normal,
        };
        {
            let mut payload = writer.begin(head.clone()).await.unwrap();
            payload.write(Bytes::from_static(b"abc")).await.unwrap();
            payload.write(Bytes::from_static(b"def")).await.unwrap();
        }
        writer.finish().unwrap();
        let mut reader = client.accept_subgroup().await.unwrap();
        assert_eq!(reader.track(), &track);
        assert_eq!(reader.requests(), &[sub.id()]);
        let object = reader.next().await.unwrap().unwrap();
        assert_eq!(object.head, head);
        assert_eq!(
            object.collect(6).await.unwrap(),
            Bytes::from_static(b"abcdef")
        );
        assert!(reader.next().await.unwrap().is_none());
        let packet = Datagram::Object {
            track_alias,
            group_id: 37,
            object_id: 4,
            priority: Some(2),
            properties: Ok(properties()),
            content: Content::Object {
                payload: Bytes::from_static(b"data"),
                end_of_group: false,
            },
        };
        publisher.send_datagram(packet.clone()).await.unwrap();
        assert_eq!(client.receive_datagram().await.unwrap(), packet);
        client
            .close(SessionCode::NO_ERROR, reason.clone())
            .await
            .unwrap();
    });
    assert!(matches!(local, SessionEnd::Local));
    assert!(
        matches!(&remote,SessionEnd::Peer{signal:Observation::Application(0),reason:r} if r==&reason),
        "remote={remote:?}, transport={:?}",
        b.ended().await
    );
    assert_eq!(a.close_state(), CloseState::Written);
    assert_eq!(b.close_state(), CloseState::Ended);
    assert!(matches!(a.ended().await, SessionEnd::Local));
    assert!(
        matches!(b.ended().await,SessionEnd::Peer{signal:Observation::Application(0),reason:r} if r==reason)
    );
}

// Use the trait projection to check both code extraction paths without
// requiring the test to name the transport's connection composition.
pub(super) async fn peer_signals<R: ReceiveStream, W: SendStream>(
    read: &mut R,
    write: &mut W,
    expected: u64,
    application: bool,
) {
    fn check<E: core::fmt::Debug>(seen: Observation<E>, expected: u64, application: bool) {
        match seen {
            Observation::Application(code) if application => assert_eq!(code, expected),
            Observation::Transport { code, .. } if !application => assert_eq!(code, expected),
            other => panic!("unexpected peer signal {other:?}"),
        }
    }
    check(write.stopped().await, expected, application);
    let error = write_one(write).await.unwrap_err();
    check(W::peer_stop_code(&error), expected, application);
    let error = read_one(read).await.unwrap_err();
    check(R::peer_reset_code(&error), expected, application);
}

/// Fill the advertised stream windows. A cancelled operation must neither
/// retain the task nor intercept the next grant after a complete FIN exchange.
pub(super) async fn credit<A: StreamCredit, B: Transport>(a: &A, b: &B) {
    let mut sending = a.open_unidirectional().await.unwrap();
    assert!(!a.can_open(StreamDirection::Unidirectional).unwrap());
    cancel(a.open_unidirectional());
    cancel(a.wait_for_credit(StreamDirection::Unidirectional));
    sending.finish().unwrap();
    let mut receive = b.accept_unidirectional().await.unwrap();
    assert!(read_one(&mut receive).await.unwrap().is_none());
    drop(receive);
    sending.all_data_committed().await.unwrap();
    a.wait_for_credit(StreamDirection::Unidirectional)
        .await
        .unwrap();
    let _next = a.open_unidirectional().await.unwrap();

    let mut local = a.open_bidirectional().await.unwrap();
    assert!(!a.can_open(StreamDirection::Bidirectional).unwrap());
    cancel(a.open_bidirectional());
    cancel(a.wait_for_credit(StreamDirection::Bidirectional));
    local.send.finish().unwrap();
    let mut peer = b.accept_bidirectional().await.unwrap();
    assert!(read_one(&mut peer.receive).await.unwrap().is_none());
    peer.send.finish().unwrap();
    assert!(read_one(&mut local.receive).await.unwrap().is_none());
    peer.send.all_data_committed().await.unwrap();
    local.send.all_data_committed().await.unwrap();
    drop((local, peer));
    a.wait_for_credit(StreamDirection::Bidirectional)
        .await
        .unwrap();
    let _replacement = a.open_bidirectional().await.unwrap();
}

pub(super) fn assert_send<T: Send>() {}

// Instantiate the concrete session types, with no extra bounds imposed
// on their internals by the test harness.
macro_rules! check_send {
    ($transport:ty) => {{
        use mystia_session::{MutexSynchronization, SessionDriver, SessionHandle};
        use nitori_clock_tokio::TokioClock;
        type T = $transport;
        crate::contract::assert_send::<T>();
        crate::contract::assert_send::<<T as mystia_transport::Transport>::Send>();
        crate::contract::assert_send::<<T as mystia_transport::Transport>::Receive>();
        crate::contract::assert_send::<<T as mystia_transport::Transport>::Datagrams>();
        crate::contract::assert_send::<SessionHandle<T, TokioClock, MutexSynchronization>>();
        crate::contract::assert_send::<SessionDriver<T, TokioClock, MutexSynchronization>>();
    }};
}
pub(super) use check_send;
