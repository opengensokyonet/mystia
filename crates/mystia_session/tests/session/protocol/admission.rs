use super::*;

#[test]
fn reserved_first_field_is_exact_and_symmetric() {
    let mut r = raw(Default::default(), vec![]);
    for first in [b(b"."), b(b".session")] {
        let track = Track {
            namespace: vec![first, b(b"live")],
            ..track()
        };
        assert!(matches!(
            ready(r.end.h.subscribe(track.clone(), vec![])),
            Err(SessionError::ReservedNamespace)
        ));
        assert!(matches!(
            ready(r.end.h.publish(track.clone(), vec![], track_props())),
            Err(SessionError::ReservedNamespace)
        ));
        assert!(matches!(
            ready(r.end.h.publish_namespace(track.namespace, vec![])),
            Err(SessionError::ReservedNamespace)
        ));
    }
    assert_eq!(r.end.io.outstanding(StreamDirection::Bidirectional), 0);
    let namespace = vec![b(b"."), b(b"live")];
    for m in [
        M::Subscribe {
            request_id: 0,
            namespace: namespace.clone(),
            name: track().name,
            parameters: vec![],
        },
        M::Publish {
            request_id: 2,
            namespace: namespace.clone(),
            name: track().name,
            alias: 1,
            parameters: vec![],
            properties: Ok(track_props()),
        },
        M::PublishNamespace {
            request_id: 4,
            namespace,
            parameters: vec![],
        },
    ] {
        let mut stream = r.request(m);
        assert!(matches!(
            responses(&mut stream.receive).as_slice(),
            [M::RequestError {
                code: RequestCode::DOES_NOT_EXIST,
                ..
            }]
        ));
        assert!(once(r.end.h.accept_request()).is_pending());
    }
    let namespace = vec![b(b".extension"), b(b".")];
    let _stream = r.request(M::PublishNamespace {
        request_id: 6,
        namespace: namespace.clone(),
        parameters: vec![],
    });
    let req = ready(r.end.h.accept_request()).unwrap();
    assert_eq!(req.id(), RequestId::from(6));
    let local = ready(r.end.h.publish_namespace(namespace, vec![])).unwrap();
    assert_eq!(local.id(), RequestId::from(1));
}

#[test]
fn unsupported_fill_is_rejected_before_open() {
    use mystia_wire::params::Location;
    let r = raw(Default::default(), vec![integer(6, 1)]);
    for fill in [
        P::FillParameters(vec![]),
        P::FillParameters(vec![P::SubgroupFilter(Bytes::new())]),
    ] {
        assert!(matches!(
            ready(r.end.h.subscribe(track(), vec![fill.clone()])),
            Err(SessionError::UnsupportedFill)
        ));
        assert!(matches!(
            ready(r.end.h.publish(
                track(),
                vec![
                    P::LargestObject(Location {
                        group: 1,
                        object: 4
                    }),
                    fill
                ],
                track_props()
            )),
            Err(SessionError::UnsupportedFill)
        ));
    }
    assert_eq!(r.end.io.outstanding(StreamDirection::Bidirectional), 0);
    let req = ready(r.end.h.publish(track(), vec![], track_props())).unwrap();
    assert_eq!(req.id(), RequestId::from(1));
}

#[test]
fn goaway_revokes_all_pending_opens_before_credit_returns() {
    let mut r = raw_with(
        Default::default(),
        vec![],
        mem::Config {
            bidirectional: 1,
            ..Default::default()
        },
    );
    let h = r.end.h.clone();
    let held = ready(h.subscribe(track(), vec![])).unwrap();
    let remote = ready(r.peer.accept_bidirectional()).unwrap();
    let mut first = pin!(h.subscribe(track(), vec![]));
    let mut second = pin!(h.publish_namespace(track().namespace, vec![]));
    let mut migration = pin!(h.peer_goaway());
    let wake = Arc::new(Flag::default());
    {
        let w = Waker::from(wake.clone());
        let mut cx = Context::from_waker(&w);
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert!(migration.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(wake.0.load(Ordering::SeqCst), 0);
    write(&mut r.control, &encode(goaway()));
    r.end.pump();
    assert_eq!(wake.0.load(Ordering::SeqCst), 3);
    assert_eq!(ready(migration), Ok(goaway()));
    assert!(matches!(ready(first), Err(SessionError::PeerMigrating)));
    assert!(matches!(ready(second), Err(SessionError::PeerMigrating)));
    assert_eq!(Arc::strong_count(&wake), 1);
    drop((held, remote));
    r.end.pump();
    assert_eq!(r.end.io.outstanding(StreamDirection::Bidirectional), 0);
    assert_eq!(wake.0.load(Ordering::SeqCst), 3);
    assert_eq!(h.end(), None);
}

thread_local! {
    static CANCEL: std::cell::RefCell<Option<Req>> = const { std::cell::RefCell::new(None) };
}
struct CancelOnRead(AtomicUsize);
impl Wake for CancelOnRead {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        CANCEL.with(|slot| slot.borrow().as_ref().unwrap().cancel());
    }
}

#[test]
fn cancellation_during_response_preserves_only_token_confirmation() {
    let ok = M::RequestOk {
        parameters: vec![P::Expires(10)],
        properties: Ok(track_props()),
    };
    let subscribe_ok = encode(M::SubscribeOk {
        alias: 1,
        parameters: vec![P::Expires(10)],
        properties: Ok(props(Scope::Track, vec![integer(14, 8)])),
    });
    let mut malformed = subscribe_ok.clone();
    // A duplicate priority makes the track malformed during the same read.
    malformed[1] += 2;
    malformed.extend([0, 9]);
    let rejected = encode(M::RequestError {
        code: RequestCode::UNAUTHORIZED,
        retry: 0,
        reason: b(b"no"),
        details: vec![],
    });
    enum RequestKind {
        Subscribe,
        Publish,
        Update,
    }
    for (bytes, kind) in [
        (subscribe_ok, RequestKind::Subscribe),
        (malformed, RequestKind::Subscribe),
        (rejected, RequestKind::Subscribe),
        (encode(ok.clone()), RequestKind::Publish),
        (encode(ok.clone()), RequestKind::Update),
    ] {
        let mut r = raw_with(
            Default::default(),
            vec![integer(4, 17)],
            mem::Config {
                window: bytes.len(),
                ..Default::default()
            },
        );
        let mut setup = ready(r.peer.accept_unidirectional()).unwrap();
        for _ in 0..128 {
            if drain::read_byte(&mut setup).is_pending() {
                break;
            }
            r.end.pump();
        }
        let params = vec![P::AuthorizationToken(b(&[1, 7, 0, 3]))];
        let initial = if matches!(kind, RequestKind::Update) {
            vec![]
        } else {
            params.clone()
        };
        let mut req = if !matches!(kind, RequestKind::Subscribe) {
            ready(r.end.h.publish(track(), initial, track_props())).unwrap()
        } else {
            ready(r.end.h.subscribe(track(), initial)).unwrap()
        };
        r.end.pump();
        let mut s = ready(r.peer.accept_bidirectional()).unwrap();
        for byte in encode(req.initial().clone()) {
            assert_eq!(drain::read_byte(&mut s.receive), Poll::Ready(Some(byte)));
            r.end.pump();
        }
        if matches!(kind, RequestKind::Update) {
            write(&mut s.send, &bytes);
            r.end.pump();
            assert_eq!(ready(req.next()), Ok(Some(Event::Message(ok.clone()))));
            let id = req.update(params.clone()).unwrap();
            r.end.pump();
            for byte in encode(M::RequestUpdate {
                request_id: id.get(),
                parameters: params,
            }) {
                assert_eq!(drain::read_byte(&mut s.receive), Poll::Ready(Some(byte)));
                r.end.pump();
            }
            r.clock.advance(Config::default().message_timeout);
        }
        // The reply fills the window exactly. The first read wakes this
        // blocked writer inside the driver's receive poll.
        write(&mut s.send, &bytes);
        CANCEL.with(|slot| slot.replace(Some(req)));
        let wake = Arc::new(CancelOnRead(0.into()));
        let waker = Waker::from(wake.clone());
        assert!(
            Pin::new(&mut s.send)
                .poll_write(&mut Context::from_waker(&waker), &mut &b"x"[..], &())
                .is_pending()
        );
        r.end.pump();
        assert_eq!(wake.0.load(Ordering::SeqCst), 1);
        let mut req = CANCEL.with(|slot| slot.take().unwrap());
        assert_eq!(
            ready(req.next()),
            Ok(Some(Event::Cancelled(StreamCode::CANCELLED)))
        );
        assert_eq!(ready(req.next()), Ok(None));
        assert_eq!(req.alias(), None);
        assert_eq!(
            ready(s.send.stopped()),
            Observation::Application(StreamCode::CANCELLED.0)
        );
        let _next = ready(
            r.end
                .h
                .subscribe(track(), vec![P::AuthorizationToken(b(&[2, 7]))]),
        )
        .unwrap();
        assert_eq!(r.end.h.end(), None);
    }
}
