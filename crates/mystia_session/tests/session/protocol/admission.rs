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
            Err(OpenRequestError::ReservedNamespace)
        ));
        assert!(matches!(
            ready(r.end.h.publish(track.clone(), vec![], track_props())),
            Err(OpenRequestError::ReservedNamespace)
        ));
        assert!(matches!(
            ready(r.end.h.publish_namespace(track.namespace, vec![])),
            Err(OpenRequestError::ReservedNamespace)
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
            Err(OpenRequestError::Parameters {
                source: ParameterError::UnsupportedFill
            })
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
            Err(OpenRequestError::Parameters {
                source: ParameterError::UnsupportedFill
            })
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
    assert!(matches!(ready(first), Err(OpenRequestError::PeerMigrating)));
    assert!(matches!(
        ready(second),
        Err(OpenRequestError::PeerMigrating)
    ));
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

fn raw_window(window: usize, options: Vec<KeyValue>) -> (Raw, MemoryReceive) {
    let mut r = raw_with(
        Default::default(),
        options,
        mem::Config {
            window,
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
    (r, setup)
}

fn cancel_on_read(r: &mut Raw, stream: &mut Stream, req: Req, bytes: &[u8]) -> Req {
    // The input fills the window exactly. The first read wakes this
    // blocked writer inside the driver's receive poll.
    write(&mut stream.send, bytes);
    CANCEL.with(|slot| slot.replace(Some(req)));
    let wake = Arc::new(CancelOnRead(0.into()));
    let waker = Waker::from(wake.clone());
    assert!(
        Pin::new(&mut stream.send)
            .poll_write(&mut Context::from_waker(&waker), &mut &b"x"[..], &())
            .is_pending()
    );
    r.end.pump();
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    CANCEL.with(|slot| slot.take().unwrap())
}

fn local_subscription(r: &mut Raw) -> (Stream, Req) {
    let req = ready(r.end.h.subscribe(track(), vec![])).unwrap();
    let mut stream = ready(r.peer.accept_bidirectional()).unwrap();
    r.end.pump();
    for byte in encode(req.initial().clone()) {
        assert_eq!(
            drain::read_byte(&mut stream.receive),
            Poll::Ready(Some(byte))
        );
        r.end.pump();
    }
    (stream, req)
}

fn accepted() -> Vec<u8> {
    encode(M::SubscribeOk {
        alias: 9,
        parameters: vec![P::Expires(1000)],
        properties: Ok(track_props()),
    })
}

#[test]
fn cancellation_during_goaway_checks_direction() {
    let bytes = encode(M::Goaway {
        uri: Bytes::new(),
        timeout: u64::MAX,
    });
    let (mut r, _setup) = raw_window(bytes.len(), vec![]);
    let mut stream = ready(r.peer.open_bidirectional()).unwrap();
    for byte in encode(subscribe(0)) {
        write(&mut stream.send, &[byte]);
        r.end.pump();
    }
    let req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    r.end.pump();
    let _req = cancel_on_read(&mut r, &mut stream, req, &bytes);
    assert_eq!(r.end.h.end(), Some(SessionCode::PROTOCOL_VIOLATION));
}

#[test]
fn cancellation_during_goaway_checks_role_and_suppresses_valid_event() {
    for uri in [b(b"https://example.org/"), Bytes::new()] {
        let bytes = encode(M::Goaway {
            uri: uri.clone(),
            timeout: u64::MAX,
        });
        let (mut r, _setup) = raw_window(bytes.len(), vec![]);
        let (mut stream, mut req) = local_subscription(&mut r);
        write(&mut stream.send, &accepted());
        r.end.pump();
        assert!(matches!(
            ready(req.next()),
            Ok(Some(Event::Message(M::SubscribeOk { .. })))
        ));
        let mut req = cancel_on_read(&mut r, &mut stream, req, &bytes);
        if uri.is_empty() {
            assert_eq!(r.end.h.end(), None);
            assert_eq!(
                ready(req.next()),
                Ok(Some(Event::Cancelled(StreamCode::CANCELLED)))
            );
            assert_eq!(ready(req.next()), Ok(None));
        } else {
            assert_eq!(r.end.h.end(), Some(SessionCode::ROLE_VIOLATION));
        }
    }
}

#[test]
fn cancellation_during_subscribe_ok_discards_only_unshared_data() {
    let bytes = accepted();
    for shared in [false, true] {
        let (mut r, _setup) = raw_window(bytes.len(), vec![]);
        let (mut stream, req) = local_subscription(&mut r);
        let (mut other, mut owner) = local_subscription(&mut r);
        if shared {
            write(&mut other.send, &bytes);
            r.end.pump();
        }
        let mut data = ready(r.peer.open_unidirectional()).unwrap();
        write(&mut data, &header(9).encode());
        let d = packet(9);
        inject_packet(&r.peer, d.encode().unwrap().into());
        r.end.pump();
        assert!(once(data.stopped()).is_pending());
        let mut req = cancel_on_read(&mut r, &mut stream, req, &bytes);
        assert_eq!(
            ready(req.next()),
            Ok(Some(Event::Cancelled(StreamCode::CANCELLED)))
        );
        assert_eq!(ready(req.next()), Ok(None));
        assert_eq!(req.alias(), None);
        if shared {
            assert!(once(data.stopped()).is_pending());
            assert_eq!(
                ready(r.end.h.accept_subgroup()).unwrap().requests(),
                &[owner.id()]
            );
            assert_eq!(ready(r.end.h.receive_datagram()), Ok(d));
        } else {
            assert_eq!(
                ready(data.stopped()),
                Observation::Application(StreamCode::CANCELLED.0)
            );
            write(&mut other.send, &bytes);
            r.end.pump();
            assert!(once(r.end.h.accept_subgroup()).is_pending());
            assert!(once(r.end.h.receive_datagram()).is_pending());
        }
        assert!(matches!(
            ready(owner.next()),
            Ok(Some(Event::Message(M::SubscribeOk { .. })))
        ));
        assert_eq!(r.end.h.end(), None);
    }
}

#[test]
fn cancellation_during_partial_response_precedes_expired_deadline() {
    let bytes = accepted();
    let prefix = &bytes[..bytes.len() - 1];
    let (mut r, _setup) = raw_window(prefix.len(), vec![]);
    let (mut stream, req) = local_subscription(&mut r);
    r.clock.advance(Config::default().message_timeout);
    let mut req = cancel_on_read(&mut r, &mut stream, req, prefix);
    assert_eq!(r.end.h.end(), None);
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Cancelled(StreamCode::CANCELLED)))
    );
    assert_eq!(
        ready(stream.send.stopped()),
        Observation::Application(StreamCode::CANCELLED.0)
    );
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
        let (mut r, _setup) = raw_window(bytes.len(), vec![integer(4, 17)]);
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
        let mut req = cancel_on_read(&mut r, &mut s, req, &bytes);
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
