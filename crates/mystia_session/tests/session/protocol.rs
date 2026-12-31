use super::*;
use mystia_transport::BidirectionalStream;
use mystia_wire::{message::MessageType, vi64::decode_prefix};

pub(super) fn write(tx: &mut MemorySend, mut body: &[u8]) {
    while !body.is_empty() {
        assert!(matches!(
            Pin::new(&mut *tx).poll_write(&mut Context::from_waker(Waker::noop()), &mut body, &()),
            Poll::Ready(Ok(Some(_)))
        ));
    }
}
fn encode(m: M) -> Vec<u8> {
    let mut bytes = vec![];
    bytes.sync_encode_unpin(m.frame(65535).unwrap()).unwrap();
    bytes
}
fn responses(rx: &mut MemoryReceive) -> Vec<M> {
    let mut out = Vec::new();
    let mut buf = [0; 512];
    loop {
        match Pin::new(&mut *rx)
            .poll_read(&mut Context::from_waker(Waker::noop()), &mut &mut buf[..])
        {
            Poll::Ready(Ok(Some(seg))) => out.extend_from_slice(&buf[..seg.count.get()]),
            Poll::Ready(Ok(None)) => break,
            other => panic!("expected FIN, got {other:?}"),
        }
    }
    decode_responses(out)
}
fn decode_responses(out: Vec<u8>) -> Vec<M> {
    let mut b = Bytes::from(out);
    let mut msgs = vec![];
    while !b.is_empty() {
        let t = MessageType::try_from(decode_prefix(&mut b).unwrap()).unwrap();
        let n = decode_prefix(&mut b).unwrap() as usize;
        msgs.push(M::decode_body(t, b.split_to(n)).unwrap().message);
    }
    msgs
}
struct Raw {
    clock: Clock,
    end: End,
    peer: Io,
    control: MemorySend,
}
type Stream = BidirectionalStream<MemoryReceive, MemorySend>;
fn raw(cfg: Config, options: Vec<KeyValue>) -> Raw {
    raw_with(cfg, options, mem::Config::default())
}
fn raw_with(cfg: Config, options: Vec<KeyValue>, transport: mem::Config) -> Raw {
    let pair = mem::pair::<RefCellSynchronization>(transport);
    let peer = pair.second;
    let clock = Clock::default();
    let mut end = End::new(
        pair.first,
        clock.clone(),
        Config {
            role: Role::Server,
            ..cfg
        },
    );
    let mut control = ready(peer.open_unidirectional()).unwrap();
    write(&mut control, &encode(M::Setup { options }));
    end.pump();
    Raw {
        clock,
        end,
        peer,
        control,
    }
}
impl Raw {
    fn request(&mut self, m: M) -> Stream {
        let mut stream = ready(self.peer.open_bidirectional()).unwrap();
        write(&mut stream.send, &encode(m));
        self.end.pump();
        stream
    }
    fn established(&mut self) -> (Stream, Req) {
        let stream = self.request(subscribe(0));
        let req = ready(self.end.h.accept_request()).unwrap();
        req.accept().unwrap();
        self.end.pump();
        (stream, req)
    }
}
fn subscribe(request_id: u64) -> M {
    M::Subscribe {
        request_id,
        namespace: track().namespace,
        name: track().name,
        parameters: vec![],
    }
}
fn publish(request_id: u64, name: Bytes, alias: u64) -> M {
    M::Publish {
        request_id,
        namespace: track().namespace,
        name,
        alias,
        parameters: vec![],
        properties: Ok(track_props()),
    }
}
fn goaway() -> M {
    M::Goaway {
        uri: Bytes::new(),
        timeout: 0,
    }
}

#[test]
fn rejects_are_single_responses_followed_by_fin() {
    let mut r = raw(Default::default(), vec![]);
    let namespace = track().namespace;
    let name = track().name;
    for (m, expect) in [
        (
            M::Subscribe {
                request_id: 0,
                namespace: vec![b(b".session")],
                name: name.clone(),
                parameters: vec![],
            },
            RequestCode::DOES_NOT_EXIST,
        ),
        (
            M::Fetch {
                request_id: 2,
                namespace: namespace.clone(),
                name: name.clone(),
                parameters: vec![],
            },
            RequestCode::NOT_SUPPORTED,
        ),
        (
            M::TrackStatus {
                request_id: 4,
                namespace: namespace.clone(),
                name: name.clone(),
                parameters: vec![],
            },
            RequestCode::NOT_SUPPORTED,
        ),
        (
            M::SubscribeNamespace {
                request_id: 6,
                namespace: namespace.clone(),
                parameters: vec![],
            },
            RequestCode::NOT_SUPPORTED,
        ),
        (
            M::SubscribeTracks {
                request_id: 8,
                namespace: namespace.clone(),
                parameters: vec![],
            },
            RequestCode::NOT_SUPPORTED,
        ),
        (
            M::Subscribe {
                request_id: 10,
                namespace: namespace.clone(),
                name: name.clone(),
                parameters: vec![P::FillParameters(vec![P::GroupOrder(1)])],
            },
            RequestCode::NOT_SUPPORTED,
        ),
        (
            M::Subscribe {
                request_id: 12,
                namespace,
                name,
                parameters: vec![P::SubgroupFilter(b(&[1, 1, 3]))],
            },
            RequestCode::INVALID_FILTER,
        ),
    ] {
        let mut stream = r.request(m);
        assert!(
            matches!(&responses(&mut stream.receive)[..],[M::RequestError{code,..}] if *code==expect)
        );
        assert!(once(r.end.h.accept_request()).is_pending())
    }
}
#[test]
fn update_fill_terminates_in_order() {
    let mut r = raw(Default::default(), vec![]);
    let (mut stream, req) = r.established();
    let mut w = open(&req);
    write(
        &mut stream.send,
        &encode(M::RequestUpdate {
            request_id: 2,
            parameters: vec![P::FillParameters(vec![P::GroupOrder(2)])],
        }),
    );
    r.end.pump();
    assert!(matches!(
        &responses(&mut stream.receive)[..],
        [
            M::SubscribeOk { .. },
            M::RequestError {
                code: RequestCode::NOT_SUPPORTED,
                ..
            },
            M::PublishDone {
                status: PublishDoneCode::UPDATE_FAILED,
                count: 1,
                ..
            }
        ]
    ));
    assert!(matches!(
        ready(w.object(head(1, 0), Bytes::new())),
        Err(ObjectWriteError::Write {
            source: WriteError::Stream { .. }
        })
    ));
}
#[test]
fn illegal_request_states_and_id_parity() {
    for (m, code) in [
        (goaway(), SessionCode::PROTOCOL_VIOLATION),
        (
            M::PublishStateNotify { parameters: vec![] },
            SessionCode::ROLE_VIOLATION,
        ),
        (
            M::Namespace {
                namespace: track().namespace,
                parameters: vec![],
            },
            SessionCode::UNEXPECTED_MESSAGE,
        ),
        (
            M::NamespaceDone {
                namespace: track().namespace,
            },
            SessionCode::UNEXPECTED_MESSAGE,
        ),
        (
            M::PublishSkipped {
                namespace: track().namespace,
                name: track().name,
            },
            SessionCode::UNEXPECTED_MESSAGE,
        ),
        (
            M::RequestUpdate {
                request_id: 0,
                parameters: vec![],
            },
            SessionCode::INVALID_REQUEST_ID,
        ),
        (
            M::RequestUpdate {
                request_id: 1,
                parameters: vec![],
            },
            SessionCode::INVALID_REQUEST_ID,
        ),
    ] {
        let mut r = raw(Default::default(), vec![]);
        let (mut s, _req) = r.established();
        write(&mut s.send, &encode(m));
        r.end.pump();
        assert_eq!(r.end.h.end(), Some(code))
    }
    let mut r = raw(Default::default(), vec![]);
    let (mut s, _req) = r.established();
    // The wire encoder itself disallows GROUP_ORDER in the outer union.
    write(&mut s.send, &[2, 4, 2, 1, 34, 1]);
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::INVALID_PARAMETER));
    let mut r = raw(
        Config {
            updates: 1,
            ..Default::default()
        },
        vec![],
    );
    let (mut s, _req) = r.established();
    for request_id in [2, 4] {
        write(
            &mut s.send,
            &encode(M::RequestUpdate {
                request_id,
                parameters: vec![],
            }),
        )
    }
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::TOO_MANY_REQUEST_UPDATES));
}
#[test]
fn control_and_request_goaway_once() {
    let mut r = raw(Default::default(), vec![]);
    for _ in 0..2 {
        write(&mut r.control, &encode(goaway()))
    }
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::UNEXPECTED_MESSAGE));
    let mut r = raw(Default::default(), vec![]);
    let _req = ready(r.end.h.subscribe(track(), vec![])).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    write(
        &mut s.send,
        &encode(M::SubscribeOk {
            alias: 1,
            parameters: vec![],
            properties: Ok(track_props()),
        }),
    );
    for _ in 0..2 {
        write(&mut s.send, &encode(goaway()))
    }
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::UNEXPECTED_MESSAGE))
}
#[test]
fn duplicate_alias_and_mandatory_property() {
    let mut r = raw(Default::default(), vec![]);
    let _one = r.request(publish(0, b(b"a"), 5));
    let a = ready(r.end.h.accept_request()).unwrap();
    a.accept().unwrap();
    r.end.pump();
    let _two = r.request(publish(2, b(b"b"), 5));
    assert_eq!(r.end.h.end(), Some(SessionCode::DUPLICATE_TRACK_ALIAS));
    let mut r = raw(Default::default(), vec![]);
    let mut m = publish(0, b(b"a"), 1);
    let unknown = props(Scope::Track, vec![integer(0x4000, 0)]);
    if let M::Publish { properties, .. } = &mut m {
        *properties = Ok(unknown.clone())
    }
    let mut s = r.request(m);
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [M::RequestError {
            code: RequestCode::UNSUPPORTED_EXTENSION,
            ..
        }]
    ));
    let mut sub = ready(r.end.h.subscribe(track(), vec![])).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    write(
        &mut s.send,
        &encode(M::SubscribeOk {
            alias: 9,
            parameters: vec![],
            properties: Ok(unknown),
        }),
    );
    r.end.pump();
    assert_eq!(
        ready(sub.next()),
        Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
    );
    assert_eq!(r.end.h.end(), None)
}
#[test]
fn zero_token_cache_and_oversize_precedence() {
    for v in [b(&[0, 1]), b(&[2, 1])] {
        let r = raw(
            Default::default(),
            vec![KeyValue::bytes(3.try_into().unwrap(), v).unwrap()],
        );
        assert_eq!(r.end.h.end(), Some(SessionCode::ROLE_VIOLATION))
    }
    let token = b(&[1, 7, 0, 4]);
    let mut r = raw(
        Default::default(),
        vec![KeyValue::bytes(3.try_into().unwrap(), token.clone()).unwrap()],
    );
    ready(r.end.h.peer_setup()).unwrap();
    let _s = r.request(M::Subscribe {
        request_id: 0,
        namespace: track().namespace,
        name: track().name,
        parameters: vec![P::AuthorizationToken(token)],
    });
    assert_eq!(r.end.h.end(), Some(SessionCode::AUTH_TOKEN_CACHE_OVERFLOW));
    let mut r = raw(Default::default(), vec![]);
    write(&mut r.control, &[0x7e, 0xc1, 0, 0]);
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::FIELD_LENGTH_EXCEEDED))
}
#[test]
fn idle_stop_revokes_writer_without_a_second_write() {
    let mut r = raw(Default::default(), vec![]);
    let (mut s, mut req) = r.established();
    let mut w = open(&req);
    let mut data = ready(r.peer.accept_unidirectional()).unwrap();
    // The first unidirectional stream is the session control stream.
    let _control = data;
    data = ready(r.peer.accept_unidirectional()).unwrap();
    s.receive.stop_sending(7).unwrap();
    r.end.pump();
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Cancelled(StreamCode::EXPIRED_AUTH_TOKEN)))
    );
    assert!(matches!(
        Pin::new(&mut data).poll_read(
            &mut Context::from_waker(Waker::noop()),
            &mut &mut [0; 32][..]
        ),
        Poll::Ready(Err(mem::MemoryError::Reset {
            code: mem::PeerCode::Application(7)
        }))
    ));
    assert!(matches!(
        ready(w.object(head(0, 0), Bytes::new())),
        Err(ObjectWriteError::Write {
            source: WriteError::Stream {
                source: StreamError {
                    code: StreamCode::EXPIRED_AUTH_TOKEN
                }
            }
        })
    ))
}
#[test]
fn unknown_alias_overtakes_request_then_expires_or_is_evicted() {
    let mut r = raw(
        Config {
            unknown: 1,
            ..Default::default()
        },
        vec![],
    );
    let mut a = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut a, &header(7).encode());
    r.end.pump();
    assert!(once(r.end.h.accept_subgroup()).is_pending());
    let _s = r.request(publish(0, b(b"x"), 7));
    let req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    r.end.pump();
    let reader = ready(r.end.h.accept_subgroup()).unwrap();
    assert_eq!(reader.requests(), &[0.into()]);
    let mut x = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut x, &header(8).encode());
    r.end.pump();
    let mut y = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut y, &header(9).encode());
    r.end.pump();
    assert!(matches!(ready(x.stopped()), Observation::Application(9)));
    let clock = r.clock.clone();
    clock.advance(501);
    r.end.pump();
    assert!(matches!(ready(y.stopped()), Observation::Application(1)));
    assert!(once(a.stopped()).is_pending())
}

#[test]
fn declined_publication_stops_existing_and_late_streams() {
    let mut r = raw(Default::default(), vec![]);
    let mut first = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut first, &header(8).encode());
    let mut s = r.request(publish(0, b(b"early"), 8));
    let req = ready(r.end.h.accept_request()).unwrap();
    req.uninterested().unwrap();
    assert!(matches!(
        ready(first.stopped()),
        Observation::Application(1)
    ));
    r.end.pump();
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [M::RequestError {
            code: RequestCode::UNINTERESTED,
            ..
        }]
    ));
    let mut late = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut late, &header(8).encode());
    r.end.pump();
    assert!(matches!(ready(late.stopped()), Observation::Application(1)));
    assert!(once(r.end.h.accept_subgroup()).is_pending())
}
#[test]
fn malformed_track_is_local_but_half_payload_fin_is_fatal() {
    for malformed in [true, false] {
        let mut r = raw(Default::default(), vec![]);
        let _s = r.request(publish(0, b(b"video"), 3));
        let req = ready(r.end.h.accept_request()).unwrap();
        req.accept().unwrap();
        let mut data = ready(r.peer.open_unidirectional()).unwrap();
        write(&mut data, &header(3).encode());
        if malformed {
            // Object zero with a four-byte property block (mandatory 0x4000).
            write(&mut data, &[0, 4, 0xc0, 0x40, 0, 1, 1, 42])
        } else {
            write(&mut data, &[0, 0, 2, 42])
        }
        data.finish().unwrap();
        r.end.pump();
        let mut reader = ready(r.end.h.accept_subgroup()).unwrap();
        if malformed {
            assert!(matches!(
                ready(reader.next()),
                Err(ObjectHeadError::Wire {
                    source: mystia_wire::WireError::Property { .. }
                })
            ));
            r.end.pump();
            assert_eq!(r.end.h.end(), None);
            assert_eq!(req.alias(), None)
        } else {
            let object = ready(reader.next()).unwrap().unwrap();
            assert_eq!(
                ready(object.collect(2)),
                Err(CollectError::Read {
                    source: ReadError::Protocol {
                        source: ProtocolError::TruncatedObject
                    }
                })
            );
            r.end.pump();
            assert_eq!(r.end.h.end(), Some(SessionCode::TRUNCATED_OBJECT))
        }
    }
}
#[test]
fn duplicate_setup_padding_fetch_and_incomplete_request() {
    let mut r = raw(Default::default(), vec![]);
    let mut padding = ready(r.peer.open_unidirectional()).unwrap();
    let mut buf = vec![];
    buf.sync_encode_unpin(mystia_wire::vi64::VarIntField::from(0x132b3e28))
        .unwrap();
    write(&mut padding, &buf);
    write(&mut padding, b"ignored");
    padding.finish().unwrap();
    let mut fetch = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut fetch, &[5]);
    r.end.pump();
    assert!(matches!(
        ready(fetch.stopped()),
        Observation::Application(1)
    ));
    assert_eq!(r.end.h.end(), None);
    let mut second = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut second, &encode(M::Setup { options: vec![] }));
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::PROTOCOL_VIOLATION));
    let mut r = raw(Default::default(), vec![]);
    let mut s = ready(r.peer.open_bidirectional()).unwrap();
    write(&mut s.send, &[3, 5, 0]);
    r.end.pump();
    r.clock.advance(10001);
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::CONTROL_MESSAGE_TIMEOUT))
}
#[test]
fn repeated_requests_release_capacity_and_old_ids_still_conflict() {
    let mut r = raw(
        Config {
            requests: 1,
            ..Default::default()
        },
        vec![],
    );
    for n in 0..100 {
        let mut s = r.request(subscribe(n * 2));
        ready(r.end.h.accept_request())
            .unwrap()
            .reject(RequestCode::UNAUTHORIZED)
            .unwrap();
        r.end.pump();
        assert!(matches!(
            &responses(&mut s.receive)[..],
            [M::RequestError { .. }]
        ));
    }
    let _s = r.request(subscribe(0));
    assert_eq!(r.end.h.end(), Some(SessionCode::INVALID_REQUEST_ID))
}

pub(super) fn inject_packet(io: &Io, bytes: Bytes) {
    use nitori_call::Receiver;
    use nitori_io::{SendItem, Value};
    let mut tx = io.datagrams();
    let mut item = Some(Value {
        value: bytes,
        metadata: &(),
    });
    assert!(matches!(
        mem::MemoryDatagrams::poll_send_item(
            pin!(Pin::new(&mut tx).view()),
            &mut Context::from_waker(Waker::noop()),
            &mut item
        ),
        Poll::Ready(Ok(Some(())))
    ));
}
#[test]
fn datagram_reordering_padding_and_malformed_properties() {
    let mut r = raw(Default::default(), vec![]);
    let mut padding = vec![];
    padding
        .sync_encode_unpin(mystia_wire::vi64::VarIntField::from(0x132b3e29))
        .unwrap();
    inject_packet(&r.peer, padding.into());
    let d = packet(9);
    inject_packet(&r.peer, d.encode().unwrap().into());
    r.end.pump();
    assert!(once(r.end.h.receive_datagram()).is_pending());
    let _s = r.request(publish(0, b(b"video"), 9));
    let req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    r.end.pump();
    assert_eq!(ready(r.end.h.receive_datagram()), Ok(d));
    inject_packet(&r.peer, b(&[1, 9, 3, 0, 20, 0]));
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::MALFORMED_OBJECT))
}
#[test]
fn shared_alias_survives_one_cancellation() {
    let mut r = raw(Default::default(), vec![]);
    let _s = r.request(publish(0, b(b"x"), 9));
    let a = ready(r.end.h.accept_request()).unwrap();
    a.accept().unwrap();
    let _t = r.request(publish(2, b(b"x"), 9));
    let c = ready(r.end.h.accept_request()).unwrap();
    c.accept().unwrap();
    let mut data = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut data, &header(9).encode());
    r.end.pump();
    let reader = ready(r.end.h.accept_subgroup()).unwrap();
    assert_eq!(reader.requests(), &[0.into(), 2.into()]);
    a.cancel();
    r.end.pump();
    assert!(once(data.stopped()).is_pending());
    c.cancel();
    r.end.pump();
    assert!(matches!(ready(data.stopped()), Observation::Application(1)))
}
#[test]
fn no_control_and_premature_control_fin() {
    let mem::Pair {
        first,
        second: _peer,
    } = mem::pair::<RefCellSynchronization>(Default::default());
    let clock = Clock::default();
    let mut end = End::new(first, clock.clone(), Default::default());
    end.pump();
    clock.advance(10001);
    end.pump();
    assert_eq!(end.h.end(), Some(SessionCode::CONTROL_MESSAGE_TIMEOUT));
    let mut r = raw(Default::default(), vec![]);
    r.control.finish().unwrap();
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::CLOSED_CONTROL_STREAM));
}

#[path = "protocol/admission.rs"]
mod admission;
#[path = "protocol/drain.rs"]
mod drain;
#[path = "protocol/order.rs"]
mod order;

#[test]
fn local_and_remote_setup_use_distinct_error_domains() {
    let options = vec![KeyValue::bytes(1.try_into().unwrap(), b(b"/bad%zz")).unwrap()];
    let transport = mem::pair::<RefCellSynchronization>(Default::default());
    assert!(matches!(
        Session::new::<RefCellSynchronization, _, _>(
            transport.first.clone(),
            Clock::default(),
            Config {
                options: options.clone(),
                ..Default::default()
            }
        ),
        Err(StartError::Setup {
            source: ConfigError::LocalSetup {
                source: SetupError::MalformedPath
            }
        })
    ));
    assert_eq!(
        transport.first.close_state(),
        mystia_transport::CloseState::Open
    );
    let r = raw(Default::default(), options);
    assert_eq!(r.end.h.end(), Some(SessionCode::MALFORMED_PATH));
    assert_eq!(
        ready(r.end.h.peer_setup()),
        Err(WaitError::Protocol {
            source: ProtocolError::Setup {
                source: SetupError::MalformedPath
            }
        })
    );
}

#[test]
fn same_close_code_preserves_each_wire_cause_and_parameter_id() {
    use mystia_wire::WireError;
    use std::error::Error;
    for (bytes, expected) in [
        (&[2, 3, 2, 1, 7][..], WireError::UnknownParameter { id: 7 }),
        (
            &[2, 6, 2, 2, 2, 1, 0, 1],
            WireError::DuplicateParameter { id: 2 },
        ),
        (&[2, 4, 2, 1, 17, 3], WireError::InvalidParameter { id: 17 }),
    ] {
        let mut r = raw(Default::default(), vec![]);
        let (mut s, _req) = r.established();
        let h = r.end.h.clone();
        let mut waiting = Box::pin(h.accept_request());
        assert!(once(&mut waiting).is_pending());
        write(&mut s.send, bytes);
        r.end.pump();
        let err = ready(waiting).err().unwrap();
        assert_eq!(
            err.source()
                .unwrap()
                .source()
                .unwrap()
                .downcast_ref::<WireError>(),
            Some(&expected)
        );
        assert_eq!(
            err,
            WaitError::Protocol {
                source: ProtocolError::Wire {
                    source: expected.clone()
                }
            }
        );
        assert_eq!(h.end(), Some(SessionCode::INVALID_PARAMETER));
        assert_eq!(
            ready(h.close(SessionCode::NO_ERROR, Bytes::new())),
            Err(CloseError::Protocol {
                source: ProtocolError::Wire { source: expected }
            })
        );
        assert!(
            matches!(ready(r.peer.ended()), mystia_transport::SessionEnd::Peer {
            signal: Observation::Application(code), ..
        } if code == SessionCode::INVALID_PARAMETER.0)
        );
    }
}

#[test]
fn local_setup_token_retains_the_wire_diagnostic() {
    use mystia_wire::WireError;
    use std::error::Error;
    let pair = mem::pair::<RefCellSynchronization>(Default::default());
    let options = vec![KeyValue::bytes(3.try_into().unwrap(), b(&[2])).unwrap()];
    let Err(StartError::Setup {
        source: ConfigError::LocalSetup { source },
    }) = Session::new::<RefCellSynchronization, _, _>(
        pair.first,
        Clock::default(),
        Config {
            options,
            ..Default::default()
        },
    )
    else {
        panic!("missing local SETUP diagnostic")
    };
    assert_eq!(
        source.source().unwrap().downcast_ref::<WireError>(),
        Some(&WireError::MalformedAuthToken)
    );
    assert_eq!(
        source,
        SetupError::Token {
            source: WireError::MalformedAuthToken
        }
    );
}
