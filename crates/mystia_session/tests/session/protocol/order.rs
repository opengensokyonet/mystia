use super::*;

fn done() -> M {
    M::PublishDone {
        status: PublishDoneCode::TRACK_ENDED,
        count: 1,
        reason: Bytes::new(),
    }
}
fn ok() -> M {
    M::RequestOk {
        parameters: vec![],
        properties: Ok(track_props()),
    }
}
fn update(request_id: u64, parameters: Vec<P>) -> M {
    M::RequestUpdate {
        request_id,
        parameters,
    }
}
fn subscription(r: &mut Raw) -> (Stream, Req) {
    let mut sub = ready(r.end.h.subscribe(track(), vec![])).unwrap();
    r.end.pump();
    let mut stream = ready(r.peer.accept_bidirectional()).unwrap();
    write(
        &mut stream.send,
        &encode(M::SubscribeOk {
            alias: 2,
            parameters: vec![],
            properties: Ok(track_props()),
        }),
    );
    r.end.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::SubscribeOk { .. })))
    ));
    (stream, sub)
}
#[test]
fn done_preserves_authorization_and_first_response() {
    for decision in 0..3 {
        let mut r = raw(Default::default(), vec![]);
        let mut data = ready(r.peer.open_unidirectional()).unwrap();
        write(&mut data, &header(9).encode());
        inject_packet(&r.peer, packet(9).encode().unwrap().into());
        let mut stream = r.request(publish(0, b(b"a"), 9));
        let req = ready(r.end.h.accept_request()).unwrap();
        if decision == 2 {
            req.accept().unwrap()
        }
        write(&mut stream.send, &encode(done()));
        stream.send.finish().unwrap();
        r.end.pump();
        if decision != 2 {
            assert!(once(r.end.h.accept_subgroup()).is_pending());
            assert!(once(r.end.h.receive_datagram()).is_pending());
            if decision == 0 {
                req.uninterested().unwrap()
            } else {
                req.accept().unwrap()
            }
            r.end.pump()
        }
        let replies = responses(&mut stream.receive);
        if decision == 0 {
            assert!(matches!(
                &replies[..],
                [M::RequestError {
                    code: RequestCode::UNINTERESTED,
                    ..
                }]
            ));
            assert!(once(r.end.h.receive_datagram()).is_pending());
            assert!(once(r.end.h.accept_subgroup()).is_pending());
        } else {
            assert_eq!(replies, vec![ok()]);
            assert_eq!(ready(r.end.h.receive_datagram()), Ok(packet(9)));
            assert_eq!(
                ready(r.end.h.accept_subgroup()).unwrap().requests(),
                &[0.into()]
            )
        }
        assert_eq!(r.end.h.end(), None)
    }
}
#[test]
fn reverse_update_and_uncommitted_responses_are_unexpected() {
    for m in [
        update(0, vec![]),
        ok(),
        M::RequestError {
            code: RequestCode::UNAUTHORIZED,
            retry: 0,
            reason: Bytes::new(),
            details: vec![],
        },
    ] {
        let mut r = raw(Default::default(), vec![]);
        let (mut stream, sub) = subscription(&mut r);
        if !matches!(m, M::RequestUpdate { .. }) {
            assert_eq!(sub.update(vec![]), Ok(RequestId::from(3)))
        }
        write(&mut stream.send, &encode(m));
        r.end.pump();
        assert_eq!(r.end.h.end(), Some(SessionCode::UNEXPECTED_MESSAGE))
    }
}
#[test]
fn automatic_error_cannot_pass_undecided_head() {
    let mut r = raw(Default::default(), vec![]);
    let (mut s, mut req) = r.established();
    write(&mut s.send, &encode(update(2, vec![])));
    write(
        &mut s.send,
        &encode(update(4, vec![P::FillParameters(vec![P::GroupOrder(1)])])),
    );
    r.end.pump();
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Message(update(2, vec![]))))
    );
    assert!(once(req.next()).is_pending());
    req.accept().unwrap();
    r.end.pump();
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [
            M::SubscribeOk { .. },
            M::RequestOk { .. },
            M::RequestError {
                code: RequestCode::NOT_SUPPORTED,
                ..
            },
            M::PublishDone {
                status: PublishDoneCode::UPDATE_FAILED,
                ..
            }
        ]
    ))
}
#[test]
fn descending_updates_and_disjoint_history() {
    let mut r = raw(Default::default(), vec![]);
    let (mut s, _req) = r.established();
    for id in [6, 4] {
        write(&mut s.send, &encode(update(id, vec![])))
    }
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::INVALID_REQUEST_ID));
    let mut r = raw(
        Config {
            requests: 2,
            ..Default::default()
        },
        vec![],
    );
    let mut stale = vec![];
    for id in [4, 0] {
        let mut s = r.request(subscribe(id));
        let req = ready(r.end.h.accept_request()).unwrap();
        req.reject(RequestCode::UNAUTHORIZED).unwrap();
        r.end.pump();
        assert_eq!(responses(&mut s.receive).len(), 1);
        stale.push(req)
    }
    let _new = r.request(subscribe(2));
    let live = ready(r.end.h.accept_request()).unwrap();
    drop(stale);
    live.accept().unwrap();
    r.end.pump();
    assert!(live.alias().is_some());
    let _s = r.request(subscribe(10));
    let _other = r.request(subscribe(16));
    assert_eq!(r.end.h.end(), Some(SessionCode::INVALID_REQUEST_ID))
}
#[test]
fn fin_is_directional_and_truncation_is_malformed() {
    let mut r = raw(Default::default(), vec![]);
    let mut s = r.request(subscribe(0));
    s.send.finish().unwrap();
    r.end.pump();
    let tx = ready(r.end.h.accept_request()).unwrap();
    tx.accept().unwrap();
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    r.end.pump();
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [M::SubscribeOk { .. }, M::PublishDone { .. }]
    ));
    let mut r = raw(Default::default(), vec![]);
    let mut s = ready(r.peer.open_bidirectional()).unwrap();
    write(&mut s.send, &[3, 5, 0]);
    s.send.finish().unwrap();
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::MALFORMED_MESSAGE))
}
#[test]
fn duplicate_done_already_buffered_is_observed() {
    let mut r = raw(Default::default(), vec![]);
    let (mut s, _sub) = subscription(&mut r);
    for _ in 0..2 {
        write(&mut s.send, &encode(done()))
    }
    r.end.pump();
    assert_eq!(r.end.h.end(), Some(SessionCode::UNEXPECTED_MESSAGE));
}
#[test]
fn negotiated_limits_precede_number_allocation() {
    let r = raw(Default::default(), vec![]);
    for p in [
        P::AuthorizationToken(b(&[1, 1, 0, 5])),
        P::ObjectIdFilter(b(&[0, 1, 2])),
    ] {
        assert!(matches!(
            ready(r.end.h.subscribe(track(), vec![p])),
            Err(OpenRequestError::Parameters {
                source: ParameterError::TokenLimit { limit: 0 }
            } | OpenRequestError::Parameters {
                source: ParameterError::FilterLimit { limit: 0 }
            })
        ))
    }
    assert_eq!(r.end.io.outstanding(StreamDirection::Bidirectional), 0);
    let sub = ready(r.end.h.subscribe(track(), vec![])).unwrap();
    assert_eq!(sub.id().get(), 1)
}
#[test]
fn token_alias_cross_stream_use_needs_registration_response() {
    let mut r = raw(Default::default(), vec![integer(4, 17)]);
    let reg = P::AuthorizationToken(b(&[1, 7, 0, 1]));
    let reference = P::AuthorizationToken(b(&[2, 7]));
    let a = ready(r.end.h.subscribe(track(), vec![reg.clone()])).unwrap();
    assert!(matches!(
        ready(r.end.h.subscribe(track(), vec![reg])),
        Err(OpenRequestError::Parameters {
            source: ParameterError::DuplicateAlias { alias: 7 }
        })
    ));
    assert!(matches!(
        ready(r.end.h.subscribe(track(), vec![reference.clone()])),
        Err(OpenRequestError::Parameters {
            source: ParameterError::UnknownAlias { alias: 7 }
        })
    ));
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
    r.end.pump();
    assert_eq!(a.alias().map(TrackAlias::get), Some(1));
    let next = ready(r.end.h.subscribe(track(), vec![reference])).unwrap();
    assert_eq!(next.id().get(), 3)
}
#[test]
fn malformed_uri_components_differ_from_forbidden_options() {
    for (key, value, code) in [
        (5, b(b"host:bad"), SessionCode::MALFORMED_AUTHORITY),
        (1, b(b"/bad%zz"), SessionCode::MALFORMED_PATH),
        (5, b(b"[missing"), SessionCode::MALFORMED_AUTHORITY),
    ] {
        let r = raw(
            Default::default(),
            vec![KeyValue::bytes(key.try_into().unwrap(), value).unwrap()],
        );
        assert_eq!(r.end.h.end(), Some(code))
    }
    let r = raw(
        Config {
            web_transport: true,
            ..Default::default()
        },
        vec![KeyValue::bytes(5.try_into().unwrap(), b(b"host:443")).unwrap()],
    );
    assert_eq!(r.end.h.end(), Some(SessionCode::INVALID_AUTHORITY))
}
#[test]
fn track_end_conflict_cancels_both_aliases() {
    let mut r = raw(Default::default(), vec![]);
    let _s = r.request(publish(0, b(b"x"), 8));
    let mut a = ready(r.end.h.accept_request()).unwrap();
    a.accept().unwrap();
    let _t = r.request(publish(2, b(b"x"), 9));
    let mut c = ready(r.end.h.accept_request()).unwrap();
    c.accept().unwrap();
    let mut end = packet(8);
    if let Datagram::Object {
        content, object_id, ..
    } = &mut end
    {
        *content = Content::Status(ObjectStatus::EndOfTrack);
        *object_id = 2
    }
    inject_packet(&r.peer, end.encode().unwrap().into());
    inject_packet(&r.peer, packet(9).encode().unwrap().into());
    r.end.pump();
    for req in [&mut a, &mut c] {
        assert_eq!(
            ready(req.next()),
            Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
        )
    }
    assert_eq!(r.end.h.end(), None)
}

#[test]
fn nested_invalid_filter_is_not_hidden_by_unsupported_fill() {
    let mut r = raw(Default::default(), vec![]);
    let (mut s, _tx) = r.established();
    write(
        &mut s.send,
        &encode(update(
            2,
            vec![P::FillParameters(vec![P::ObjectIdFilter(b(&[0, 1, 2]))])],
        )),
    );
    r.end.pump();
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [
            M::SubscribeOk { .. },
            M::RequestError {
                code: RequestCode::INVALID_FILTER,
                ..
            },
            M::PublishDone {
                status: PublishDoneCode::UPDATE_FAILED,
                ..
            }
        ]
    ))
}

#[test]
fn priority_disagreement_is_scoped_to_publisher_and_track() {
    let mut r = raw(Default::default(), vec![]);
    let _s = r.request(publish(0, b(b"music"), 3));
    let mut req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    let _t = r.request(publish(2, b(b"voice"), 4));
    let other = ready(r.end.h.accept_request()).unwrap();
    other.accept().unwrap();
    let mut streams = vec![];
    for priority in [1, 2] {
        let mut data = ready(r.peer.open_unidirectional()).unwrap();
        let mut h = header(3);
        h.priority = Some(priority);
        write(&mut data, &h.encode());
        write(&mut data, &head(0, 0).encode(true, None).unwrap());
        streams.push(data);
    }
    r.end.pump();
    let mut a = ready(r.end.h.accept_subgroup()).unwrap();
    let mut b = ready(r.end.h.accept_subgroup()).unwrap();
    assert!(ready(a.next()).unwrap().is_some());
    assert!(matches!(
        ready(b.next()),
        Err(ObjectHeadError::Track {
            source: TrackError::MalformedTrack
        })
    ));
    r.end.pump();
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
    );
    assert_eq!(other.alias().map(TrackAlias::get), Some(4));
    assert_eq!(r.end.h.end(), None);
}
#[test]
fn nested_malformed_property_cancels_all_subscriptions_of_track() {
    malformed_property_with_limit(2);
    malformed_property_with_limit(1);
}
fn malformed_property_with_limit(requests: usize) {
    let mut r = raw(
        Config {
            requests,
            ..Default::default()
        },
        vec![],
    );
    let _s = r.request(publish(0, b(b"music"), 3));
    let mut req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    let mut m = publish(2, b(b"music"), 4);
    if let M::Publish { properties, .. } = &mut m {
        *properties = Ok(props(Scope::Track, vec![integer(14, 8)]))
    }
    let mut bytes = encode(m);
    assert!(bytes[1] < 125);
    bytes[1] += 2;
    // A zero key delta repeats the single-valued publisher priority.
    bytes.extend([0, 9]);
    let mut s = ready(r.peer.open_bidirectional()).unwrap();
    write(&mut s.send, &bytes);
    r.end.pump();
    assert_eq!(
        ready(s.send.stopped()),
        Observation::Application(StreamCode::MALFORMED_TRACK.0)
    );
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
    );
    assert!(once(r.end.h.accept_request()).is_pending());
    assert_eq!(r.end.h.end(), None)
}

#[test]
fn registration_confirmed_even_when_mandatory_property_is_unknown() {
    let mut r = raw(Default::default(), vec![integer(4, 17)]);
    let mut a = ready(
        r.end
            .h
            .subscribe(track(), vec![P::AuthorizationToken(b(&[1, 7, 0, 1]))]),
    )
    .unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    write(
        &mut s.send,
        &encode(M::SubscribeOk {
            alias: 2,
            parameters: vec![],
            properties: Ok(props(Scope::Track, vec![integer(0x4000, 0)])),
        }),
    );
    r.end.pump();
    assert_eq!(
        ready(a.next()),
        Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
    );
    let next = ready(
        r.end
            .h
            .subscribe(track(), vec![P::AuthorizationToken(b(&[2, 7]))]),
    )
    .unwrap();
    assert_eq!(next.id().get(), 3);
}

#[test]
fn explicit_publish_largest_survives_retirement_and_updates_live_publishers() {
    use mystia_wire::params::{Location, LocationFilter};
    for concurrent in [false, true] {
        let mut r = raw(Default::default(), vec![]);
        let older = concurrent.then(|| r.established());
        let at = Location {
            group: 40,
            object: 5,
        };
        let largest = P::LargestObject(at);
        let mut offer = ready(
            r.end
                .h
                .publish(track(), vec![largest.clone()], track_props()),
        )
        .unwrap();
        r.end.pump();
        let mut peer = ready(r.peer.accept_bidirectional()).unwrap();
        write(&mut peer.send, &encode(ok()));
        r.end.pump();
        assert_eq!(ready(offer.next()), Ok(Some(Event::Message(ok()))));
        if let Some((mut stream, tx)) = older {
            tx.notify(vec![]).unwrap();
            tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
            r.end.pump();
            assert!(
                matches!(responses(&mut stream.receive).as_slice(),[M::SubscribeOk{..}, M::PublishStateNotify{parameters},M::PublishDone{..}] if parameters==&[largest])
            );
            continue;
        }
        offer.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
        r.end.pump();
        assert_eq!(ready(offer.next()), Ok(None));
        assert!(
            matches!(ready(r.end.h.publish(track(),vec![P::LargestObject(Location{group:40,object:4})],track_props())),Err(OpenRequestError::StaleLargest{source:StaleLargestError{minimum}}) if minimum==at)
        );
        let mut request = subscribe(0);
        if let M::Subscribe { parameters, .. } = &mut request {
            parameters.push(P::LocationFilter(LocationFilter::Next));
        }
        let mut stream = r.request(request);
        let tx = ready(r.end.h.accept_request()).unwrap();
        tx.accept().unwrap();
        assert_eq!(
            ready(tx.send_datagram(packet(tx.alias().unwrap().get()))),
            Err(DatagramError::OutsideRange {
                source: OutsideRangeError
            })
        );
        tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
        r.end.pump();
        assert!(
            matches!(responses(&mut stream.receive).as_slice(),[M::SubscribeOk{parameters,..},M::PublishDone{..}] if parameters==&[largest])
        );
    }
}

#[test]
fn finish_classifies_application_and_transport_stops() {
    for code in [
        mem::PeerCode::Application(37),
        mem::PeerCode::Transport(300),
    ] {
        let mut r = raw(Default::default(), vec![]);
        let _control = ready(r.peer.accept_unidirectional()).unwrap();
        let (_s, tx) = r.established();
        let mut w = open(&tx);
        ready(w.object(head(1, 1), b(b"x"))).unwrap();
        let reader = ready(r.peer.accept_unidirectional()).unwrap();
        reader.inject_stop(code).unwrap();
        let err = w.finish().unwrap_err();
        match code {
            mem::PeerCode::Application(n) => assert!(
                matches!(err,WriteError::PeerStop{code:StreamCode(observed),source} if observed==n && matches!(source.as_ref(),TransportError::Write(mem::MemoryError::Stopped{code:signal}) if *signal==code))
            ),
            mem::PeerCode::Transport(n) => {
                let WriteError::TransportStop {
                    code: observed,
                    source: failure,
                } = err
                else {
                    panic!("lost transport stop")
                };
                assert_eq!(observed, n);
                assert!(
                    matches!(failure.as_ref(),TransportError::Stop{code:reported,source:mem::MemoryError::Stopped{code:signal}} if *reported==n && *signal==code)
                );
            }
        }
        assert!(r.end.h.take_driver_failure().is_none());
        assert_eq!(r.end.h.end(), None);
    }
}

#[test]
fn stale_publish_after_pending_open_explicitly_terminates_both_halves() {
    use mystia_wire::params::Location;
    for fail_reset in [false, true] {
        let mut r = raw_with(
            Default::default(),
            vec![],
            mem::Config {
                bidirectional: 1,
                ..Default::default()
            },
        );
        let (_stream, tx) = r.established();
        let blocker = ready(r.end.io.open_bidirectional()).unwrap();
        let remote = ready(r.peer.accept_bidirectional()).unwrap();
        let h = r.end.h.clone();
        let mut opening = pin!(h.publish(
            track(),
            vec![P::LargestObject(Location {
                group: 4,
                object: 1
            })],
            track_props()
        ));
        assert!(once(&mut opening).is_pending());
        let at = Location {
            group: 5,
            object: 1,
        };
        tx.notify(vec![P::LargestObject(at)]).unwrap();
        drop((blocker, remote));
        if fail_reset {
            r.end.io.fail_next_reset();
        }
        assert!(
            matches!(ready(opening),Err(OpenRequestError::StaleLargest{source:StaleLargestError{minimum}}) if minimum==at)
        );
        let mut orphan = ready(r.peer.accept_bidirectional()).unwrap();
        assert_eq!(
            ready(orphan.send.stopped()),
            Observation::Application(StreamCode::CANCELLED.0)
        );
        if fail_reset {
            assert!(matches!(
                h.take_driver_failure(),
                Some(TransportError::ResetSend(mem::MemoryError::ResetRefused))
            ));
            assert_eq!(h.end(), Some(SessionCode::INTERNAL_ERROR));
        } else {
            let mut buf = [0; 1];
            assert!(
                matches!(Pin::new(&mut orphan.receive).poll_read(&mut Context::from_waker(Waker::noop()),&mut &mut buf[..]),Poll::Ready(Err(mem::MemoryError::Reset{code:mem::PeerCode::Application(n)})) if n==StreamCode::CANCELLED.0)
            );
            assert_eq!(h.end(), None);
        }
    }
}

thread_local! {
    static REACTIVATE:std::cell::RefCell<Option<Handle>>=const {std::cell::RefCell::new(None)};
    static REOPENED:std::cell::RefCell<Option<Req>>=const {std::cell::RefCell::new(None)};
}
struct ReopenTrack;
impl Wake for ReopenTrack {
    fn wake(self: Arc<Self>) {
        let h = REACTIVATE.with(|slot| slot.take().unwrap());
        let reopened = ready(h.publish(track(), vec![], track_props())).unwrap();
        REOPENED.with(|slot| slot.replace(Some(reopened)));
    }
}
#[test]
fn history_replacement_rechecks_reentrant_track_activation() {
    use nitori_call::Receiver;
    use nitori_io::ReceiveItem;
    let mut r = raw(
        Config {
            requests: 1,
            ..Default::default()
        },
        vec![],
    );
    // Fill both cold slots. Only the first track has a terminal object.
    for (id, name) in [(0, b(b"sound")), (2, b(b"other"))] {
        let mut initial = subscribe(id);
        if let M::Subscribe { name: n, .. } = &mut initial {
            *n = name;
        }
        let _stream = r.request(initial);
        let tx = ready(r.end.h.accept_request()).unwrap();
        tx.accept().unwrap();
        let mut d = packet(tx.alias().unwrap().get());
        if id == 0
            && let Datagram::Object { content, .. } = &mut d
        {
            *content = Content::Status(ObjectStatus::EndOfTrack);
        }
        r.end.io.drop_next_datagram();
        let mut f = pin!(tx.send_datagram(d));
        assert!(once(&mut f).is_pending());
        r.end.pump();
        assert_eq!(ready(f), Ok(()));
        tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
        r.end.pump();
    }
    let mut initial = subscribe(4);
    if let M::Subscribe { name, .. } = &mut initial {
        *name = b(b"new");
    }
    let _s = r.request(initial);
    let tx = ready(r.end.h.accept_request()).unwrap();
    tx.accept().unwrap();
    let mut rx = r.peer.datagrams();
    REACTIVATE.with(|slot| slot.replace(Some(r.end.h.clone())));
    assert!(
        mem::MemoryDatagrams::poll_receive_item(
            pin!(Pin::new(&mut rx).view()),
            &mut Context::from_waker(&Waker::from(Arc::new(ReopenTrack)))
        )
        .is_pending()
    );
    let mut f = pin!(tx.send_datagram(packet(tx.alias().unwrap().get())));
    assert!(once(&mut f).is_pending());
    r.end.pump();
    assert_eq!(ready(f), Ok(()));
    let reopened = REOPENED.with(|slot| slot.take().unwrap());
    assert_eq!(
        ready(reopened.send_datagram(packet(reopened.alias().unwrap().get()))),
        Err(DatagramError::Track {
            source: TrackError::MalformedTrack
        })
    );
    assert_eq!(r.end.h.end(), None);
}

#[test]
fn first_request_write_routes_only_transport_stops_to_driver() {
    for signal in [mem::PeerCode::Application(42), mem::PeerCode::Transport(91)] {
        let mut r = raw(Default::default(), vec![]);
        let mut sub = ready(r.end.h.subscribe(track(), vec![])).unwrap();
        let stream = ready(r.peer.accept_bidirectional()).unwrap();
        stream.receive.inject_stop(signal).unwrap();
        r.end.pump();
        let expected = match signal {
            mem::PeerCode::Application(code) => StreamCode(code),
            mem::PeerCode::Transport(code) => {
                assert!(
                    matches!(r.end.h.take_driver_failure(),Some(TransportError::Stop{code:n,source:mem::MemoryError::Stopped{code:original}}) if n==code && original==signal)
                );
                StreamCode::INTERNAL_ERROR
            }
        };
        assert_eq!(ready(sub.next()), Ok(Some(Event::Cancelled(expected))));
        assert!(r.end.h.take_driver_failure().is_none());
        assert_eq!(r.end.h.end(), None);
    }
}

#[test]
fn empty_filters_require_negotiation_in_every_scope() {
    for options in [vec![], vec![integer(6, 0)]] {
        let mut r = raw(Default::default(), options);
        let empty = P::SubgroupFilter(Bytes::new());
        let nested = P::FillParameters(vec![empty.clone()]);
        for p in [empty.clone(), nested.clone()] {
            assert!(matches!(
                ready(r.end.h.subscribe(track(), vec![p])),
                Err(OpenRequestError::Parameters {
                    source: ParameterError::FilterLimit { limit: 0 }
                })
            ));
        }
        assert_eq!(r.end.io.outstanding(StreamDirection::Bidirectional), 0);
        let (_s, sub) = subscription(&mut r);
        for p in [empty, nested] {
            assert_eq!(
                sub.update(vec![p]),
                Err(UpdateError::Parameters {
                    source: ParameterError::FilterLimit { limit: 0 }
                })
            );
        }
        assert_eq!(sub.update(vec![]), Ok(RequestId::from(3)));
    }
}

#[test]
fn negotiated_clear_releases_range_budget() {
    let mut r = raw(Default::default(), vec![integer(6, 1)]);
    let (_s, sub) = subscription(&mut r);
    assert_eq!(
        sub.update(vec![P::ObjectIdFilter(b(&[0, 1, 2]))]),
        Ok(RequestId::from(3))
    );
    let other = P::SubgroupFilter(b(&[0, 1, 2]));
    assert_eq!(
        sub.update(vec![other.clone()]),
        Err(UpdateError::Parameters {
            source: ParameterError::FilterLimit { limit: 1 }
        })
    );
    assert_eq!(
        sub.update(vec![P::ObjectIdFilter(Bytes::new())]),
        Ok(RequestId::from(5))
    );
    assert_eq!(sub.update(vec![other]), Ok(RequestId::from(7)));
}

#[test]
fn unnegotiated_empty_filters_are_rejected_before_authorization() {
    for p in [
        P::ObjectIdFilter(Bytes::new()),
        P::FillParameters(vec![P::ObjectIdFilter(Bytes::new())]),
    ] {
        let mut r = raw(Default::default(), vec![]);
        let mut stream = r.request(M::Subscribe {
            request_id: 0,
            namespace: track().namespace,
            name: track().name,
            parameters: vec![p.clone()],
        });
        assert!(matches!(
            responses(&mut stream.receive).as_slice(),
            [M::RequestError {
                code: RequestCode::INVALID_FILTER,
                ..
            }]
        ));
        assert!(once(r.end.h.accept_request()).is_pending());
        let mut r = raw(Default::default(), vec![]);
        let (mut s, mut tx) = r.established();
        write(&mut s.send, &encode(update(2, vec![p])));
        s.send.finish().unwrap();
        r.end.pump();
        assert!(matches!(
            responses(&mut s.receive).as_slice(),
            [
                M::SubscribeOk { .. },
                M::RequestError {
                    code: RequestCode::INVALID_FILTER,
                    ..
                },
                M::PublishDone {
                    status: PublishDoneCode::UPDATE_FAILED,
                    ..
                }
            ]
        ));
        assert_eq!(ready(tx.next()), Ok(None));
        assert_eq!(r.end.h.end(), None);
    }
}

#[test]
fn largest_in_a_prior_gap_cancels_the_track_in_either_order() {
    use mystia_wire::params::Location;
    for gap_first in [false, true] {
        let mut r = raw(Default::default(), vec![]);
        let (mut stream, mut sub) = subscription(&mut r);
        let mut claim = packet(2);
        if let Datagram::Object { properties, .. } = &mut claim {
            *properties = Ok(props(Scope::Object, vec![integer(0x3e, 2)]));
        }
        let announcement = M::PublishStateNotify {
            parameters: vec![P::LargestObject(Location {
                group: 37,
                object: 2,
            })],
        };
        if gap_first {
            inject_packet(&r.peer, claim.encode().unwrap().into());
            r.end.pump();
            assert_eq!(ready(r.end.h.receive_datagram()), Ok(claim));
            write(&mut stream.send, &encode(announcement));
        } else {
            write(&mut stream.send, &encode(announcement.clone()));
            r.end.pump();
            assert_eq!(ready(sub.next()), Ok(Some(Event::Message(announcement))));
            inject_packet(&r.peer, claim.encode().unwrap().into());
        }
        r.end.pump();
        assert_eq!(
            ready(sub.next()),
            Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
        );
        assert_eq!(r.end.h.end(), None);
    }
}
