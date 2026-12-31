use super::*;
fn send(s: &mut Stream, m: M) {
    write(&mut s.send, &encode(m))
}
fn update(id: u64, p: Vec<P>) -> M {
    M::RequestUpdate {
        request_id: id,
        parameters: p,
    }
}
fn done() -> M {
    M::PublishDone {
        status: PublishDoneCode::TRACK_ENDED,
        count: 0,
        reason: Bytes::new(),
    }
}
fn ok() -> M {
    M::RequestOk {
        parameters: vec![],
        properties: Ok(track_props()),
    }
}
#[test]
fn rejected_update_survives_immediate_drop() {
    for namespace in [false, true] {
        let mut r = raw(Default::default(), vec![]);
        let mut s = r.request(if namespace {
            M::PublishNamespace {
                request_id: 0,
                namespace: track().namespace,
                parameters: vec![],
            }
        } else {
            subscribe(0)
        });
        let mut req = ready(r.end.h.accept_request()).unwrap();
        req.accept().unwrap();
        r.end.pump();
        send(&mut s, update(2, vec![]));
        r.end.pump();
        assert_eq!(
            ready(req.next()),
            Ok(Some(Event::Message(update(2, vec![]))))
        );
        req.reject(RequestCode::UNAUTHORIZED).unwrap();
        if !namespace {
            assert!(matches!(
                ready(req.open_subgroup(header(0))),
                Err(OpenSubgroupError::NotPublishing {
                    source: NotPublishingError
                })
            ))
        }
        drop(req);
        r.end.pump();
        let replies = responses(&mut s.receive);
        assert!(matches!(
            replies[1],
            M::RequestError {
                code: RequestCode::UNAUTHORIZED,
                ..
            }
        ));
        if namespace {
            assert_eq!(replies[0], ok());
            assert_eq!(replies.len(), 2)
        } else {
            assert!(matches!(
                &replies[..],
                [
                    M::SubscribeOk { .. },
                    _,
                    M::PublishDone {
                        status: PublishDoneCode::UPDATE_FAILED,
                        ..
                    }
                ]
            ))
        }
        assert_eq!(r.end.h.end(), None)
    }
}
#[test]
fn failed_fill_does_not_absorb_pipeline_or_close_session() {
    let mut r = raw(
        Config {
            updates: 2,
            ..Default::default()
        },
        vec![],
    );
    let (mut s, _req) = r.established();
    send(
        &mut s,
        update(2, vec![P::FillParameters(vec![P::GroupOrder(1)])]),
    );
    send(&mut s, update(4, vec![]));
    r.end.pump();
    assert_eq!(r.end.h.end(), None);
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [
            M::SubscribeOk { .. },
            M::RequestError {
                code: RequestCode::NOT_SUPPORTED,
                ..
            },
            M::RequestError { .. },
            M::PublishDone {
                status: PublishDoneCode::UPDATE_FAILED,
                ..
            }
        ]
    ));
    let _next = r.request(subscribe(6));
    drop(ready(r.end.h.accept_request()).unwrap());
}
#[test]
fn done_waits_for_inflight_response() {
    let mut r = raw(Default::default(), vec![]);
    let mut tx = ready(r.end.h.publish(track(), vec![], track_props())).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    send(&mut s, ok());
    r.end.pump();
    ready(tx.next()).unwrap();
    tx.update(vec![]).unwrap();
    r.end.pump();
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    r.end.pump();
    send(&mut s, ok());
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(Some(Event::Message(ok()))));
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [
            M::Publish { .. },
            M::RequestUpdate { .. },
            M::PublishDone { .. }
        ]
    ));
    assert_eq!(r.end.h.end(), None)
}
#[test]
fn orphaned_update_after_done_has_a_reclamation_deadline() {
    let mut r = raw(
        Config {
            requests: 1,
            drain_timeout: 5,
            max_drain: 5,
            ..Default::default()
        },
        vec![],
    );
    let mut s = r.request(publish(0, b(b"x"), 4));
    let mut req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    r.end.pump();
    send(&mut s, update(2, vec![]));
    send(&mut s, done());
    r.end.pump();
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Message(update(2, vec![]))))
    );
    assert_eq!(ready(req.next()), Ok(Some(Event::Message(done()))));
    drop(req);
    r.clock.advance(5);
    r.end.pump();
    assert!(r.clock.0.lock().unwrap().timers.is_empty());
    let _next = r.request(subscribe(4));
    drop(ready(r.end.h.accept_request()).unwrap());
}
#[test]
fn full_admission_still_checks_first_message() {
    for (m, expected) in [
        (ok(), SessionCode::UNEXPECTED_MESSAGE),
        (
            M::Subscribe {
                request_id: 2,
                namespace: track().namespace,
                name: track().name,
                parameters: vec![P::AuthorizationToken(b(&[1, 1, 0]))],
            },
            SessionCode::AUTH_TOKEN_CACHE_OVERFLOW,
        ),
    ] {
        let mut r = raw(
            Config {
                requests: 1,
                ..Default::default()
            },
            vec![],
        );
        let _first = r.request(subscribe(0));
        let _bad = r.request(m);
        assert_eq!(r.end.h.end(), Some(expected))
    }
}
#[test]
fn authority_uses_uri_port_and_literal_syntax() {
    for (value, valid) in [
        (b(b"host:"), true),
        (b(b"[v1.x:y]:80"), true),
        (b(b"foo%2Abar"), true),
        (b(b"foo%xy"), false),
        (b(b"a/b"), false),
        (b(b"[v.x]"), false),
    ] {
        let r = raw(
            Default::default(),
            vec![KeyValue::bytes(5.try_into().unwrap(), value).unwrap()],
        );
        assert_eq!(
            r.end.h.end(),
            (!valid).then_some(SessionCode::MALFORMED_AUTHORITY)
        )
    }
}
#[test]
fn unsent_alias_registration_and_deletion_are_reversible() {
    let mut r = raw(Default::default(), vec![integer(4, 17)]);
    let reg = P::AuthorizationToken(b(&[1, 7, 0, 3]));
    let use_alias = P::AuthorizationToken(b(&[2, 7]));
    let a = ready(r.end.h.subscribe(track(), vec![reg.clone()])).unwrap();
    a.cancel();
    r.end.pump();
    let _cancelled = ready(r.peer.accept_bidirectional()).unwrap();
    let b_req = ready(r.end.h.subscribe(track(), vec![reg])).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    send(
        &mut s,
        M::SubscribeOk {
            alias: 3,
            properties: Ok(track_props()),
            parameters: vec![],
        },
    );
    r.end.pump();
    assert!(matches!(
        b_req.update(vec![
            use_alias.clone(),
            P::AuthorizationToken(b(&[3, 0, 3]))
        ]),
        Err(UpdateError::Parameters {
            source: ParameterError::DuplicateToken
        })
    ));
    b_req
        .update(vec![P::AuthorizationToken(b(&[0, 7]))])
        .unwrap();
    b_req.cancel();
    r.end.pump();
    let c = ready(r.end.h.subscribe(track(), vec![use_alias])).unwrap();
    assert_eq!(c.id().get(), 7)
}
#[test]
fn charged_update_survives_event_consumption() {
    let mut r = raw(
        Config {
            event_bytes: 3200,
            ..Default::default()
        },
        vec![],
    );
    let (mut s, mut req) = r.established();
    for (id, size) in [(2, 1100), (4, 2300)] {
        let mut token = vec![3, 0];
        token.resize(size, 1);
        send(
            &mut s,
            update(id, vec![P::AuthorizationToken(token.into())]),
        );
        r.end.pump();
        if id == 2 {
            assert!(matches!(
                ready(req.next()),
                Ok(Some(Event::Message(M::RequestUpdate { .. })))
            ))
        }
    }
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Cancelled(StreamCode::EXCESSIVE_LOAD)))
    );
    assert_eq!(r.end.h.end(), None)
}
#[test]
fn setup_read_failure_has_its_own_source() {
    let pair = mem::pair::<RefCellSynchronization>(Default::default());
    let mut end = End::new(pair.first, Clock::default(), Config::default());
    let mut ctrl = ready(pair.second.open_unidirectional()).unwrap();
    let setup = encode(M::Setup { options: vec![] });
    write(&mut ctrl, &setup[..setup.len() - 1]);
    end.pump();
    ctrl.inject_reset(mem::PeerCode::Transport(678)).unwrap();
    end.pump();
    assert_eq!(end.h.end(), Some(SessionCode::CLOSED_CONTROL_STREAM));
    assert!(matches!(
        end.h.take_driver_failure(),
        Some(TransportError::Setup(mem::MemoryError::Reset {
            code: mem::PeerCode::Transport(678)
        }))
    ))
}

thread_local! {
    static OBSERVED:std::cell::RefCell<Option<Handle>> = const {std::cell::RefCell::new(None)};
}
struct CheckShutdown(AtomicUsize);
impl Wake for CheckShutdown {
    fn wake(self: Arc<Self>) {
        OBSERVED.with(|slot| {
            assert_eq!(
                slot.borrow().as_ref().unwrap().end(),
                Some(SessionCode::PROTOCOL_VIOLATION)
            )
        });
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn second_setup_endpoint_drops_after_terminal_decision() {
    let mut r = raw(Default::default(), vec![]);
    let mut ctrl = ready(r.peer.open_unidirectional()).unwrap();
    write(&mut ctrl, &encode(M::Setup { options: vec![] }));
    OBSERVED.with(|slot| slot.replace(Some(r.end.h.clone())));
    let probe = Arc::new(CheckShutdown(0.into()));
    let mut stopped = pin!(ctrl.stopped());
    assert!(
        stopped
            .as_mut()
            .poll(&mut Context::from_waker(&Waker::from(probe.clone())))
            .is_pending()
    );
    r.end.pump();
    assert_eq!(probe.0.load(Ordering::SeqCst), 1);
    OBSERVED.with(|slot| slot.take());
}

fn failure() -> M {
    M::RequestError {
        code: RequestCode::UNAUTHORIZED,
        retry: 0,
        reason: Bytes::new(),
        details: vec![],
    }
}
fn pipeline(r: &mut Raw, count: usize) -> (Req, Stream) {
    let mut tx = ready(r.end.h.publish(track(), vec![], track_props())).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    send(&mut s, ok());
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(Some(Event::Message(ok()))));
    for _ in 0..count {
        tx.update(vec![]).unwrap();
    }
    r.end.pump();
    (tx, s)
}
fn merged_failure(fin: bool) {
    let mut r = raw(Default::default(), vec![]);
    let (mut tx, mut s) = pipeline(&mut r, 2);
    send(&mut s, failure());
    if fin {
        s.send.finish().unwrap()
    }
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    assert!(matches!(
        &responses(&mut s.receive)[..],
        [
            M::Publish { .. },
            M::RequestUpdate { .. },
            M::RequestUpdate { .. },
            M::PublishDone {
                status: PublishDoneCode::UPDATE_FAILED,
                ..
            }
        ]
    ));
    r.clock.advance(60000);
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(None));
    assert_eq!(r.end.h.end(), None);
}
#[test]
fn one_failure_covers_two_updates() {
    merged_failure(false)
}
#[test]
fn one_failure_followed_immediately_by_fin() {
    merged_failure(true)
}
#[test]
fn rejected_fill_uses_no_update_credit_id_or_token_slot() {
    let mut r = raw(Default::default(), vec![integer(4, 17), integer(8, 3)]);
    let (mut tx, mut s) = pipeline(&mut r, 2);
    assert_eq!(
        tx.update(vec![register(), P::FillParameters(vec![P::GroupOrder(1)])]),
        Err(UpdateError::Parameters {
            source: ParameterError::UnsupportedFill
        })
    );
    assert_eq!(tx.update(vec![register()]), Ok(RequestId::from(7)));
    r.end.pump();
    send(&mut s, failure());
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    assert!(matches!(responses(&mut s.receive).as_slice(), [
        M::Publish { .. }, M::RequestUpdate { .. }, M::RequestUpdate { .. },
        M::RequestUpdate { request_id: 7, parameters }, M::PublishDone { status: PublishDoneCode::UPDATE_FAILED, .. }
    ] if *parameters == [register()]));
    assert_eq!(r.end.h.end(), None);
}
#[test]
fn done_stays_behind_both_pending_updates() {
    let mut r = raw(Default::default(), vec![]);
    let mut s = r.request(publish(0, b(b"x"), 1));
    let mut req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    r.end.pump();
    for m in [update(2, vec![]), update(4, vec![]), done()] {
        send(&mut s, m)
    }
    s.send.finish().unwrap();
    r.end.pump();
    for id in [2, 4] {
        assert_eq!(
            ready(req.next()),
            Ok(Some(Event::Message(update(id, vec![]))))
        );
        if id == 2 {
            assert!(once(req.next()).is_pending());
        }
        req.accept().unwrap();
        r.end.pump();
    }
    assert_eq!(ready(req.next()), Ok(Some(Event::Message(done()))));
    assert_eq!(ready(req.next()), Ok(None));
    assert_eq!(responses(&mut s.receive), [ok(), ok(), ok()]);
}
pub(super) fn read_byte(rx: &mut MemoryReceive) -> Poll<Option<u8>> {
    let mut byte = [0];
    Pin::new(rx)
        .poll_read(&mut Context::from_waker(Waker::noop()), &mut &mut byte[..])
        .map(|r| r.unwrap().map(|_| byte[0]))
}
fn cross_done(cfg: mem::Config, prefix: bool) {
    let single_credit = cfg.window == 1;
    let pair = mem::pair::<RefCellSynchronization>(cfg);
    let peer = pair.second;
    let mut end = End::new(
        pair.first,
        Clock::default(),
        Config {
            role: Role::Server,
            ..Default::default()
        },
    );
    let mut control = ready(peer.open_unidirectional()).unwrap();
    for byte in encode(M::Setup { options: vec![] }) {
        write(&mut control, &[byte]);
        end.pump();
    }
    let mut setup = ready(peer.accept_unidirectional()).unwrap();
    for _ in 0..128 {
        if read_byte(&mut setup).is_pending() {
            break;
        }
        end.pump();
    }
    ready(end.h.peer_setup()).unwrap();
    let mut s = ready(peer.open_bidirectional()).unwrap();
    for byte in encode(subscribe(0)) {
        write(&mut s.send, &[byte]);
        end.pump();
    }
    let tx = ready(end.h.accept_request()).unwrap();
    tx.accept().unwrap();
    end.pump();
    let mut bytes = vec![];
    let accepted = encode(M::SubscribeOk {
        alias: 0,
        parameters: vec![],
        properties: Ok(track_props()),
    });
    // For zero progress the final response byte still fills the window
    // when DONE is polled. Read that byte before sending the update.
    for _ in 0..accepted.len() - usize::from(!prefix) {
        let Poll::Ready(Some(byte)) = read_byte(&mut s.receive) else {
            panic!("short response")
        };
        bytes.push(byte);
        end.pump();
    }
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    assert!(end.turn());
    let Poll::Ready(Some(first)) = read_byte(&mut s.receive) else {
        panic!("missing queued byte")
    };
    bytes.push(first);
    assert_eq!(&bytes[..accepted.len()], accepted);
    assert_eq!(bytes.len(), accepted.len() + usize::from(prefix));
    // No more receive credit is released until the update is complete.
    let update = encode(update(2, vec![]));
    if single_credit {
        for byte in update {
            write(&mut s.send, &[byte]);
            end.turn();
        }
    } else {
        write(&mut s.send, &update);
        end.turn();
    }
    for _ in 0..128 {
        end.pump();
        match read_byte(&mut s.receive) {
            Poll::Ready(Some(byte)) => bytes.push(byte),
            Poll::Ready(None) => {
                if prefix {
                    assert_eq!(&bytes[accepted.len()..], encode(done()));
                    assert!(matches!(
                        decode_responses(bytes).as_slice(),
                        [M::SubscribeOk { .. }, M::PublishDone { .. }]
                    ));
                } else {
                    assert!(matches!(
                        decode_responses(bytes).as_slice(),
                        [
                            M::SubscribeOk { .. },
                            M::RequestError { .. },
                            M::PublishDone {
                                status: PublishDoneCode::UPDATE_FAILED,
                                ..
                            }
                        ]
                    ));
                }
                assert_eq!(end.h.end(), None);
                return;
            }
            Poll::Pending => panic!("stalled before FIN"),
        }
    }
    panic!("missing FIN")
}
#[test]
fn fragmented_done_seals_the_publisher_direction() {
    cross_done(
        mem::Config {
            fragment: NonZeroUsize::MIN,
            ..Default::default()
        },
        true,
    )
}
#[test]
fn one_byte_window_done_seals_the_publisher_direction() {
    cross_done(
        mem::Config {
            window: 1,
            ..Default::default()
        },
        true,
    )
}
#[test]
fn zero_progress_done_can_be_reordered() {
    cross_done(
        mem::Config {
            window: 1,
            ..Default::default()
        },
        false,
    )
}

#[test]
fn request_fin_failure_requires_reset() {
    let mut r = raw(Default::default(), vec![]);
    let (mut s, mut tx) = r.established();
    r.end.io.fail_next_finish();
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    r.end.pump();
    assert!(matches!(
        r.end.h.take_driver_failure(),
        Some(TransportError::Write(mem::MemoryError::FinishRefused))
    ));
    assert_eq!(
        ready(tx.next()),
        Ok(Some(Event::Cancelled(StreamCode::CANCELLED)))
    );
    let mut buf = [0; 1];
    assert!(
        matches!(Pin::new(&mut s.receive).poll_read(&mut Context::from_waker(Waker::noop()),&mut &mut buf[..]), Poll::Ready(Err(mem::MemoryError::Reset{code:mem::PeerCode::Application(code)})) if code==StreamCode::CANCELLED.0)
    );
    assert_eq!(r.end.h.end(), None);
}

#[test]
fn separate_failures_for_mergeable_updates_may_cross_done() {
    let mut r = raw(Default::default(), vec![]);
    let (mut tx, mut s) = pipeline(&mut r, 2);
    send(&mut s, failure());
    send(&mut s, failure());
    s.send.finish().unwrap();
    r.end.pump();
    assert_eq!(r.end.h.end(), None);
    for _ in 0..2 {
        assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    }
    assert!(matches!(
        responses(&mut s.receive).last(),
        Some(M::PublishDone {
            status: PublishDoneCode::UPDATE_FAILED,
            ..
        })
    ));
}

#[test]
fn namespace_initiator_reads_both_errors_across_local_fin() {
    let mut r = raw(Default::default(), vec![]);
    let mut tx = ready(r.end.h.publish_namespace(track().namespace, vec![])).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    send(&mut s, ok());
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(Some(Event::Message(ok()))));
    tx.update(vec![]).unwrap();
    tx.update(vec![]).unwrap();
    r.end.pump();
    send(&mut s, failure());
    send(&mut s, failure());
    s.send.finish().unwrap();
    r.end.pump();
    assert_eq!(r.end.h.end(), None);
    for _ in 0..2 {
        assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    }
    assert_eq!(ready(tx.next()), Ok(None));
    assert!(matches!(
        responses(&mut s.receive).as_slice(),
        [
            M::PublishNamespace { .. },
            M::RequestUpdate { .. },
            M::RequestUpdate { .. }
        ]
    ));
}

#[test]
fn namespace_responder_validates_crossing_update_without_reply_after_fin() {
    let mut r = raw(Default::default(), vec![]);
    let mut s = r.request(M::PublishNamespace {
        request_id: 0,
        namespace: track().namespace,
        parameters: vec![],
    });
    let mut req = ready(r.end.h.accept_request()).unwrap();
    req.accept().unwrap();
    r.end.pump();
    send(&mut s, update(2, vec![]));
    r.end.pump();
    assert_eq!(
        ready(req.next()),
        Ok(Some(Event::Message(update(2, vec![]))))
    );
    req.reject(RequestCode::UNAUTHORIZED).unwrap();
    r.end.pump();
    send(&mut s, update(4, vec![]));
    s.send.finish().unwrap();
    r.end.pump();
    assert_eq!(responses(&mut s.receive), [ok(), failure()]);
    assert_eq!(ready(req.next()), Ok(None));
    assert_eq!(r.end.h.end(), None);
}

fn register() -> P {
    P::AuthorizationToken(b(&[1, 7, 0, 3]))
}
fn reference() -> P {
    P::AuthorizationToken(b(&[2, 7]))
}
fn update_registration(second: M, third: bool) {
    let mut r = raw(Default::default(), vec![integer(4, 17)]);
    let (mut tx, mut s) = pipeline(&mut r, 2);
    tx.update(vec![register()]).unwrap();
    r.end.pump();
    for m in [failure(), second] {
        send(&mut s, m.clone());
        r.end.pump();
        assert_eq!(ready(tx.next()), Ok(Some(Event::Message(m))));
    }
    assert!(matches!(
        ready(r.end.h.subscribe(track(), vec![reference()])),
        Err(OpenRequestError::Parameters {
            source: ParameterError::UnknownAlias { alias: 7 }
        })
    ));
    if third {
        send(&mut s, failure());
        r.end.pump();
        assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    }
    s.send.finish().unwrap();
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(None));
    assert!(matches!(
        responses(&mut s.receive).last(),
        Some(M::PublishDone {
            status: PublishDoneCode::UPDATE_FAILED,
            ..
        })
    ));
    let use_alias = ready(r.end.h.subscribe(track(), vec![reference()]));
    if third {
        assert!(use_alias.is_ok());
    } else {
        assert!(matches!(
            use_alias,
            Err(OpenRequestError::Parameters {
                source: ParameterError::UnknownAlias { alias: 7 }
            })
        ));
    }
    assert_eq!(r.end.h.end(), None);
}
#[test]
fn two_errors_do_not_confirm_a_third_registration() {
    update_registration(failure(), true)
}
#[test]
fn merged_error_leaves_unconfirmed_registration_uncertain_after_fin() {
    update_registration(failure(), false)
}
#[test]
fn ambiguous_ok_does_not_accept_the_following_registration() {
    update_registration(ok(), true)
}

#[test]
fn fourth_individual_error_can_arrive_after_done_and_an_idle_turn() {
    let mut r = raw(Default::default(), vec![]);
    let (mut tx, mut s) = pipeline(&mut r, 4);
    for _ in 0..3 {
        send(&mut s, failure());
        r.end.pump();
        assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    }
    assert!(matches!(
        responses(&mut s.receive).as_slice(),
        [
            M::Publish { .. },
            M::RequestUpdate { .. },
            M::RequestUpdate { .. },
            M::RequestUpdate { .. },
            M::RequestUpdate { .. },
            M::PublishDone {
                status: PublishDoneCode::UPDATE_FAILED,
                ..
            }
        ]
    ));
    assert!(once(tx.next()).is_pending());
    r.clock.advance(1);
    r.end.pump();
    send(&mut s, failure());
    s.send.finish().unwrap();
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    assert_eq!(ready(tx.next()), Ok(None));
    assert_eq!(r.end.h.end(), None);
}

#[test]
fn queued_registration_is_reusable_while_subscription_is_retained() {
    let mut r = raw(Default::default(), vec![integer(4, 17)]);
    let mut sub = ready(r.end.h.subscribe(track(), vec![])).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    send(
        &mut s,
        M::SubscribeOk {
            alias: 1,
            parameters: vec![],
            properties: Ok(track_props()),
        },
    );
    r.end.pump();
    ready(sub.next()).unwrap();
    sub.update(vec![]).unwrap();
    r.end.pump();
    sub.update(vec![register()]).unwrap();
    send(&mut s, failure());
    send(
        &mut s,
        M::PublishDone {
            status: PublishDoneCode::UPDATE_FAILED,
            count: 0,
            reason: Bytes::new(),
        },
    );
    s.send.finish().unwrap();
    r.end.pump();
    assert_eq!(sub.alias(), Some(1.into()));
    assert!(matches!(
        responses(&mut s.receive).as_slice(),
        [M::Subscribe { .. }, M::RequestUpdate { .. }]
    ));
    let next = ready(r.end.h.subscribe(track(), vec![register()])).unwrap();
    assert_eq!(next.id(), 7.into());
}

#[test]
fn blocked_zero_progress_update_is_withdrawn_before_peer_fin() {
    blocked_update(0);
}
#[test]
fn update_with_one_committed_byte_keeps_its_response_obligation() {
    blocked_update(1);
}
fn blocked_update(prefix: usize) {
    let mut token = vec![3, 0];
    token.resize(80, 42);
    let params = vec![P::AuthorizationToken(token.into())];
    let u1 = encode(update(3, params.clone()));
    let mut r = raw_with(
        Default::default(),
        vec![integer(4, 17)],
        mem::Config {
            window: u1.len() + prefix,
            ..Default::default()
        },
    );
    let mut tx = ready(r.end.h.publish(track(), vec![], track_props())).unwrap();
    r.end.pump();
    let mut s = ready(r.peer.accept_bidirectional()).unwrap();
    for byte in encode(tx.initial().clone()) {
        assert_eq!(read_byte(&mut s.receive), Poll::Ready(Some(byte)));
    }
    send(&mut s, ok());
    r.end.pump();
    ready(tx.next()).unwrap();
    tx.update(params).unwrap();
    tx.update(vec![register()]).unwrap();
    r.end.pump();
    send(&mut s, failure());
    if prefix == 0 {
        s.send.finish().unwrap();
    }
    r.end.pump();
    assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    for byte in u1 {
        assert_eq!(read_byte(&mut s.receive), Poll::Ready(Some(byte)));
    }
    r.end.pump();
    if prefix == 1 {
        for byte in encode(update(5, vec![register()])) {
            assert_eq!(read_byte(&mut s.receive), Poll::Ready(Some(byte)));
        }
        assert_eq!(read_byte(&mut s.receive), Poll::Pending);
        assert!(matches!(
            ready(r.end.h.subscribe(track(), vec![reference()])),
            Err(OpenRequestError::Parameters {
                source: ParameterError::UnknownAlias { alias: 7 }
            })
        ));
        send(&mut s, failure());
        s.send.finish().unwrap();
        r.end.pump();
        assert_eq!(ready(tx.next()), Ok(Some(Event::Message(failure()))));
    }
    assert!(matches!(
        responses(&mut s.receive).as_slice(),
        [M::PublishDone {
            status: PublishDoneCode::UPDATE_FAILED,
            ..
        }]
    ));
    assert_eq!(ready(tx.next()), Ok(None));
    let token = if prefix == 0 { register() } else { reference() };
    assert!(ready(r.end.h.subscribe(track(), vec![token])).is_ok());
    assert_eq!(r.end.h.end(), None);
}
