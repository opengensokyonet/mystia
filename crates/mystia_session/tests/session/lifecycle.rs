use super::*;
use mystia_transport::{DatagramErrorKind, DatagramLimits};
use mystia_wire::params::{Location, LocationFilter};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[path = "lifecycle/readers.rs"]
mod readers;

#[test]
fn simultaneous_requests_at_one_slot_per_side() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            requests: 1,
            ..Default::default()
        },
    );
    let mut a = ready(p.a.h.subscribe(track(), vec![])).unwrap();
    let mut b = ready(p.b.h.subscribe(track(), vec![])).unwrap();
    p.pump();
    let x = ready(p.a.h.accept_request()).unwrap();
    let y = ready(p.b.h.accept_request()).unwrap();
    for r in [&x, &y] {
        r.accept().unwrap()
    }
    p.pump();
    for r in [&mut a, &mut b] {
        assert!(matches!(
            ready(r.next()),
            Ok(Some(Event::Message(M::SubscribeOk { .. })))
        ))
    }
}
#[test]
fn both_publish_roles_may_update_but_subscribe_publisher_cannot() {
    let mut p = pair();
    let (sub, tx) = p.subscribe(vec![]);
    assert_eq!(tx.update(vec![]), Err(SessionError::UpdateDirection));
    assert_eq!(
        tx.notify(vec![P::Paused(1)]),
        Err(SessionError::NotificationDenied)
    );
    assert_eq!(
        sub.update(vec![P::NewGroupRequest(0)]),
        Err(SessionError::StaticGroups)
    );
    let mut publisher = ready(p.a.h.publish(
        track(),
        vec![],
        props(Scope::Track, vec![integer(48, 1)]),
    ))
    .unwrap();
    p.pump();
    let mut subscriber = ready(p.b.h.accept_request()).unwrap();
    subscriber.accept().unwrap();
    p.pump();
    ready(publisher.next()).unwrap();
    subscriber.update(vec![P::NewGroupRequest(0)]).unwrap();
    publisher.update(vec![]).unwrap();
    p.pump();
    for r in [&mut publisher, &mut subscriber] {
        assert!(matches!(
            ready(r.next()),
            Ok(Some(Event::Message(M::RequestUpdate { .. })))
        ));
        r.accept().unwrap()
    }
    p.pump();
    for r in [&mut publisher, &mut subscriber] {
        assert!(matches!(
            ready(r.next()),
            Ok(Some(Event::Message(M::RequestOk { .. })))
        ))
    }
}
#[test]
fn rejection_does_not_consume_wrong_role() {
    let mut p = pair();
    let _sub = ready(p.a.h.subscribe(track(), vec![])).unwrap();
    p.pump();
    let req = ready(p.b.h.accept_request()).unwrap();
    assert_eq!(
        req.reject(RequestCode::UNINTERESTED),
        Err(SessionError::InvalidRejection {
            code: RequestCode::UNINTERESTED
        })
    );
    req.accept().unwrap()
}
#[test]
fn a_cancelled_notification_cannot_relay_a_consumed_request() {
    let mut p = pair();
    let h = p.a.h.clone();
    let one = Arc::new(Flag::default());
    let two = Arc::new(Flag::default());
    let mut x = Box::pin(h.accept_request());
    let mut y = Box::pin(h.accept_request());
    for (f, w) in [(&mut x, &one), (&mut y, &two)] {
        assert!(
            f.as_mut()
                .poll(&mut Context::from_waker(&Waker::from(w.clone())))
                .is_pending()
        )
    }
    let _out = ready(p.b.h.subscribe(track(), vec![])).unwrap();
    p.pump();
    assert_eq!(one.0.load(Ordering::SeqCst), 1);
    let _taken = ready(h.accept_request()).unwrap();
    drop(x);
    assert_eq!(two.0.load(Ordering::SeqCst), 0);
    drop(y);
    assert_eq!(Arc::strong_count(&two), 1)
}
#[test]
fn zero_progress_and_partial_head_cancel_differ() {
    for extra in [0, 1] {
        let mut p = Pair::new(
            mem::Config {
                window: header(0).encode().len() + extra,
                ..Default::default()
            },
            Default::default(),
        );
        let (_sub, tx) = p.subscribe(vec![]);
        let mut w = open(&tx);
        let wake = Arc::new(Flag::default());
        let mut begin = Box::pin(w.begin(head(1, 1)));
        assert!(
            begin
                .as_mut()
                .poll(&mut Context::from_waker(&Waker::from(wake.clone())))
                .is_pending()
        );
        drop(begin);
        assert_eq!(Arc::strong_count(&wake), 1);
        if extra == 0 {
            p.pump();
            ready(w.begin(head(2, 1))).unwrap();
        } else {
            assert!(matches!(
                ready(w.begin(head(2, 1))),
                Err(SessionError::Stream {
                    code: StreamCode::CANCELLED
                })
            ))
        }
    }
}
#[test]
fn outstanding_bidirectional_open_revoked_by_driver_drop() {
    let p = Pair::new(
        mem::Config {
            bidirectional: 1,
            ..Default::default()
        },
        Default::default(),
    );
    let _first = ready(p.a.h.subscribe(track(), vec![])).unwrap();
    let wake = Arc::new(Flag::default());
    let mut second = Box::pin(p.a.h.subscribe(track(), vec![]));
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&Waker::from(wake.clone())))
            .is_pending()
    );
    drop(p.a.d);
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert!(matches!(ready(second), Err(SessionError::Closed)))
}
#[test]
fn datagram_admission_and_withdrawal_are_atomic() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            waiters: 1,
            ..Default::default()
        },
    );
    let (_sub, tx) = p.subscribe(vec![]);
    let h = p.b.h.clone();
    let mut held = Box::pin(h.accept_request());
    assert!(once(&mut held).is_pending());
    let d = packet(tx.alias().unwrap().get());
    assert_eq!(
        ready(tx.send_datagram(d.clone())),
        Err(SessionError::WaitLimit)
    );
    drop(held);
    let mut queued = Box::pin(tx.send_datagram(d.clone()));
    assert!(once(&mut queued).is_pending());
    drop(queued);
    p.pump();
    assert!(once(p.a.h.receive_datagram()).is_pending());
    let mut next = Box::pin(tx.send_datagram(d.clone()));
    assert!(once(&mut next).is_pending());
    p.pump();
    ready(next).unwrap();
    assert_eq!(ready(p.a.h.receive_datagram()), Ok(d))
}
#[test]
fn queued_packet_and_open_recheck_pause() {
    let mut p = Pair::new(
        mem::Config {
            unidirectional: 1,
            ..Default::default()
        },
        Default::default(),
    );
    let (sub, mut tx) = p.subscribe(vec![]);
    sub.update(vec![P::Paused(1)]).unwrap();
    p.pump();
    ready(tx.next()).unwrap();
    let mut opening = Box::pin(tx.open_subgroup(header(tx.alias().unwrap().get())));
    assert!(once(&mut opening).is_pending());
    let mut f = Box::pin(tx.send_datagram(packet(tx.alias().unwrap().get())));
    assert!(once(&mut f).is_pending());
    tx.accept().unwrap();
    p.pump();
    assert_eq!(ready(opening).err(), Some(SessionError::NotPublishing));
    assert_eq!(ready(f), Err(SessionError::NotPublishing));
    assert!(once(p.a.h.receive_datagram()).is_pending())
}
#[test]
fn datagram_transport_reasons_survive_identical_drop_actions() {
    for kind in [DatagramErrorKind::TooLarge, DatagramErrorKind::QueueFull] {
        let mut p = Pair::new(
            mem::Config {
                datagram_budget: 1,
                ..Default::default()
            },
            Default::default(),
        );
        let (_sub, tx) = p.subscribe(vec![]);
        if kind == DatagramErrorKind::TooLarge {
            p.b.io.set_datagram_limits(Some(DatagramLimits {
                guaranteed: 1,
                peer: 1,
            }))
        }
        let d = packet(tx.alias().unwrap().get());
        let size = d.encode().unwrap().len();
        let mut f = Box::pin(tx.send_datagram(d));
        assert!(once(&mut f).is_pending());
        p.pump();
        let Err(SessionError::DatagramSend {
            kind: k,
            size: n,
            failure,
        }) = ready(f)
        else {
            panic!("missing datagram error")
        };
        assert_eq!((k, n), (kind, size));
        assert!(matches!(
            (kind, p.b.h.take_failure(&failure)),
            (
                DatagramErrorKind::TooLarge,
                Some(TransportError::Datagram(mem::MemoryError::TooLarge {
                    limit: 1
                }))
            ) | (
                DatagramErrorKind::QueueFull,
                Some(TransportError::Datagram(mem::MemoryError::QueueFull {
                    available: 1
                }))
            )
        ));
        assert!(once(p.a.h.receive_datagram()).is_pending())
    }
}
#[test]
fn range_validation_and_datagram_largest_are_track_wide() {
    let mut p = pair();
    let at = Location {
        group: 37,
        object: 4,
    };
    let (_sub, tx) = p.subscribe(vec![P::LocationFilter(LocationFilter::Range {
        start: at,
        end_group: 37,
        end_object: Some(4),
    })]);
    let mut w = open(&tx);
    assert!(matches!(
        ready(w.begin(head(1, 0))),
        Err(SessionError::OutsideRange)
    ));
    let mut f = Box::pin(tx.send_datagram(packet(tx.alias().unwrap().get())));
    assert!(once(&mut f).is_pending());
    p.pump();
    ready(f).unwrap();
    let mut second = ready(p.a.h.subscribe(track(), vec![])).unwrap();
    p.pump();
    let reply = ready(p.b.h.accept_request()).unwrap();
    reply.accept().unwrap();
    p.pump();
    assert!(
        matches!(ready(second.next()),Ok(Some(Event::Message(M::SubscribeOk{parameters,..}))) if parameters==vec![P::LargestObject(at)])
    )
}
#[test]
fn duplicate_explicit_subgroup_and_missing_first_bit() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let mut h = header(tx.alias().unwrap().get());
    h.subgroup_id = SubgroupId::Explicit(7);
    h.first_object = false;
    assert!(matches!(
        ready(tx.open_subgroup(h)),
        Err(SessionError::FirstObject)
    ));
    h.first_object = true;
    let _writer = ready(tx.open_subgroup(h)).unwrap();
    assert!(matches!(
        ready(tx.open_subgroup(h)),
        Err(SessionError::DuplicateSubgroup)
    ))
}
#[test]
fn sleep_replacement_and_drop_revoke_the_registration() {
    let c = Clock::default();
    let mut sleep = Box::pin(c.sleep_until(Duration::from_secs(1)));
    let first = Arc::new(Flag::default());
    let second = Arc::new(Flag::default());
    for w in [&first, &second] {
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&Waker::from(w.clone())))
                .is_pending()
        )
    }
    assert_eq!(c.0.lock().unwrap().replaced.load(Ordering::SeqCst), 1);
    assert_eq!(Arc::strong_count(&first), 1);
    drop(sleep);
    assert!(c.0.lock().unwrap().timers.is_empty());
    c.advance(2000);
    assert_eq!(second.0.load(Ordering::SeqCst), 0)
}
struct Progress<'a> {
    bytes: &'static [u8],
    request: &'a Req,
    panic: bool,
}
impl bytes::Buf for Progress<'_> {
    fn remaining(&self) -> usize {
        self.bytes.len()
    }
    fn chunk(&self) -> &[u8] {
        self.bytes
    }
    fn advance(&mut self, n: usize) {
        self.bytes = &self.bytes[n..];
        assert!(!self.panic, "injected writer unwind");
        self.request
            .publish_done(PublishDoneCode::TRACK_ENDED)
            .unwrap()
    }
}
#[test]
fn committed_prefix_wins_over_reentrant_revocation() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let mut writer = open(&tx);
    let mut sink = ready(writer.begin(head(0, 2))).unwrap();
    let mut src = Progress {
        bytes: b"x",
        request: &tx,
        panic: false,
    };
    let result =
        Pin::new(&mut sink).poll_write(&mut Context::from_waker(Waker::noop()), &mut src, &());
    assert!(matches!(result,Poll::Ready(Ok(Some(v))) if v.count.get()==1));
    assert!(src.bytes.is_empty());
    assert!(matches!(
        ready(sink.write(b(b"x"))),
        Err(SessionError::Stream {
            code: StreamCode::CANCELLED
        })
    ))
}
#[test]
fn borrowed_endpoint_unwind_terminates_admission() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let mut writer = open(&tx);
    let mut sink = ready(writer.begin(head(0, 2))).unwrap();
    let mut src = Progress {
        bytes: b"x",
        request: &tx,
        panic: true,
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ =
            Pin::new(&mut sink).poll_write(&mut Context::from_waker(Waker::noop()), &mut src, &());
    }));
    assert!(result.is_err());
    assert_eq!(p.b.h.end(), Some(SessionCode::INTERNAL_ERROR));
    assert!(matches!(
        ready(p.b.h.subscribe(track(), vec![])),
        Err(SessionError::Closed)
    ));
    assert!(p.b.turn());
    assert!(p.b.done)
}
#[test]
fn explicit_local_synchronization_builds_in_both_feature_sets() {
    let io = mem::pair::<RefCellSynchronization>(Default::default());
    let (d, h) =
        Session::new::<RefCellSynchronization, _, _>(io.first, Clock::default(), Config::default())
            .unwrap();
    drop(d);
    assert_eq!(h.end(), None);
    assert_eq!(
        ready(h.close(SessionCode::NO_ERROR, Bytes::new())),
        Err(SessionError::DriverDropped)
    )
}

#[test]
fn pending_read_can_be_abandoned_without_leaving_a_waker() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let _writer = open(&tx);
    p.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let wake = Arc::new(Flag::default());
    let mut next = Box::pin(reader.next());
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&Waker::from(wake.clone())))
            .is_pending()
    );
    drop(next);
    assert_eq!(Arc::strong_count(&wake), 1);
    tx.cancel();
    p.pump();
    assert_eq!(wake.0.load(Ordering::SeqCst), 0)
}

#[test]
fn datagram_byte_and_property_limits_are_independent() {
    for (datagram_bytes, property_size, expected) in [
        (1, 64, SessionError::DatagramBytes),
        (1024, 1, SessionError::PropertyLimit { limit: 1 }),
    ] {
        let mut p = Pair::new(
            Default::default(),
            Config {
                datagram_bytes,
                property_size,
                ..Default::default()
            },
        );
        let (_sub, tx) = p.subscribe(vec![]);
        let mut d = packet(tx.alias().unwrap().get());
        if let Datagram::Object { properties, .. } = &mut d {
            *properties = Ok(props(Scope::Object, vec![integer(2, 15)]))
        }
        assert_eq!(ready(tx.send_datagram(d)), Err(expected));
        p.pump();
        assert!(once(p.a.h.receive_datagram()).is_pending())
    }
}

#[test]
fn non_application_reset_keeps_its_original_code() {
    let mut p = pair();
    let (sub, _tx) = p.subscribe(vec![]);
    let mut raw = ready(p.b.io.open_unidirectional()).unwrap();
    super::protocol::write(&mut raw, &header(sub.alias().unwrap().get()).encode());
    p.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let code = 1u64 << 45;
    raw.inject_reset(mem::PeerCode::Transport(code)).unwrap();
    let Err(SessionError::TransportReset { code: n, failure }) = ready(reader.next()) else {
        panic!("missing reset")
    };
    assert_eq!(n, code);
    assert!(
        matches!(p.a.h.take_failure(&failure),Some(TransportError::Reset{code:n,source:mem::MemoryError::Reset{code:mem::PeerCode::Transport(c)}}) if n==code && c==code)
    )
}

#[test]
fn driver_unwind_revokes_waiters_and_timers_before_reentry() {
    let io = mem::pair::<RefCellSynchronization>(Default::default());
    let clock = Clock::default();
    let mut p = Pair {
        a: End::new(io.first, clock.clone(), Config::default()),
        b: End::new(
            io.second,
            Clock::default(),
            Config {
                role: Role::Server,
                ..Default::default()
            },
        ),
        clock,
    };
    p.pump();
    assert!(!p.clock.0.lock().unwrap().timers.is_empty());
    let h = p.a.h.clone();
    let wake = Arc::new(Flag::default());
    let mut f = Box::pin(h.accept_request());
    assert!(
        f.as_mut()
            .poll(&mut Context::from_waker(&Waker::from(wake.clone())))
            .is_pending()
    );
    let _req = ready(h.subscribe(track(), vec![])).unwrap();
    p.clock.0.lock().unwrap().panic_on_add = true;
    assert!(catch_unwind(AssertUnwindSafe(|| p.a.turn())).is_err());
    assert_eq!(h.end(), Some(SessionCode::INTERNAL_ERROR));
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert!(matches!(ready(f), Err(SessionError::Closed)));
    assert!(p.clock.0.lock().unwrap().timers.is_empty());
    assert!(once(&mut p.a.d).is_ready());
    assert!(matches!(
        ready(h.subscribe(track(), vec![])),
        Err(SessionError::Closed)
    ))
}
#[test]
fn timeout_wins_at_equal_observation_even_if_ack_arrived_earlier() {
    for elapsed in [4, 5, 9] {
        let mut p = Pair::new(
            mem::Config {
                manual_ack: true,
                ..Default::default()
            },
            Default::default(),
        );
        let (_sub, tx) = p.subscribe(vec![P::SubgroupDeliveryTimeout(5)]);
        let mut w = open(&tx);
        ready(w.object(head(1, 1), b(b"x"))).unwrap();
        w.finish().unwrap();
        p.pump();
        assert!(p.b.h.take_delivery().is_none());
        p.b.io.acknowledge();
        p.clock.advance(elapsed);
        p.pump();
        let report = p.b.h.take_delivery().unwrap();
        assert_eq!(report.request_id, tx.id());
        assert_eq!(
            report.outcome,
            if elapsed < 5 {
                Delivery::Committed(mystia_transport::CommittedEnd::Fin)
            } else {
                Delivery::TimedOut
            }
        );
        assert!(p.b.h.take_delivery().is_none())
    }
}
#[test]
fn locally_bounded_late_delivery() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            drain_timeout: 1,
            max_drain: 7,
            ..Default::default()
        },
    );
    let (sub, tx) = p.subscribe(vec![P::SubgroupDeliveryTimeout(u64::MAX)]);
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    p.pump();
    assert!(sub.alias().is_some());
    p.clock.advance(7);
    p.pump();
    assert!(sub.alias().is_none())
}
#[test]
fn one_event_over_byte_limit_cancels_only_the_request() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            event_bytes: 1,
            ..Default::default()
        },
    );
    let mut sub = ready(p.a.h.subscribe(track(), vec![])).unwrap();
    p.pump();
    let tx = ready(p.b.h.accept_request()).unwrap();
    tx.accept().unwrap();
    p.pump();
    assert_eq!(
        ready(sub.next()),
        Ok(Some(Event::Cancelled(StreamCode::EXCESSIVE_LOAD)))
    );
    assert_eq!(p.a.h.end(), None)
}

thread_local! {
    static REVOKE: std::cell::RefCell<Option<std::rc::Rc<Req>>> = const { std::cell::RefCell::new(None) };
}
struct CancelOnDelivery(AtomicUsize);
impl Wake for CancelOnDelivery {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        REVOKE.with(|r| r.borrow().as_ref().unwrap().cancel());
    }
}
#[test]
fn accepted_datagram_wins_over_cancellation_inside_send_poll() {
    use nitori_call::Receiver;
    use nitori_io::ReceiveItem;
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let tx = std::rc::Rc::new(tx);
    REVOKE.with(|r| r.replace(Some(tx.clone())));
    let wake = Arc::new(CancelOnDelivery(0.into()));
    let mut reader = p.a.io.datagrams();
    assert!(
        mem::MemoryDatagrams::poll_receive_item(
            pin!(Pin::new(&mut reader).view()),
            &mut Context::from_waker(&Waker::from(wake.clone()))
        )
        .is_pending()
    );
    let mut f = Box::pin(tx.send_datagram(packet(tx.alias().unwrap().get())));
    assert!(once(&mut f).is_pending());
    p.b.pump();
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert_eq!(ready(f), Ok(()));
    REVOKE.with(|r| r.replace(None));
}
#[test]
fn done_revokes_open_credit_wait_without_waiting_for_another_application_poll() {
    let mut p = Pair::new(
        mem::Config {
            unidirectional: 1,
            ..Default::default()
        },
        Default::default(),
    );
    let (mut sub, tx) = p.subscribe(vec![]);
    let mut opening = Box::pin(tx.open_subgroup(header(tx.alias().unwrap().get())));
    assert!(once(&mut opening).is_pending());
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::PublishDone { count: 0, .. })))
    ));
    assert!(matches!(
        ready(opening),
        Err(SessionError::PublicationEnded)
    ))
}

#[test]
fn setup_transport_error_and_local_validation_remain_distinct() {
    let pair = mem::pair::<RefCellSynchronization>(mem::Config {
        datagrams: None,
        ..Default::default()
    });
    let bad = Config {
        requests: 0,
        ..Default::default()
    };
    assert!(matches!(
        Session::new::<RefCellSynchronization, _, _>(pair.first.clone(), Clock::default(), bad),
        Err(StartError::Setup {
            source: SessionError::NoRequests
        })
    ));
    let Err(err) = Session::new::<RefCellSynchronization, _, _>(
        pair.first,
        Clock::default(),
        Default::default(),
    ) else {
        panic!("datagrams were disabled")
    };
    assert!(matches!(
        std::error::Error::source(&err)
            .unwrap()
            .downcast_ref::<mystia_transport::DatagramLimitsError<mem::MemoryError>>(),
        Some(mystia_transport::DatagramLimitsError::Unsupported)
    ));
}

#[test]
fn publication_revocation_is_scoped_to_one_of_two_requests() {
    let mut p = Pair::new(
        mem::Config {
            unidirectional: 1,
            ..Default::default()
        },
        Default::default(),
    );
    let (_first, tx) = p.subscribe(vec![]);
    let (_second, other) = p.subscribe(vec![]);
    let alias = tx.alias().unwrap().get();
    let mut opening = Box::pin(tx.open_subgroup(header(alias)));
    let mut sending = Box::pin(tx.send_datagram(packet(alias)));
    let wake = Arc::new(Flag::default());
    let waker = Waker::from(wake.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    assert!(sending.as_mut().poll(&mut cx).is_pending());
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    assert_eq!(wake.0.load(Ordering::SeqCst), 2);
    assert_eq!(ready(opening).err(), Some(SessionError::PublicationEnded));
    assert_eq!(ready(sending), Err(SessionError::PublicationEnded));
    assert_eq!(p.b.h.end(), None);

    let other_alias = other.alias().unwrap().get();
    let mut live = Box::pin(other.send_datagram(packet(other_alias)));
    assert!(once(&mut live).is_pending());
    p.pump();
    ready(live).unwrap();
    assert_eq!(
        ready(p.a.h.receive_datagram()).unwrap(),
        packet(other_alias)
    );
    let _third = p.subscribe(vec![]);

    let mut opening = Box::pin(other.open_subgroup(header(other_alias)));
    let mut sending = Box::pin(other.send_datagram(packet(other_alias)));
    assert!(once(&mut opening).is_pending());
    assert!(once(&mut sending).is_pending());
    let h = p.b.h.clone();
    let mut closing = Box::pin(h.close(SessionCode::NO_ERROR, Bytes::new()));
    assert!(once(&mut closing).is_pending());
    p.pump();
    ready(closing).unwrap();
    assert_eq!(ready(opening).err(), Some(SessionError::Closed));
    assert_eq!(ready(sending), Err(SessionError::Closed));
    assert_eq!(
        ready(h.subscribe(track(), vec![])).err(),
        Some(SessionError::Closed)
    );
}

#[test]
fn dropping_driver_never_completes_a_transport_close() {
    use mystia_transport::CloseState;
    for (submitted, expected) in [
        (false, CloseState::Open),
        (true, CloseState::Open),
        (true, CloseState::Closing),
        (true, CloseState::Written),
    ] {
        let mut p = Pair::new(
            mem::Config {
                manual_close: true,
                ..Default::default()
            },
            Default::default(),
        );
        let h = p.a.h.clone();
        let mut closing = Box::pin(h.close(SessionCode::UNAUTHORIZED, b(b"bye")));
        let wake = Arc::new(Flag::default());
        let waker = Waker::from(wake.clone());
        let mut cx = Context::from_waker(&waker);
        if submitted {
            assert!(closing.as_mut().poll(&mut cx).is_pending());
        }
        if expected != CloseState::Open {
            p.pump();
            assert_eq!(p.a.io.close_state(), CloseState::Closing);
        }
        if expected == CloseState::Written {
            p.a.io.advance_close();
            p.pump();
        }
        if submitted {
            assert!(closing.as_mut().poll(&mut cx).is_pending());
            wake.0.store(0, Ordering::SeqCst);
        }
        assert_eq!(p.a.io.close_state(), expected);
        drop(p.a.d);
        assert_eq!(wake.0.load(Ordering::SeqCst), usize::from(submitted));
        assert_eq!(ready(closing), Err(SessionError::DriverDropped));
        assert_eq!(
            ready(h.close(SessionCode::NO_ERROR, Bytes::new())),
            Err(SessionError::DriverDropped)
        );
        assert_eq!(h.end(), submitted.then_some(SessionCode::UNAUTHORIZED));
        assert_eq!(p.a.io.close_state(), expected);
        assert!(once(p.a.io.ended()).is_pending());
        assert!(once(p.b.io.ended()).is_pending());
    }
}

#[test]
fn cancelling_a_single_poll_write_keeps_the_sink_usable() {
    let mut p = Pair::new(
        mem::Config {
            window: 8,
            ..Default::default()
        },
        Default::default(),
    );
    let (_sub, tx) = p.subscribe(vec![]);
    let mut writer = open(&tx);
    p.pump();
    let mut sink = ready(writer.begin(head(1, 9))).unwrap();
    p.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let mut payload = ready(reader.next()).unwrap().unwrap();
    ready(sink.write(b(b"abcdefgh"))).unwrap();
    let mut last = b(b"i");
    {
        let mut write = pin!(std::future::poll_fn(|cx| Pin::new(&mut sink).poll_write(
            cx,
            &mut last,
            &()
        )));
        assert!(once(&mut write).is_pending());
    }
    assert_eq!(last, b(b"i"));
    assert_eq!(
        ready(payload.read_chunk(NonZeroUsize::MIN)).unwrap(),
        Some(b(b"a"))
    );
    ready(sink.write(last)).unwrap();
    drop(sink);
    writer.finish().unwrap();
    assert_eq!(ready(payload.collect(8)).unwrap(), b(b"bcdefghi"));
    assert!(ready(reader.next()).unwrap().is_none());
    assert_eq!(writer.finish(), Err(SessionError::WriterEnded));
}

#[test]
fn abandoned_payload_resets_and_releases_credit_while_writer_is_alive() {
    for use_object in [false, true] {
        let mut p = Pair::new(
            mem::Config {
                window: 8,
                unidirectional: 2,
                ..Default::default()
            },
            Config {
                streams: 1,
                ..Default::default()
            },
        );
        let (_sub, tx) = p.subscribe(vec![]);
        let mut writer = open(&tx);
        p.pump();
        let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
        let wake = Arc::new(Flag::default());
        let waker = Waker::from(wake.clone());
        let mut cx = Context::from_waker(&waker);
        let object = head(1, 32);
        let mut payload = if use_object {
            let mut send = Box::pin(writer.object(object.clone(), Bytes::from(vec![7; 32])));
            assert!(send.as_mut().poll(&mut cx).is_pending());
            let payload = ready(reader.next()).unwrap().unwrap();
            drop(send);
            payload
        } else {
            let mut sink = ready(writer.begin(object.clone())).unwrap();
            let payload = ready(reader.next()).unwrap().unwrap();
            ready(sink.write(b(b"abcdefgh"))).unwrap();
            assert!(
                Pin::new(&mut sink)
                    .poll_write(&mut cx, &mut b(b"i"), &())
                    .is_pending()
            );
            drop(sink);
            payload
        };
        assert_eq!(payload.head, object);
        assert_eq!(Arc::strong_count(&wake), 2);
        let reset = SessionError::Stream {
            code: StreamCode::CANCELLED,
        };
        assert_eq!(
            ready(payload.read_chunk(NonZeroUsize::MIN)),
            Err(reset.clone())
        );
        assert_eq!(p.b.io.outstanding(StreamDirection::Unidirectional), 1);
        assert_eq!(writer.finish(), Err(reset.clone()));
        assert_eq!(ready(writer.begin(head(2, 0))).err(), Some(reset.clone()));
        assert_eq!(ready(writer.object(head(2, 0), Bytes::new())), Err(reset));
        let mut next = header(tx.alias().unwrap().get());
        next.group_id += 1;
        next.priority = Some(255);
        let _replacement = ready(tx.open_subgroup(next)).unwrap();
        assert_eq!(p.b.h.end(), None);
    }
}
