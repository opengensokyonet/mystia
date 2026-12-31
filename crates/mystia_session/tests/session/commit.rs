use super::*;
use mystia_wire::params::{Location, LocationFilter};

#[test]
fn new_driver_registration_receives_the_next_wake() {
    let mut p = pair();
    let a = p.a.wake.clone();
    let b = Arc::new(Flag::default());
    assert!(
        Pin::new(&mut p.a.d)
            .poll(&mut Context::from_waker(&Waker::from(b.clone())))
            .is_pending()
    );
    assert_eq!(b.0.load(Ordering::SeqCst), 0);
    let _req = ready(p.b.h.subscribe(track(), vec![])).unwrap();
    p.b.pump();
    assert_eq!(a.0.load(Ordering::SeqCst), 0);
    assert_eq!(b.0.load(Ordering::SeqCst), 1);
    p.a.wake = b;
    p.a.pump();
    drop(ready(p.a.h.accept_request()).unwrap());
}
#[test]
fn dependent_notify_follows_update_response() {
    for param in [
        P::Paused(1),
        P::LocationFilter(LocationFilter::Start(Location {
            group: 80,
            object: 0,
        })),
    ] {
        let mut p = pair();
        let (mut sub, mut tx) = p.subscribe(vec![]);
        sub.update(vec![param.clone()]).unwrap();
        p.pump();
        ready(tx.next()).unwrap();
        tx.accept().unwrap();
        tx.notify(vec![param.clone()]).unwrap();
        p.pump();
        assert_eq!(p.a.h.end(), None);
        assert_eq!(p.b.h.end(), None);
        assert!(matches!(
            ready(sub.next()),
            Ok(Some(Event::Message(M::RequestOk { .. })))
        ));
        assert_eq!(
            ready(sub.next()),
            Ok(Some(Event::Message(M::PublishStateNotify {
                parameters: vec![param]
            })))
        );
        assert!(matches!(
            ready(tx.send_datagram(packet(tx.alias().unwrap().get()))),
            Err(DatagramError::NotPublishing {
                source: NotPublishingError
            } | DatagramError::OutsideRange {
                source: OutsideRangeError
            })
        ))
    }
}
#[test]
fn queued_packet_must_respect_committed_end() {
    for status in [ObjectStatus::EndOfTrack, ObjectStatus::EndOfGroup] {
        for object in [4, 5] {
            let mut p = pair();
            let (_sub, tx) = p.subscribe(vec![]);
            let mut end = packet(0);
            if let Datagram::Object { content, .. } = &mut end {
                *content = Content::Status(status)
            }
            let mut later = packet(0);
            if let Datagram::Object { object_id, .. } = &mut later {
                *object_id = object
            }
            let mut a = pin!(tx.send_datagram(end.clone()));
            let mut c = pin!(tx.send_datagram(later));
            assert!(once(&mut a).is_pending());
            assert!(once(&mut c).is_pending());
            p.pump();
            assert_eq!(ready(a), Ok(()));
            assert_eq!(
                ready(c),
                Err(DatagramError::Track {
                    source: TrackError::MalformedTrack
                })
            );
            assert_eq!(ready(p.a.h.receive_datagram()), Ok(end));
            assert!(once(p.a.h.receive_datagram()).is_pending())
        }
    }
}
#[test]
fn long_track_reuses_history_while_preserving_recent_conflicts() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            track_entries: 8,
            ..Default::default()
        },
    );
    let (_sub, tx) = p.subscribe(vec![]);
    for group in 0..64 {
        let mut h = header(0);
        h.group_id = group;
        h.end_of_group = true;
        let mut w = ready(tx.open_subgroup(h)).unwrap();
        ready(w.object(head(4, 1), b(b"x"))).unwrap();
        w.finish().unwrap();
        p.pump();
        let mut r = ready(p.a.h.accept_subgroup()).unwrap();
        assert_eq!(
            ready(ready(r.next()).unwrap().unwrap().collect(1)),
            Ok(b(b"x"))
        );
        assert!(ready(r.next()).unwrap().is_none());
        assert_eq!(p.b.h.take_delivery().unwrap().group, group)
    }
    for object in [4, 5] {
        let mut d = packet(0);
        if let Datagram::Object {
            group_id,
            object_id,
            ..
        } = &mut d
        {
            *group_id = 63;
            *object_id = object
        }
        assert_eq!(
            ready(tx.send_datagram(d)),
            Err(DatagramError::Track {
                source: TrackError::MalformedTrack
            })
        )
    }
}
#[test]
fn filter_change_rechecks_unwritten_and_partial_heads() {
    for extra in [0, 1] {
        let mut p = Pair::new(
            mem::Config {
                window: header(0).encode().len() + extra,
                ..Default::default()
            },
            Default::default(),
        );
        let (sub, mut tx) = p.subscribe(vec![]);
        sub.update(vec![P::LocationFilter(LocationFilter::Start(Location {
            group: 17,
            object: 2,
        }))])
        .unwrap();
        p.pump();
        ready(tx.next()).unwrap();
        let mut w = open(&tx);
        {
            let mut f = pin!(w.begin(head(1, 1)));
            assert!(once(&mut f).is_pending());
            if extra == 1 {
                assert!(matches!(
                    tx.notify(vec![P::LargestObject(Location {
                        group: 17,
                        object: 0
                    })]),
                    Err(NotificationError::StaleLargest { .. })
                ))
            }
            tx.accept().unwrap();
            p.pump();
            if extra == 0 {
                assert!(matches!(
                    ready(f),
                    Err(ObjectWriteError::Write {
                        source: WriteError::OutsideRange {
                            source: OutsideRangeError
                        }
                    })
                ))
            } else {
                assert!(matches!(
                    ready(f),
                    Err(ObjectWriteError::Write {
                        source: WriteError::Stream {
                            source: StreamError {
                                code: StreamCode::CANCELLED
                            }
                        }
                    })
                ))
            }
        }
        if extra == 0 {
            drop(ready(w.begin(head(2, 1))).unwrap());
        }
    }
}
#[test]
fn reset_failure_blocks_normal_done() {
    let mut p = pair();
    let (mut sub, tx) = p.subscribe(vec![]);
    let _w = open(&tx);
    p.b.io.fail_next_reset();
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    assert_eq!(p.b.h.end(), Some(SessionCode::INTERNAL_ERROR));
    assert!(matches!(
        p.b.h.take_driver_failure(),
        Some(TransportError::ResetSend(mem::MemoryError::ResetRefused))
    ));
    p.pump();
    assert!(!matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::PublishDone { .. })))
    ))
}
#[test]
fn ack_failure_is_addressed_by_delivery_report() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let mut w = open(&tx);
    ready(w.object(head(7, 1), b(b"x"))).unwrap();
    p.b.io.fail_next_ack();
    w.finish().unwrap();
    p.pump();
    let report = p.b.h.take_delivery().unwrap();
    assert_eq!(
        (report.request_id, report.group, report.subgroup),
        (tx.id(), 17, Some(7))
    );
    let Delivery::Failed(key) = report.outcome else {
        panic!("expected acknowledgement failure")
    };
    assert!(matches!(
        key.as_ref(),
        TransportError::Ack(mem::MemoryError::AckFailed)
    ));
    assert!(
        core::error::Error::source(&key)
            .unwrap()
            .is::<mem::MemoryError>()
    )
}
#[test]
fn close_failure_is_preserved_even_if_end_also_ready() {
    let mut p = Pair::new(
        mem::Config {
            manual_close: true,
            ..Default::default()
        },
        Default::default(),
    );
    let h = p.a.h.clone();
    let mut closing = pin!(h.close(SessionCode::NO_ERROR, Bytes::new()));
    assert!(once(&mut closing).is_pending());
    p.a.pump();
    p.a.io.inject_failure().unwrap();
    p.a.pump();
    let Err(CloseError::CloseFailed { source: failure }) = ready(closing) else {
        panic!("missing close failure")
    };
    assert!(
        matches!(failure.as_ref(),TransportError::Close(source) if matches!(**source,mem::MemoryError::Closed{source:mem::CloseError::InjectedFailure}))
    )
}
#[test]
fn retrieve_two_datagram_failures_in_reverse_order() {
    use mystia_transport::{DatagramErrorKind, DatagramLimits};
    let mut p = Pair::new(
        mem::Config {
            datagram_budget: 1,
            ..Default::default()
        },
        Default::default(),
    );
    let (_sub, tx) = p.subscribe(vec![]);
    let mut results = vec![];
    for limit in [1, 1200] {
        p.b.io.set_datagram_limits(Some(DatagramLimits {
            peer: limit,
            guaranteed: limit,
        }));
        let mut f = pin!(tx.send_datagram(packet(0)));
        assert!(once(&mut f).is_pending());
        p.pump();
        let Err(DatagramError::DatagramSend {
            source: failure,
            kind,
            ..
        }) = ready(f)
        else {
            panic!("missing send error")
        };
        results.push((kind, failure))
    }
    assert_eq!(results[1].0, DatagramErrorKind::QueueFull);
    assert_eq!(results[0].0, DatagramErrorKind::TooLarge);
    assert!(matches!(
        results[1].1.as_ref(),
        TransportError::Datagram(mem::MemoryError::QueueFull { available: 1 })
    ));
    assert!(matches!(
        results[0].1.as_ref(),
        TransportError::Datagram(mem::MemoryError::TooLarge { limit: 1 })
    ))
}
#[test]
fn codec_cancellation_releases_tasks_while_payloads_remain_borrowed() {
    use mystia_wire::vi64::VarIntField;
    use nitori_io::ReadChunkHostExt as _;
    let mut p = Pair::new(
        mem::Config {
            window: 8,
            ..Default::default()
        },
        Default::default(),
    );
    let (_sub, tx) = p.subscribe(vec![]);
    let mut w = open(&tx);
    p.pump();
    let mut sink = ready(w.begin(head(1, 64))).unwrap();
    p.pump();
    let mut r = ready(p.a.h.accept_subgroup()).unwrap();
    let mut payload = ready(r.next()).unwrap().unwrap();
    let wake = Arc::new(Flag::default());
    let waker = Waker::from(wake.clone());
    let mut cx = Context::from_waker(&waker);
    {
        let mut f = pin!(Pin::new(&mut payload).read_chunk(NonZeroUsize::MIN));
        assert!(f.as_mut().poll(&mut cx).is_pending());
        assert_eq!(Arc::strong_count(&wake), 3)
    }
    assert_eq!(Arc::strong_count(&wake), 2);
    {
        let mut f = pin!(payload.decode_unpin::<VarIntField>());
        assert!(f.as_mut().poll(&mut cx).is_pending());
        assert_eq!(Arc::strong_count(&wake), 3)
    }
    assert_eq!(Arc::strong_count(&wake), 2);
    {
        let chunks = nitori_codec::payload::Chunks {
            source: nitori_call::DirectAccess(Bytes::from(vec![1; 32])),
            chunk_maximum: NonZeroUsize::new(8).unwrap(),
        };
        let mut f = pin!(sink.encode_unpin(chunks));
        assert!(f.as_mut().poll(&mut cx).is_pending());
        assert_eq!(Arc::strong_count(&wake), 3)
    }
    assert_eq!(Arc::strong_count(&wake), 2);
    assert_eq!(
        ready(payload.read_chunk(NonZeroUsize::MIN)).unwrap(),
        Some(b(&[1]))
    );
    ready(sink.write(b(b"x"))).unwrap();
    assert_eq!(wake.0.load(Ordering::SeqCst), 0)
}
#[test]
fn reset_allows_a_continuation_without_first_object() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let mut h = header(0);
    h.subgroup_id = SubgroupId::Explicit(9);
    let mut w = ready(tx.open_subgroup(h)).unwrap();
    ready(w.object(head(2, 1), b(b"x"))).unwrap();
    p.pump();
    let mut original = ready(p.a.h.accept_subgroup()).unwrap();
    assert_eq!(ready(original.next()).unwrap().unwrap().head.object_id, 2);
    drop(w);
    h.first_object = false;
    let mut resumed = ready(tx.open_subgroup(h)).unwrap();
    ready(resumed.object(head(3, 1), b(b"y"))).unwrap();
    resumed.finish().unwrap();
    p.pump();
    let mut rx = ready(p.a.h.accept_subgroup()).unwrap();
    assert_eq!(rx.header(), h);
    assert_eq!(ready(rx.next()).unwrap().unwrap().head.object_id, 3);
}

// The peer's datagram wake runs inside the transport's send poll.
// Keep the future alive across this reentrant callback.
type Sending = Pin<Box<dyn Future<Output = Result<(), DatagramError<SharedTransportError<Io>>>>>>;
thread_local! {
    static SENDING: std::cell::RefCell<Option<(Handle,Sending)>> = const { std::cell::RefCell::new(None) };
}
struct CloseInSend(AtomicUsize);
impl Wake for CloseInSend {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        SENDING.with(|slot| {
            let mut slot = slot.borrow_mut();
            let (h, f) = slot.as_mut().unwrap();
            assert!(once(h.close(SessionCode::NO_ERROR, Bytes::new())).is_pending());
            assert!(once(f.as_mut()).is_pending());
        });
    }
}
#[test]
fn closing_during_datagram_commit_cannot_predict_its_result() {
    use nitori_call::Receiver;
    use nitori_io::ReceiveItem;
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let mut receiver = p.a.io.datagrams();
    let wake = Arc::new(CloseInSend(0.into()));
    assert!(
        mem::MemoryDatagrams::poll_receive_item(
            pin!(Pin::new(&mut receiver).view()),
            &mut Context::from_waker(&Waker::from(wake.clone()))
        )
        .is_pending()
    );
    let mut send: Sending = Box::pin(async move { tx.send_datagram(packet(0)).await });
    assert!(once(send.as_mut()).is_pending());
    SENDING.with(|s| s.replace(Some((p.b.h.clone(), send))));
    p.b.pump();
    let (_, f) = SENDING.with(|s| s.take().unwrap());
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert_eq!(ready(f), Ok(()))
}

fn publication(p: &mut Pair) -> (Req, Req) {
    let mut tx = ready(p.a.h.publish(track(), vec![], track_props())).unwrap();
    p.pump();
    let sub = ready(p.b.h.accept_request()).unwrap();
    sub.accept().unwrap();
    p.pump();
    assert!(matches!(
        ready(tx.next()),
        Ok(Some(Event::Message(M::RequestOk { .. })))
    ));
    (tx, sub)
}
fn narrower() -> P {
    P::LocationFilter(LocationFilter::Start(Location {
        group: 17,
        object: 2,
    }))
}
#[test]
fn publisher_proposal_is_not_notification_authority() {
    let mut p = pair();
    let (tx, mut sub) = publication(&mut p);
    tx.update(vec![narrower()]).unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::RequestUpdate { .. })))
    ));
    assert_eq!(
        tx.notify(vec![narrower()]),
        Err(NotificationError::NotificationDenied)
    );
    p.pump();
    assert!(once(sub.next()).is_pending());
    assert_eq!((p.a.h.end(), p.b.h.end()), (None, None));
    sub.accept().unwrap();
    p.pump();
    tx.notify(vec![narrower()]).unwrap();
    p.pump();
    assert_eq!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::PublishStateNotify {
            parameters: vec![narrower()]
        })))
    );
}
#[test]
fn publisher_update_ok_revokes_blocked_objects_without_credit() {
    for extra in [0, 1, head(1, 5).encode(true, None).unwrap().len()] {
        let mut p = Pair::new(
            mem::Config {
                window: header(0).encode().len() + extra,
                ..Default::default()
            },
            Default::default(),
        );
        let (tx, mut sub) = publication(&mut p);
        tx.update(vec![narrower()]).unwrap();
        p.pump();
        assert!(matches!(
            ready(sub.next()),
            Ok(Some(Event::Message(M::RequestUpdate { .. })))
        ));
        let mut w = open(&tx);
        let wake = Arc::new(Flag::default());
        let mut f = pin!(w.object(head(1, 5), b(b"abcde")));
        assert!(
            f.as_mut()
                .poll(&mut Context::from_waker(&Waker::from(wake.clone())))
                .is_pending()
        );
        sub.accept().unwrap();
        p.pump();
        assert!(wake.0.load(Ordering::SeqCst) > 0);
        assert_eq!(
            ready(f),
            Err(if extra == 0 {
                ObjectWriteError::Write {
                    source: WriteError::OutsideRange {
                        source: OutsideRangeError,
                    },
                }
            } else {
                ObjectWriteError::Write {
                    source: WriteError::Stream {
                        source: StreamError {
                            code: StreamCode::CANCELLED,
                        },
                    },
                }
            })
        );
        assert_eq!((p.a.h.end(), p.b.h.end()), (None, None));
    }
}
fn at(alias: u64, group: u64, object: u64) -> Datagram {
    let mut d = packet(alias);
    if let Datagram::Object {
        group_id,
        object_id,
        ..
    } = &mut d
    {
        *group_id = group;
        *object_id = object;
    }
    d
}
#[test]
fn active_payload_keeps_delivery_mode_in_both_directions() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            track_entries: 2,
            ..Default::default()
        },
    );
    let (mut sub, tx) = p.subscribe(vec![]);
    let mut w = open(&tx);
    let _sink = ready(w.begin(head(1, 10))).unwrap();
    p.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let payload = ready(reader.next()).unwrap().unwrap();
    assert_eq!(payload.head.object_id, 1);
    for id in [2, 3] {
        let mut f = pin!(tx.send_datagram(at(0, 17, id)));
        assert!(once(&mut f).is_pending());
        p.pump();
        assert_eq!(ready(f), Ok(()));
        assert_eq!(ready(p.a.h.receive_datagram()), Ok(at(0, 17, id)));
    }
    assert_eq!(
        ready(tx.send_datagram(at(0, 17, 1))),
        Err(DatagramError::Track {
            source: TrackError::MalformedTrack
        })
    );
    protocol::inject_packet(&p.b.io, at(0, 17, 1).encode().unwrap().into());
    p.pump();
    assert_eq!(
        ready(sub.next()),
        Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
    );
    assert_eq!(p.a.h.end(), None);
}
#[test]
fn explicit_largest_anchors_filters_and_following_responses() {
    let largest = P::LargestObject(Location {
        group: 10,
        object: 5,
    });
    for (filter, group, object) in [
        (LocationFilter::Next, 10, 4),
        (LocationFilter::Relative(2), 8, 100),
    ] {
        let mut p = pair();
        let mut sub = ready(p.a.h.subscribe(track(), vec![P::LocationFilter(filter)])).unwrap();
        p.pump();
        let mut tx = ready(p.b.h.accept_request()).unwrap();
        tx.respond(vec![largest.clone()], track_props()).unwrap();
        p.pump();
        assert!(
            matches!(ready(sub.next()),Ok(Some(Event::Message(M::SubscribeOk{parameters,..}))) if parameters==[largest.clone()])
        );
        assert_eq!(
            ready(tx.send_datagram(at(0, group, object))),
            Err(DatagramError::OutsideRange {
                source: OutsideRangeError
            })
        );
        let old = P::LargestObject(Location {
            group: 10,
            object: 4,
        });
        assert!(matches!(
            tx.notify(vec![old.clone()]),
            Err(NotificationError::StaleLargest { .. })
        ));
        tx.notify(vec![]).unwrap();
        p.pump();
        assert_eq!(
            ready(sub.next()),
            Ok(Some(Event::Message(M::PublishStateNotify {
                parameters: vec![largest.clone()]
            })))
        );
        sub.update(vec![]).unwrap();
        p.pump();
        ready(tx.next()).unwrap();
        assert!(matches!(
            tx.respond(vec![old], track_props()),
            Err(ResponseError::StaleLargest { .. })
        ));
        tx.accept().unwrap();
        p.pump();
        assert!(
            matches!(ready(sub.next()),Ok(Some(Event::Message(M::RequestOk{parameters,..}))) if parameters==[largest.clone()])
        );
        tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
        p.pump();
        let mut second = ready(p.a.h.subscribe(track(), vec![])).unwrap();
        p.pump();
        let next = ready(p.b.h.accept_request()).unwrap();
        next.accept().unwrap();
        p.pump();
        assert!(
            matches!(ready(second.next()),Ok(Some(Event::Message(M::SubscribeOk{parameters,..}))) if parameters==[largest.clone()])
        );
    }
}
#[test]
fn finish_error_is_preserved_and_reset_is_required() {
    for refuse in [false, true] {
        let mut p = pair();
        let (mut sub, tx) = p.subscribe(vec![]);
        let mut w = open(&tx);
        ready(w.object(head(1, 1), b(b"x"))).unwrap();
        p.pump();
        let mut rx = ready(p.a.h.accept_subgroup()).unwrap();
        p.b.io.fail_next_finish();
        if refuse {
            p.b.io.fail_next_reset();
        }
        let Err(WriteError::WriteFailed { source: failure }) = w.finish() else {
            panic!("lost FIN failure")
        };
        assert!(matches!(
            failure.as_ref(),
            TransportError::Write(mem::MemoryError::FinishRefused)
        ));
        if refuse {
            assert_eq!(p.b.h.end(), Some(SessionCode::INTERNAL_ERROR));
            assert_eq!(
                tx.publish_done(PublishDoneCode::TRACK_ENDED),
                Err(PublishDoneError::Admission {
                    source: AdmissionError::Closed {
                        source: ClosedError
                    }
                })
            );
            assert!(matches!(
                p.b.h.take_driver_failure(),
                Some(TransportError::ResetSend(mem::MemoryError::ResetRefused))
            ));
        } else {
            assert!(matches!(
                ready(rx.next()),
                Err(ObjectHeadError::Read {
                    source: ReadError::PeerReset {
                        code: StreamCode::CANCELLED,
                        ..
                    }
                })
            ));
            tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
            p.pump();
            assert!(matches!(
                ready(sub.next()),
                Ok(Some(Event::Message(M::PublishDone { .. })))
            ));
        }
    }
}
#[test]
fn continuation_on_a_new_subscription_checks_original_first_object() {
    let mut p = pair();
    let (_a, one) = p.subscribe(vec![]);
    let mut h = header(0);
    h.subgroup_id = SubgroupId::Explicit(9);
    let mut first = ready(one.open_subgroup(h)).unwrap();
    ready(first.object(head(2, 1), b(b"x"))).unwrap();
    ready(first.object(head(3, 1), b(b"y"))).unwrap();
    first.finish().unwrap();
    p.pump();
    let mut rx = ready(p.a.h.accept_subgroup()).unwrap();
    for id in [2, 3] {
        assert_eq!(ready(rx.next()).unwrap().unwrap().head.object_id, id);
    }
    assert!(ready(rx.next()).unwrap().is_none());
    let (_b, two) = p.subscribe(vec![]);
    h.track_alias = two.alias().unwrap().get();
    h.first_object = false;
    let mut resumed = ready(two.open_subgroup(h)).unwrap();
    assert_eq!(
        ready(resumed.object(head(2, 1), b(b"x"))),
        Err(ObjectWriteError::Write {
            source: WriteError::Track {
                source: TrackError::MalformedTrack
            }
        })
    );
    ready(resumed.object(head(3, 1), b(b"y"))).unwrap();
    resumed.finish().unwrap();
    p.pump();
    let mut rx = ready(p.a.h.accept_subgroup()).unwrap();
    assert_eq!(rx.header(), h);
    assert_eq!(ready(rx.next()).unwrap().unwrap().head.object_id, 3);
}
#[test]
fn close_wait_limit_does_not_commit_and_committed_close_stops_admission() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            waiters: 1,
            ..Default::default()
        },
    );
    let (_sub, tx) = p.subscribe(vec![]);
    let mut w = open(&tx);
    {
        let mut waiting = pin!(p.b.h.accept_request());
        assert!(once(&mut waiting).is_pending());
        assert_eq!(
            ready(p.b.h.close(SessionCode::NO_ERROR, Bytes::new())),
            Err(CloseError::WaitLimit {
                source: WaitLimitError
            })
        );
        assert_eq!(p.b.h.end(), None);
    }
    ready(w.object(head(1, 1), b(b"x"))).unwrap();
    assert!(once(p.b.h.close(SessionCode::NO_ERROR, Bytes::new())).is_pending());
    assert_eq!(
        w.finish(),
        Err(WriteError::Admission {
            source: AdmissionError::Closed {
                source: ClosedError
            }
        })
    );
    assert_eq!(
        ready(w.object(head(2, 1), b(b"x"))),
        Err(ObjectWriteError::Write {
            source: WriteError::Admission {
                source: AdmissionError::Closed {
                    source: ClosedError
                }
            }
        })
    );
    assert_eq!(
        ready(tx.send_datagram(packet(0))),
        Err(DatagramError::Admission {
            source: AdmissionError::Closed {
                source: ClosedError
            }
        })
    );
}

thread_local! {
    static RETRY:std::cell::RefCell<Option<SubgroupWriter<Io,Clock,RefCellSynchronization>>> = const {std::cell::RefCell::new(None)};
}
struct FinishWhileSending(AtomicUsize);
impl Wake for FinishWhileSending {
    fn wake(self: Arc<Self>) {
        RETRY.with(|w| {
            assert_eq!(
                w.borrow_mut().as_mut().unwrap().finish(),
                Err(WriteError::Track {
                    source: TrackError::TrackBusy
                })
            )
        });
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn busy_finish_retains_the_same_physical_writer() {
    use nitori_call::Receiver;
    use nitori_io::ReceiveItem;
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let mut writer = open(&tx);
    ready(writer.object(head(1, 1), b(b"x"))).unwrap();
    RETRY.with(|slot| slot.replace(Some(writer)));
    let mut receiver = p.a.io.datagrams();
    let wake = Arc::new(FinishWhileSending(0.into()));
    assert!(
        mem::MemoryDatagrams::poll_receive_item(
            pin!(Pin::new(&mut receiver).view()),
            &mut Context::from_waker(&Waker::from(wake.clone()))
        )
        .is_pending()
    );
    let mut send = pin!(tx.send_datagram(packet(0)));
    assert!(once(&mut send).is_pending());
    p.b.pump();
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert_eq!(ready(send), Ok(()));
    RETRY.with(|slot| slot.take().unwrap().finish().unwrap());
    p.pump();
    let mut r = ready(p.a.h.accept_subgroup()).unwrap();
    assert_eq!(
        ready(ready(r.next()).unwrap().unwrap().collect(1)),
        Ok(b(b"x"))
    );
    assert!(ready(r.next()).unwrap().is_none());
}
#[test]
fn cancelled_or_over_budget_datagrams_cannot_replace_track_history() {
    for cancel in [false, true] {
        let mut p = Pair::new(
            Default::default(),
            Config {
                requests: 1,
                datagram_bytes: 512,
                ..Default::default()
            },
        );
        for (index, name) in [b(b"a"), b(b"b"), b(b"c"), b(b"a")].into_iter().enumerate() {
            let mut t = track();
            t.name = name;
            let sub = ready(p.a.h.subscribe(t, vec![])).unwrap();
            p.pump();
            let tx = ready(p.b.h.accept_request()).unwrap();
            tx.accept().unwrap();
            p.pump();
            let alias = tx.alias().unwrap().get();
            let mut d = packet(alias);
            match index {
                0 | 1 => {
                    if let Datagram::Object { content, .. } = &mut d {
                        *content = Content::Status(ObjectStatus::EndOfTrack)
                    }
                    let mut f = pin!(tx.send_datagram(d));
                    assert!(once(&mut f).is_pending());
                    p.pump();
                    assert_eq!(ready(f), Ok(()));
                }
                2 if cancel => assert!(once(tx.send_datagram(d)).is_pending()),
                2 => {
                    if let Datagram::Object {
                        content: Content::Object { payload, .. },
                        ..
                    } = &mut d
                    {
                        *payload = Bytes::from(vec![0; 512])
                    }
                    assert_eq!(
                        ready(tx.send_datagram(d)),
                        Err(DatagramError::DatagramBytes)
                    );
                }
                _ => {
                    assert!(matches!(
                        tx.notify(vec![P::LargestObject(Location {
                            group: 1,
                            object: 0
                        })]),
                        Err(NotificationError::StaleLargest { .. })
                    ));
                    assert_eq!(
                        ready(tx.send_datagram(d)),
                        Err(DatagramError::Track {
                            source: TrackError::MalformedTrack
                        })
                    );
                }
            }
            drop(sub);
            p.pump();
        }
    }
}
