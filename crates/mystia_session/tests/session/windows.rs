use super::protocol::write;
use super::*;

// Per direction there are four uni credits (control, queued subgroup,
// unresolved alias, still unclassified), one peer-opened request and the
// reverse half of one locally opened request. WT would add each carrier
// stream's credit separately. Before any accept, five non-target streams
// can occupy 5*8 bytes. Byte 41 is the first guaranteed control byte.
const W: usize = 8;
const U: usize = 4;
const B: usize = 1;
const MIN: usize = (U + B + B - 1) * W + 1;
fn small(bytes: usize) -> mem::Config {
    mem::Config {
        unidirectional: U,
        bidirectional: B,
        window: W,
        connection_window: Some(bytes),
        ..Default::default()
    }
}
#[test]
fn sharp_connection_bound_includes_unaccepted_and_reverse_halves() {
    for target in [0, U, U + 1] {
        for cap in [MIN - 1, MIN] {
            let mem::Pair {
                first: a,
                second: b,
            } = mem::pair::<RefCellSynchronization>(small(cap));
            let mut streams: Vec<_> = (0..U)
                .map(|_| ready(a.open_unidirectional()).unwrap())
                .collect();
            let forward = ready(a.open_bidirectional()).unwrap();
            let reverse = ready(b.open_bidirectional()).unwrap();
            let local = ready(a.accept_bidirectional()).unwrap();
            streams.push(forward.send);
            streams.push(local.send);
            for (i, stream) in streams.iter_mut().enumerate() {
                if i != target {
                    write(stream, &[5; W])
                }
            }
            assert_eq!(a.outstanding(StreamDirection::Unidirectional), U);
            assert_eq!(a.outstanding(StreamDirection::Bidirectional), B);
            assert_eq!(b.outstanding(StreamDirection::Bidirectional), B);
            assert!(once(a.open_unidirectional()).is_pending());
            let wake = Arc::new(Flag::default());
            let w = Waker::from(wake.clone());
            let mut cx = Context::from_waker(&w);
            let mut bytes = &[1, 2][..];
            let mut tx = Pin::new(&mut streams[target]);
            let result = tx.as_mut().poll_write(&mut cx, &mut bytes, &());
            if cap < MIN {
                assert!(result.is_pending())
            } else {
                assert!(matches!(result,Poll::Ready(Ok(Some(seg))) if seg.count.get()==1));
                assert!(
                    tx.as_mut()
                        .poll_write(&mut cx, &mut bytes, &())
                        .is_pending()
                )
            }
            assert_eq!(bytes.len(), 2 - (cap - (MIN - 1)));
            assert_eq!(wake.0.load(Ordering::SeqCst), 0);
            // The receiver has neither accepted nor classified any stream
            // before the blocking poll. Free one byte on a non-target uni.
            let mut rx = ready(b.accept_unidirectional()).unwrap();
            let mut second;
            let source = if target == 0 {
                second = ready(b.accept_unidirectional()).unwrap();
                &mut second
            } else {
                &mut rx
            };
            let mut buf = [0; 1];
            assert!(
                matches!(Pin::new(source).poll_read(&mut cx,&mut &mut buf[..]),Poll::Ready(Ok(Some(seg))) if seg.count.get()==1)
            );
            assert_eq!(buf, [5]);
            assert_eq!(wake.0.load(Ordering::SeqCst), 1);
            assert!(
                matches!(tx.poll_write(&mut cx,&mut bytes,&()),Poll::Ready(Ok(Some(seg))) if seg.count.get()==1)
            );
            assert_eq!(bytes.len(), usize::from(cap < MIN));
            drop(reverse)
        }
    }
}
#[test]
fn session_progress_under_saturated_credit() {
    let mut p = Pair::new(small(MIN), Default::default());
    let (mut sub, mut tx) = p.subscribe(vec![]);
    let mut reverse = ready(p.b.h.publish_namespace(track().namespace, vec![])).unwrap();
    p.pump();
    let ad = ready(p.a.h.accept_request()).unwrap();
    ad.accept().unwrap();
    p.pump();
    assert!(matches!(
        ready(reverse.next()),
        Ok(Some(Event::Message(M::RequestOk { .. })))
    ));
    let mut w = open(&tx);
    let mut unknown = ready(p.b.io.open_unidirectional()).unwrap();
    write(&mut unknown, &header(99).encode());
    p.pump();
    let mut unresolved = ready(p.b.io.open_unidirectional()).unwrap();
    // A short header remains incomplete even after classification starts.
    write(&mut unresolved, &[0xff]);
    write(&mut unknown, &[0; W]);
    let mut sink = ready(w.begin(head(0, 128))).unwrap();
    let mut pending = pin!(sink.write(Bytes::from(vec![1; 128])));
    assert!(once(&mut pending).is_pending());
    p.pump();
    assert_eq!(p.b.io.outstanding(StreamDirection::Unidirectional), U);
    for end in [&p.a, &p.b] {
        assert_eq!(end.io.outstanding(StreamDirection::Bidirectional), B)
    }
    assert!(once(p.b.io.open_unidirectional()).is_pending());
    assert!(once(p.a.io.open_bidirectional()).is_pending());
    sub.update(vec![P::SubscriberPriority(7)]).unwrap();
    p.b.h.send_goaway(b(b"moqt://migration"), 0).unwrap();
    p.pump();
    assert!(matches!(
        ready(tx.next()),
        Ok(Some(Event::Message(M::RequestUpdate { .. })))
    ));
    tx.accept().unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::RequestOk { .. })))
    ));
    assert!(matches!(ready(p.a.h.peer_goaway()), Ok(M::Goaway { .. })));
    assert_eq!(p.b.io.outstanding(StreamDirection::Unidirectional), U);
    let reader = ready(p.a.h.accept_subgroup()).unwrap();
    assert_eq!(reader.requests(), &[sub.id()]);
    p.clock.advance(501);
    p.pump();
    assert!(matches!(
        ready(unknown.stopped()),
        Observation::Application(1)
    ));
    drop(unknown);
    assert_eq!(p.b.io.outstanding(StreamDirection::Unidirectional), U - 1);
}
#[test]
fn object_timer_covers_paused_application_and_blocked_payload() {
    let mut p = Pair::new(small(MIN), Default::default());
    let (_sub, tx) = p.subscribe(vec![P::ObjectDeliveryTimeout(10)]);
    let mut w = open(&tx);
    p.pump();
    let mut first = head(1, 32);
    first.properties = props(Scope::Object, vec![integer(2, 4)]);
    let mut sink = ready(w.begin(first)).unwrap();
    let mut f = pin!(sink.write(Bytes::from(vec![0; 32])));
    let wake = Arc::new(Flag::default());
    assert!(
        f.as_mut()
            .poll(&mut Context::from_waker(&Waker::from(wake.clone())))
            .is_pending()
    );
    p.pump();
    p.clock.advance(5);
    p.pump();
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        ready(f),
        Err(WriteError::Stream {
            source: StreamError {
                code: StreamCode::DELIVERY_TIMEOUT
            }
        })
    );
    let mut other = open(&tx);
    let f = other.object(head(0, 1), b(b"x"));
    p.clock.advance(11);
    assert_eq!(
        ready(f),
        Err(ObjectWriteError::Write {
            source: WriteError::Stream {
                source: StreamError {
                    code: StreamCode::DELIVERY_TIMEOUT
                }
            }
        })
    );
}
#[test]
fn finish_waits_for_ack_and_uses_first_override_only() {
    for acknowledged in [true, false] {
        let mut p = Pair::new(
            mem::Config {
                manual_ack: true,
                ..Default::default()
            },
            Default::default(),
        );
        let mut tx = ready(p.a.h.publish(
            track(),
            vec![P::SubgroupDeliveryTimeout(15)],
            props(Scope::Track, vec![integer(6, 2)]),
        ))
        .unwrap();
        p.pump();
        let req = ready(p.b.h.accept_request()).unwrap();
        req.accept().unwrap();
        p.pump();
        ready(tx.next()).unwrap();
        let mut w = open(&tx);
        for (id, timeout) in [(0, 10), (1, 1)] {
            let mut obj = head(id, 1);
            obj.properties = props(Scope::Object, vec![integer(6, timeout)]);
            ready(w.object(obj, b(b"x"))).unwrap()
        }
        p.pump();
        let mut r = ready(p.b.h.accept_subgroup()).unwrap();
        let mut obj = ready(r.next()).unwrap().unwrap();
        p.clock.advance(100);
        p.pump();
        w.finish().unwrap();
        p.pump();
        p.clock.advance(4);
        p.pump();
        assert_eq!(
            ready(obj.read_chunk(NonZeroUsize::MIN)).unwrap(),
            Some(b(b"x"))
        );
        let mut obj = ready(r.next()).unwrap().unwrap();
        if acknowledged {
            p.a.io.acknowledge();
            p.pump()
        }
        p.clock.advance(7);
        p.pump();
        let received = ready(obj.read_chunk(NonZeroUsize::MIN));
        if acknowledged {
            assert_eq!(received, Ok(Some(b(b"x"))));
        } else {
            assert!(matches!(
                received,
                Err(ReadError::PeerReset {
                    code: StreamCode::DELIVERY_TIMEOUT,
                    ..
                })
            ));
        }
    }
}
#[test]
fn datagrams_expire_at_smaller_timeout() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![
        P::ObjectDeliveryTimeout(30),
        P::SubgroupDeliveryTimeout(3),
    ]);
    let mut f = pin!(tx.send_datagram(packet(tx.alias().unwrap().get())));
    assert!(once(&mut f).is_pending());
    p.clock.advance(4);
    p.pump();
    assert_eq!(
        ready(f),
        Err(DatagramError::Stream {
            source: StreamError {
                code: StreamCode::DELIVERY_TIMEOUT
            }
        })
    );
    assert!(once(p.a.h.receive_datagram()).is_pending())
}

thread_local! {static REENTER:std::cell::RefCell<Option<Handle>>=const{std::cell::RefCell::new(None)};}
struct Probe(Arc<Flag>);
impl Probe {
    fn check(&self) {
        REENTER.with(|h| assert_eq!(h.borrow().as_ref().unwrap().end(), None));
    }
}
impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        self.0.0.fetch_add(1, Ordering::SeqCst);
        self.check()
    }
}
impl Drop for Probe {
    fn drop(&mut self) {
        self.0.1.fetch_add(1, Ordering::SeqCst);
        self.check()
    }
}
#[test]
fn reentrant_wake_and_retired_waiter_drop() {
    let mut p = pair();
    REENTER.with(|h| h.replace(Some(p.a.h.clone())));
    let h = p.a.h.clone();
    let mut f = pin!(h.accept_request());
    let retired = Arc::new(Flag::default());
    let w = Waker::from(Arc::new(Probe(retired.clone())));
    assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
    drop(w);
    assert_eq!(retired.1.load(Ordering::SeqCst), 0);
    let woken = Arc::new(Flag::default());
    let w = Waker::from(Arc::new(Probe(woken.clone())));
    assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
    assert_eq!(retired.1.load(Ordering::SeqCst), 1);
    let _req = ready(p.b.h.subscribe(track(), vec![])).unwrap();
    p.pump();
    assert_eq!(woken.0.load(Ordering::SeqCst), 1);
    drop(ready(f).unwrap());
    drop(w);
    REENTER.with(|h| h.replace(None));
}

#[test]
fn waiting_open_is_revoked_even_without_stream_credit() {
    let mut p = Pair::new(
        mem::Config {
            unidirectional: 1,
            ..Default::default()
        },
        Default::default(),
    );
    let (sub, tx) = p.subscribe(vec![]);
    let mut waiting = pin!(tx.open_subgroup(header(tx.alias().unwrap().get())));
    let wake = Arc::new(Flag::default());
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&Waker::from(wake.clone())))
            .is_pending()
    );
    sub.cancel();
    p.pump();
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert!(matches!(
        ready(waiting),
        Err(OpenSubgroupError::PublicationEnded {
            source: PublicationEndedError
        })
    ))
}
#[test]
fn priority_eviction_and_clean_close() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            streams: 1,
            ..Default::default()
        },
    );
    let (_sub, tx) = p.subscribe(vec![]);
    let mut lower = open(&tx);
    p.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let mut h = header(tx.alias().unwrap().get());
    h.priority = Some(1);
    h.group_id += 1;
    let mut upper = ready(tx.open_subgroup(h)).unwrap();
    p.pump();
    assert_eq!(
        ready(lower.object(head(1, 0), Bytes::new())),
        Err(ObjectWriteError::Write {
            source: WriteError::Stream {
                source: StreamError {
                    code: StreamCode::EXCESSIVE_LOAD
                }
            }
        })
    );
    assert!(matches!(
        ready(reader.next()),
        Err(ObjectHeadError::Read {
            source: ReadError::PeerReset {
                code: StreamCode::EXCESSIVE_LOAD,
                ..
            }
        })
    ));
    let a = p.b.h.clone();
    let mut close = pin!(a.close(SessionCode::NO_ERROR, b(b"bye")));
    assert!(once(&mut close).is_pending());
    p.pump();
    ready(close).unwrap();
    assert_eq!(
        ready(upper.object(head(1, 0), Bytes::new())),
        Err(ObjectWriteError::Write {
            source: WriteError::Stream {
                source: StreamError {
                    code: StreamCode::SESSION_CLOSED
                }
            }
        })
    );
    assert!(p.b.done && p.a.done)
}
#[test]
fn codec_chunk_source_and_done_preserve_ack_timer() {
    let mut p = Pair::new(
        mem::Config {
            manual_ack: true,
            ..Default::default()
        },
        Default::default(),
    );
    let (mut sub, tx) = p.subscribe(vec![P::SubgroupDeliveryTimeout(15)]);
    let mut w = open(&tx);
    {
        let mut sink = ready(w.begin(head(4, 3))).unwrap();
        let chunks = nitori_codec::payload::Chunks {
            source: nitori_call::DirectAccess(b(b"abc")),
            chunk_maximum: NonZeroUsize::MIN,
        };
        ready(sink.encode_unpin(chunks)).unwrap();
    }
    p.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let mut object = ready(reader.next()).unwrap().unwrap();
    w.finish().unwrap();
    p.pump();
    tx.publish_done(PublishDoneCode::TRACK_ENDED).unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()).unwrap(),
        Some(Event::Message(M::PublishDone { count: 1, .. }))
    ));
    p.clock.advance(16);
    p.pump();
    assert!(matches!(
        ready(object.read_chunk(NonZeroUsize::MAX)),
        Err(ReadError::PeerReset {
            code: StreamCode::DELIVERY_TIMEOUT,
            ..
        } | ReadError::Stream {
            source: StreamError {
                code: StreamCode::DELIVERY_TIMEOUT
            }
        })
    ))
}

#[test]
fn cancelled_wait_hands_off_one_stream_and_releases_its_waker() {
    let mut p = pair();
    let h = p.a.h.clone();
    let one = Arc::new(Flag::default());
    let two = Arc::new(Flag::default());
    let w1 = Waker::from(one.clone());
    let w2 = Waker::from(two.clone());
    let mut f = Box::pin(h.accept_request());
    let mut g = Box::pin(h.accept_request());
    assert!(f.as_mut().poll(&mut Context::from_waker(&w1)).is_pending());
    assert!(g.as_mut().poll(&mut Context::from_waker(&w2)).is_pending());
    let _offer = ready(p.b.h.publish_namespace(track().namespace, vec![])).unwrap();
    p.pump();
    assert_eq!(one.0.load(Ordering::SeqCst), 1);
    assert_eq!(two.0.load(Ordering::SeqCst), 0);
    drop(f);
    assert_eq!(two.0.load(Ordering::SeqCst), 1);
    drop(ready(g).unwrap());
    let mut x = Box::pin(h.accept_subgroup());
    let mut y = Box::pin(h.accept_subgroup());
    let before = Arc::strong_count(&one);
    for f in [&mut x, &mut y] {
        assert!(f.as_mut().poll(&mut Context::from_waker(&w1)).is_pending())
    }
    assert_eq!(Arc::strong_count(&one), before + 2);
    drop(x);
    // The second consumer was notified to take over the empty queue.
    assert_eq!(Arc::strong_count(&one), before);
    assert!(y.as_mut().poll(&mut Context::from_waker(&w1)).is_pending());
    assert_eq!(Arc::strong_count(&one), before + 1);
    drop(y);
    assert_eq!(Arc::strong_count(&one), before)
}
#[test]
fn reentrant_revocation_while_payload_is_pending() {
    let mut p = Pair::new(small(MIN), Default::default());
    let (sub, tx) = p.subscribe(vec![]);
    let mut w = open(&tx);
    p.pump();
    let mut sink = ready(w.begin(head(1, 128))).unwrap();
    let mut f = Box::pin(sink.write(Bytes::from(vec![0; 128])));
    REENTER.with(|h| h.replace(Some(p.b.h.clone())));
    let signal = Arc::new(Flag::default());
    let probe = Waker::from(Arc::new(Probe(signal.clone())));
    assert!(
        f.as_mut()
            .poll(&mut Context::from_waker(&probe))
            .is_pending()
    );
    sub.cancel();
    p.pump();
    assert_eq!(signal.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        ready(f),
        Err(WriteError::Stream {
            source: StreamError {
                code: StreamCode::CANCELLED
            }
        })
    );
    drop(probe);
    REENTER.with(|h| h.replace(None));
}
#[test]
fn update_failure_with_single_byte_credit() {
    let mut p = Pair::new(
        mem::Config {
            window: 1,
            ..Default::default()
        },
        Default::default(),
    );
    let (mut sub, mut tx) = p.subscribe(vec![]);
    sub.update(vec![]).unwrap();
    p.pump();
    ready(tx.next()).unwrap();
    tx.reject(RequestCode::UNAUTHORIZED).unwrap();
    p.pump();
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::RequestError { .. })))
    ));
    assert!(matches!(
        ready(sub.next()),
        Ok(Some(Event::Message(M::PublishDone {
            status: PublishDoneCode::UPDATE_FAILED,
            ..
        })))
    ));
    assert_eq!(p.a.h.end(), None)
}

struct Owner(Arc<AtomicUsize>, &'static [u8]);
impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        self.1
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        REENTER.with(|h| {
            let _ = h.borrow().as_ref().unwrap().end();
        });
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn foreign_bytes_drop_after_unlock_on_success_failure_cancel_and_close() {
    let mut p = pair();
    let count = Arc::new(AtomicUsize::new(0));
    let owned = |value| Bytes::from_owner(Owner(count.clone(), value));
    REENTER.with(|h| h.replace(Some(p.b.h.clone())));
    let (_sub, tx) = p.subscribe(vec![]);
    tx.send_goaway(owned(b"moqt://next"), 0).unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(tx.send_goaway(owned(b"moqt://again"), 0).is_err());
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let offer = ready(p.b.h.publish(track(), vec![], track_props())).unwrap();
    p.pump();
    let incoming = ready(p.a.h.accept_request()).unwrap();
    incoming.accept().unwrap();
    p.pump();
    offer
        .update(vec![P::AuthorizationToken(owned(&[3, 0, 1]))])
        .unwrap();
    offer.cancel();
    p.pump();
    assert_eq!(count.load(Ordering::SeqCst), 3);
    let req = ready(
        p.b.h
            .subscribe(track(), vec![P::AuthorizationToken(owned(&[3, 0, 2]))]),
    )
    .unwrap();
    drop(req);
    let h = p.b.h.clone();
    let mut close = Box::pin(h.close(SessionCode::NO_ERROR, Bytes::new()));
    assert!(once(&mut close).is_pending());
    p.pump();
    ready(close).unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 4);
    REENTER.with(|h| h.replace(None));
}

thread_local! {
    static CLOSE_BEFORE_SEND:std::cell::RefCell<Option<Handle>> = const {std::cell::RefCell::new(None)};
}
struct CloseOnReceipt;
impl Wake for CloseOnReceipt {
    fn wake(self: Arc<Self>) {
        let h = CLOSE_BEFORE_SEND.with(|s| s.take().unwrap());
        assert!(once(h.close(SessionCode::NO_ERROR, Bytes::new())).is_pending());
    }
}
#[test]
fn shutdown_during_receive_prevents_queued_datagram_submission() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    let reverse = ready(p.b.h.subscribe(track(), vec![])).unwrap();
    p.pump();
    let offer = ready(p.a.h.accept_request()).unwrap();
    offer.accept().unwrap();
    p.pump();
    let h = p.b.h.clone();
    let mut receive = pin!(h.receive_datagram());
    CLOSE_BEFORE_SEND.with(|s| s.replace(Some(h.clone())));
    assert!(
        receive
            .as_mut()
            .poll(&mut Context::from_waker(&Waker::from(Arc::new(
                CloseOnReceipt
            ))))
            .is_pending()
    );
    let mut f = pin!(tx.send_datagram(packet(tx.alias().unwrap().get())));
    assert!(once(&mut f).is_pending());
    protocol::inject_packet(
        &p.a.io,
        packet(reverse.alias().unwrap().get())
            .encode()
            .unwrap()
            .into(),
    );
    p.b.pump();
    assert_eq!(h.end(), Some(SessionCode::NO_ERROR));
    assert_eq!(
        ready(f),
        Err(DatagramError::Admission {
            source: AdmissionError::Closed {
                source: ClosedError
            }
        })
    );
}

#[test]
fn continuation_inherits_both_first_object_timeouts() {
    for object_expires in [false, true] {
        let mut p = Pair::new(
            mem::Config {
                manual_ack: true,
                ..Default::default()
            },
            Default::default(),
        );
        let (_sub, tx) = p.subscribe(vec![]);
        let mut h = header(tx.alias().unwrap().get());
        h.subgroup_id = SubgroupId::Explicit(9);
        let mut original = ready(tx.open_subgroup(h)).unwrap();
        let mut first = head(2, 1);
        first.properties = props(Scope::Object, vec![integer(2, 5), integer(6, 10)]);
        ready(original.object(first, b(b"x"))).unwrap();
        drop(original);
        p.pump();

        h.first_object = false;
        let mut resumed = ready(tx.open_subgroup(h)).unwrap();
        let mut next = head(3, 2);
        // Neither disabling nor shortening either clock should take effect.
        let override_ms = if object_expires { 0 } else { 1 };
        next.properties = props(
            Scope::Object,
            vec![integer(2, override_ms), integer(6, override_ms)],
        );
        let send = resumed.object(next, b(b"yz"));
        let timeout = StreamError {
            code: StreamCode::DELIVERY_TIMEOUT,
        };
        if object_expires {
            p.clock.advance(6);
            assert_eq!(
                ready(send),
                Err(ObjectWriteError::Write {
                    source: WriteError::Stream { source: timeout }
                })
            );
        } else {
            p.clock.advance(3);
            ready(send).unwrap();
            resumed.finish().unwrap();
            p.pump();
            let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
            let mut object = ready(reader.next()).unwrap().unwrap();
            p.clock.advance(3);
            p.pump();
            assert_eq!(
                ready(object.read_chunk(NonZeroUsize::MIN)),
                Ok(Some(b(b"y")))
            );
            p.clock.advance(8);
            p.pump();
            assert!(matches!(
                ready(object.read_chunk(NonZeroUsize::MIN)),
                Err(ReadError::PeerReset {
                    code: StreamCode::DELIVERY_TIMEOUT,
                    ..
                } | ReadError::Stream {
                    source: StreamError {
                        code: StreamCode::DELIVERY_TIMEOUT
                    }
                })
            ));
        }
    }
}

#[test]
fn subgroup_property_limit_precedes_head_commit() {
    for limit in [1, 2] {
        let mut p = Pair::new(
            Default::default(),
            Config {
                property_size: limit,
                ..Default::default()
            },
        );
        let (_sub, tx) = p.subscribe(vec![]);
        let mut w = open(&tx);
        let mut first = head(0, 1);
        first.properties = props(Scope::Object, vec![integer(2, 15)]);
        let expected = if limit == 1 {
            assert_eq!(
                ready(w.begin(first)).err(),
                Some(ObjectWriteError::PropertyLimit {
                    source: PropertyLimitError { limit }
                })
            );
            head(0, 1)
        } else {
            first
        };
        ready(w.object(expected.clone(), b(b"x"))).unwrap();
        w.finish().unwrap();
        p.pump();
        let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
        let obj = ready(reader.next()).unwrap().unwrap();
        assert_eq!(obj.head, expected);
        assert_eq!(ready(obj.collect(1)), Ok(b(b"x")));
        assert!(ready(reader.next()).unwrap().is_none());
    }
}

#[test]
fn datagram_property_limit_counts_nonminimal_wire_bytes() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            property_size: 2,
            ..Default::default()
        },
    );
    let (_sub, _tx) = p.subscribe(vec![]);
    // Omit object ID and priority. Key 2 has a two-byte representation.
    for bytes in [b(&[13, 0, 17, 3, 0x80, 2, 15]), b(&[13, 0, 17, 2, 2, 15])] {
        protocol::inject_packet(&p.b.io, bytes);
        p.pump();
    }
    let d = ready(p.a.h.receive_datagram()).unwrap();
    assert_eq!(d.encode_with_property_size().unwrap().property_size, 2);
    assert!(once(p.a.h.receive_datagram()).is_pending());
}

#[test]
fn first_object_timeouts_fall_back_to_each_subscription() {
    for replay in [false, true] {
        for (old, current) in [(2, 10), (10, 2)] {
            let mut p = Pair::new(
                mem::Config {
                    manual_ack: true,
                    ..Default::default()
                },
                Default::default(),
            );
            let mut subscribe = |ms| {
                let sub = ready(p.a.h.subscribe(track(), vec![])).unwrap();
                p.pump();
                let tx = ready(p.b.h.accept_request()).unwrap();
                tx.respond(
                    vec![],
                    props(Scope::Track, vec![integer(2, ms), integer(6, ms)]),
                )
                .unwrap();
                p.pump();
                (sub, tx)
            };
            let (_a, one) = subscribe(old);
            let (_b, two) = subscribe(current);
            for (group_id, disabled) in [(17, 6), (18, 2)] {
                let mut h = SubgroupHeader {
                    group_id,
                    subgroup_id: SubgroupId::Explicit(9),
                    ..header(one.alias().unwrap().get())
                };
                let mut writer = ready(one.open_subgroup(h)).unwrap();
                let mut first = head(2, 1);
                first.properties = props(Scope::Object, vec![integer(disabled, 0)]);
                ready(writer.object(first.clone(), b(b"x"))).unwrap();
                drop(writer);
                p.pump();

                h.track_alias = two.alias().unwrap().get();
                h.first_object = replay;
                let mut writer = ready(two.open_subgroup(h)).unwrap();
                let send = writer.object(if replay { first } else { head(3, 1) }, b(b"x"));
                let timeout = StreamError {
                    code: StreamCode::DELIVERY_TIMEOUT,
                };
                p.clock.advance(5);
                if disabled == 6 && current == 2 {
                    assert_eq!(
                        ready(send),
                        Err(ObjectWriteError::Write {
                            source: WriteError::Stream { source: timeout }
                        })
                    );
                    continue;
                }
                ready(send).unwrap();
                writer.finish().unwrap();
                p.pump();
                let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
                let mut object = ready(reader.next()).unwrap().unwrap();
                // Leave the FIN unacknowledged to exercise the subgroup timer.
                p.clock.advance(if disabled == 6 { 11 } else { 5 });
                p.pump();
                let chunk = ready(object.read_chunk(NonZeroUsize::MIN));
                if disabled == 2 && current == 2 {
                    assert!(matches!(
                        chunk,
                        Err(ReadError::PeerReset {
                            code: StreamCode::DELIVERY_TIMEOUT,
                            ..
                        } | ReadError::Stream {
                            source: StreamError {
                                code: StreamCode::DELIVERY_TIMEOUT
                            }
                        })
                    ));
                } else {
                    assert_eq!(chunk, Ok(Some(b(b"x"))));
                }
            }
        }
    }
}

#[test]
fn dropping_pending_sink_releases_and_wakes_outside_session_borrow() {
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
    let mut sink = ready(writer.begin(head(1, 32))).unwrap();
    p.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let _payload = ready(reader.next()).unwrap().unwrap();
    ready(sink.write(b(b"abcdefgh"))).unwrap();

    REENTER.with(|h| h.replace(Some(p.b.h.clone())));
    let signal = Arc::new(Flag::default());
    let probe = Waker::from(Arc::new(Probe(signal.clone())));
    assert!(
        Pin::new(&mut sink)
            .poll_write(&mut Context::from_waker(&probe), &mut b(b"x"), &())
            .is_pending()
    );
    drop(probe);
    assert_eq!(signal.1.load(Ordering::SeqCst), 0);
    drop(sink);
    assert_eq!(signal.0.load(Ordering::SeqCst), 1);
    assert_eq!(signal.1.load(Ordering::SeqCst), 1);
    REENTER.with(|h| h.replace(None));
}
