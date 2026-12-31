use super::*;
use crate::protocol::{inject_packet, write};

struct AdvanceOnSubgroup(Clock);
impl Wake for AdvanceOnSubgroup {
    fn wake(self: Arc<Self>) {
        self.0.advance(1);
    }
}

#[test]
fn alias_deadline_precedes_promotion_with_or_without_a_new_stream() {
    for elapsed in [4, 5, 6] {
        for simultaneous in [false, true] {
            let mut p = Pair::new(
                Default::default(),
                Config {
                    alias_timeout: 5,
                    streams: 1,
                    ..Default::default()
                },
            );
            let mut sub = ready(p.a.h.subscribe(track(), vec![])).unwrap();
            p.pump();
            let publisher = ready(p.b.h.accept_request()).unwrap();
            publisher.accept().unwrap();
            let alias = publisher.alias().unwrap().get();
            // Hold SUBSCRIBE_OK at the publisher while both data paths arrive.
            let mut staged = ready(p.b.io.open_unidirectional()).unwrap();
            write(&mut staged, &header(alias).encode());
            let packet = packet(alias);
            inject_packet(&p.b.io, packet.encode().unwrap().into());
            p.a.pump();
            assert_eq!(sub.alias(), None);
            // Waking the reader at t=4 crosses the deadline before packet
            // processing. Both paths must still use the same observation.
            let h = p.a.h.clone();
            let mut accept = pin!(h.accept_subgroup());
            let wake = Waker::from(Arc::new(AdvanceOnSubgroup(p.clock.clone())));
            assert!(
                accept
                    .as_mut()
                    .poll(&mut Context::from_waker(&wake))
                    .is_pending()
            );
            assert!(once(p.a.h.receive_datagram()).is_pending());

            p.clock.advance(elapsed);
            p.b.pump();
            let fresh = SubgroupHeader {
                group_id: 18,
                priority: Some(200),
                ..header(alias)
            };
            let _fresh_tx = simultaneous.then(|| {
                let mut tx = ready(p.b.io.open_unidirectional()).unwrap();
                write(&mut tx, &fresh.encode());
                tx
            });
            p.a.pump();
            assert!(matches!(
                ready(sub.next()),
                Ok(Some(Event::Message(M::SubscribeOk { .. })))
            ));
            if elapsed < 5 {
                // The staged stream has higher priority than the new one.
                assert_eq!(p.clock.now(), Duration::from_millis(5));
                let reader = ready(accept).unwrap();
                assert_eq!(reader.header(), header(alias));
                assert_eq!(ready(p.a.h.receive_datagram()), Ok(packet));
                assert!(once(staged.stopped()).is_pending());
            } else {
                assert!(matches!(
                    ready(staged.stopped()),
                    Observation::Application(code) if StreamCode(code) == StreamCode::CANCELLED
                ));
                assert!(once(p.a.h.receive_datagram()).is_pending());
                if simultaneous {
                    let reader = ready(accept).unwrap();
                    assert_eq!(reader.header(), fresh);
                } else {
                    assert_eq!(p.clock.now(), Duration::from_millis(elapsed));
                }
            }
            assert!(once(p.a.h.accept_subgroup()).is_pending());
        }
    }
}

#[test]
fn reset_releases_reader_and_active_history_while_handle_retains_error() {
    let code = 1_u64 << 45;
    for reset in [
        mem::PeerCode::Application(code),
        mem::PeerCode::Transport(code),
    ] {
        for in_payload in [false, true] {
            let mut p = Pair::new(
                Default::default(),
                Config {
                    streams: 1,
                    track_entries: 2, // One group and its subgroup.
                    ..Default::default()
                },
            );
            let (sub, _publisher) = p.subscribe(vec![]);
            let alias = sub.alias().unwrap().get();
            let baseline = p.b.io.outstanding(StreamDirection::Unidirectional);
            let mut raw = ready(p.b.io.open_unidirectional()).unwrap();
            write(&mut raw, &header(alias).encode());
            p.pump();
            let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
            let first = if in_payload {
                write(&mut raw, &head(0, 2).encode(true, None).unwrap());
                write(&mut raw, b"x");
                let mut object = ready(reader.next()).unwrap().unwrap();
                assert_eq!(
                    ready(object.read_chunk(NonZeroUsize::MAX)),
                    Ok(Some(b(b"x")))
                );
                raw.inject_reset(reset).unwrap();
                ready(object.read_chunk(NonZeroUsize::MAX)).unwrap_err()
            } else {
                raw.inject_reset(reset).unwrap();
                match ready(reader.next()).err().unwrap() {
                    ObjectHeadError::Read { source } => source,
                    error => panic!("unexpected header failure {error:?}"),
                }
            };
            drop(raw);
            assert_eq!(
                p.b.io.outstanding(StreamDirection::Unidirectional),
                baseline
            );
            match reset {
                mem::PeerCode::Application(_) => {
                    assert!(
                        matches!(&first,ReadError::PeerReset{code:StreamCode(observed),source} if *observed==code && matches!(source.as_ref(),TransportError::Read(mem::MemoryError::Reset{code:signal}) if *signal==reset))
                    );
                }
                mem::PeerCode::Transport(_) => {
                    let ReadError::TransportReset {
                        code: observed,
                        source: ref failure,
                    } = first
                    else {
                        panic!("missing transport reset")
                    };
                    assert_eq!(observed, code);
                    assert!(matches!(
                        failure.as_ref(),
                        TransportError::Reset { code: n, source: mem::MemoryError::Reset { code: c } }
                            if *n == code && *c == reset
                    ));
                }
            }
            // Neither priority nor an active object can block replacement.
            let mut replacement = ready(p.b.io.open_unidirectional()).unwrap();
            let fresh = SubgroupHeader {
                group_id: 18,
                priority: Some(200),
                ..header(alias)
            };
            write(&mut replacement, &fresh.encode());
            write(&mut replacement, &head(1, 0).encode(true, None).unwrap());
            p.pump();
            let mut next = ready(p.a.h.accept_subgroup()).unwrap();
            assert_eq!(ready(next.next()).unwrap().unwrap().head, head(1, 0));
            assert_eq!(
                ready(reader.next()).err(),
                Some(ObjectHeadError::Read { source: first })
            );
        }
    }
}

#[test]
fn local_priority_eviction_without_peer_reset_keeps_local_signal() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            streams: 1,
            ..Default::default()
        },
    );
    let (sub, _publisher) = p.subscribe(vec![]);
    let alias = sub.alias().unwrap().get();
    let mut lower = ready(p.b.io.open_unidirectional()).unwrap();
    write(&mut lower, &header(alias).encode());
    p.a.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    let mut upper = ready(p.b.io.open_unidirectional()).unwrap();
    let replacement = SubgroupHeader {
        priority: Some(1),
        group_id: 18,
        ..header(alias)
    };
    write(&mut upper, &replacement.encode());
    p.a.pump();
    assert!(
        matches!(ready(lower.stopped()),Observation::Application(n) if StreamCode(n)==StreamCode::EXCESSIVE_LOAD)
    );
    assert!(matches!(
        ready(reader.next()),
        Err(ObjectHeadError::Read {
            source: ReadError::Stream {
                source: StreamError {
                    code: StreamCode::EXCESSIVE_LOAD
                }
            }
        })
    ));
    assert_eq!(
        ready(p.a.h.accept_subgroup()).unwrap().header(),
        replacement
    );
}

#[test]
fn malformed_head_stops_reads_before_the_next_driver_turn() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            property_size: 1,
            ..Default::default()
        },
    );
    let (sub, _publisher) = p.subscribe(vec![]);
    let mut tx = ready(p.b.io.open_unidirectional()).unwrap();
    write(&mut tx, &header(sub.alias().unwrap().get()).encode());
    p.a.pump();
    let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
    // The oversized property block is followed by a valid empty object.
    write(&mut tx, &[0, 2, 0, 0, 0, 0, 0, 0]);
    assert!(matches!(
        ready(reader.next()),
        Err(ObjectHeadError::Read {
            source: ReadError::Protocol {
                source: ProtocolError::Wire {
                    source: mystia_wire::WireError::FieldLengthExceeded
                }
            }
        })
    ));
    assert_eq!(p.a.h.end(), Some(SessionCode::FIELD_LENGTH_EXCEEDED));
    assert!(ready(reader.next()).unwrap().is_none());
    assert!(
        matches!(ready(tx.stopped()),Observation::Application(n) if StreamCode(n)==StreamCode::SESSION_CLOSED)
    );
}
