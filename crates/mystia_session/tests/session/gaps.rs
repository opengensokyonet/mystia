use super::protocol::{inject_packet, write};
use super::*;

fn datagram(group_id: u64, object_id: u64, entries: Vec<KeyValue>) -> Datagram {
    Datagram::Object {
        track_alias: 0,
        group_id,
        object_id,
        priority: None,
        properties: Ok(props(Scope::Object, entries)),
        content: Content::Object {
            payload: b(b"x"),
            end_of_group: false,
        },
    }
}

fn commit(p: &mut Pair, tx: &Req, packet: Datagram) {
    let mut send = pin!(tx.send_datagram(packet.clone()));
    assert!(once(&mut send).is_pending());
    p.pump();
    ready(send).unwrap();
    assert_eq!(ready(p.a.h.receive_datagram()), Ok(packet));
}

#[test]
fn prior_gaps_cannot_exceed_the_current_id() {
    for key in [0x3c, 0x3e] {
        let mut p = pair();
        let (sub, tx) = p.subscribe(vec![]);
        let d = datagram(0, 0, vec![integer(key, 1)]);
        assert_eq!(
            ready(tx.send_datagram(d.clone())),
            Err(DatagramError::Track {
                source: TrackError::MalformedTrack
            })
        );
        let mut writer = open(&tx);
        let mut invalid = head(0, 0);
        invalid.properties = props(Scope::Object, vec![integer(key, u64::MAX)]);
        assert_eq!(
            ready(writer.object(invalid, Bytes::new())),
            Err(ObjectWriteError::Write {
                source: WriteError::Track {
                    source: TrackError::MalformedTrack
                }
            })
        );
        // The rejected head must not commit an ID or a gap.
        ready(writer.object(head(0, 0), Bytes::new())).unwrap();

        inject_packet(&p.b.io, d.encode().unwrap().into());
        p.pump();
        assert!(once(p.a.h.receive_datagram()).is_pending());
        assert_eq!(sub.alias(), None);
        assert_eq!(p.a.h.end(), None);
    }
}

#[test]
fn gap_conflicts_are_symmetric_and_group_values_must_agree() {
    let claim = datagram(10, 10, vec![integer(0x3c, 2), integer(0x3e, 2)]);
    for conflict in [
        datagram(8, 12, vec![]),
        datagram(9, 0, vec![]),
        datagram(10, 8, vec![]),
        datagram(10, 9, vec![]),
        datagram(10, 11, vec![integer(0x3c, 0)]),
    ] {
        for (first, second) in [(&claim, &conflict), (&conflict, &claim)] {
            let mut p = pair();
            let (sub, tx) = p.subscribe(vec![]);
            commit(&mut p, &tx, first.clone());
            assert_eq!(
                ready(tx.send_datagram(second.clone())),
                Err(DatagramError::Track {
                    source: TrackError::MalformedTrack
                })
            );
            inject_packet(&p.b.io, second.encode().unwrap().into());
            p.pump();
            assert_eq!(sub.alias(), None);
            assert_eq!(p.a.h.end(), None);
            assert!(once(p.a.h.receive_datagram()).is_pending());
        }
    }
}

#[test]
fn gaps_respect_boundaries_and_survive_repeated_objects() {
    let mut p = pair();
    let (_sub, tx) = p.subscribe(vec![]);
    for d in [
        datagram(7, 8, vec![]),
        datagram(10, 7, vec![]),
        datagram(10, 10, vec![integer(0x3c, 2), integer(0x3e, 2)]),
        datagram(10, 11, vec![integer(0x3c, 2)]),
        datagram(10, 10, vec![]),
        datagram(11, 8, vec![integer(0x3e, 8)]),
    ] {
        commit(&mut p, &tx, d);
    }
    assert_eq!(
        ready(tx.send_datagram(datagram(10, 8, vec![]))),
        Err(DatagramError::Track {
            source: TrackError::MalformedTrack
        })
    );
}

#[test]
fn subgroup_and_datagram_share_gap_history() {
    for stream_first in [false, true] {
        let mut p = pair();
        let (sub, tx) = p.subscribe(vec![]);
        let mut first = head(4, 0);
        first.properties = props(
            Scope::Object,
            vec![KeyValue::bytes(IMMUTABLE_PROPERTIES, b(&[0x3e, 2])).unwrap()],
        );
        let packet = datagram(17, 2, vec![]);
        let mut writer = open(&tx);
        if stream_first {
            ready(writer.object(first, Bytes::new())).unwrap();
            p.pump();
            let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
            assert_eq!(ready(reader.next()).unwrap().unwrap().head.object_id, 4);
            assert_eq!(
                ready(tx.send_datagram(packet.clone())),
                Err(DatagramError::Track {
                    source: TrackError::MalformedTrack
                })
            );
            inject_packet(&p.b.io, packet.encode().unwrap().into());
        } else {
            commit(&mut p, &tx, packet);
            assert_eq!(
                ready(writer.object(first.clone(), Bytes::new())),
                Err(ObjectWriteError::Write {
                    source: WriteError::Track {
                        source: TrackError::MalformedTrack
                    }
                })
            );
            let mut raw = ready(p.b.io.open_unidirectional()).unwrap();
            let h = SubgroupHeader {
                subgroup_id: SubgroupId::Explicit(5),
                ..header(0)
            };
            write(&mut raw, &h.encode());
            write(&mut raw, &first.encode(true, None).unwrap());
            p.pump();
            let mut reader = ready(p.a.h.accept_subgroup()).unwrap();
            assert_eq!(reader.header(), header(0));
            let mut malformed = ready(p.a.h.accept_subgroup()).unwrap();
            assert_eq!(
                ready(malformed.next()).err(),
                Some(ObjectHeadError::Track {
                    source: TrackError::MalformedTrack
                })
            );
            assert_eq!(
                ready(reader.next()).err(),
                Some(ObjectHeadError::Read {
                    source: ReadError::Stream {
                        source: StreamError {
                            code: StreamCode::MALFORMED_TRACK
                        }
                    }
                })
            );
        }
        p.pump();
        assert_eq!(sub.alias(), None);
        assert_eq!(p.a.h.end(), None);
    }
}

#[test]
fn group_gap_survives_object_history_eviction() {
    let mut p = Pair::new(
        Default::default(),
        Config {
            track_entries: 2,
            ..Default::default()
        },
    );
    let (_sub, tx) = p.subscribe(vec![]);
    commit(&mut p, &tx, datagram(10, 0, vec![integer(0x3c, 2)]));
    for id in [1, 2] {
        commit(&mut p, &tx, datagram(10, id, vec![]));
    }
    assert_eq!(
        ready(tx.send_datagram(datagram(9, 0, vec![]))),
        Err(DatagramError::Track {
            source: TrackError::MalformedTrack
        })
    );
    assert_eq!(
        ready(tx.send_datagram(datagram(10, 3, vec![integer(0x3c, 1)]))),
        Err(DatagramError::Track {
            source: TrackError::MalformedTrack
        })
    );
}

#[test]
fn prior_gaps_cannot_cover_announced_largest() {
    use mystia_wire::params::Location;
    for (group, key) in [(10, 0x3e), (8, 0x3c)] {
        let mut p = pair();
        let mut sub = ready(p.a.h.subscribe(track(), vec![])).unwrap();
        p.pump();
        let tx = ready(p.b.h.accept_request()).unwrap();
        tx.respond(
            vec![P::LargestObject(Location { group, object: 8 })],
            track_props(),
        )
        .unwrap();
        p.pump();
        assert!(matches!(
            ready(sub.next()),
            Ok(Some(Event::Message(M::SubscribeOk { .. })))
        ));
        let claim = datagram(10, 10, vec![integer(key, 2)]);
        assert_eq!(
            ready(tx.send_datagram(claim.clone())),
            Err(DatagramError::Track {
                source: TrackError::MalformedTrack
            })
        );
        inject_packet(&p.b.io, claim.encode().unwrap().into());
        p.pump();
        assert_eq!(
            ready(sub.next()),
            Ok(Some(Event::Cancelled(StreamCode::MALFORMED_TRACK)))
        );
        assert!(once(p.a.h.receive_datagram()).is_pending());
        assert_eq!(p.a.h.end(), None);
    }
}
