//! Object headers, properties, and status codes on datagrams and subgroup streams.

use mystia_wire::{WireError, datagram::*, stream::*};
#[test]
fn flags_and_status() {
    for n in 0..256 {
        assert_eq!(
            matches!(StreamType::try_from(n), Ok(StreamType::Subgroup(_))),
            n < 128 && n & 16 != 0 && n & 6 != 6
        )
    }
    assert!(matches!(
        Datagram::decode(&[13, 1, 2, 0][..]),
        Err(WireError::EmptyDatagramProperties)
    ));
    assert!(matches!(
        Datagram::decode(&[34][..]),
        Err(WireError::InvalidStreamHeader)
    ));
    let raw = &[44, 1, 2, 3][..];
    let dg = Datagram::decode(raw).unwrap();
    assert_eq!(dg.encode().unwrap(), raw);
    assert!(matches!(
        dg,
        Datagram::Object {
            content: Content::Status(ObjectStatus::EndOfGroup),
            ..
        }
    ));
    let raw = Datagram::<&[u8]>::Padding.encode().unwrap();
    assert!(matches!(
        Datagram::decode(raw.as_slice()),
        Ok(Datagram::Padding)
    ));
}
#[test]
fn object_delta_commits_once() {
    let mut last = None;
    let mut data = &[1, 0, 0, 0, 0, 0, 0, 3][..];
    for expected in [1, 2] {
        let object = ObjectHead::decode(&mut data, true, &mut last, 65535).unwrap();
        assert_eq!(object.object_id, expected);
    }
    assert!(data.is_empty());
    last = Some(u64::MAX);
    assert!(matches!(
        ObjectHead::decode(&mut &[0][..], false, &mut last, 65535),
        Err(WireError::DeltaEncodingOverflow)
    ));
    assert_eq!(last, Some(u64::MAX));
}

#[test]
fn bounded_properties_do_not_request_more_stream_bytes() {
    use mystia_wire::{ErrorScope, error_code::SessionCode};
    for (raw, expected, scope) in [
        (
            &[0, 2, 128][..],
            WireError::NeedMore { missing: 1 },
            ErrorScope::Input,
        ),
        (
            &[0, 1, 128],
            WireError::TruncatedObjectField { missing: 1 },
            ErrorScope::Session(SessionCode::MALFORMED_OBJECT),
        ),
        (
            &[0, 3, 11, 1, 128, 1],
            WireError::TruncatedImmutable { missing: 1 },
            ErrorScope::Track,
        ),
        (
            &[0, 4],
            WireError::FieldLengthExceeded,
            ErrorScope::Session(SessionCode::FIELD_LENGTH_EXCEEDED),
        ),
    ] {
        let mut data = raw;
        let mut last = Some(9);
        let e = ObjectHead::decode(&mut data, true, &mut last, 3).unwrap_err();
        assert_eq!(e, expected);
        assert_eq!(e.scope(), scope);
        assert_eq!(data, raw);
        assert_eq!(last, Some(9));
    }
}

#[test]
fn mandatory_track_properties_exclude_grease_in_both_lists() {
    use mystia_wire::{ErrorScope, kvp::*};
    for (key, mandatory) in [
        (0x4000u64, true),
        (0x7fff, true),
        (0x9d + 0x7f * 128, false),
        (0x8000, false),
    ] {
        let entry = [192, (key >> 8) as u8, key as u8, 0];
        for raw in [entry.to_vec(), [&[11, 4][..], &entry].concat()] {
            let entries = decode_list(raw.as_slice()).unwrap();
            let track =
                PropertyIndex::new::<CoreProperties>(entries.clone(), Scope::Track).unwrap();
            let object = PropertyIndex::new::<CoreProperties>(entries, Scope::Object);
            if mandatory {
                let err = object.unwrap_err();
                assert_eq!(err.scope(), ErrorScope::Track);
                assert_eq!(
                    err,
                    WireError::Property {
                        source: SequenceError::WrongScope { key }
                    }
                );
                assert!(
                    ObjectHead {
                        object_id: 0,
                        properties: track,
                        length: 1,
                        status: ObjectStatus::Normal
                    }
                    .encode(true, None)
                    .is_err()
                );
            } else {
                assert_eq!(object.unwrap().get(key).count(), 1);
            }
        }
    }
}

#[test]
fn stream_header_retries_only_at_the_original_boundary() {
    let raw = &[128, 4, 2, 2, 7, 128, 1, 99][..];
    let mut last = Some(8);
    for cut in 0..7 {
        let mut prefix = &raw[..cut];
        assert!(matches!(
            ObjectHead::decode(&mut prefix, true, &mut last, 2),
            Err(WireError::NeedMore { .. })
        ));
        assert_eq!(prefix, &raw[..cut]);
        assert_eq!(last, Some(8));
    }
    let mut data = raw;
    let head = ObjectHead::decode(&mut data, true, &mut last, 2).unwrap();
    assert_eq!(last, Some(13));
    assert_eq!(head.length, 1);
    assert_eq!(data, &[99]);
    assert_eq!(
        Datagram::decode(&[44, 1, 2, 3, 0][..]).unwrap_err(),
        WireError::TrailingObjectBytes
    );
}

#[test]
fn malformed_datagram_properties_preserve_the_track_and_object() {
    use mystia_wire::{ErrorScope, kvp::SequenceError};
    let mandatory = WireError::Property {
        source: SequenceError::WrongScope { key: 0x4000 },
    };
    for (properties, expected) in [
        (&[192, 64, 0, 0][..], mandatory.clone()),
        (&[11, 4, 192, 64, 0, 0], mandatory),
        (&[11, 1, 128], WireError::TruncatedImmutable { missing: 1 }),
        (
            &[11, 2, 11, 0],
            WireError::Property {
                source: SequenceError::NestedImmutable,
            },
        ),
    ] {
        let mut raw = vec![1, 7, 8, 9, 42, properties.len() as u8];
        raw.extend_from_slice(properties);
        raw.push(99);
        let datagram = Datagram::decode(raw.as_slice()).unwrap();
        assert_eq!(datagram.encode().unwrap_err(), expected);
        let Datagram::Object {
            track_alias: 7,
            group_id: 8,
            object_id: 9,
            priority: Some(42),
            properties: Err(error),
            content:
                Content::Object {
                    payload,
                    end_of_group: false,
                },
        } = datagram
        else {
            panic!("missing malformed object context")
        };
        assert_eq!(payload, &[99]);
        assert_eq!(error, expected);
        assert_eq!(error.scope(), ErrorScope::Track);
    }
    let valid = &[1, 7, 8, 9, 42, 2, 2, 1, 99][..];
    assert_eq!(Datagram::decode(valid).unwrap().encode().unwrap(), valid);
}

#[test]
fn invalid_immutable_prefix_precedes_truncated_suffix() {
    use mystia_wire::{
        ErrorScope,
        error_code::SessionCode,
        message::{Message, MessageType},
    };
    // An invalid DEFAULT_PUBLISHER_PRIORITY of 300 precedes an incomplete delta.
    let properties = &[11, 4, 14, 129, 44, 128][..];
    let datagram = [&[13, 7, 8, 6][..], properties].concat();
    let response = [&[0][..], properties].concat();
    for error in [
        Datagram::decode(datagram.as_slice()).unwrap_err(),
        Message::decode_body(MessageType::RequestOk, response.as_slice()).unwrap_err(),
    ] {
        assert_eq!(error, WireError::MalformedKeyValue);
        assert_eq!(
            error.scope(),
            ErrorScope::Session(SessionCode::MALFORMED_KEY_VALUE)
        );
    }
    // A valid prefix leaves only the track-scoped truncation.
    let valid_prefix = &[13, 7, 8, 6, 11, 4, 2, 128, 255, 128][..];
    assert!(matches!(
        Datagram::decode(valid_prefix),
        Ok(Datagram::Object {
            track_alias: 7,
            group_id: 8,
            object_id: 0,
            properties: Err(WireError::TruncatedImmutable { missing: 1 }),
            ..
        })
    ));
}

#[test]
fn invalid_status_precedes_malformed_track_on_both_paths() {
    use mystia_wire::{ErrorScope, error_code::SessionCode};
    // The property block is complete, but the status byte is still pending.
    let prefix = &[0, 3, 11, 1, 128, 0][..];
    let mut input = prefix;
    let mut previous = Some(9);
    assert_eq!(
        ObjectHead::decode(&mut input, true, &mut previous, 3).unwrap_err(),
        WireError::NeedMore { missing: 1 }
    );
    assert_eq!(input, prefix);
    assert_eq!(previous, Some(9));
    for status in [1, 3, 4] {
        let raw = [0, 3, 11, 1, 128, 0, status];
        let mut input = raw.as_slice();
        let mut previous = Some(9);
        let datagram = [41, 7, 8, 9, 3, 11, 1, 128, status];
        for error in [
            ObjectHead::decode(&mut input, true, &mut previous, 3).unwrap_err(),
            Datagram::decode(datagram.as_slice()).unwrap_err(),
        ] {
            assert_eq!(error, WireError::InvalidObjectStatus);
            assert_eq!(
                error.scope(),
                ErrorScope::Session(SessionCode::INVALID_OBJECT_STATUS)
            );
        }
        assert_eq!(input, raw.as_slice());
        assert_eq!(previous, Some(9));
    }
}
