//! Control message encoding, parameter validation, and error precedence.

use mystia_wire::{WireError, message::*, params};
use nitori_call::DirectAccess;
use std::{
    pin::pin,
    task::{Context, Poll, Waker},
};
fn ready<F: Future>(f: F) -> F::Output {
    let Poll::Ready(v) = pin!(f).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!()
    };
    v
}
#[test]
fn registered_messages() {
    let cases: &[(u64, &[u8])] = &[
        (0x2f00, &[9, 3, 192, 255, 255]),
        (16, &[0, 0]),
        (3, &[1, 1, 1, 65, 1, 66, 0]),
        (4, &[0, 0]),
        (34, &[0]),
        (29, &[1, 1, 1, 65, 1, 66, 0, 0]),
        (11, &[0, 0, 0]),
        (22, &[1, 1, 1, 65, 1, 66, 0]),
        (13, &[1, 1, 1, 65, 1, 66, 0]),
        (6, &[1, 0, 0]),
        (80, &[1, 0, 0]),
        (81, &[1, 0, 0]),
        (8, &[0, 0]),
        (14, &[0]),
        (15, &[0, 1, 66]),
        (2, &[1, 0]),
        (7, &[0]),
        (5, &[0, 0, 0]),
    ];
    assert_eq!(cases.len(), 18);
    for &(id, b) in cases {
        let value = Message::decode_body(MessageType::try_from(id).unwrap(), b).unwrap();
        let mut frame = if id == 0x2f00 {
            vec![0xaf, 0]
        } else {
            vec![id as u8]
        };
        frame.push(b.len() as u8);
        frame.extend_from_slice(b);
        frame.push(99);
        let mut source = DirectAccess(frame.as_slice());
        let streamed = ready(read_message(&mut source, 65535)).unwrap();
        assert_eq!(streamed.body.as_ref(), b);
        assert_eq!(source.0, [99]);
        assert_eq!(streamed.message.kind(), value.message.kind());
        assert_eq!(value.message.kind() as u64, id);
        assert_eq!(value.message.encode_body().unwrap().as_ref(), b);
    }
    assert!(MessageType::try_from(0x18).is_err());
}
#[test]
fn header_limit_precedes_dispatch_and_setup_is_exact() {
    let mut input = DirectAccess(&[24, 3, 0, 0, 0][..]);
    assert!(matches!(
        ready(read_message(&mut input, 2)),
        Err(ReadMessageError::Wire {
            source: WireError::FieldLengthExceeded
        })
    ));
    assert_eq!(input.0.len(), 3);
    let Message::Setup { options } = ready(read_message(
        DirectAccess(&[0xaf, 0, 5, 9, 3, 192, 255, 255][..]),
        65535,
    ))
    .unwrap()
    .message
    else {
        panic!()
    };
    assert_eq!(control_limit(&options).unwrap(), 65535);
    for b in [&[9, 4, 192, 255, 255, 0][..], &[9, 1, 1], &[9, 3, 192, 255]] {
        let error = Message::decode_body(MessageType::Setup, b).unwrap_err();
        let mut frame = vec![0xaf, 0, b.len() as u8];
        frame.extend_from_slice(b);
        assert!(
            matches!(ready(read_message(DirectAccess(frame.as_slice()),65535)),Err(ReadMessageError::Wire{source}) if source==error)
        );
    }
    assert!(Message::decode_body(MessageType::Goaway, &[0, 0, 0][..]).is_err());
}
#[test]
fn independent_delta_spaces() {
    let mut data = &[2, 35, 1, 34, 1, 18, 0][..];
    let p = params::decode(&mut data).unwrap();
    assert_eq!(p[1].id(), 53);
    assert!(data.is_empty());
    let mut data = &[1, 35, 1, 35, 0][..];
    assert!(params::decode(&mut data).is_err());
    let mut data = &[1, 39, 3, 0, 129, 0][..];
    assert!(matches!(
        params::validate_filters(&params::decode(&mut data).unwrap()),
        Err(WireError::InvalidFilter)
    ));
}

#[test]
fn group_order_only_inside_fill_on_update() {
    assert!(matches!(
        Message::decode_body(MessageType::RequestUpdate, &[1, 1, 34, 1][..]),
        Err(WireError::InvalidParameter { id: 34 })
    ));
    assert!(Message::decode_body(MessageType::RequestUpdate, &[1, 1, 35, 1, 34, 1][..]).is_ok());
}

#[test]
fn track_names_are_checked_before_parameters() {
    use MessageType::*;
    use mystia_wire::{ErrorScope, error_code::SessionCode};
    for (kind, body) in [
        (Subscribe, &[1, 1, 1, 65, 0, 0][..]),
        (Fetch, &[1, 1, 1, 65, 0, 0]),
        (TrackStatus, &[1, 1, 1, 65, 0, 0]),
        (Publish, &[1, 1, 1, 65, 0, 0, 0]),
        (PublishSkipped, &[0, 0]),
    ] {
        let e = Message::decode_body(kind, body).unwrap_err();
        assert_eq!(e, WireError::EmptyTrackName);
        assert_eq!(
            e.scope(),
            ErrorScope::Session(SessionCode::PROTOCOL_VIOLATION)
        );
    }
    let mut body = vec![1, 1, 0x90, 0];
    body.extend([65; 4096]);
    body.extend([1, 66, 1, 99]);
    assert_eq!(
        Message::decode_body(Subscribe, body.as_slice()).unwrap_err(),
        WireError::FieldLengthExceeded
    );
    assert_eq!(
        Message::Subscribe {
            request_id: 1,
            namespace: vec![],
            name: &b""[..],
            parameters: vec![]
        }
        .encode_body()
        .unwrap_err(),
        WireError::EmptyTrackName
    );
}

#[test]
fn invalid_filter_keeps_all_alias_operations_and_body() {
    use mystia_wire::{
        ErrorScope,
        error_code::RequestCode,
        params::{Parameter, Token},
    };
    let body = &[
        7, 0, 1, 65, 4, 3, 4, 1, 1, 8, 42, 0, 2, 2, 1, 0, 2, 0, 1, 37, 2, 0, 3,
    ][..];
    let mut frame = vec![3, body.len() as u8];
    frame.extend_from_slice(body);
    let decoded = ready(read_message(DirectAccess(frame.as_slice()), 65535)).unwrap();
    assert_eq!(decoded.body.as_ref(), body);
    assert_eq!(
        decoded
            .diagnostics()
            .map(WireError::scope)
            .collect::<Vec<_>>(),
        [ErrorScope::Request(RequestCode::INVALID_FILTER)]
    );
    assert_eq!(
        decoded.message.encode_body().unwrap_err(),
        WireError::InvalidFilter
    );
    let Message::Subscribe {
        request_id: 7,
        parameters,
        ..
    } = decoded.message
    else {
        panic!()
    };
    let tokens = parameters
        .iter()
        .filter_map(|p| match p {
            Parameter::AuthorizationToken(raw) => Some(Token::decode(raw.as_ref()).unwrap()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        tokens,
        [
            Token::Register {
                alias: 1,
                kind: 8,
                value: &[42][..]
            },
            Token::UseAlias(1),
            Token::Delete(1)
        ]
    );
    assert!(matches!(parameters[3], Parameter::ObjectPropertyFilter(_)));
}

#[test]
fn session_errors_take_precedence_over_filter_errors() {
    for (count, tail, expected) in [
        (2, &[60][..], WireError::UnknownParameter { id: 99 }),
        (1, &[0], WireError::Trailing),
        (2, &[1, 2, 0, 128], WireError::Truncated { missing: 1 }),
        (2, &[1, 3, 0], WireError::Truncated { missing: 2 }),
        (3, &[14, 0, 0, 0], WireError::DuplicateParameter { id: 53 }),
        (2, &[255; 9], WireError::DeltaEncodingOverflow),
    ] {
        let mut raw = vec![7, 0, 1, 65, count, 39, 3, 0, 129, 0];
        raw.extend_from_slice(tail);
        assert_eq!(
            Message::decode_body(MessageType::Subscribe, raw.as_slice()).unwrap_err(),
            expected
        );
    }
}

#[test]
fn publish_retains_track_diagnostics_and_tokens() {
    use mystia_wire::{ErrorScope, params::Parameter};
    let mut body = vec![1, 0, 1, 65, 7, 1, 3, 3, 1, 2, 3];
    for tail in [&[60, 0][..], &[2, 0, 0, 1], &[11, 1, 128]] {
        body.truncate(11);
        body.extend_from_slice(tail);
        let decoded = Message::decode_body(MessageType::Publish, body.as_slice()).unwrap();
        assert_eq!(decoded.body, body.as_slice());
        assert_eq!(
            decoded.diagnostics().next().unwrap().scope(),
            ErrorScope::Track
        );
        let Message::Publish {
            request_id: 1,
            alias: 7,
            parameters,
            properties: Err(_),
            ..
        } = decoded.message
        else {
            panic!()
        };
        assert_eq!(parameters, [Parameter::AuthorizationToken(&[1, 2, 3][..])]);
    }
    body.extend([0, 4, 1, 193, 0, 0]);
    assert_eq!(
        Message::decode_body(MessageType::Publish, body.as_slice()).unwrap_err(),
        WireError::FieldLengthExceeded
    );
}

#[test]
fn repeated_filter_identity_includes_set_and_property() {
    for (set, key, invalid) in [(1, 2, true), (2, 2, false), (1, 4, false)] {
        let body = [1, 0, 1, 65, 2, 40, 3, 1, 2, 0, 0, 3, set, key, 0];
        let decoded = Message::decode_body(MessageType::Subscribe, body.as_slice()).unwrap();
        assert_eq!(
            decoded.request_error,
            invalid.then_some(WireError::InvalidFilter)
        );
    }
    let nested = &[1, 1, 35, 2, 39, 1, 3, 0, 1, 3][..];
    assert_eq!(
        Message::decode_body(MessageType::RequestUpdate, nested)
            .unwrap()
            .request_error,
        Some(WireError::InvalidFilter)
    );
}

#[test]
fn redirect_details_only_apply_to_redirect() {
    use MessageType::*;
    let decode = |body: &'static [u8]| Message::decode_body(RequestError, body);
    assert!(
        decode(&[0, 0, 0, 1, 0, 0, 0])
            .unwrap()
            .message
            .redirect()
            .unwrap()
            .is_none()
    );
    assert_eq!(decode(&[52, 0, 0]).unwrap_err(), WireError::MissingRedirect);
    assert!(matches!(
        decode(&[52, 0, 0, 1, 0, 0, 0]),
        Err(WireError::Sequence { .. })
    ));
    assert_eq!(
        decode(&[52, 0, 0, 1, 4, 0, 0, 0, 0]).unwrap_err(),
        WireError::Trailing
    );
    assert!(matches!(
        decode(&[52, 0, 0, 1, 2, 0, 0]),
        Err(WireError::Truncated { .. })
    ));
    let decoded = decode(&[52, 0, 0, 1, 7, 1, 85, 1, 1, 65, 1, 66]).unwrap();
    let target = decoded.message.redirect().unwrap().unwrap();
    assert_eq!(target.connect_uri, b"U");
    assert_eq!(target.namespace, [&b"A"[..]]);
    assert_eq!(target.name, b"B");
    target.validate(Subscribe, false).unwrap();
    assert_eq!(
        target.validate(Subscribe, true),
        Err(WireError::RedirectRole)
    );
    assert_eq!(
        target.validate(SubscribeTracks, false),
        Err(WireError::UnexpectedTrackName)
    );
    let empty = decode(&[52, 0, 0, 1, 3, 0, 0, 0])
        .unwrap()
        .message
        .redirect()
        .unwrap()
        .unwrap();
    for kind in [SubscribeTracks, PublishNamespace, SubscribeNamespace] {
        empty.validate(kind, true).unwrap();
    }
    assert_eq!(empty.validate(Fetch, false), Err(WireError::EmptyTrackName));
}

#[test]
fn parameter_encodings_and_allowed_messages() {
    use MessageType::*;
    // Each prefix ends just before the parameter count. The response and
    // update rows cover the union across originating requests.
    let messages: &[(MessageType, &[u8], &[u8])] = &[
        (
            Subscribe,
            &[7, 0, 1, 65],
            &[2, 3, 4, 6, 17, 32, 33, 34, 35, 37, 38, 39, 40, 50, 53],
        ),
        (SubscribeOk, &[7], &[8, 9]),
        (PublishStateNotify, &[], &[9, 17, 33]),
        (
            Publish,
            &[7, 0, 1, 65, 1],
            &[2, 3, 6, 8, 9, 17, 32, 33, 34, 35, 54],
        ),
        (
            Fetch,
            &[7, 0, 1, 65],
            &[3, 10, 32, 33, 34, 37, 38, 39, 40, 53],
        ),
        (TrackStatus, &[7, 0, 1, 65], &[3, 53]),
        (PublishNamespace, &[7, 0], &[3]),
        (SubscribeNamespace, &[7, 0], &[3]),
        (
            SubscribeTracks,
            &[7, 0],
            &[2, 3, 6, 17, 32, 33, 34, 35, 37, 38, 39, 40, 41, 53],
        ),
        (Namespace, &[0], &[]),
        (
            RequestUpdate,
            &[7],
            &[2, 3, 6, 17, 32, 33, 35, 37, 38, 39, 40, 41, 50, 52],
        ),
        (RequestOk, &[], &[8, 9]),
    ];
    let values: &[(u8, &[u8])] = &[
        (2, &[7]),
        (3, &[3, 3, 0, 65]),
        (4, &[7]),
        (6, &[7]),
        (8, &[7]),
        (9, &[4, 3]),
        (10, &[7]),
        (17, &[1]),
        (32, &[255]),
        (33, &[4, 1, 2, 3, 4]),
        (34, &[2]),
        (35, &[1, 10, 1]),
        (37, &[3, 0, 1, 2]),
        (38, &[2, 1, 3]),
        (39, &[2, 0, 3]),
        (40, &[3, 0, 2, 1]),
        (41, &[3, 0, 4, 2]),
        (50, &[1]),
        (52, &[1, 1, 65]),
        (53, &[1]),
        (54, &[4]),
    ];
    assert_eq!(values.len(), 21);
    for &(id, raw) in values {
        let mut accepted = 0;
        for &(kind, prefix, allowed) in messages {
            let mut body = prefix.to_vec();
            body.extend([1, id]);
            body.extend_from_slice(raw);
            let result = Message::decode_body(kind, body.as_slice());
            if allowed.contains(&id) {
                let decoded = result.unwrap();
                assert!(decoded.diagnostics().next().is_none());
                assert_eq!(
                    decoded.message.encode_body().unwrap().as_ref(),
                    body.as_slice(),
                    "{kind:?} {id}"
                );
                let mut frame = vec![kind as u8, body.len() as u8];
                frame.extend_from_slice(&body);
                let streamed = ready(read_message(DirectAccess(frame.as_slice()), 65535)).unwrap();
                assert_eq!(streamed.body.as_ref(), body.as_slice());
                accepted += 1;
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    WireError::InvalidParameter { id: id.into() },
                    "{kind:?} {id}"
                );
            }
        }
        assert!(accepted > 0, "uncovered parameter {id}");
    }
}

#[test]
fn publish_can_have_both_filter_and_track_diagnostics() {
    use mystia_wire::{ErrorScope, error_code::RequestCode};
    let raw = &[7, 0, 1, 65, 3, 2, 3, 3, 1, 2, 3, 32, 1, 40, 2, 0, 1, 60, 1][..];
    let decoded = Message::decode_body(MessageType::Publish, raw).unwrap();
    assert_eq!(
        decoded
            .diagnostics()
            .map(WireError::scope)
            .collect::<Vec<_>>(),
        [
            ErrorScope::Request(RequestCode::INVALID_FILTER),
            ErrorScope::Track
        ]
    );
    let Message::Publish {
        request_id: 7,
        parameters,
        ..
    } = decoded.message
    else {
        panic!()
    };
    assert_eq!(parameters.len(), 2);
}

#[test]
fn unread_tail_stays_on_the_source_after_a_complete_message() {
    use nitori_codec::{DecodeToEndError, PayloadError};

    for (kind, body) in [
        (MessageType::Goaway, &[0, 128, 0][..]),
        (MessageType::RequestUpdate, &[1, 1, 35, 1, 10, 1]),
        (MessageType::NamespaceDone, &[1, 1, 65]),
    ] {
        let mut frame = vec![kind as u8, body.len() as u8 + 2];
        frame.extend_from_slice(body);
        frame.extend([41, 42, 14, 1, 0]);
        let mut input = DirectAccess(frame.as_slice());
        assert!(matches!(
            ready(read_message(&mut input, 65535)),
            Err(ReadMessageError::Payload {
                source: DecodeToEndError::Unread { left },
            }) if left.get() == 2
        ));
        assert_eq!(input.0, [41, 42, 14, 1, 0]);
    }
    // Physical EOF before the last field differs from a short declared body.
    assert!(matches!(
        ready(read_message(DirectAccess(&[16, 2, 0][..]), 65535)),
        Err(ReadMessageError::Payload {
            source: DecodeToEndError::Value {
                source: PayloadError::Truncated { missing },
            },
        }) if missing.get() == 1
    ));
    let mut short = DirectAccess(&[16, 1, 0, 99][..]);
    assert!(matches!(
        ready(read_message(&mut short, 65535)),
        Err(ReadMessageError::Wire {
            source: WireError::Truncated { missing: 1 },
        })
    ));
    assert_eq!(short.0, [99]);
}

#[test]
fn queries_and_output_do_not_require_decoding() {
    use mystia_wire::kvp::PropertyIndex;
    struct Opaque;
    let message = Message::Goaway {
        uri: Opaque,
        timeout: 0,
    };
    assert_eq!(message.kind(), MessageType::Goaway);
    fn inspect<B>(index: &PropertyIndex<B>) {
        assert!(index.entries().is_empty());
        assert_eq!(index.get(2).count(), 0);
        assert_eq!(index.mandatory_keys().count(), 0);
        assert_eq!(index.index_bytes(), Some(0));
    }
    let Message::RequestOk {
        properties: Ok(index),
        ..
    } = Message::decode_body(MessageType::RequestOk, &[0][..])
        .unwrap()
        .message
    else {
        panic!()
    };
    inspect(&index);
    let message = Message::Goaway {
        uri: vec![65],
        timeout: 1,
    };
    assert_eq!(message.frame(3).unwrap().payload.as_ref(), [1, 65, 1]);
}

#[test]
fn duplicate_setup_keys_keep_both_error_layers() {
    use mystia_wire::kvp::SequenceError;
    use std::error::Error;
    for key in [4u8, 6] {
        let frame = [0xaf, 0, 4, key, 0, 0, 1];
        let Err(error) = ready(read_message(DirectAccess(frame.as_slice()), 65535)) else {
            panic!("duplicate SETUP key accepted")
        };
        let wire = error.source().unwrap().downcast_ref::<WireError>().unwrap();
        let expected = SequenceError::Duplicate {
            key: u64::from(key),
        };
        assert_eq!(
            wire.source().unwrap().downcast_ref::<SequenceError>(),
            Some(&expected)
        );
        assert_eq!(wire, &WireError::Sequence { source: expected });
    }
}
