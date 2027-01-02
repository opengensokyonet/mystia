//! Variable-length integer and key-value codecs across segmented buffers and streams.

use bytes::Bytes;
use mystia_wire::{kvp::*, vi64::*};
use nitori_call::DirectAccess;
use nitori_codec::{DecodeFrom, EncodeInto};
use nitori_io::{ExactLenExt, KnownLen};
use std::{
    pin::pin,
    task::{Context, Poll, Waker},
};
fn ready<F: Future + Send>(f: F) -> F::Output {
    let Poll::Ready(value) = pin!(f).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("memory source pending")
    };
    value
}
#[test]
fn widths_and_prefixes() {
    for n in (1..=8)
        .flat_map(|i| [(1u64 << (7 * i)) - 1, 1u64 << (7 * i)])
        .chain([0, 37, u64::MAX])
    {
        let mut output = DirectAccess(Vec::<u8>::new());
        ready(VarInt(n).encode_into(&mut output)).unwrap();
        assert_eq!(output.0.len(), usize::from(VarInt(n).known_len()));
        let mut v = DirectAccess(VarInt(n));
        assert_eq!(ready(v.remaining_len()).unwrap(), VarInt(n).width());
        let field = ready(VarIntField::decode_from(DirectAccess(output.0.as_slice()))).unwrap();
        assert!(field.is_minimal());
        assert_eq!(field.value(), n);
        for i in 0..output.0.len() {
            assert_eq!(
                ready(VarInt::decode_from(DirectAccess(&output.0[..i])))
                    .unwrap_err()
                    .completed as usize,
                i
            );
        }
    }
    let field = ready(VarIntField::decode_from(DirectAccess(&[128, 37][..]))).unwrap();
    assert_eq!(field.value(), 37);
    assert!(!field.is_minimal());
    let mut out = DirectAccess(Vec::<u8>::new());
    ready(field.encode_into(&mut out)).unwrap();
    assert_eq!(out.0, [128, 37]);
}
#[test]
fn staged_option_is_send_and_drains_before_eof() {
    let mut s = KvpStream::new(DirectAccess(&[128, 1, 2, 7, 8, 1, 9, 1, 1, 5][..]));
    type Next<S> = Option<DecodedKeyValue<S>>;
    {
        let Some(DecodedKeyValue::Bytes(k, _, mut p)) =
            ready(Next::<&mut KvpStream<_>>::decode_from(&mut s)).unwrap()
        else {
            panic!()
        };
        assert_eq!(k.delta_width(), 2);
        assert_eq!(
            ready(<[u8; 1]>::decode_from(p.borrow_payload())).unwrap(),
            [7]
        );
        assert_eq!(p.borrow_payload().remaining(), 1);
    }
    let Some(DecodedKeyValue::Integer(k, v)) =
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut s)).unwrap()
    else {
        panic!()
    };
    assert_eq!(u64::from(*k.key()), 2);
    assert_eq!(v.value.value(), 9);
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut s)).unwrap(),
        Some(DecodedKeyValue::Bytes(..))
    ));
    assert!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut s))
            .unwrap()
            .is_none()
    );
}
#[test]
fn checked_entries_and_immutable_index() {
    let key = OddKey::try_from(3).unwrap();
    assert!(KeyValue::bytes(key, Bytes::from(vec![1; 65536])).is_err());
    let list = vec![
        KeyValue::bytes(key, Bytes::from_static(b"a")).unwrap(),
        KeyValue::Integer(4.try_into().unwrap(), 8),
    ];
    let payload = KvpPayload::<CoreSetupOptions, _>::new(list).unwrap();
    assert_eq!(payload.known_len(), 5);
    let mut out = DirectAccess(Vec::<u8>::new());
    ready(payload.encode_into(&mut out)).unwrap();
    assert_eq!(out.0, [3, 1, 97, 1, 8]);
    let raw = &[11, 3, 128, 2, 4][..];
    let index =
        PropertyIndex::new::<CoreProperties>(decode_list(raw).unwrap(), Scope::Object).unwrap();
    assert_eq!(index.get(2).count(), 1);
    let KeyValue::Bytes(b) = &index.entries()[0] else {
        panic!()
    };
    assert_eq!(*b.value(), &raw[2..]);
    for raw in [&[2, 5, 9, 2, 2, 3][..], &[11, 2, 11, 0], &[11, 2, 4, 0]] {
        assert!(
            PropertyIndex::new::<CoreProperties>(decode_list(raw).unwrap(), Scope::Object).is_err()
        )
    }
}

#[test]
fn owned_cursor_returns_with_payload() {
    let stream = KvpStream::new(DirectAccess(&[1, 1, 5][..]));
    let Some(DecodedKeyValue::Bytes(_, _, mut payload)) =
        ready(Option::<DecodedKeyValue<KvpStream<_>>>::decode_from(stream)).unwrap()
    else {
        panic!()
    };
    assert_eq!(payload.borrow_payload().remaining(), 1);
    let stream = payload.into_stream();
    assert!(
        ready(Option::<DecodedKeyValue<KvpStream<_>>>::decode_from(stream))
            .unwrap()
            .is_none()
    );
}

#[test]
fn segmented_registry_preserves_order() {
    use nitori_hetero::List;
    use nitori_tlv::ClaimedValues;
    enum Empty {}
    enum Extension {}
    impl Part for Empty {
        const CLAIMED: ClaimedValues<u64> = ClaimedValues::NONE;
        fn scope(_: u64) -> Scope {
            Scope::Both
        }
    }
    impl Part for Extension {
        const CLAIMED: ClaimedValues<u64> = ClaimedValues::new(core::slice::from_ref(&(100..=100)));
        fn scope(_: u64) -> Scope {
            Scope::Object
        }
        fn repeatable(_: u64) -> bool {
            true
        }
    }
    fn check<L: Registry>() {
        assert!(L::owner(100).is_some());
        assert!(L::owner(2).is_some());
        assert!(L::owner(99).is_none());
        let values = decode_list(&[2, 7, 98, 8, 0, 9][..]).unwrap();
        let p = KvpPayload::<L, _>::new(values).unwrap();
        assert_eq!(p.known_len(), 6);
        assert!(matches!(
            KvpPayload::<L, _>::new(decode_list(&[2, 5, 0, 6][..]).unwrap()),
            Err(SequenceError::Duplicate { key: 2 })
        ));
    }
    check::<List![Properties, Extension]>();
    check::<List![Extension, Empty, Properties]>();
    type Across = List![
        Extension, Empty, Empty, Empty, Empty, Empty, Empty, Properties
    ];
    check::<Across>();
    let mut slots = Across::slots();
    Across::record(&mut slots, 100, 0);
    Across::record(&mut slots, 99, 1);
    Across::record(&mut slots, 2, 2);
    Across::record(&mut slots, 100, 3);
    let nitori_hetero::list_pat![first, _, _, _, _, _, _, last] = slots;
    assert_eq!(first.positions(), [0, 3]);
    assert_eq!(last.positions(), [2]);
}

#[test]
fn rejects_invalid_sequences_before_writing() {
    let a = KeyValue::<Bytes>::Integer(4.try_into().unwrap(), 3);
    let b = KeyValue::<Bytes>::Integer(2.try_into().unwrap(), 5);
    assert!(matches!(
        KvpPayload::<CoreProperties, _>::new([a.clone(), b]),
        Err(SequenceError::OutOfOrder)
    ));
    assert!(matches!(
        KvpPayload::<CoreProperties, _>::new([a.clone(), a]),
        Err(SequenceError::Duplicate { key: 4 })
    ));
    let mut input = vec![255; 9];
    input.extend_from_slice(&[0, 1, 0]);
    assert!(matches!(
        decode_list(input.as_slice()),
        Err(mystia_wire::WireError::DeltaEncodingOverflow)
    ));
}

#[test]
fn list_and_stream_agree_and_errors_poison_the_cursor() {
    let raw = &[128, 1, 1, 7, 1, 9, 0, 11][..];
    let mut stream = KvpStream::new(DirectAccess(raw));
    type Next<S> = Option<DecodedKeyValue<S>>;
    for expected in decode_list(raw).unwrap() {
        let entry = ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream))
            .unwrap()
            .unwrap();
        match (expected, entry) {
            (KeyValue::Integer(k, v), DecodedKeyValue::Integer(header, value)) => {
                assert_eq!(k, *header.key());
                assert_eq!(v, value.value.value());
            }
            (KeyValue::Bytes(v), DecodedKeyValue::Bytes(header, len, mut payload)) => {
                assert_eq!(v.key(), *header.key());
                assert_eq!(u64::from(v.length()), len.value.value());
                assert_eq!(
                    ready(<[u8; 1]>::decode_from(payload.borrow_payload()))
                        .unwrap()
                        .as_slice(),
                    *v.value()
                );
            }
            _ => panic!(),
        }
    }
    assert!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream))
            .unwrap()
            .is_none()
    );
    let raw = &[1, 193, 0, 0, 2, 9][..];
    assert!(matches!(
        decode_list(raw),
        Err(mystia_wire::WireError::FieldLengthExceeded)
    ));
    let mut stream = KvpStream::new(DirectAccess(raw));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::TooLong)
    ));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::Poisoned)
    ));
}

#[test]
fn borrowed_and_consumed_sequences_write_identical_deltas() {
    let raw = Bytes::from_static(&[3, 1, 1, 0, 2, 2, 3, 1, 42]);
    let entries = decode_list(raw.clone()).unwrap();
    let borrowed = KvpPayload::<CoreSetupOptions, _>::borrowed(&entries).unwrap();
    let mut first = DirectAccess(Vec::<u8>::new());
    assert_eq!(borrowed.known_len(), raw.len() as u64);
    ready(borrowed.encode_into(&mut first)).unwrap();
    let owned = KvpPayload::<CoreSetupOptions, _>::new(entries).unwrap();
    let mut second = DirectAccess(Vec::<u8>::new());
    ready(owned.encode_into(&mut second)).unwrap();
    assert_eq!(first.0, second.0);
    assert_eq!(second.0.as_slice(), raw.as_ref());
}

#[test]
fn stream_delta_overflow_and_skip_failure_are_terminal() {
    type Next<S> = Option<DecodedKeyValue<S>>;
    let mut raw = vec![255; 9];
    raw.extend([0, 1, 0, 2, 0]);
    let mut stream = KvpStream::new(DirectAccess(raw.as_slice()));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Ok(Some(DecodedKeyValue::Bytes(..)))
    ));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::DeltaOverflow)
    ));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::Poisoned)
    ));
    let mut stream = KvpStream::new(DirectAccess(&[1, 2, 7][..]));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Ok(Some(DecodedKeyValue::Bytes(..)))
    ));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::Skip { .. })
    ));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::Poisoned)
    ));
}

#[test]
fn payload_loans_report_the_host_error_without_a_poison_wrapper() {
    use nitori_codec::{BoundedPayload, PayloadError, PayloadLimit};
    use nitori_io::ReadExt;

    fn truncated(mut loan: BoundedPayload<&mut DirectAccess<&[u8]>, u16, &mut PayloadLimit<u16>>) {
        let mut buf = [0u8; 1];
        assert!(matches!(
            ready(loan.read(&mut &mut buf[..])),
            Err(PayloadError::Truncated { missing }) if missing.get() == 1
        ));
        assert!(loan.truncated());
    }

    type Next<S> = Option<DecodedKeyValue<S>>;
    let source = || KvpStream::new(DirectAccess(&[1, 1][..]));
    let mut stream = source();
    if let Some(DecodedKeyValue::Bytes(_, _, mut p)) =
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)).unwrap()
    {
        truncated(p.borrow_payload());
    } else {
        panic!()
    }
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::Skip {
            source: PayloadError::Failed
        })
    ));
    assert!(matches!(
        ready(Next::<&mut KvpStream<_>>::decode_from(&mut stream)),
        Err(ReadEntryError::Poisoned)
    ));

    let Some(DecodedKeyValue::Bytes(_, _, mut p)) =
        ready(Next::<KvpStream<_>>::decode_from(source())).unwrap()
    else {
        panic!()
    };
    truncated(p.borrow_payload());
    assert!(p.borrow_payload().truncated());
}

#[test]
fn zero_and_maximum_deltas_round_trip() {
    let mut raw = vec![0xff; 9];
    raw.extend([0, 0, 0]);
    let entries = decode_list(raw.as_slice()).unwrap();
    assert_eq!(entries[0].key(), u64::MAX);
    assert_eq!(entries[1].key(), u64::MAX);
    let payload = KvpPayload::<CoreProperties, _>::new(entries).unwrap();
    let mut out = DirectAccess(Vec::<u8>::new());
    ready(payload.encode_into(&mut out)).unwrap();
    assert_eq!(out.0, raw);
}

#[test]
#[should_panic(expected = "validated KVP order changed")]
fn consuming_iteration_cannot_wrap_a_decreasing_key() {
    struct Reversed([KeyValue; 2]);
    impl<'a> IntoIterator for &'a Reversed {
        type Item = &'a KeyValue;
        type IntoIter = std::slice::Iter<'a, KeyValue>;
        fn into_iter(self) -> Self::IntoIter {
            self.0.iter()
        }
    }
    impl IntoIterator for Reversed {
        type Item = KeyValue;
        type IntoIter = std::iter::Rev<std::array::IntoIter<KeyValue, 2>>;
        fn into_iter(self) -> Self::IntoIter {
            self.0.into_iter().rev()
        }
    }
    let values = Reversed([
        KeyValue::Integer(0.try_into().unwrap(), 0),
        KeyValue::Integer((u64::MAX - 1).try_into().unwrap(), 1),
    ]);
    let payload = KvpPayload::<CoreProperties, _>::new(values).unwrap();
    ready(payload.encode_into(DirectAccess(Vec::<u8>::new()))).unwrap();
}

#[test]
fn segmented_integer_does_not_require_splitting_or_a_contiguous_view() {
    use bytes::Buf;
    use mystia_wire::params::Token;
    let cursor = (&[2, 0xc0, 0x12][..]).chain(&[0x34][..]);
    assert!(matches!(Token::decode(cursor), Ok(Token::UseAlias(0x1234))));
}

#[test]
fn integer_reads_advance_before_asking_for_another_chunk() {
    use bytes::Buf;
    use core::cell::Cell;

    #[derive(Clone)]
    struct Alternating<'a> {
        bytes: &'a [u8],
        short: Cell<bool>,
        outstanding: Cell<bool>,
    }
    impl Buf for Alternating<'_> {
        fn remaining(&self) -> usize {
            self.bytes.len()
        }
        fn chunk(&self) -> &[u8] {
            assert!(!self.outstanding.replace(true));
            let width = if self.short.replace(!self.short.get()) {
                1
            } else {
                2
            };
            &self.bytes[..width.min(self.bytes.len())]
        }
        fn advance(&mut self, n: usize) {
            assert!(self.outstanding.replace(false));
            self.bytes = &self.bytes[n..];
        }
    }
    let mut cursor = Alternating {
        bytes: &[255, 1, 2, 3, 4, 5, 6, 7, 8, 99],
        short: Cell::new(true),
        outstanding: Cell::new(false),
    };
    assert_eq!(decode_prefix(&mut cursor).unwrap(), 0x0102_0304_0506_0708);
    assert_eq!(cursor.bytes, [99]);
}
