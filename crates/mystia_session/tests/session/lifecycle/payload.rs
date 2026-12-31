use super::*;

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
    assert_eq!(writer.finish(), Err(WriteError::WriterEnded));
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
        let reset = WriteError::Stream {
            source: StreamError {
                code: StreamCode::CANCELLED,
            },
        };
        assert!(matches!(
            ready(payload.read_chunk(NonZeroUsize::MIN)),
            Err(ReadError::PeerReset {
                code: StreamCode::CANCELLED,
                ..
            })
        ));
        assert_eq!(p.b.io.outstanding(StreamDirection::Unidirectional), 1);
        assert_eq!(writer.finish(), Err(reset.clone()));
        assert_eq!(
            ready(writer.begin(head(2, 0))).err(),
            Some(ObjectWriteError::Write {
                source: reset.clone()
            })
        );
        assert_eq!(
            ready(writer.object(head(2, 0), Bytes::new())),
            Err(ObjectWriteError::Write { source: reset })
        );
        let mut next = header(tx.alias().unwrap().get());
        next.group_id += 1;
        next.priority = Some(255);
        let _replacement = ready(tx.open_subgroup(next)).unwrap();
        assert_eq!(p.b.h.end(), None);
    }
}
