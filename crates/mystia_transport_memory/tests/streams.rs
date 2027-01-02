//! Stream credit, cancellation, and shutdown in the in-memory transport.

use bytes::Bytes;
use mystia_transport::*;
use mystia_transport_memory::*;
use nitori_io::{PollReadExt, PollWriteExt};
use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

#[derive(Default)]
struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn poll<F: Future>(f: Pin<&mut F>, w: &Waker) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(w))
}
fn ready<F: Future>(f: F) -> F::Output {
    let Poll::Ready(v) = poll(std::pin::pin!(f), Waker::noop()) else {
        panic!("unexpected pending")
    };
    v
}
#[test]
fn unaccepted_stream_and_byte_credit() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        unidirectional: 1,
        window: 2,
        fragment: 1.try_into().unwrap(),
        ..Config::default()
    });
    let d = StreamDirection::Unidirectional;
    let mut tx = ready(a.open_unidirectional()).unwrap();
    assert_eq!(a.outstanding(d), 1);
    assert!(!a.can_open(d).unwrap());
    let mut buf = &b"abc"[..];
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..2 {
        assert!(matches!(
            Pin::new(&mut tx).poll_write(&mut cx, &mut buf, &()),
            Poll::Ready(Ok(Some(_)))
        ))
    }
    let calls = Arc::new(Count::default());
    let w = Waker::from(calls.clone());
    assert!(
        Pin::new(&mut tx)
            .poll_write(&mut Context::from_waker(&w), &mut buf, &())
            .is_pending()
    );
    assert_eq!(buf, b"c");
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    let mut dst = Vec::new();
    assert!(matches!(
        Pin::new(&mut rx).poll_read(&mut cx, &mut dst),
        Poll::Ready(Ok(Some(_)))
    ));
    assert_eq!(dst, b"a");
    assert_eq!(calls.0.load(Ordering::SeqCst), 1);
    assert!(!a.can_open(d).unwrap());
    drop((rx, tx));
    assert!(a.can_open(d).unwrap());
}
#[test]
fn cancel_notified_head_relays_only_a_live_slot() {
    for bypass in [false, true] {
        let Pair {
            first: a,
            second: b,
        } = pair::<RefCellSynchronization>(Config::default());
        let mut head = Box::pin(b.accept_bidirectional());
        let mut next = Box::pin(b.accept_bidirectional());
        let c = Arc::new(Count::default());
        let w = Waker::from(c.clone());
        assert!(poll(head.as_mut(), &w).is_pending());
        assert!(poll(next.as_mut(), &w).is_pending());
        assert_eq!(Arc::strong_count(&c), 4);
        let _sender = ready(a.open_bidirectional()).unwrap();
        assert_eq!(c.0.load(Ordering::SeqCst), 1);
        let _taken = bypass.then(|| ready(b.accept_bidirectional()).unwrap());
        drop(head);
        assert_eq!(c.0.load(Ordering::SeqCst), if bypass { 1 } else { 2 });
        if !bypass {
            assert!(matches!(poll(next.as_mut(), &w), Poll::Ready(Ok(_))))
        }
        drop(next);
        assert_eq!(Arc::strong_count(&c), 2);
    }
}
#[test]
fn idle_stop_and_replacement_release_registrations() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config::default());
    let tx = ready(a.open_unidirectional()).unwrap();
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    let mut first = Box::pin(tx.stopped());
    let mut second = core::pin::pin!(tx.stopped());
    let c = Arc::new(Count::default());
    let w = Waker::from(c.clone());
    assert!(poll(first.as_mut(), &w).is_pending());
    assert!(poll(second.as_mut(), &w).is_pending());
    assert_eq!(Arc::strong_count(&c), 4);
    assert!(poll(first.as_mut(), Waker::noop()).is_pending());
    assert_eq!(Arc::strong_count(&c), 3);
    drop(first);
    rx.stop_sending(0).unwrap();
    assert_eq!(c.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        poll(second.as_mut(), &w),
        Poll::Ready(Observation::Application(0))
    );
    assert_eq!(Arc::strong_count(&c), 2);
}
#[test]
fn reliable_prefix_and_delayed_commit() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        manual_ack: true,
        ..Config::default()
    });
    let mut tx = ready(a.open_unidirectional()).unwrap();
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(&mut tx).poll_write(&mut cx, &mut &b"abcd"[..], &()),
        Poll::Ready(Ok(Some(_)))
    ));
    assert_eq!(tx.reset_at(10, 5), Err(MemoryError::InvalidOffset));
    tx.finish().unwrap();
    assert!(poll(std::pin::pin!(tx.all_data_committed()), Waker::noop()).is_pending());
    tx.reset_at(11, 2).unwrap();
    let mut ack = Box::pin(tx.all_data_committed());
    let c = Arc::new(Count::default());
    let w = Waker::from(c.clone());
    assert!(poll(ack.as_mut(), &w).is_pending());
    a.acknowledge();
    assert_eq!(c.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        ready(ack),
        Ok(CommittedEnd::Reset {
            code: 11,
            app_offset: 2
        })
    );
    let mut dst = Vec::new();
    assert!(matches!(
        Pin::new(&mut rx).poll_read(&mut cx, &mut dst),
        Poll::Ready(Ok(Some(_)))
    ));
    assert_eq!(dst, b"ab");
    let Poll::Ready(Err(err)) = Pin::new(&mut rx).poll_read(&mut cx, &mut dst) else {
        panic!()
    };
    assert_eq!(
        MemoryReceive::<RefCellSynchronization>::peer_reset_code(&err),
        Observation::Application(11)
    );
}
#[test]
fn held_close_survives_cancel() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        manual_close: true,
        ..Config::default()
    });
    let mut f = Box::pin(a.close(7, Bytes::from_static(b"end")));
    assert!(poll(f.as_mut(), Waker::noop()).is_pending());
    drop(f);
    assert_eq!(a.close_state(), CloseState::Closing);
    assert_eq!(b.close_state(), CloseState::Closing);
    assert!(ready(b.open_bidirectional()).is_err());
    a.advance_close();
    assert_eq!(a.close_state(), CloseState::Written);
    assert!(poll(std::pin::pin!(b.ended()), Waker::noop()).is_pending());
    a.advance_close();
    assert_eq!(
        ready(b.ended()),
        SessionEnd::Peer {
            signal: Observation::Application(7),
            reason: Bytes::from_static(b"end")
        }
    );
}
#[cfg(feature = "std")]
#[test]
fn reentrant_drop_and_wake() {
    struct Reenter(MemoryTransport<MutexSynchronization>);
    impl Drop for Reenter {
        fn drop(&mut self) {
            assert_eq!(self.0.close_state(), CloseState::Open)
        }
    }
    impl Wake for Reenter {
        fn wake(self: Arc<Self>) {
            let _ = self.0.datagram_limits();
        }
    }
    let Pair {
        first: a,
        second: b,
    } = pair::<MutexSynchronization>(Config::default());
    let mut f = Box::pin(b.accept_unidirectional());
    for _ in 0..2 {
        let w = Waker::from(Arc::new(Reenter(b.clone())));
        assert!(poll(f.as_mut(), &w).is_pending());
    }
    drop(f);
    let mut f = Box::pin(b.accept_unidirectional());
    assert!(poll(f.as_mut(), &Waker::from(Arc::new(Reenter(b.clone())))).is_pending());
    let _tx = ready(a.open_unidirectional()).unwrap();
    assert!(ready(f).is_ok());
}

#[test]
fn transport_codes_are_not_application_zero() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config::default());
    let mut tx = ready(a.open_unidirectional()).unwrap();
    let rx = ready(b.accept_unidirectional()).unwrap();
    rx.inject_stop(PeerCode::Transport(0)).unwrap();
    let err = tx.finish().unwrap_err();
    assert_eq!(
        MemorySend::<RefCellSynchronization>::peer_stop_code(&err),
        Observation::Transport {
            code: 0,
            source: &err
        }
    );
    assert_eq!(
        ready(tx.stopped()),
        Observation::Transport {
            code: 0,
            source: err
        }
    );
    let tx = ready(a.open_unidirectional()).unwrap();
    let rx = ready(b.accept_unidirectional()).unwrap();
    rx.inject_stop(PeerCode::Application(u64::MAX)).unwrap();
    assert_eq!(ready(tx.stopped()), Observation::Application(u64::MAX));
    ready(a.close(1, Bytes::new())).unwrap();
    assert_eq!(
        ready(tx.stopped()),
        Observation::Failed(MemoryError::Closed {
            source: CloseError::Signal {
                code: PeerCode::Application(1),
                reason: Bytes::new()
            }
        })
    );
}
#[test]
fn cancelled_credit_wait_does_not_consume_capacity() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        bidirectional: 1,
        ..Config::default()
    });
    let d = StreamDirection::Bidirectional;
    for _ in 0..128 {
        let first = ready(a.open_bidirectional()).unwrap();
        let mut blocked = Box::pin(a.open_bidirectional());
        let count = Arc::new(Count::default());
        let w = Waker::from(count.clone());
        assert!(poll(blocked.as_mut(), &w).is_pending());
        drop(blocked);
        assert_eq!(Arc::strong_count(&count), 2);
        let mut watch = Box::pin(a.wait_for_credit(d));
        assert!(poll(watch.as_mut(), &w).is_pending());
        drop(first);
        assert_eq!(a.outstanding(d), 1);
        drop(ready(b.accept_bidirectional()).unwrap());
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert_eq!(ready(watch), Ok(()));
        assert_eq!(a.outstanding(d), 0);
    }
}

fn write_bytes<Z: nitori_sync::Synchronization>(
    tx: &mut MemorySend<Z>,
    bytes: &[u8],
    w: &Waker,
) -> Poll<usize> {
    let mut input = bytes;
    let poll = Pin::new(tx).poll_write(&mut Context::from_waker(w), &mut input, &());
    match poll {
        Poll::Pending => {
            assert_eq!(input, bytes);
            Poll::Pending
        }
        Poll::Ready(Ok(Some(segment))) => {
            assert_eq!(segment.count.get(), bytes.len() - input.len());
            Poll::Ready(segment.count.get())
        }
        _ => panic!("expected write or backpressure"),
    }
}
fn read_bytes<Z: nitori_sync::Synchronization>(rx: &mut MemoryReceive<Z>, limit: usize) -> Vec<u8> {
    let mut dst = vec![0; limit];
    let Poll::Ready(Ok(Some(segment))) = Pin::new(rx).poll_read(
        &mut Context::from_waker(Waker::noop()),
        &mut dst.as_mut_slice(),
    ) else {
        panic!()
    };
    dst.truncate(segment.count.get());
    dst
}

#[test]
fn skip_respects_zero_and_full_width_requests() {
    let Pair { first, second } = pair::<RefCellSynchronization>(Config::default());
    let mut tx = ready(first.open_unidirectional()).unwrap();
    let mut rx = ready(second.accept_unidirectional()).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(write_bytes(&mut tx, b"abc", Waker::noop()), Poll::Ready(3));
    tx.finish().unwrap();
    for (maximum, expected) in [(0, Some(0)), (1, Some(1)), (usize::MAX, Some(2)), (1, None)] {
        let Poll::Ready(Ok(skipped)) = Pin::new(&mut rx).poll_skip(&mut cx, maximum) else {
            panic!("buffered data and FIN must be immediately available")
        };
        assert_eq!(skipped, expected);
    }
}

#[test]
fn unaccepted_streams_share_directional_byte_credit() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        connection_window: Some(3),
        window: 2,
        ..Config::default()
    });
    let mut data = ready(a.open_unidirectional()).unwrap();
    let mut extra = ready(a.open_unidirectional()).unwrap();
    let mut control = ready(a.open_bidirectional()).unwrap();
    let mut peer = ready(b.accept_bidirectional()).unwrap();
    let count = Arc::new(Count::default());
    let w = Waker::from(count.clone());
    assert_eq!(write_bytes(&mut data, b"abc", &w), Poll::Ready(2));
    assert_eq!(write_bytes(&mut extra, b"de", &w), Poll::Ready(1));
    assert!(write_bytes(&mut control.send, b"fg", &w).is_pending());
    assert_eq!(write_bytes(&mut peer.send, b"xy", &w), Poll::Ready(2));
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    assert_eq!(count.0.load(Ordering::SeqCst), 0);
    assert!(write_bytes(&mut control.send, b"fg", &w).is_pending());
    assert_eq!(read_bytes(&mut rx, 1), b"a");
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert_eq!(write_bytes(&mut control.send, b"fg", &w), Poll::Ready(1));
    assert!(write_bytes(&mut control.send, b"g", &w).is_pending());
    rx.stop_sending(5).unwrap();
    assert_eq!(count.0.load(Ordering::SeqCst), 2);
    assert_eq!(write_bytes(&mut control.send, b"g", &w), Poll::Ready(1));
    assert_eq!(read_bytes(&mut peer.receive, 2), b"fg");
    assert_eq!(read_bytes(&mut control.receive, 2), b"xy");
}

#[test]
fn shared_credit_returns_only_discarded_bytes() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        connection_window: Some(4),
        ..Config::default()
    });
    let mut data = ready(a.open_unidirectional()).unwrap();
    let mut control = ready(a.open_unidirectional()).unwrap();
    let w = Waker::noop();
    assert_eq!(write_bytes(&mut data, b"abcd", w), Poll::Ready(4));
    assert_eq!(data.reset_at(1, 5), Err(MemoryError::InvalidOffset));
    assert!(write_bytes(&mut control, b"1234", w).is_pending());
    data.reset_at(1, 2).unwrap();
    drop(data);
    assert_eq!(write_bytes(&mut control, b"1234", w), Poll::Ready(2));
    let mut reader = ready(b.accept_unidirectional()).unwrap();
    assert_eq!(read_bytes(&mut reader, 1), b"a");
    drop(reader);
    assert_eq!(write_bytes(&mut control, b"345", w), Poll::Ready(2));
    let mut next = ready(a.open_unidirectional()).unwrap();
    assert!(write_bytes(&mut next, b"x", w).is_pending());
    drop(control);
    assert_eq!(write_bytes(&mut next, b"12345", w), Poll::Ready(4));
    next.reset(1).unwrap();
    let mut final_stream = ready(a.open_unidirectional()).unwrap();
    assert_eq!(write_bytes(&mut final_stream, b"12345", w), Poll::Ready(4));
}

#[test]
fn stream_reordering_does_not_reorder_bytes() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config::default());
    b.reverse_streams(true);
    let mut first = ready(a.open_unidirectional()).unwrap();
    let mut second = ready(a.open_unidirectional()).unwrap();
    assert_eq!(
        write_bytes(&mut first, b"ab", Waker::noop()),
        Poll::Ready(2)
    );
    assert_eq!(
        write_bytes(&mut second, b"cd", Waker::noop()),
        Poll::Ready(2)
    );
    b.reverse_streams(false);
    assert_eq!(
        read_bytes(&mut ready(b.accept_unidirectional()).unwrap(), 2),
        b"cd"
    );
    assert_eq!(
        read_bytes(&mut ready(b.accept_unidirectional()).unwrap(), 2),
        b"ab"
    );
}

#[test]
fn injected_session_ends_wake_waiters_and_preserve_causes() {
    use std::error::Error;
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config::default());
    let tx = ready(a.open_unidirectional()).unwrap();
    let count = Arc::new(Count::default());
    let w = Waker::from(count.clone());
    let mut end = Box::pin(a.ended());
    let mut stop = Box::pin(tx.stopped());
    assert!(poll(end.as_mut(), &w).is_pending());
    assert!(poll(stop.as_mut(), &w).is_pending());
    a.inject_failure().unwrap();
    assert_eq!(count.0.load(Ordering::SeqCst), 2);
    let failure = MemoryError::Closed {
        source: CloseError::InjectedFailure,
    };
    assert_eq!(ready(stop), Observation::Failed(failure.clone()));
    assert_eq!(ready(end), SessionEnd::Failed(failure.clone()));
    assert_eq!(ready(b.ended()), SessionEnd::Failed(failure.clone()));
    assert_eq!(
        a.inject_peer_close(PeerCode::Transport(0), Bytes::new()),
        Err(failure)
    );
    for code in [PeerCode::Transport(42), PeerCode::Application(u64::MAX)] {
        let Pair {
            first: a,
            second: b,
        } = pair::<RefCellSynchronization>(Config {
            manual_close: true,
            ..Config::default()
        });
        let reason = Bytes::from_static(b"peer");
        a.inject_peer_close(code, reason.clone()).unwrap();
        let Err(err) = ready(a.open_unidirectional()) else {
            panic!("admitted stream after peer close")
        };
        let cause = CloseError::Signal {
            code,
            reason: reason.clone(),
        };
        assert_eq!(
            err.source().unwrap().downcast_ref::<CloseError>(),
            Some(&cause)
        );
        let signal = match code {
            PeerCode::Application(n) => Observation::Application(n),
            PeerCode::Transport(code) => Observation::Transport { code, source: err },
        };
        assert_eq!(ready(a.ended()), SessionEnd::Peer { signal, reason });
        assert_eq!(ready(b.ended()), SessionEnd::Local);
    }
}

#[cfg(feature = "std")]
#[test]
fn stream_handles_cross_threads() {
    let Pair {
        first: a,
        second: b,
    } = pair::<MutexSynchronization>(Config::default());
    let mut stream = ready(a.open_bidirectional()).unwrap();
    let peer = std::thread::spawn(move || {
        let mut peer = ready(b.accept_bidirectional()).unwrap();
        assert_eq!(
            write_bytes(&mut peer.send, b"thread", Waker::noop()),
            Poll::Ready(6)
        );
        peer.send.finish().unwrap();
    });
    peer.join().unwrap();
    assert_eq!(read_bytes(&mut stream.receive, 6), b"thread");
}

#[test]
fn send_stream_reports_can_be_combined_without_extra_bounds() {
    fn check<S: SendStream>() {
        fn require_combine<R: nitori_io::Combine>() {}
        require_combine::<<S::Family as nitori_io::Write<()>>::Report>();
    }
    check::<MemorySend<RefCellSynchronization>>();
}

#[test]
fn injection_interrupts_a_held_close_and_wakes_both_ends() {
    for peer in [false, true] {
        let Pair {
            first: a,
            second: b,
        } = pair::<RefCellSynchronization>(Config {
            manual_close: true,
            ..Config::default()
        });
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let mut close = Box::pin(a.close(7, Bytes::from_static(b"local")));
        assert!(poll(close.as_mut(), &waker).is_pending());
        let mut local_end = Box::pin(a.ended());
        let mut remote_end = Box::pin(b.ended());
        assert!(poll(local_end.as_mut(), &waker).is_pending());
        assert!(poll(remote_end.as_mut(), &waker).is_pending());
        assert_eq!(a.close_state(), CloseState::Closing);
        assert_eq!(count.0.load(Ordering::SeqCst), 0);

        let (cause, local, remote) = if peer {
            let code = PeerCode::Transport(55);
            let reason = Bytes::from_static(b"peer");
            a.inject_peer_close(code, reason.clone()).unwrap();
            let error = MemoryError::Closed {
                source: CloseError::Signal {
                    code,
                    reason: reason.clone(),
                },
            };
            let signal = Observation::Transport {
                code: 55,
                source: error.clone(),
            };
            (
                error,
                SessionEnd::Peer { signal, reason },
                SessionEnd::Local,
            )
        } else {
            b.inject_failure().unwrap();
            let error = MemoryError::Closed {
                source: CloseError::InjectedFailure,
            };
            let end = SessionEnd::Failed(error.clone());
            (error, end.clone(), end)
        };
        assert_eq!(count.0.load(Ordering::SeqCst), 3);
        assert_eq!(a.close_state(), CloseState::Ended);
        assert_eq!(ready(close), Err(cause.clone()));
        assert_eq!(ready(local_end), local);
        assert_eq!(ready(remote_end), remote);
        assert_eq!(a.inject_failure(), Err(cause.clone()));
        assert_eq!(
            b.inject_peer_close(PeerCode::Application(1), Bytes::new()),
            Err(cause)
        );
        a.advance_close();
        assert_eq!(ready(a.ended()), local);
        assert_eq!(ready(b.ended()), remote);
    }
}

#[test]
fn written_close_cannot_be_replaced_before_driver_completion() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        manual_close: true,
        ..Config::default()
    });
    let reason = Bytes::from_static(b"local");
    let mut close = Box::pin(a.close(7, reason.clone()));
    assert!(poll(close.as_mut(), Waker::noop()).is_pending());
    a.advance_close();
    let cause = MemoryError::Closed {
        source: CloseError::Signal {
            code: PeerCode::Application(7),
            reason: reason.clone(),
        },
    };
    assert_eq!(a.inject_failure(), Err(cause.clone()));
    assert_eq!(
        a.inject_peer_close(PeerCode::Transport(42), Bytes::new()),
        Err(cause)
    );
    assert_eq!(ready(close), Ok(()));
    assert!(poll(std::pin::pin!(a.ended()), Waker::noop()).is_pending());
    b.advance_close();
    assert_eq!(ready(a.ended()), SessionEnd::Local);
    assert_eq!(
        ready(b.ended()),
        SessionEnd::Peer {
            signal: Observation::Application(7),
            reason
        }
    );
}

#[test]
fn terminal_operations_are_idempotent_but_failures_are_not_success() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config::default());
    let mut tx = ready(a.open_unidirectional()).unwrap();
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    rx.stop_sending(3).unwrap();
    rx.stop_sending(4).unwrap();
    assert_eq!(ready(tx.stopped()), Observation::Application(3));
    a.fail_next_reset();
    assert_eq!(tx.reset(5), Err(MemoryError::ResetRefused));
    tx.reset(5).unwrap();
    tx.reset(6).unwrap();
    assert_eq!(
        ready(tx.all_data_committed()),
        Ok(CommittedEnd::Reset {
            code: 5,
            app_offset: 0
        })
    );
    let mut tx = ready(a.open_unidirectional()).unwrap();
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    tx.finish().unwrap();
    rx.stop_sending(7).unwrap();
    tx.reset(8).unwrap();
    assert_eq!(ready(tx.all_data_committed()), Ok(CommittedEnd::Fin));
}

#[test]
fn closed_session_still_reports_errors_for_terminal_directions() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config::default());
    let mut tx = ready(a.open_unidirectional()).unwrap();
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    tx.finish().unwrap();
    rx.stop_sending(1).unwrap();
    ready(a.close(7, Bytes::new())).unwrap();
    assert!(matches!(tx.reset(2), Err(MemoryError::Closed { .. })));
    assert!(matches!(
        rx.stop_sending(2),
        Err(MemoryError::Closed { .. })
    ));
}
#[test]
fn stop_releases_unread_reliable_prefix_exactly_once() {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        connection_window: Some(4),
        ..Default::default()
    });
    let mut data = ready(a.open_unidirectional()).unwrap();
    let mut rx = ready(b.accept_unidirectional()).unwrap();
    let mut other = ready(a.open_unidirectional()).unwrap();
    assert_eq!(
        write_bytes(&mut data, b"abcd", Waker::noop()),
        Poll::Ready(4)
    );
    data.reset_at(5, 2).unwrap();
    assert_eq!(
        write_bytes(&mut other, b"1234", Waker::noop()),
        Poll::Ready(2)
    );
    let count = Arc::new(Count::default());
    let w = Waker::from(count.clone());
    assert!(write_bytes(&mut other, b"34", &w).is_pending());
    rx.stop_sending(6).unwrap();
    rx.stop_sending(7).unwrap();
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert_eq!(write_bytes(&mut other, b"345", &w), Poll::Ready(2));
    assert!(write_bytes(&mut other, b"5", &w).is_pending());
}
