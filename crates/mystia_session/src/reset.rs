use super::*;

/// One batch of physical resets. Only the outermost release unblocks publication.
pub(super) struct ResetGuard<'a, T: Transport, C: Clock, Z: Synchronization> {
    handle: &'a SessionHandle<T, C, Z>,
}

impl<'a, T: Transport, C: Clock, Z: Synchronization> ResetGuard<'a, T, C, Z> {
    pub(super) fn acquire(
        handle: &'a SessionHandle<T, C, Z>,
        state: &mut State<T, C, Z>,
        effects: &mut Effects<T, Z>,
    ) -> Option<Self> {
        if !effects.has_teardown() {
            return None;
        }
        let Some(next) = state.resetting.checked_add(1) else {
            state.fail(Code::INTERNAL_ERROR, effects);
            return None;
        };
        state.resetting = next;
        Some(Self { handle })
    }
}

impl<T: Transport, C: Clock, Z: Synchronization> Drop for ResetGuard<'_, T, C, Z> {
    fn drop(&mut self) {
        let wake = self.handle.shared.with(|state| {
            state.resetting -= 1;
            (state.resetting == 0)
                .then(|| state.driver.take())
                .flatten()
        });
        if let Some(waker) = wake {
            let mut steps = nitori_sync::unwinding::Steps::new();
            steps.run(move || waker.wake());
            steps.finish();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::{sync::Arc, task::Wake};
    use core::{
        future::{Pending, pending},
        sync::atomic::{AtomicUsize, Ordering},
    };
    use mystia_transport_memory::pair;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    #[derive(Clone)]
    struct Frozen;
    impl Clock for Frozen {
        type Instant = Duration;
        type Sleep = Pending<()>;
        fn now(&self) -> Duration {
            Duration::ZERO
        }
        fn checked_add(&self, at: Duration, by: Duration) -> Option<Duration> {
            at.checked_add(by)
        }
        fn sleep_until(&self, _: Duration) -> Self::Sleep {
            pending()
        }
        fn timer_granularity(&self) -> Duration {
            Duration::from_millis(1)
        }
    }

    struct PanicOnReset;
    impl Wake for PanicOnReset {
        fn wake(self: Arc<Self>) {
            panic!("peer observed reset")
        }
    }
    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn reset_overflow_preserves_outstanding_barriers() {
        let io = pair::<RefCellSynchronization>(Default::default());
        let StartedSession {
            driver: _driver,
            handle: h,
        } = Session::new::<RefCellSynchronization, _, _>(
            io.first.clone(),
            Frozen,
            Config::default(),
        )
        .unwrap();
        let cx = &mut Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(tx)) = pin!(io.first.open_unidirectional()).poll(cx) else {
            panic!("open stalled")
        };
        h.change(|state, effects| {
            state.resetting = usize::MAX;
            effects.reset.push((tx, 7));
        });
        assert_eq!(h.end(), Some(Code::INTERNAL_ERROR));
        assert_eq!(h.shared.with(|state| state.resetting), usize::MAX);
    }

    #[test]
    fn reset_unwind_releases_barrier_and_wakes_driver() {
        let io = pair::<RefCellSynchronization>(Default::default());
        let StartedSession {
            mut driver,
            handle: h,
        } = Session::new::<RefCellSynchronization, _, _>(
            io.first.clone(),
            Frozen,
            Config::default(),
        )
        .unwrap();
        let wakes = Arc::new(Count::default());
        let waker = Waker::from(wakes.clone());
        let cx = &mut Context::from_waker(&waker);
        let Poll::Ready(Ok(tx)) = pin!(io.first.open_unidirectional()).poll(cx) else {
            panic!("open stalled")
        };
        let Poll::Ready(Ok(mut rx)) = pin!(io.second.accept_unidirectional()).poll(cx) else {
            panic!("accept stalled")
        };
        let peer = Waker::from(Arc::new(PanicOnReset));
        assert!(
            Pin::new(&mut rx)
                .poll_read(&mut Context::from_waker(&peer), &mut &mut [0_u8; 1][..])
                .is_pending()
        );

        let mut registered = Some(waker.clone());
        let panic = catch_unwind(AssertUnwindSafe(|| {
            h.change(|state, effects| {
                state.driver = registered.take();
                effects.reset.push((tx, 7));
            })
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"peer observed reset"));
        assert_eq!(h.shared.with(|state| state.resetting), 0);
        assert_eq!(wakes.0.load(Ordering::SeqCst), 1);

        let mut close = pin!(h.close(Code::NO_ERROR, Bytes::new()));
        assert!(close.as_mut().poll(cx).is_pending());
        assert!(Pin::new(&mut driver).poll(cx).is_pending());
        assert!(matches!(
            Pin::new(&mut driver).poll(cx),
            Poll::Ready(SessionEnd::Local)
        ));
        assert_eq!(close.poll(cx), Poll::Ready(Ok(())));
    }
    #[cfg(feature = "std")]
    #[test]
    fn a_panicking_reset_cannot_skip_later_teardown_or_notifications() {
        use mystia_transport_memory::{MemoryError, PeerCode};
        let io = pair::<RefCellSynchronization>(Default::default());
        let StartedSession {
            driver: _driver,
            handle: h,
        } = Session::new::<RefCellSynchronization, _, _>(
            io.first.clone(),
            Frozen,
            Config::default(),
        )
        .unwrap();
        let cx = &mut Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(first)) = pin!(io.first.open_unidirectional()).poll(cx) else {
            panic!("open stalled")
        };
        let Poll::Ready(Ok(mut peer)) = pin!(io.second.accept_unidirectional()).poll(cx) else {
            panic!("accept stalled")
        };
        let bomb = Waker::from(Arc::new(PanicOnReset));
        assert!(
            Pin::new(&mut peer)
                .poll_read(&mut Context::from_waker(&bomb), &mut &mut [0_u8; 1][..])
                .is_pending()
        );
        let Poll::Ready(Ok(second)) = pin!(io.first.open_unidirectional()).poll(cx) else {
            panic!("open stalled")
        };
        let Poll::Ready(Ok(mut receiver)) = pin!(io.second.accept_unidirectional()).poll(cx) else {
            panic!("accept stalled")
        };
        let Poll::Ready(Ok(sender)) = pin!(io.second.open_unidirectional()).poll(cx) else {
            panic!("open stalled")
        };
        let Poll::Ready(Ok(incoming)) = pin!(io.first.accept_unidirectional()).poll(cx) else {
            panic!("accept stalled")
        };
        let wakes = Arc::new(Count::default());
        let waker = Waker::from(wakes.clone());
        let (registration, _relay) = data::Registration::pair(&Context::from_waker(&waker));
        let panic = catch_unwind(AssertUnwindSafe(|| {
            h.change(|_, e| {
                e.reset.push((first, 7));
                e.reset.push((second, 9));
                e.stop(incoming, StreamCode::CANCELLED);
                e.notify_io.push(registration);
                e.wake(Some(waker));
            })
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"peer observed reset"));
        assert_eq!(wakes.0.load(Ordering::SeqCst), 2);
        assert_eq!(h.shared.with(|s| s.resetting), 0);
        assert!(matches!(
            Pin::new(&mut receiver).poll_read(cx, &mut &mut [0_u8; 1][..]),
            Poll::Ready(Err(MemoryError::Reset {
                code: PeerCode::Application(9)
            }))
        ));
        assert!(
            matches!(pin!(sender.stopped()).poll(cx),Poll::Ready(mystia_transport::Observation::Application(n)) if StreamCode(n)==StreamCode::CANCELLED)
        );
    }

    #[cfg(feature = "std")]
    #[test]
    fn reset_barrier_wake_propagates_only_the_first_panic() {
        let io = pair::<RefCellSynchronization>(Default::default());
        let StartedSession {
            driver: _driver,
            handle: h,
        } = Session::new::<RefCellSynchronization, _, _>(io.first, Frozen, Config::default())
            .unwrap();
        for unwind in [false, true] {
            let wake = Waker::from(Arc::new(PanicOnReset));
            h.shared.with(|s| {
                s.resetting = 1;
                s.driver = Some(wake)
            });
            let panic = catch_unwind(AssertUnwindSafe(|| {
                let _barrier = ResetGuard { handle: &h };
                if unwind {
                    panic!("original panic")
                }
            }))
            .unwrap_err();
            let expected = if unwind {
                "original panic"
            } else {
                "peer observed reset"
            };
            assert_eq!(panic.downcast_ref::<&str>(), Some(&expected));
            assert_eq!(h.shared.with(|s| s.resetting), 0);
        }
    }
}
