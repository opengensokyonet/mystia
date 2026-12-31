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
        if effects.reset.is_empty() && effects.acks.is_empty() && effects.stop.is_empty() {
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
            #[cfg(feature = "std")]
            {
                extern crate std;
                if std::thread::panicking() {
                    // Preserve the original transport panic if the driver wake also fails.
                    let _ = std::panic::catch_unwind(|| waker.wake());
                    return;
                }
            }
            waker.wake();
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
        let (_driver, h) = Session::new::<RefCellSynchronization, _, _>(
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
        let (mut driver, h) = Session::new::<RefCellSynchronization, _, _>(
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
}
