//! CONNECT ownership. Each queue closes once, so a late observer sees the
//! same transition and needs no snapshot/register/recheck loop.
use super::{Failure, TransportError};
use bytes::Bytes;
use core::{
    future::poll_fn,
    pin::{Pin, pin},
    task::{Context, Poll},
};
use hatate_connection::RequestStreamRole;
use hatate_connection_web_transport::{
    self as wt, SessionEvent, SessionStorage, WebTransportConnection,
};
use iku_web_transport::{ApplicationErrorMessage, CloseSession};
use mystia_transport::{CloseState, Observation, SessionEnd};
use nitori_sync::{SharedState, Wait, WaitQueue, transact, unwinding::catch};
use std::sync::{Arc, Mutex};

pin_project_lite::pin_project! {
    /// Poll concurrently with HTTP/3. Dropping this future interrupts the
    /// session even if no application operation is active. See
    /// [`mystia_transport::Transport::ended`] for the final result.
    #[must_use = "poll the WebTransport driver through CONNECT shutdown"]
    pub struct HatateTransportDriver<F> {
        #[pin]
        inner: F,
    }
}
impl<F> core::fmt::Debug for HatateTransportDriver<F> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("HatateTransportDriver")
            .finish_non_exhaustive()
    }
}
impl<F: Future<Output = ()>> Future for HatateTransportDriver<F> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }
}

pub(super) type Shared<E> = Arc<Mutex<State<E>>>;
type End<E> = SessionEnd<Arc<E>>;
pub(super) struct State<E> {
    phase: CloseState,
    request: Option<CloseSession>,
    end: Option<End<E>>,
    write_result: Option<Result<(), Arc<E>>>,
    admission: WaitQueue,
    write: WaitQueue,
    complete: WaitQueue,
}
impl<E> Default for State<E> {
    fn default() -> Self {
        Self {
            phase: CloseState::Open,
            request: None,
            end: None,
            write_result: None,
            admission: WaitQueue::new(),
            write: WaitQueue::new(),
            complete: WaitQueue::new(),
        }
    }
}
pub(super) fn admission<E>(state: &Shared<E>) -> Wait<Shared<E>> {
    Wait::new(state.clone(), |s| &mut s.admission)
}
pub(super) fn phase<E>(state: &Shared<E>) -> CloseState {
    state.with(|s| s.phase)
}
pub(super) fn open<L, P, R, W>(
    state: &Shared<TransportError<L, P, R, W>>,
) -> Result<(), Arc<TransportError<L, P, R, W>>> {
    if phase(state) == CloseState::Open {
        Ok(())
    } else {
        Err(refusal(state))
    }
}

fn refusal<L, P, R, W>(
    state: &Shared<TransportError<L, P, R, W>>,
) -> Arc<TransportError<L, P, R, W>> {
    let end = state.with(|s| s.end.clone());
    match end {
        Some(SessionEnd::Failed(e)) => e,
        Some(SessionEnd::Peer { .. }) => Arc::new(TransportError::Ended {
            end: wt::SessionEnd::PeerClosed,
        }),
        Some(SessionEnd::Local) => Arc::new(TransportError::Ended {
            end: wt::SessionEnd::LocallyClosed,
        }),
        None => Arc::new(TransportError::Closing),
    }
}

fn close_refusal<L, P, R, W>(
    state: &Shared<TransportError<L, P, R, W>>,
) -> Arc<TransportError<L, P, R, W>> {
    state
        .with(|s| {
            s.write_result
                .as_ref()
                .and_then(|r| r.as_ref().err().cloned())
        })
        .unwrap_or_else(|| refusal(state))
}

pub(super) async fn admit<L, P, R, W, F: Future>(
    state: &Shared<TransportError<L, P, R, W>>,
    work: F,
) -> Result<F::Output, Arc<TransportError<L, P, R, W>>> {
    let mut closed = pin!(Wait::new(state, |s| &mut s.admission));
    let mut work = pin!(work);
    poll_fn(|cx| {
        if closed.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(refusal(state)));
        }
        work.as_mut().poll(cx).map(Ok)
    })
    .await
}

pub(super) async fn close<L, P, R, W>(
    state: &Shared<TransportError<L, P, R, W>>,
    code: u32,
    reason: Bytes,
) -> Result<(), Arc<TransportError<L, P, R, W>>> {
    let text = core::str::from_utf8(&reason)
        .map_err(|source| Arc::new(TransportError::Encoding { source }))?;
    let message = ApplicationErrorMessage::new(text.to_owned())
        .map_err(|source| Arc::new(TransportError::Length { source }))?;
    let mut request = Some(CloseSession::new(code, message));
    let accepted = transact(state, |s, _, wakes| {
        if s.phase != CloseState::Open {
            return false;
        }
        s.phase = CloseState::Closing;
        s.request = request.take();
        s.admission.close(wakes);
        true
    });
    if !accepted {
        return Err(close_refusal(state));
    }
    // Only the wait belongs to the caller. Cancellation cannot revoke admission.
    Wait::new(state, |s| &mut s.write).await;
    state
        .with(|s| s.write_result.clone())
        .unwrap_or_else(|| Err(refusal(state)))
}
pub(super) async fn ended<E>(state: &Shared<E>) -> End<E> {
    Wait::new(state, |s| &mut s.complete).await;
    state.with(|s| {
        s.end
            .clone()
            .expect("completion published before notification")
    })
}

// Armed at construction, including for a driver dropped before its first poll.
struct Completion<E> {
    state: Shared<E>,
    aborted: Option<E>,
}
impl<E> Completion<E> {
    fn publish(&mut self, end: End<E>) {
        let mut end = Some(end);
        transact(&self.state, |s, _, wakes| {
            if s.phase != CloseState::Written {
                s.phase = CloseState::Ended
            }
            // A stream reset may arrive before the close capsule. If we
            // admitted a request in that window but never started it, the
            // reply FIN has already closed CONNECT. Preserve the peer end
            // and do not report that we wrote our own capsule.
            if s.request.is_some() && matches!(end, Some(SessionEnd::Peer { .. })) {
                s.write_result = Some(Ok(()));
            }
            s.end = end.take();
            s.admission.close(wakes);
            s.write.close(wakes);
            s.complete.close(wakes);
            (self.aborted.take(), s.request.take())
        });
    }
}
impl<E> Drop for Completion<E> {
    fn drop(&mut self) {
        if let Some(e) = self.aborted.take() {
            let _ = catch(|| self.publish(SessionEnd::Failed(Arc::new(e))));
        }
    }
}
pub(super) fn start<
    S: WebTransportConnection + 'static,
    R: RequestStreamRole,
    Y: SessionStorage<S, R>,
>(
    state: Shared<Failure<S>>,
    mut driver: wt::SessionDriver<S, R, Y>,
    mut reader: wt::SessionReader<S, R, Y>,
    mut writer: wt::SessionWriter<S, R, Y>,
) -> HatateTransportDriver<impl Future<Output = ()>> {
    let mut completion = Completion {
        state: state.clone(),
        aborted: Some(TransportError::Ended {
            end: wt::SessionEnd::DriverDropped,
        }),
    };
    HatateTransportDriver {
        inner: async move {
            let mut events = pin!(async {
                loop {
                    match reader.next_event().await {
                        Ok(SessionEvent::Closed(close)) => {
                            break SessionEnd::Peer {
                                signal: Observation::Application(
                                    close.application_error_code().into(),
                                ),
                                reason: Bytes::copy_from_slice(
                                    close.application_error_message().as_bytes(),
                                ),
                            };
                        }
                        Ok(SessionEvent::DrainRequested(_)) => {}
                        // Releasing the payload transfers the unread tail back to hatate.
                        Ok(SessionEvent::UninterpretedCapsuleReceived(capsule)) => drop(capsule),
                        Err(source) => {
                            break SessionEnd::Failed(Arc::new(TransportError::Event { source }));
                        }
                    }
                }
            });
            let mut closing = pin!(async {
                Wait::new(&state, |s| &mut s.admission).await;
                let request = state
                    .with(|s| s.request.take())
                    .expect("only local admission wakes the live driver");
                let result = writer
                    .close(&request)
                    .await
                    .map_err(|source| Arc::new(TransportError::Close { source }));
                // The peer may withhold FIN indefinitely. Publish either
                // outcome of the write independently of driver completion.
                transact(&state, |s, _, wakes| {
                    s.phase = if result.is_ok() {
                        CloseState::Written
                    } else {
                        CloseState::Ended
                    };
                    s.write_result = Some(result.clone());
                    s.write.close(wakes);
                });
                result
            });
            let mut written = None;
            let mut event = None;
            let end = poll_fn(|cx| {
                let done = Pin::new(&mut driver).poll(cx);
                if event.is_none()
                    && let Poll::Ready(value) = events.as_mut().poll(cx)
                {
                    event = Some(value)
                }
                if written.is_none()
                    && done.is_pending()
                    && let Poll::Ready(value) = closing.as_mut().poll(cx)
                {
                    written = Some(value);
                    // A completed write can synchronously change the resident driver's state.
                    cx.waker().wake_by_ref();
                }
                done
            })
            .await;
            let result = match end {
                wt::SessionEnd::LocallyClosed if matches!(written, Some(Ok(()))) => {
                    SessionEnd::Local
                }
                // Only the reader owns the close code and reason. Never
                // poll the completed session driver again while collecting them.
                wt::SessionEnd::PeerClosed => match event {
                    Some(value) => value,
                    None => events.await,
                },
                _ => match (written, event) {
                    (Some(Err(e)), _) | (_, Some(SessionEnd::Failed(e))) => SessionEnd::Failed(e),
                    _ => SessionEnd::Failed(Arc::new(TransportError::Ended { end })),
                },
            };
            completion.publish(result);
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::{convert::Infallible, task::Waker};

    #[test]
    fn peer_fin_completes_only_an_already_admitted_close() {
        type Error = TransportError<Infallible, Infallible, Infallible, Infallible>;
        let state = Shared::<Error>::default();
        let mut completion = Completion {
            state: state.clone(),
            aborted: Some(TransportError::Ended {
                end: wt::SessionEnd::DriverDropped,
            }),
        };
        let mut cx = Context::from_waker(Waker::noop());
        let mut request = pin!(close(&state, 1, Bytes::new()));
        assert!(request.as_mut().poll(&mut cx).is_pending());
        assert_eq!(phase(&state), CloseState::Closing);
        completion.publish(SessionEnd::Peer {
            signal: Observation::Application(2),
            reason: Bytes::from_static(b"peer"),
        });
        assert!(matches!(request.poll(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(phase(&state), CloseState::Ended);
        assert!(matches!(
            pin!(close(&state, 3, Bytes::new())).poll(&mut cx),
            Poll::Ready(Err(e)) if matches!(*e, TransportError::Ended { end: wt::SessionEnd::PeerClosed })
        ));
    }
}
