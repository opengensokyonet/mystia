//! Draft-17 data streams. The original stream error stays attached to
//! unmapped HTTP/3 codes. Only layers with unit stream metadata fit MOQT.
use super::Layer;
use bytes::{Buf, BufMut, Bytes};
use core::{
    num::NonZeroUsize,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
};
use hatate_connection::{
    SharedConnection, StreamShareOf,
    quic::{self, Committed, LocalFinalSize},
};
use hatate_connection_web_transport::{self as wt, WebTransportConnection};
use hatate_wire::error_code::ErrorCode;
use hatate_wire_web_transport::StreamErrorCode;
use mystia_transport::{CommittedEnd, Observation, ReceiveStream, ReliableReset, SendStream};
use nitori_call::{Receiver, family_receiver};
use nitori_io::{ChunkResult, ChunkSegment, Read, ReadChunk, ReadResult, Skip, Write, WriteResult};
use nitori_sync::{SharedState, Turn, TurnQueue};
use sakuya_var_int::VarInt;
use snafu::{ResultExt as _, Snafu};
use std::sync::Mutex;

fn observe<E>(code: Option<ErrorCode>, source: E) -> Observation<E> {
    let Some(code) = code else {
        return Observation::Failed(source);
    };
    match StreamErrorCode::of(code) {
        Some(app) => Observation::Application(app.get().into()),
        None => Observation::Transport {
            code: code.value().get(),
            source,
        },
    }
}

/// Receive application bytes after the WebTransport header.
#[must_use = "dropping a reader abandons that receive direction"]
pub struct HatateReceive<S: WebTransportConnection>(pub(crate) Option<wt::Receive<S>>);
impl<S: WebTransportConnection> core::fmt::Debug for HatateReceive<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("HatateReceive")
            .field("id", &self.0.as_ref().map(wt::Receive::id))
            .finish_non_exhaustive()
    }
}
impl<S: WebTransportConnection> HatateReceive<S> {
    fn inner(&mut self) -> Result<&mut wt::Receive<S>, <Self as Read>::Error> {
        self.0.as_mut().ok_or(wt::StreamError::Ended {
            source: wt::StreamsEndedError,
        })
    }
}
family_receiver!(impl [S: WebTransportConnection] for HatateReceive<S>);
nitori_io::declare_capabilities!(for [S: WebTransportConnection] HatateReceive<S>, inner wt::Receive<S> {
    Read: own,
    ReadChunk: own,
    Skip: own,
    AtEnd: none,
    ExactLen: none,
    Write: none,
    WriteLent: none,
    Flush: none,
    ReceiveItem: none,
    SendItem: none,
});
impl<S: WebTransportConnection> Read for HatateReceive<S> {
    type Metadata = <wt::Receive<S> as Read>::Metadata;
    type Error = wt::StreamError<quic::ReceiveError<Layer<S>>>;
    fn poll_read<'v, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<ReadResult<Self>>
    where
        Self: 'v,
    {
        let view = Pin::new(host.get_pin_mut().get_mut().inner()?).view();
        wt::Receive::<S>::poll_read(pin!(view), cx, out)
    }
}
impl<S: WebTransportConnection> ReadChunk for HatateReceive<S> {
    type Chunk = Bytes;
    fn poll_read_chunk<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        max: NonZeroUsize,
    ) -> Poll<ChunkResult<Self>>
    where
        Self: 'v,
    {
        let view = Pin::new(host.get_pin_mut().get_mut().inner()?).view();
        wt::Receive::<S>::poll_read_chunk(pin!(view), cx, max).map_ok(|s| {
            s.map(|mut s| ChunkSegment {
                chunk: s.chunk.copy_to_bytes(s.chunk.remaining()),
                metadata: s.metadata,
            })
        })
    }
}
impl<S: WebTransportConnection> Skip for HatateReceive<S> {
    fn poll_skip<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        max: usize,
    ) -> Poll<Result<Option<usize>, Self::Error>>
    where
        Self: 'v,
    {
        let view = Pin::new(host.get_pin_mut().get_mut().inner()?).view();
        wt::Receive::<S>::poll_skip(pin!(view), cx, max)
    }
}
impl<S: WebTransportConnection + 'static> ReceiveStream for HatateReceive<S>
where
    Self: Read<Metadata = (), Error = wt::StreamError<quic::ReceiveError<Layer<S>>>>,
{
    type ReadError = wt::StreamError<quic::ReceiveError<Layer<S>>>;
    fn stop_sending(&mut self, code: u32) -> Result<(), Self::ReadError> {
        // With session flow control STOP alone leaves buffered bytes
        // readable. Release the reader after sending the requested code.
        if let Some(mut reader) = self.0.take() {
            let _ = reader.stop_sending(StreamErrorCode::new(code));
        }
        Ok(())
    }
    fn peer_reset_code(error: &Self::ReadError) -> Observation<&Self::ReadError> {
        observe(error.peer_code(), error)
    }
}

/// Write, reset and observation errors keep their original WT diagnostics.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum SendStreamError<W, C, F, R> {
    /// Sending data or FIN failed.
    #[snafu(display("WebTransport stream write failed"))]
    Write {
        /// Session or QUIC cause.
        source: wt::StreamError<W>,
    },
    /// A reliable reset was refused.
    #[snafu(display("WebTransport reset refused"))]
    Reset {
        /// Original refusal.
        source: wt::ResetError<R>,
    },
    /// The peer did not acknowledge the requested end.
    #[snafu(display("WebTransport stream confirmation failed"))]
    Confirmation {
        /// Original confirmation failure.
        source: wt::AwaitCommitError<C>,
    },
    /// STOP_SENDING was unmapped or could not be observed.
    #[snafu(display("no WebTransport application stop code"))]
    Stop {
        /// Includes the full non-application peer code when present.
        source: wt::StoppedError<W, C, F>,
    },
    /// A forgotten observer retained the only WT writer.
    #[snafu(display("WebTransport writer unavailable"))]
    Unavailable,
}
type Writer<S> = quic::SharedWrite<Layer<S>, StreamShareOf<<S as SharedConnection>::Choices>>;
type Failure<S> = SendStreamError<
    quic::SendError<Layer<S>>,
    <Writer<S> as Committed>::Error,
    <Writer<S> as LocalFinalSize>::Error,
    quic::ResetError<Layer<S>>,
>;

/// Exclusive WT writer. Concurrent observers take turns owning the inner
/// writer. Cancellation drops the lower future before returning the writer
/// and then passing the turn. Neither mutex is held while polling hatate.
#[must_use = "finish or reset the WebTransport stream before dropping the writer"]
pub struct HatateSend<S: WebTransportConnection> {
    writer: Mutex<Option<wt::Send<S>>>,
    turns: Mutex<TurnQueue>,
    reset_submitted: bool,
}
impl<S: WebTransportConnection> core::fmt::Debug for HatateSend<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("HatateSend")
            .field("reset_submitted", &self.reset_submitted)
            .finish_non_exhaustive()
    }
}
family_receiver!(impl [S: WebTransportConnection] for HatateSend<S>);
nitori_io::declare_capabilities!(for [S: WebTransportConnection] HatateSend<S>, inner wt::Send<S> {
    Read: none,
    ReadChunk: none,
    Skip: none,
    AtEnd: none,
    ExactLen: none,
    Write: own,
    WriteLent: none,
    Flush: none,
    ReceiveItem: none,
    SendItem: none,
});

struct Lease<'a, T> {
    slot: &'a Mutex<Option<T>>,
    value: Option<T>,
}
impl<T> Drop for Lease<'_, T> {
    fn drop(&mut self) {
        let old = self
            .slot
            .with(|slot| core::mem::replace(slot, self.value.take()));
        debug_assert!(old.is_none());
    }
}
impl<S: WebTransportConnection> HatateSend<S> {
    pub(crate) fn new(writer: wt::Send<S>) -> Self {
        Self {
            writer: Mutex::new(Some(writer)),
            turns: Mutex::default(),
            reset_submitted: false,
        }
    }
    fn take(&self) -> Lease<'_, wt::Send<S>> {
        Lease {
            slot: &self.writer,
            value: self.writer.with(Option::take),
        }
    }
    fn inner(&mut self) -> Result<&mut wt::Send<S>, Failure<S>> {
        self.writer
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
            .ok_or(SendStreamError::Unavailable)
    }
}
impl<S: WebTransportConnection> Write<()> for HatateSend<S> {
    type Error = Failure<S>;
    type Report = <wt::Send<S> as Write<()>>::Report;
    fn poll_write<'v, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        input: &mut B,
        options: &(),
    ) -> Poll<WriteResult<Self, ()>>
    where
        Self: 'v,
    {
        let view = Pin::new(host.get_pin_mut().get_mut().inner()?).view();
        <wt::Send<S> as Write<()>>::poll_write(pin!(view), cx, input, options)
            .map(|result| result.context(WriteSnafu))
    }
}
impl<S: WebTransportConnection + 'static> SendStream for HatateSend<S> {
    type WriteError = Failure<S>;
    type AllDataCommitted<'a> = impl Future<Output = Result<CommittedEnd, Self::WriteError>> + 'a;
    type Stopped<'a> = impl Future<Output = Observation<Self::WriteError>> + 'a;
    fn finish(&mut self) -> Result<(), Self::WriteError> {
        self.inner()?.finish().context(WriteSnafu)
    }
    fn reset(&mut self, code: u32) -> Result<(), Self::WriteError> {
        if self.reset_submitted {
            return Ok(());
        }
        // Keep the stream header even if no application bytes were sent.
        match self.reset_at(code, 0) {
            Err(SendStreamError::Reset {
                source: wt::ResetError::Ended { .. },
            }) => Ok(()),
            Err(
                error @ SendStreamError::Reset {
                    source: wt::ResetError::Stream { .. },
                },
            ) => {
                let writer = self.inner()?;
                let cx = &mut Context::from_waker(Waker::noop());
                // On an open WT direction hatate reports a peer stop only
                // after QUIC has fixed the final size or confirmed the end.
                let stopped = pin!(writer.stopped()).poll(cx);
                match stopped {
                    Poll::Ready(
                        Ok(_)
                        | Err(
                            wt::StoppedError::Stream {
                                source: wt::StreamError::Peer { .. },
                            }
                            | wt::StoppedError::Committed { .. },
                        ),
                    ) => Ok(()),
                    Poll::Ready(Err(wt::StoppedError::LocallyEnded)) => {
                        // A FIN may have won the race with this reset.
                        match pin!(writer.all_data_committed()).poll(cx) {
                            Poll::Ready(Ok(_) | Err(wt::AwaitCommitError::Replaced { .. })) => {
                                Ok(())
                            }
                            _ => Err(error),
                        }
                    }
                    _ => Err(error),
                }
            }
            result => result,
        }
    }
    fn peer_stop_code(error: &Self::WriteError) -> Observation<&Self::WriteError> {
        let code = match error {
            SendStreamError::Write { source }
            | SendStreamError::Stop {
                source: wt::StoppedError::Stream { source },
            } => source.peer_code(),
            _ => None,
        };
        observe(code, error)
    }
    fn stopped(&self) -> Self::Stopped<'_> {
        async move {
            let mut turn = pin!(Turn::new(&self.turns, |t| t));
            let _grant = turn
                .as_mut()
                .acquire()
                .await
                .expect("observer queue never closes");
            let mut lease = self.take();
            let Some(writer) = lease.value.as_mut() else {
                return Observation::Failed(SendStreamError::Unavailable);
            };
            match writer.stopped().await {
                Ok(code) => Observation::Application(code.get().into()),
                Err(source) => {
                    let code = match &source {
                        wt::StoppedError::Stream { source } => source.peer_code(),
                        _ => None,
                    };
                    observe(code, SendStreamError::Stop { source })
                }
            }
        }
    }
    fn all_data_committed(&self) -> Self::AllDataCommitted<'_> {
        async move {
            let mut turn = pin!(Turn::new(&self.turns, |t| t));
            let _grant = turn
                .as_mut()
                .acquire()
                .await
                .expect("observer queue never closes");
            let mut lease = self.take();
            let writer = lease.value.as_mut().ok_or(SendStreamError::Unavailable)?;
            match writer
                .all_data_committed()
                .await
                .context(ConfirmationSnafu)?
            {
                wt::Commitment::Fin => Ok(CommittedEnd::Fin),
                wt::Commitment::Reset { code, offset } => Ok(CommittedEnd::Reset {
                    code: code.get(),
                    app_offset: offset.get(),
                }),
            }
        }
    }
}
impl<S: WebTransportConnection + 'static> ReliableReset for HatateSend<S> {
    fn supports_reliable_reset(&self) -> bool {
        true
    }
    fn reset_at(&mut self, code: u32, app_offset: u64) -> Result<(), Self::WriteError> {
        let offset = VarInt::new(app_offset).map_err(|_| SendStreamError::Reset {
            source: wt::ResetError::Offset,
        })?;
        self.inner()?
            .reset_at(StreamErrorCode::new(code), offset)
            .context(ResetSnafu)?;
        self.reset_submitted = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hatate_wire_web_transport::{WT_BUFFERED_STREAM_REJECTED, WT_SESSION_GONE};
    #[test]
    fn only_mapped_peer_codes_are_application_signals() {
        for code in [0, 1, u32::MAX] {
            assert_eq!(
                observe(Some(StreamErrorCode::new(code).http_code()), ()),
                Observation::Application(code.into())
            );
        }
        for code in [
            ErrorCode::H3_NO_ERROR,
            WT_SESSION_GONE,
            WT_BUFFERED_STREAM_REJECTED,
        ] {
            assert_eq!(
                observe(Some(code), code),
                Observation::Transport {
                    code: code.value().get(),
                    source: code
                }
            );
        }
        assert_eq!(
            observe(None, wt::StreamsEndedError),
            Observation::Failed(wt::StreamsEndedError)
        );
    }
}
