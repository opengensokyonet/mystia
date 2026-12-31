//! Forward whole sakuya views, preserving the writer's batching boundary.
//! Project owned pages to Bytes and keep the underlying read metadata.
use super::application_code;
use bytes::{Buf, BufMut, Bytes};
use core::{
    error::Error,
    fmt::Debug,
    future::poll_fn,
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};
use mystia_transport::{CommittedEnd, Observation, ReceiveStream, ReliableReset, SendStream};
use nitori_call::{Receiver, ReceiverFamily};
use nitori_io::{
    ChunkResult, ChunkSegment, Combine, Read, ReadChunk, ReadResult, Skip, Write, WriteResult,
};
use sakuya_connection::{
    prelude::{AbortReading, CloseStream, LocalSend, ResetStream},
    v1::application_handles::stream::ConfirmedEnd,
};
use sakuya_connection_reset_stream_at::{ResetAtError, ResetStreamAt};
use sakuya_stream_reset_stream_at::send::ConfirmedResetAt;
use sakuya_stream_v1::{
    connection::LayerEndedError,
    receive::{read::LiveReadError, remote_reset::RemoteResetFacts},
    send::{
        StreamResetError,
        finish::{CloseError, ResetError},
        write::WriteError,
    },
};
use sakuya_var_int::{OutOfRangeError, VarInt};
use sakuya_wire_v1::application_error::ApplicationErrorCode;
use snafu::{ResultExt as _, Snafu};

/// The receiving half of a raw QUIC stream.
#[must_use = "dropping the reader relinquishes the receive direction"]
pub struct SakuyaReceive<T>(pub(crate) T);
impl<T> core::fmt::Debug for SakuyaReceive<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SakuyaReceive").finish_non_exhaustive()
    }
}
impl<F: ReceiverFamily> ReceiverFamily for SakuyaReceive<F> {
    type ReceiverView<'v>
        = F::ReceiverView<'v>
    where
        Self: 'v;
}
impl<T: Receiver + Unpin> Receiver for SakuyaReceive<T> {
    type Family = SakuyaReceive<T::Family>;
    fn view<'v>(self: Pin<&'v mut Self>) -> <Self::Family as ReceiverFamily>::ReceiverView<'v>
    where
        Self::Family: 'v,
    {
        Pin::new(&mut self.get_mut().0).view()
    }
}
nitori_io::declare_capabilities!(for [F] SakuyaReceive<F>, inner F {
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
impl<F: Read> Read for SakuyaReceive<F> {
    type Metadata = F::Metadata;
    type Error = F::Error;
    fn poll_read<'v, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<ReadResult<Self>>
    where
        Self: 'v,
    {
        F::poll_read(host, cx, out)
    }
}
impl<F: ReadChunk> ReadChunk for SakuyaReceive<F> {
    type Chunk = Bytes;
    fn poll_read_chunk<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        max: NonZeroUsize,
    ) -> Poll<ChunkResult<Self>>
    where
        Self: 'v,
    {
        F::poll_read_chunk(host, cx, max).map_ok(|s| {
            s.map(|mut s| ChunkSegment {
                chunk: s.chunk.copy_to_bytes(s.chunk.remaining()),
                metadata: s.metadata,
            })
        })
    }
}
impl<F: Skip> Skip for SakuyaReceive<F> {
    fn poll_skip<'v>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        max: usize,
    ) -> Poll<Result<Option<usize>, Self::Error>>
    where
        Self: 'v,
    {
        F::poll_skip(host, cx, max)
    }
}
impl<T, R, C, F: RemoteResetFacts> ReceiveStream for SakuyaReceive<T>
where
    T: Receiver<Family: Read<Metadata = (), Error = LiveReadError<R, C, F>> + ReadChunk + Skip>
        + AbortReading
        + Unpin
        + 'static,
    LiveReadError<R, C, F>: Error + 'static,
{
    type ReadError = LiveReadError<R, C, F>;
    fn stop_sending(&mut self, code: u32) -> Result<(), Self::ReadError> {
        self.0.abort_reading(application_code(code));
        Ok(())
    }
    fn peer_reset_code(error: &Self::ReadError) -> Observation<&Self::ReadError> {
        match error {
            LiveReadError::Reset { reset, .. } => {
                Observation::Application(reset.code().get().get())
            }
            _ => Observation::Failed(error),
        }
    }
}

/// A failure of a raw sending direction, including acknowledgement.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum SendStreamError<R: Debug + 'static, C: Error + 'static> {
    /// The transport rejected a write.
    #[snafu(display("QUIC write failed"))]
    Write {
        /// Original write failure.
        source: WriteError<R, C>,
    },
    /// The transport rejected FIN.
    #[snafu(display("QUIC finish failed"))]
    Finish {
        /// Original FIN failure.
        source: CloseError<C>,
    },
    /// The layer ended during observation or reset.
    #[snafu(display("QUIC layer ended"))]
    Layer {
        /// Original layer end.
        source: LayerEndedError<C>,
    },
    /// Reliable reset was refused.
    #[snafu(display("QUIC reliable reset failed"))]
    ResetAt {
        /// Original reset failure.
        source: ResetAtError<C>,
    },
    /// Application offset exceeds the QUIC limit.
    #[snafu(display("invalid stream offset"))]
    Offset {
        /// Rejected offset.
        source: OutOfRangeError,
    },
    /// The direction ended without a STOP_SENDING.
    #[snafu(display("stream ended without a peer stop"))]
    NoStop,
    /// The transport selected a reset outside the local MOQT namespace.
    #[snafu(display("confirmed reset exceeds the local code space"))]
    ResetCode {
        /// Full QUIC code.
        code: ApplicationErrorCode,
    },
}

/// A single application writer. Each observer owns a separate QUIC wait slot.
#[must_use = "finish or reset the stream before dropping the writer"]
pub struct SakuyaSend<W> {
    pub(crate) writer: W,
    pub(crate) reliable: bool,
}
impl<F: ReceiverFamily> ReceiverFamily for SakuyaSend<F> {
    type ReceiverView<'v>
        = F::ReceiverView<'v>
    where
        Self: 'v;
}
impl<W: Receiver + Unpin> Receiver for SakuyaSend<W> {
    type Family = SakuyaSend<W::Family>;
    fn view<'v>(self: Pin<&'v mut Self>) -> <Self::Family as ReceiverFamily>::ReceiverView<'v>
    where
        Self::Family: 'v,
    {
        Pin::new(&mut self.get_mut().writer).view()
    }
}
nitori_io::declare_capabilities!(for [F] SakuyaSend<F>, inner F {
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
impl<F, R: Debug + 'static, C: Error + 'static> Write<()> for SakuyaSend<F>
where
    F: Write<(), Error = WriteError<R, C>>,
{
    type Error = SendStreamError<R, C>;
    type Report = F::Report;
    fn poll_write<'v, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'v>>,
        cx: &mut Context<'_>,
        input: &mut B,
        options: &(),
    ) -> Poll<WriteResult<Self, ()>>
    where
        Self: 'v,
    {
        F::poll_write(host, cx, input, options).map(|r| r.context(WriteSnafu))
    }
}

impl<W> core::fmt::Debug for SakuyaSend<W> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SakuyaSend")
            .field("reliable", &self.reliable)
            .finish_non_exhaustive()
    }
}

struct StopWait<W: LocalSend>(W);
impl<W: LocalSend> Drop for StopWait<W> {
    fn drop(&mut self) {
        self.0.withdraw_stop_wait();
    }
}

trait ResetDetails {
    fn details(self) -> ConfirmedResetAt;
}
impl ResetDetails for ApplicationErrorCode {
    fn details(self) -> ConfirmedResetAt {
        ConfirmedResetAt::Plain(self)
    }
}
impl ResetDetails for ConfirmedResetAt {
    fn details(self) -> ConfirmedResetAt {
        self
    }
}
impl<W, R: Debug + 'static, C: Error + 'static> SendStream for SakuyaSend<W>
where
    W: Receiver<Family: Write<(), Error = WriteError<R, C>, Report: Combine>>
        + Clone
        + Unpin
        + 'static
        + LocalSend<CloseCause = C, Reset: ResetDetails>
        + CloseStream
        + ResetStream,
{
    type WriteError = SendStreamError<R, C>;
    type Stopped<'a> = impl Future<Output = Observation<Self::WriteError>> + 'a;
    type AllDataCommitted<'a> = impl Future<Output = Result<CommittedEnd, Self::WriteError>> + 'a;
    fn finish(&mut self) -> Result<(), Self::WriteError> {
        self.writer.close().context(FinishSnafu)
    }
    fn reset(&mut self, code: u32) -> Result<(), Self::WriteError> {
        match self.writer.reset(application_code(code)) {
            // A conflict proves an effective reset already exists.
            Ok(())
            | Err(ResetError::ProtocolTerminal { .. } | ResetError::ErrorCodeConflict { .. }) => {
                Ok(())
            }
            Err(ResetError::LayerEnded { source }) => Err(SendStreamError::Layer { source }),
        }
    }
    fn peer_stop_code(error: &Self::WriteError) -> Observation<&Self::WriteError> {
        match error {
            SendStreamError::Write {
                source: WriteError::Reset { source },
            }
            | SendStreamError::Finish {
                source: CloseError::AlreadyReset { source },
            } => match source {
                StreamResetError::ForStopSending {
                    stop_sending_code, ..
                } => Observation::Application(stop_sending_code.get().get()),
                _ => Observation::Failed(error),
            },
            _ => Observation::Failed(error),
        }
    }
    fn stopped(&self) -> Self::Stopped<'_> {
        let mut wait = StopWait(self.writer.clone());
        async move {
            match poll_fn(|cx| wait.0.poll_stopped(cx)).await {
                Ok(Some(code)) => Observation::Application(code.get().get()),
                Ok(None) => Observation::Failed(SendStreamError::NoStop),
                Err(source) => Observation::Failed(SendStreamError::Layer { source }),
            }
        }
    }
    fn all_data_committed(&self) -> Self::AllDataCommitted<'_> {
        let mut writer = self.writer.clone();
        async move {
            let reset = match writer.confirmation().await.context(LayerSnafu)?.end {
                ConfirmedEnd::Fin => return Ok(CommittedEnd::Fin),
                ConfirmedEnd::Reset(reset) => reset.details(),
            };
            let (code, app_offset) = match reset {
                ConfirmedResetAt::Plain(c) => (c, 0),
                ConfirmedResetAt::Reliable {
                    code,
                    reliable_size,
                } => (code, reliable_size.get()),
            };
            Ok(CommittedEnd::Reset {
                code: u32::try_from(code.get().get())
                    .map_err(|_| SendStreamError::ResetCode { code })?,
                app_offset,
            })
        }
    }
}
impl<W, R: Debug + 'static, C: Error + 'static> ReliableReset for SakuyaSend<W>
where
    Self: SendStream<WriteError = SendStreamError<R, C>>,
    W: ResetStreamAt<CloseCause = C>,
{
    fn supports_reliable_reset(&self) -> bool {
        self.reliable
    }
    fn reset_at(&mut self, code: u32, app_offset: u64) -> Result<(), Self::WriteError> {
        self.writer
            .reset_at(
                application_code(code),
                VarInt::new(app_offset).context(OffsetSnafu)?,
            )
            .context(ResetAtSnafu)
    }
}
