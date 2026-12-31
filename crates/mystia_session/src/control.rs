use super::*;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};
use driver::due;
use mystia_wire::vi64::{VarIntField, decode_prefix};
use nitori_codec::prelude::*;

pub(super) fn frame(m: &Message, limit: u64) -> Result<Bytes, WireError> {
    let mut out = Vec::new();
    out.sync_encode_unpin(m.frame(limit)?)
        .expect("validated frame has an exact payload and Vec accepts every byte");
    Ok(out.into())
}
pub(super) fn integer(key: u64, n: u64) -> KeyValue {
    KeyValue::Integer(key.try_into().expect("even protocol constant"), n)
}
fn uri_component(raw: &[u8], path: bool) -> bool {
    fn chars(mut b: &[u8], extra: &[u8]) -> bool {
        while let Some((&c, rest)) = b.split_first() {
            if c == b'%' {
                if rest.len() < 2 || !rest[..2].iter().all(u8::is_ascii_hexdigit) {
                    return false;
                }
                b = &rest[2..];
            } else if c.is_ascii_alphanumeric()
                || b"-._~!$&'()*+,;=".contains(&c)
                || extra.contains(&c)
            {
                b = rest;
            } else {
                return false;
            }
        }
        true
    }
    if path {
        return (raw.is_empty() || matches!(raw[0], b'/' | b'?')) && chars(raw, b":@/?");
    }
    let host = if let Some(i) = raw.iter().position(|&c| c == b'@') {
        if !chars(&raw[..i], b":") {
            return false;
        }
        &raw[i + 1..]
    } else {
        raw
    };
    let suffix = if host.starts_with(b"[") {
        let Some(i) = host.iter().position(|&c| c == b']') else {
            return false;
        };
        let ip = &host[1..i];
        let future = ip.first().is_some_and(|c| matches!(c, b'v' | b'V'))
            && ip.iter().position(|&c| c == b'.').is_some_and(|j| {
                j > 1
                    && ip[1..j].iter().all(u8::is_ascii_hexdigit)
                    && ip.len() > j + 1
                    && !ip.contains(&b'%')
                    && chars(&ip[j + 1..], b":")
            });
        if !future
            && core::str::from_utf8(ip)
                .ok()
                .and_then(|s| s.parse::<core::net::Ipv6Addr>().ok())
                .is_none()
        {
            return false;
        }
        &host[i + 1..]
    } else {
        let i = host.iter().position(|&c| c == b':').unwrap_or(host.len());
        if i == 0 || !chars(&host[..i], b"") {
            return false;
        }
        &host[i..]
    };
    suffix.is_empty() || suffix[0] == b':' && suffix[1..].iter().all(u8::is_ascii_digit)
}
const PATH: u64 = 1;
pub(super) const AUTH_TOKEN: u64 = 3;
const MAX_TOKEN_CACHE: u64 = 4;
const AUTHORITY: u64 = 5;
const MAX_FILTER_RANGES: u64 = 6;
const MAX_UPDATES: u64 = 8;
const CONTROL_LIMIT: u64 = 9;
fn options(opts: &[KeyValue], server: bool, web: bool) -> core::result::Result<(), SetupError> {
    let mut seen = alloc::collections::BTreeSet::new();
    for item in opts {
        if let KeyValue::Bytes(b) = item {
            match item.key() {
                AUTH_TOKEN => match Token::decode(b.value().clone())
                    .map_err(|source| SetupError::Token { source })?
                {
                    Token::Delete(alias) | Token::UseAlias(alias) => {
                        return Err(if server {
                            SetupError::ClientAlias { alias }
                        } else {
                            SetupError::UnknownAlias { alias }
                        });
                    }
                    Token::UseValue { kind, value } | Token::Register { kind, value, .. } => {
                        if !seen.insert((kind, value)) {
                            return Err(SetupError::DuplicateToken);
                        }
                    }
                },
                PATH if !server || web => return Err(SetupError::PathForbidden),
                AUTHORITY if !server || web => return Err(SetupError::AuthorityForbidden),
                PATH | AUTHORITY => {
                    let raw = b.value();
                    let path = item.key() == PATH;
                    if !uri_component(raw, path) {
                        return Err(if path {
                            SetupError::MalformedPath
                        } else {
                            SetupError::MalformedAuthority
                        });
                    }
                }
                _ => (),
            }
        }
    }
    Ok(())
}
pub(super) fn setup_bytes(cfg: &Config) -> Result<Bytes, ConfigError> {
    let mut opts = cfg.options.clone();
    if let Some(v) = opts.iter().find(|v| {
        matches!(
            v.key(),
            MAX_TOKEN_CACHE | MAX_FILTER_RANGES | MAX_UPDATES | CONTROL_LIMIT
        )
    }) {
        return Err(ConfigError::ManagedOption { key: v.key() });
    }
    options(&opts, cfg.role == Role::Client, cfg.web_transport)
        .map_err(|source| ConfigError::LocalSetup { source })?;
    opts.extend([
        integer(MAX_TOKEN_CACHE, 0),
        integer(MAX_FILTER_RANGES, 0),
        integer(MAX_UPDATES, cfg.updates as u64),
    ]);
    let mut size = Vec::new();
    size.sync_encode_unpin(VarIntField::from(cfg.message_size))
        .map_err(|source| ConfigError::ControlLimitEncoding { source })?;
    opts.push(
        KeyValue::bytes(
            mystia_wire::kvp::MAX_CONTROL_MESSAGE_SIZE,
            Bytes::from(size),
        )
        .map_err(|source| ConfigError::ControlLimitLength { source })?,
    );
    opts.sort_by_key(KeyValue::key);
    frame(&Message::Setup { options: opts }, 65535).map_err(|source| ConfigError::Wire { source })
}

// A missing count always refers to the current field. Never read past a
// frame boundary or allocate the size of a peer's unreceived body.
#[derive(Default)]
pub(super) struct Input {
    buf: Vec<u8>,
    missing: usize,
}
pub(super) enum InputFailure<F> {
    Read(ReadError<F>),
    Wire(WireError),
    Size(core::num::TryFromIntError),
}
impl Input {
    pub fn started(&self) -> bool {
        !self.buf.is_empty()
    }
    pub fn poll<R: ReceiveStream, V, F>(
        &mut self,
        rx: &mut R,
        cx: &mut Context<'_>,
        mut failed: impl FnMut(R::ReadError) -> ReadError<F>,
        mut parse: impl FnMut(&mut Vec<u8>) -> core::result::Result<V, WireError>,
    ) -> Poll<Result<Option<V>, InputFailure<F>>> {
        for _ in 0..64 {
            if self.missing == 0 {
                match parse(&mut self.buf) {
                    Ok(v) => {
                        self.buf = Vec::new();
                        return Poll::Ready(Ok(Some(v)));
                    }
                    Err(WireError::NeedMore { missing }) => {
                        self.missing = usize::try_from(missing).map_err(InputFailure::Size)?
                    }
                    Err(err) => return Poll::Ready(Err(InputFailure::Wire(err))),
                }
            }
            let mut block = [0; 2048];
            let n = self.missing.min(block.len());
            let Some(seg) =
                core::task::ready!(Pin::new(&mut *rx).poll_read(cx, &mut &mut block[..n]))
                    .map_err(|err| InputFailure::Read(failed(err)))?
            else {
                return Poll::Ready(Ok(None));
            };
            let n = seg.count.get();
            self.buf.extend_from_slice(&block[..n]);
            self.missing -= n;
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
    pub fn message<R: ReceiveStream>(
        &mut self,
        rx: &mut R,
        cx: &mut Context<'_>,
        limit: u64,
        failed: impl FnMut(R::ReadError) -> ReadError<!>,
    ) -> Poll<Result<Option<DecodedMessage>, InputFailure<!>>> {
        self.poll(rx, cx, failed, |buf| {
            let mut b = buf.as_slice();
            let id = decode_prefix(&mut b)?;
            let len = decode_prefix(&mut b)?;
            if len > limit {
                return Err(WireError::FieldLengthExceeded);
            }
            let kind = id.try_into()?;
            if len > b.len() as u64 {
                return Err(WireError::NeedMore {
                    missing: len - b.len() as u64,
                });
            }
            Message::decode_body(kind, Bytes::copy_from_slice(b))
        })
    }
}

trait WatchTask<W: SendStream> {
    type Future: Future<Output = (W, Option<mystia_transport::Observation<W::WriteError>>)>;
    fn start(tx: W, resume: Arc<AtomicBool>) -> Self::Future;
}
impl<W: SendStream> WatchTask<W> for () {
    type Future = impl Future<Output = (W, Option<mystia_transport::Observation<W::WriteError>>)>;
    fn start(tx: W, resume: Arc<AtomicBool>) -> Self::Future {
        async move {
            let stop = {
                let mut stopped = pin!(tx.stopped());
                poll_fn(|cx| {
                    if let Poll::Ready(signal) = stopped.as_mut().poll(cx) {
                        return Poll::Ready(Some(signal));
                    }
                    if resume.load(Ordering::Relaxed) {
                        Poll::Ready(None)
                    } else {
                        Poll::Pending
                    }
                })
                .await
            };
            (tx, stop)
        }
    }
}
type Watch<W> = <() as WatchTask<W>>::Future;
fn watch<W: SendStream>(tx: W, resume: Arc<AtomicBool>) -> Watch<W> {
    <() as WatchTask<W>>::start(tx, resume)
}
enum SendState<W: SendStream> {
    Writing(W),
    Idle(Task<Watch<W>>, Arc<AtomicBool>),
    Finished,
}
pub(super) struct Output<W: SendStream> {
    state: SendState<W>,
    pub bytes: Bytes,
}
fn output_failure<W: SendStream>(
    err: W::WriteError,
    fallback: StreamCode,
    report: &mut impl FnMut(mystia_transport::Observation<W::WriteError>),
) -> StreamCode {
    use mystia_transport::Observation;
    match W::peer_stop_code(&err) {
        Observation::Application(code) => StreamCode(code),
        Observation::Transport { code, .. } => {
            report(Observation::Transport { code, source: err });
            StreamCode::INTERNAL_ERROR
        }
        Observation::Failed(_) => {
            report(Observation::Failed(err));
            fallback
        }
    }
}
impl<W: SendStream> Output<W> {
    pub fn new(w: W) -> Self {
        Self {
            state: SendState::Writing(w),
            bytes: Bytes::new(),
        }
    }
    pub fn poll(
        &mut self,
        cx: &mut Context<'_>,
        finish: bool,
        mut report: impl FnMut(mystia_transport::Observation<W::WriteError>),
    ) -> core::result::Result<bool, StreamCode> {
        loop {
            match &mut self.state {
                SendState::Finished => return Ok(true),
                SendState::Idle(f, resume) => {
                    resume.store(finish || !self.bytes.is_empty(), Ordering::Relaxed);
                    let Poll::Ready((w, code)) = f.as_mut().poll(cx) else {
                        return Ok(false);
                    };
                    self.state = SendState::Writing(w);
                    if let Some(c) = code {
                        if let mystia_transport::Observation::Application(code) = c {
                            return Err(StreamCode(code));
                        }
                        report(c);
                        return Err(StreamCode::INTERNAL_ERROR);
                    }
                }
                SendState::Writing(w) => {
                    if !self.bytes.is_empty() {
                        match Pin::new(w).poll_write(cx, &mut self.bytes, &()) {
                            Poll::Pending => return Ok(false),
                            Poll::Ready(Ok(Some(_))) => {
                                if !self.bytes.is_empty() {
                                    cx.waker().wake_by_ref();
                                    return Ok(false);
                                }
                            }
                            Poll::Ready(Err(err)) => {
                                return Err(output_failure::<W>(
                                    err,
                                    StreamCode::INTERNAL_ERROR,
                                    &mut report,
                                ));
                            }
                            _ => return Err(StreamCode::INTERNAL_ERROR),
                        }
                    } else if finish {
                        w.finish().map_err(|err| {
                            output_failure::<W>(err, StreamCode::CANCELLED, &mut report)
                        })?;
                        self.state = SendState::Finished;
                        return Ok(true);
                    } else {
                        let SendState::Writing(tx) =
                            core::mem::replace(&mut self.state, SendState::Finished)
                        else {
                            unreachable!()
                        };
                        let resume = Arc::new(AtomicBool::new(false));
                        self.state = SendState::Idle(Box::pin(watch(tx, resume.clone())), resume);
                    }
                }
            }
        }
    }
    pub fn reset(&mut self, code: StreamCode) -> core::result::Result<(), W::WriteError> {
        let mut cx = Context::from_waker(Waker::noop());
        if let SendState::Idle(f, resume) = &mut self.state {
            resume.store(true, Ordering::Relaxed);
            if let Poll::Ready((w, _)) = f.as_mut().poll(&mut cx) {
                self.state = SendState::Writing(w)
            }
        }
        if let SendState::Writing(w) = &mut self.state {
            w.reset(signal(code))?;
        }
        Ok(())
    }
}
trait OpeningTask<T: Transport> {
    type Future: Future<Output = core::result::Result<T::Send, T::Error>>;
    fn start(io: T) -> Self::Future;
}
impl<T: Transport> OpeningTask<T> for () {
    type Future = impl Future<Output = core::result::Result<T::Send, T::Error>>;
    fn start(io: T) -> Self::Future {
        async move { io.open_unidirectional().await }
    }
}
type Opening<T> = <() as OpeningTask<T>>::Future;
fn opening<T: Transport>(io: T) -> Opening<T> {
    <() as OpeningTask<T>>::start(io)
}
pub(super) struct Control<T: Transport, C: Clock> {
    opening: Task<Opening<T>>,
    tx: Option<Output<T::Send>>,
    setup: Bytes,
    rx: Option<T::Receive>,
    input: Input,
    goaway: bool,
    sent: bool,
    read: Option<C::Instant>,
    write: Option<C::Instant>,
}
impl<T: Transport, C: Clock> Control<T, C> {
    pub fn new<Z: Synchronization>(h: &SessionHandle<T, C, Z>, setup: Bytes) -> Self {
        let at = h.after(h.shared.with(|s| s.cfg.message_timeout));
        Self {
            opening: Box::pin(opening(h.io.clone())),
            tx: None,
            setup,
            rx: None,
            input: Input::default(),
            goaway: false,
            sent: false,
            read: at,
            write: at,
        }
    }
    pub fn attach(
        &mut self,
        rx: impl FnOnce() -> T::Receive,
    ) -> core::result::Result<(), CloseCause> {
        if self.rx.is_some() {
            return Err(ProtocolError::DuplicateControl.into());
        }
        self.rx = Some(rx());
        Ok(())
    }
    pub fn poll<Z: Synchronization>(
        &mut self,
        h: &SessionHandle<T, C, Z>,
        cx: &mut Context<'_>,
        next: &mut Option<C::Instant>,
    ) -> core::result::Result<(), CloseCause> {
        let (timeout, limit, first, peer_limit) = h.shared.with(|s| {
            (
                s.cfg.message_timeout,
                s.cfg.message_size,
                s.setup.is_none(),
                s.peer_limit,
            )
        });
        if self.tx.is_none()
            && let Poll::Ready(tx) = self.opening.as_mut().poll(cx)
        {
            let mut out = Output::new(tx.map_err(|source| {
                h.report(TransportError::Open(source));
                Code::CLOSED_CONTROL_STREAM
            })?);
            out.bytes = core::mem::take(&mut self.setup);
            self.tx = Some(out);
        }
        if let Some(tx) = &mut self.tx {
            if !self.goaway
                && tx.bytes.is_empty()
                && let Some(m) = h.shared.with(|s| s.local_goaway.clone())
            {
                tx.bytes = frame(&m, peer_limit)
                    .map_err(|source| ProtocolError::ControlEncoding { source })?;
                self.write = h.after(timeout);
                self.goaway = true;
            }
            tx.poll(cx, false, |err| h.report_stop(err))
                .map_err(|code| ProtocolError::ControlStopped { code })?;
            if tx.bytes.is_empty() && (!self.sent || self.write.is_some()) {
                self.sent = true;
                self.write = None;
                let migration = h
                    .shared
                    .with(|s| match s.local_goaway {
                        Some(Message::Goaway { timeout, .. }) => Some(timeout),
                        _ => None,
                    })
                    .and_then(|ms| h.after(ms));
                h.change(|s, e| {
                    s.sent = true;
                    s.wait.signal(Interest::Setup, e);
                    s.migration = migration;
                });
            }
        }
        if let Some(rx) = &mut self.rx {
            // Keep ownership of the endpoint even when parsing or IO fails.
            let result = if first {
                self.input.poll(
                    rx,
                    cx,
                    |source| {
                        h.report(TransportError::Setup(source));
                        ReadError::Stream {
                            source: StreamError {
                                code: StreamCode::CANCELLED,
                            },
                        }
                    },
                    |buf| {
                        let mut b = buf.as_slice();
                        let length = decode_prefix(&mut b)?;
                        if length > 65535 {
                            return Err(WireError::FieldLengthExceeded);
                        }
                        if length > b.len() as u64 {
                            return Err(WireError::NeedMore {
                                missing: length - b.len() as u64,
                            });
                        }
                        Message::decode_body(message::MessageType::Setup, Bytes::copy_from_slice(b))
                    },
                )
            } else {
                self.input.message(rx, cx, limit, |err| h.driver_read(err))
            };
            match result {
                Poll::Pending => {
                    if self.input.started() && self.read.is_none() {
                        self.read = h.after(timeout)
                    }
                }
                Poll::Ready(Err(InputFailure::Wire(source))) => return Err(source.into()),
                Poll::Ready(Err(InputFailure::Size(source))) => {
                    return Err(ProtocolError::FieldSize { source }.into());
                }
                Poll::Ready(Ok(Some(d))) => {
                    self.read = None;
                    h.change(|s, e| {
                        match d.message {
                            Message::Setup { options: opts } if first => {
                                options(&opts, s.cfg.role == Role::Server, s.cfg.web_transport)
                                    .map_err(|source| ProtocolError::Setup { source })?;
                                s.peer_limit = message::control_limit(&opts)?;
                                for v in &opts {
                                    if let KeyValue::Integer(_, n) = v {
                                        match v.key() {
                                            MAX_TOKEN_CACHE => s.peer.cache = *n,
                                            MAX_FILTER_RANGES => s.peer.filters = *n,
                                            MAX_UPDATES => s.peer_updates = *n,
                                            _ => (),
                                        }
                                    }
                                }
                                s.peer.setup_tokens(&s.cfg.options)?;
                                s.setup = Some(opts);
                                s.wait.signal(Interest::Setup, e)
                            }
                            Message::Goaway { ref uri, .. } if !first && s.goaway.is_none() => {
                                if s.cfg.role == Role::Server && !uri.is_empty() {
                                    return Err(ProtocolError::ClientGoawayUri.into());
                                }
                                s.goaway = Some(d.message);
                                s.wait.signal(Interest::Goaway, e);
                                s.wait.signal(Interest::Opening, e)
                            }
                            _ => return Err(ProtocolError::UnexpectedMessage.into()),
                        }
                        Ok::<_, CloseCause>(())
                    })?;
                    cx.waker().wake_by_ref()
                }
                _ => return Err(Code::CLOSED_CONTROL_STREAM.into()),
            }
        }
        let now = h.clock.now();
        if due(self.read, now, next) || due(self.write, now, next) {
            return Err(Code::CONTROL_MESSAGE_TIMEOUT.into());
        }
        Ok(())
    }
}

impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    pub(super) fn report_stop(
        &self,
        signal: mystia_transport::Observation<<T::Send as SendStream>::WriteError>,
    ) {
        match signal {
            mystia_transport::Observation::Transport { code, source } => {
                self.report(TransportError::Stop { code, source })
            }
            mystia_transport::Observation::Failed(source) => {
                self.report(TransportError::Write(source));
            }
            mystia_transport::Observation::Application(_) => (),
        }
    }
}

#[test]
fn output_preserves_stop_classification_for_write_and_fin() {
    use mystia_transport::Observation;
    use mystia_transport_memory::{MemoryError, PeerCode, pair};
    let cx = &mut Context::from_waker(Waker::noop());
    for finish in [false, true] {
        for signal in [PeerCode::Application(23), PeerCode::Transport(45)] {
            let io = pair::<RefCellSynchronization>(Default::default());
            let Poll::Ready(Ok(tx)) = pin!(io.first.open_unidirectional()).poll(cx) else {
                panic!("open stalled")
            };
            let Poll::Ready(Ok(rx)) = pin!(io.second.accept_unidirectional()).poll(cx) else {
                panic!("accept stalled")
            };
            rx.inject_stop(signal).unwrap();
            let mut output = Output::new(tx);
            if !finish {
                output.bytes = Bytes::from_static(b"message");
            }
            let mut diagnostics = vec![];
            let result = output.poll(cx, finish, |e| diagnostics.push(e));
            match signal {
                PeerCode::Application(code) => {
                    assert_eq!(result, Err(StreamCode(code)));
                    assert!(diagnostics.is_empty());
                }
                PeerCode::Transport(code) => {
                    assert_eq!(result, Err(StreamCode::INTERNAL_ERROR));
                    assert_eq!(
                        diagnostics,
                        [Observation::Transport {
                            code,
                            source: MemoryError::Stopped { code: signal }
                        }]
                    );
                }
            }
        }
    }
}
