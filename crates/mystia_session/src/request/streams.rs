use super::*;
use driver::due;

trait AcceptTask<T: Transport> {
    type Future: Future<Output = core::result::Result<Both<T>, T::Error>>;
    fn start(io: T) -> Self::Future;
}
impl<T: Transport> AcceptTask<T> for () {
    type Future = impl Future<Output = core::result::Result<Both<T>, T::Error>>;
    fn start(io: T) -> Self::Future {
        async move { io.accept_bidirectional().await }
    }
}
type Accept<T> = <() as AcceptTask<T>>::Future;
fn accept<T: Transport>(io: T) -> Accept<T> {
    <() as AcceptTask<T>>::start(io)
}
pub(crate) struct Requests<T: Transport, C: Clock> {
    accept: Task<Accept<T>>,
    streams: Vec<Pipe<T, C::Instant>>,
}
pub(crate) struct Namespaces<T: Transport, C: Clock>(Vec<Pipe<T, C::Instant>>);
impl<T: Transport, C: Clock> Default for Namespaces<T, C> {
    fn default() -> Self {
        Self(vec![])
    }
}
enum WriteProgress<I> {
    Unwritten,
    Prefix,
    Finished { drain_until: Option<I> },
}
struct Pipe<T: Transport, I> {
    id: Option<RequestId>,
    rx: T::Receive,
    tx: Output<T::Send>,
    input: Input,
    read: Option<I>,
    write: Option<I>,
    eof: bool,
    commit: Commit,
    response: Option<I>,
    progress: WriteProgress<I>,
    timeout: Option<u64>,
}
impl<T: Transport, I> Pipe<T, I> {
    fn withdraw_unwritten<Z: Synchronization>(
        &mut self,
        r: &mut Record<I, Z>,
        tokens: &mut Tokens,
        e: &mut Effects<T, Z>,
    ) {
        if (r.draining() || r.late())
            && matches!(self.progress, WriteProgress::Unwritten)
            && matches!(self.commit, Commit::Update(..))
            && let Commit::Update(n, params) = core::mem::replace(&mut self.commit, Commit::Other)
        {
            tokens.withdraw(n);
            r.unsent -= 1;
            e.parameters.push(params);
            self.tx.bytes = Bytes::new();
            self.write = None;
        }
    }
    fn new(id: Option<RequestId>, both: Both<T>, read: Option<I>) -> Self {
        Self {
            id,
            rx: both.receive,
            tx: Output::new(both.send),
            input: Input::default(),
            read,
            write: None,
            eof: false,
            commit: Commit::Other,
            response: None,
            progress: WriteProgress::Unwritten,
            timeout: None,
        }
    }
}
impl<T: Transport, C: Clock> Requests<T, C> {
    pub fn new<Z: Synchronization>(h: &SessionHandle<T, C, Z>) -> Self {
        Self {
            accept: Box::pin(accept(h.io.clone())),
            streams: vec![],
        }
    }
    pub fn poll<Z: Synchronization>(
        &mut self,
        h: &SessionHandle<T, C, Z>,
        cx: &mut Context<'_>,
        ns: &mut Namespaces<T, C>,
        next: &mut Option<C::Instant>,
    ) -> core::result::Result<(), CloseCause> {
        let mut pending = h.shared.with(|s| core::mem::take(&mut s.opened));
        while let Some((id, b)) = pending.pop_front() {
            let target = if h.shared.with(|s| s.records[&id].namespace()) {
                &mut ns.0
            } else {
                &mut self.streams
            };
            target.push(Pipe::new(Some(id), b, None))
        }
        let (max, timeout) = h.shared.with(|s| (s.cfg.requests, s.cfg.message_timeout));
        for _ in 0..16 {
            if self
                .streams
                .iter()
                .chain(&ns.0)
                .filter(|p| p.id.is_none())
                .count()
                >= max
            {
                break;
            }
            let Poll::Ready(b) = self.accept.as_mut().poll(cx) else {
                break;
            };
            self.accept = Box::pin(accept(h.io.clone()));
            self.streams.push(Pipe::new(
                None,
                b.map_err(|source| {
                    h.report(TransportError::Accept(source));
                    Code::INTERNAL_ERROR
                })?,
                h.after(timeout),
            ));
            cx.waker().wake_by_ref()
        }
        let pending_classification = self.streams.iter().filter(|p| p.id.is_none()).count() >= max;
        drive(&mut self.streams, h, cx, next)?;
        if self.streams.iter().filter(|p| p.id.is_none()).count() < max && pending_classification {
            cx.waker().wake_by_ref()
        }
        for pipe in self.streams.extract_if(.., |p| {
            p.id.is_some_and(|id| {
                h.shared
                    .with(|s| s.records.get(&id).is_some_and(Record::namespace))
            })
        }) {
            ns.0.push(pipe);
        }
        Ok(())
    }
}
impl<T: Transport, C: Clock> Namespaces<T, C> {
    pub fn poll<Z: Synchronization>(
        &mut self,
        h: &SessionHandle<T, C, Z>,
        cx: &mut Context<'_>,
        next: &mut Option<C::Instant>,
    ) -> core::result::Result<(), CloseCause> {
        drive(&mut self.0, h, cx, next)
    }
}
enum Action {
    Keep,
    Finish,
    Cancel(StreamCode),
}
fn drive<T: Transport, C: Clock, Z: Synchronization>(
    pipes: &mut Vec<Pipe<T, C::Instant>>,
    h: &SessionHandle<T, C, Z>,
    cx: &mut Context<'_>,
    next: &mut Option<C::Instant>,
) -> core::result::Result<(), CloseCause> {
    let mut i = 0;
    while i < pipes.len() {
        let pipe = &mut pipes[i];
        let action = step(pipe, h, cx, next)?;
        let cancel = match action {
            Action::Keep => {
                i += 1;
                continue;
            }
            Action::Finish => None,
            Action::Cancel(code) => Some(code),
        };
        if let Some(id) = pipe.id {
            h.change(|s, e| {
                if cancel.is_some()
                    || s.records
                        .get(&id)
                        .is_some_and(|r| !r.late() || r.authorization == Authorization::Rejected)
                {
                    s.remove(id, cancel, e)
                } else if let Some(r) = s.records.get_mut(&id)
                    && let Publication::Received(Drain { retained: at, .. }) = r.publication
                {
                    r.publication = Publication::Retained(at);
                    s.wait.signal(Interest::Event(id), e);
                }
            })
        }
        if let Some(code) = cancel {
            h.reset_result(pipe.tx.reset(code));
            if !pipe.eof {
                h.stop_result(pipe.rx.stop_sending(signal(code)))
            }
        }
        pipes.swap_remove(i);
        cx.waker().wake_by_ref()
    }
    Ok(())
}
fn step<T: Transport, C: Clock, Z: Synchronization>(
    p: &mut Pipe<T, C::Instant>,
    h: &SessionHandle<T, C, Z>,
    cx: &mut Context<'_>,
    next: &mut Option<C::Instant>,
) -> core::result::Result<Action, CloseCause> {
    let (limit, timeout) = h
        .shared
        .with(|s| (s.cfg.message_size, s.cfg.message_timeout));
    let now = h.clock.now();
    let phase =
        p.id.and_then(|id| h.shared.with(|s| s.records.get(&id).map(|r| r.phase)));
    if p.id.is_some() && phase.is_none() {
        return Ok(Action::Finish);
    }
    if let Some(Phase::Cancel(c)) = phase {
        return Ok(Action::Cancel(c));
    }
    if let Some(id) = p.id
        && h.shared.with(|s| due(s.records[&id].migration, now, next))
    {
        return Ok(Action::Cancel(StreamCode::GOING_AWAY));
    }
    let mut received = false;
    let mut response = false;
    if !p.eof {
        match p
            .input
            .message(&mut p.rx, cx, limit, |err| h.driver_read(err))
        {
            Poll::Pending => {
                if p.input.started() && p.read.is_none() {
                    p.read = h.after(timeout)
                }
            }
            Poll::Ready(Ok(Some(d))) => {
                received = true;
                p.read = None;
                if let Some(id) = p.id {
                    let late = if matches!(d.message, Message::PublishDone { .. }) {
                        let (ms, cap) = h.shared.with(|s| {
                            let r = &s.records[&id];
                            (
                                r.sender
                                    .combine(r.receiver)
                                    .longest()
                                    .max(s.cfg.drain_timeout)
                                    .min(s.cfg.max_drain),
                                s.cfg.max_drain,
                            )
                        });
                        Some(Drain {
                            hard: deadline(&h.clock, now, cap),
                            retained: deadline(&h.clock, now, ms),
                        })
                    } else {
                        None
                    };
                    response = matches!(
                        d.message,
                        Message::RequestOk { .. }
                            | Message::RequestError { .. }
                            | Message::SubscribeOk { .. }
                    );
                    h.change(|s, e| {
                        s.process(
                            id,
                            d,
                            late,
                            matches!(p.progress, WriteProgress::Finished { .. }),
                            e,
                        )
                    })?;
                } else {
                    if h.shared
                        .with(|s| s.records.values().filter(|r| !r.local).count() >= s.cfg.requests)
                    {
                        h.change(|s, e| s.validate_start(&d.message, e))?;
                        let code = if matches!(
                            d.message,
                            Message::Publish {
                                properties: Err(_),
                                ..
                            }
                        ) {
                            StreamCode::MALFORMED_TRACK
                        } else {
                            StreamCode::EXCESSIVE_LOAD
                        };
                        return Ok(Action::Cancel(code));
                    }
                    p.id = Some(h.change(|s, e| s.incoming(d, e))?);
                }
                cx.waker().wake_by_ref()
            }
            Poll::Ready(Ok(None)) => {
                p.eof = true;
                p.read = None;
                if p.input.started() {
                    return Err(ProtocolError::TruncatedMessage.into());
                }
                if p.id.is_none_or(|id| {
                    h.change(|s, e| {
                        let r = s.records.get_mut(&id).unwrap();
                        p.withdraw_unwritten(r, &mut s.peer.tokens, e);
                        r.peer_fin = true;
                        let missing = r.local && r.authorization == Authorization::Pending
                            || (r.unsent != 0 || r.required_reply().is_some())
                                && !r.late()
                                && !matches!(r.phase, Phase::Closing | Phase::UpdateFailed)
                            || !r.publisher
                                && r.track.is_some()
                                && !r.late()
                                && r.phase != Phase::Closing;
                        if !missing && r.local && r.namespace() {
                            r.phase = Phase::Closing
                        }
                        missing
                    })
                }) {
                    return Ok(Action::Cancel(StreamCode::CANCELLED));
                }
            }
            Poll::Ready(Err(InputFailure::Size(source))) => {
                return Err(ProtocolError::FieldSize { source }.into());
            }
            Poll::Ready(Err(InputFailure::Wire(source))) => return Err(source.into()),
            Poll::Ready(Err(InputFailure::Read(ReadError::Stream {
                source: StreamError { code },
            }))) => return Ok(Action::Cancel(code)),
            Poll::Ready(Err(_)) => return Ok(Action::Cancel(StreamCode::CANCELLED)),
        }
    }
    // Even a partial read can wake a caller that cancels this request.
    // Check after all read notifications and before either deadline.
    if let Some(id) = p.id {
        let phase = h.shared.with(|s| {
            let r = &s.records[&id];
            if r.late() {
                p.response = None;
            } else if response {
                p.response = r.required_reply().and_then(|u| u.deadline);
            }
            r.phase
        });
        if let Phase::Cancel(code) = phase {
            return Ok(Action::Cancel(code));
        }
    }
    if due(p.response, now, next) || due(p.read, now, next) {
        return Err(Code::CONTROL_MESSAGE_TIMEOUT.into());
    }
    let Some(id) = p.id else {
        return Ok(Action::Keep);
    };
    if let WriteProgress::Finished { drain_until } = p.progress {
        let (authorized, draining) = h.shared.with(|s| {
            let r = &s.records[&id];
            (
                r.authorization != Authorization::Pending,
                !r.late() && matches!(r.replies, Replies::Failed { .. }),
            )
        });
        // Our FIN never closes the opposite direction. Give optional
        // replies and crossing namespace updates a bounded receive window.
        let waiting = draining && drain_until.is_some() && !due(drain_until, now, next);
        return Ok(
            if p.eof || authorized && !waiting && !received && !p.input.started() {
                Action::Finish
            } else {
                Action::Keep
            },
        );
    }
    let write_at = h.after(timeout);
    let (phase, finish) = h.change(|s, e| {
        if s.close.is_some() {
            return Err(CloseCause::from(Code::INTERNAL_ERROR));
        }
        let r = s.records.get_mut(&id).unwrap();
        if matches!(r.phase, Phase::Cancel(_)) {
            return Ok((r.phase, false));
        }
        p.withdraw_unwritten(r, &mut s.peer.tokens, e);
        if let Publication::Queued(status) = r.publication
            && (!r.ready_done() || p.input.started())
        {
            p.tx.bytes = Bytes::new();
            p.commit = Commit::Other;
            p.write = None;
            r.prepare(status);
        }
        if p.tx.bytes.is_empty() {
            // Keep the head charged through the last byte of its answer.
            let mut cmd = r.out.pop_front();
            if cmd.is_none()
                && let Some(Update {
                    decision: Decision::Automatic(code),
                    ..
                }) = r.updates.front()
            {
                let code = *code;
                r.reject_updates(code, &mut s.peer.tokens, &mut e.commands);
                let mut answer = Command::new(&failure(code), s.peer_limit)
                    .map_err(|source| ProtocolError::ControlEncoding { source })?;
                answer.commit = Commit::Answer;
                r.updates[0].decision = Decision::Writing;
                cmd = Some(answer);
                s.stop_data(id, StreamCode::CANCELLED, e);
            }
            let r = s.records.get_mut(&id).unwrap();
            if cmd.is_none()
                && let Publication::Preparing(status) = r.publication
                && r.ready_done()
                && !p.input.started()
                && s.resetting == 0
            {
                let mut done = Command::new(&r.done(status), s.peer_limit)
                    .map_err(|source| ProtocolError::ControlEncoding { source })?;
                done.commit = Commit::Done;
                cmd = Some(done);
                r.publication = Publication::Queued(status);
            }
            if let Some(cmd) = cmd {
                p.progress = WriteProgress::Unwritten;
                p.commit = cmd.commit;
                p.timeout = cmd.timeout;
                p.tx.bytes = cmd.bytes;
                p.write = write_at;
            }
        }
        let r = &s.records[&id];
        let finish = r.out.is_empty()
            && r.updates.is_empty()
            && (!p.input.started() || !r.draining())
            && (r.phase == Phase::Closing
                || matches!(
                    r.publication,
                    Publication::Queued(_) | Publication::Prefix | Publication::Sent
                )
                || r.late() && r.authorization == Authorization::Accepted);
        Ok::<_, CloseCause>((r.phase, finish))
    })?;
    if let Phase::Cancel(c) = phase {
        return Ok(Action::Cancel(c));
    }
    let before = p.tx.bytes.len();
    let outcome = p.tx.poll(cx, finish, |err| h.report_stop(err));
    if p.tx.bytes.len() < before {
        p.progress = WriteProgress::Prefix;
        if matches!(p.commit, Commit::Done) {
            h.shared.with(|s| {
                s.records.get_mut(&id).unwrap().publication = if p.tx.bytes.is_empty() {
                    Publication::Sent
                } else {
                    Publication::Prefix
                };
            });
        }
        let message = match p.commit {
            Commit::Initial => Some(id),
            Commit::Update(n, _) => Some(n),
            _ => None,
        };
        if let Some(message) = message {
            h.shared
                .with(|s| s.peer.tokens.progress(message, p.tx.bytes.is_empty()))
        }
    }
    let finished = match outcome {
        Err(c) if finish && p.tx.bytes.is_empty() && h.shared.with(|s| s.records[&id].late()) => {
            // DONE may cross a peer stop. Preserve late object delivery
            // only after an explicit reset proves this half is closed.
            if let Err(source) = p.tx.reset(c) {
                h.reset_result(Err(source));
                return Err(Code::INTERNAL_ERROR.into());
            }
            true
        }
        Err(c) => return Ok(Action::Cancel(c)),
        Ok(f) => f,
    };
    if p.tx.bytes.is_empty() {
        p.write = None;
        let migration = p.timeout.take().and_then(|ms| h.after(ms));
        let committed_at = h.after(timeout);
        let (more, expired) = h.change(|s, e| {
            let r = s.records.get_mut(&id).unwrap();
            match core::mem::replace(&mut p.commit, Commit::Other) {
                Commit::Initial => r.initial_sent = true,
                Commit::Update(id, parameters) => {
                    r.unsent -= 1;
                    r.sent.push_back(Sent {
                        id,
                        parameters,
                        deadline: committed_at,
                    })
                }
                Commit::Answer => {
                    if let Some(u) = r.updates.pop_front() {
                        r.inbox.with(|q| q.answered(u));
                    }
                    s.wait.signal(Interest::Event(id), e);
                }
                Commit::Done => (),
                Commit::Other => (),
            }
            if r.local && r.initial_sent && r.authorization == Authorization::Pending
                || !r.late() && r.required_reply().is_some()
                || r.phase == Phase::UpdateFailed && !r.late()
            {
                if p.response.is_none() {
                    p.response = committed_at
                }
                due(p.response, now, next);
            } else {
                p.response = None
            }
            if migration.is_some() {
                r.migration = migration
            }
            (
                !r.out.is_empty()
                    || r.phase == Phase::Closing
                        && r.updates.is_empty()
                        && !finish
                        && !p.input.started()
                    || r.updates
                        .front()
                        .is_some_and(|u| !matches!(u.decision, Decision::Application))
                    || r.late()
                        && r.authorization == Authorization::Accepted
                        && r.updates.is_empty()
                        && !finish
                    || matches!(r.publication, Publication::Preparing(_))
                        && r.ready_done()
                        && !p.input.started()
                        && s.resetting == 0,
                due(r.migration, now, next),
            )
        });
        if expired {
            return Ok(Action::Cancel(StreamCode::GOING_AWAY));
        }
        if more {
            cx.waker().wake_by_ref()
        }
    } else if due(p.write, now, next) {
        return Err(Code::CONTROL_MESSAGE_TIMEOUT.into());
    }
    if finished {
        let ms = h.shared.with(|s| s.cfg.drain_timeout);
        p.progress = WriteProgress::Finished {
            drain_until: h.after(ms),
        };
        // Run the normal decoder once more before retiring the half.
        // It knows which responses and updates can legally cross our FIN,
        // and enforces the same ordering for complete and fragmented frames.
        cx.waker().wake_by_ref();
    }
    Ok(Action::Keep)
}
