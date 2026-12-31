use super::*;
type OpenResult<T, C, Z, L> =
    Result<Request<T, C, Z>, OpenRequestError<SharedTransportError<T>, L>>;
/// A single request stream. Dropping a live request cancels it.
#[must_use = "dropping a live request cancels it"]
pub struct Request<T: Transport, C: Clock, Z: Synchronization> {
    pub(crate) h: SessionHandle<T, C, Z>,
    pub(crate) id: RequestId,
    pub(crate) generation: Generation,
    pub(super) initial: Message,
    inbox: Shared<Z, Inbox>,
}
impl<T: Transport, C: Clock, Z: Synchronization> Request<T, C, Z> {
    fn from_record(h: SessionHandle<T, C, Z>, id: RequestId, r: &Record<C::Instant, Z>) -> Self {
        Self {
            h,
            id,
            generation: r.generation,
            initial: r.initial.clone(),
            inbox: r.inbox.clone(),
        }
    }
    /// Initial request and its authorization parameters.
    pub fn initial(&self) -> &Message {
        &self.initial
    }
    /// Original request identifier.
    pub fn id(&self) -> RequestId {
        self.id
    }
    /// Current track alias if assigned.
    pub fn alias(&self) -> Option<TrackAlias> {
        self.h.shared.with(|s| {
            s.records
                .get(&self.id)
                .filter(|r| r.generation == self.generation)?
                .alias
        })
    }
    /// Next event, or None after all terminal events were consumed.
    pub async fn next(&mut self) -> Result<Option<Event>, WaitError> {
        self.h
            .wait_for(Interest::Event(self.id), |s| {
                let current = s
                    .records
                    .get(&self.id)
                    .filter(|r| r.generation == self.generation);
                let event =
                    self.inbox.with(|q| {
                        // Queue in wire order, but expose a new update for decision
                        // only once the preceding response has been written.
                        if let Some(head) = current.and_then(|r| r.updates.front())
                            && let Some((
                                Event::Message(Message::RequestUpdate { request_id, .. }),
                                _,
                            )) = q.queue.front()
                            && *request_id > head.id.0
                        {
                            return None;
                        }
                        q.pop()
                    });
                if let Some(event) = event {
                    return Some(Some(event));
                }
                current.is_none_or(Record::retained).then_some(None)
            })
            .await
    }
    /// Accept an initial request or the oldest pending update with empty parameters.
    pub fn accept(&self) -> Result<(), ResponseError> {
        self.respond(vec![], empty())
    }
    /// Respond with SUBSCRIBE_OK or REQUEST_OK, allocating any new alias atomically.
    pub fn respond(
        &self,
        parameters: Vec<Parameter>,
        properties: PropertyIndex,
    ) -> Result<(), ResponseError> {
        let mut parameters = parameters;
        self.h.change(|s, e| {
            s.open()
                .map_err(|source| ResponseError::Admission { source })?;
            if let Some(r) = s.records.get(&self.id)
                && r.generation == self.generation
                && !r.local
                && r.phase == Phase::Pending
                && let Some(a) = r.alias
                && let Err(source) = s.check_alias(a, &r.track)
            {
                s.fail(source.clone(), e);
                return Err(ResponseError::Protocol { source });
            }
            let r = s
                .records
                .get_mut(&self.id)
                .filter(|r| r.generation == self.generation)
                .ok_or(ResponseError::RequestEnded {
                    source: RequestEndedError,
                })?;
            let update = r.phase == Phase::Live
                && matches!(
                    r.updates.front(),
                    Some(Update {
                        decision: Decision::Application,
                        ..
                    })
                );
            if !update && (r.local || r.phase != Phase::Pending) {
                return Err(ResponseError::NoResponseDue {
                    source: NoResponseDueError,
                });
            }
            if r.out.len() >= s.cfg.events {
                return Err(ResponseError::CommandLimit {
                    source: CommandLimitError,
                });
            }
            if !update && r.publisher {
                let alias = s
                    .alias
                    .ok_or(ResponseError::Exhausted {
                        source: ExhaustedError,
                    })?
                    .0;
                r.include_largest(&mut parameters)
                    .map_err(|source| ResponseError::StaleLargest { source })?;
                let msg = Message::SubscribeOk {
                    alias,
                    parameters: parameters.clone(),
                    properties: Ok(properties.clone()),
                };
                r.out.push_back(
                    Command::new(&msg, s.peer_limit)
                        .map_err(|source| ResponseError::Wire { source })?,
                );
                r.announced(&parameters);
                r.filter.update(inbound::fields(&r.initial).2, r.largest);
                r.alias = Some(TrackAlias(alias));
                s.alias = alias.checked_add(1).map(TrackAlias);
                r.sender.properties(&properties);
                r.priority = data::priority(&properties);
                r.dynamic = dynamic(&properties);
            } else {
                if !properties.entries().is_empty() {
                    return Err(ResponseError::Properties);
                }
                if !update
                    && let Some(p) = parameters
                        .iter()
                        .find(|p| !matches!(p, Parameter::Expires(_)))
                {
                    return Err(ResponseError::Parameter { id: p.id() });
                }
                if update && !r.namespace() {
                    r.include_largest(&mut parameters)
                        .map_err(|source| ResponseError::StaleLargest { source })?;
                }
                let mut cmd = Command::new(
                    &Message::RequestOk {
                        parameters: parameters.clone(),
                        properties: Ok(properties.clone()),
                    },
                    s.peer_limit,
                )
                .map_err(|source| ResponseError::Wire { source })?;
                if update {
                    cmd.commit = Commit::Answer;
                    let p = r.updates[0].parameters.clone();
                    r.announced(&parameters);
                    r.updates[0].decision = Decision::Writing;
                    r.out.push_back(cmd);
                    let largest = r.largest;
                    s.apply_update(self.id, &p, e);
                    if let Some(at) = largest {
                        s.announce(self.id, at);
                    }
                    s.kick(e);
                    return Ok(());
                }
                r.out.push_back(cmd);
            }
            r.authorization = Authorization::Accepted;
            r.phase = Phase::Live;
            if let Some(at) = r.largest {
                s.announce(self.id, at);
            }
            s.kick(e);
            Ok(())
        })
    }
    /// Reject an initial request or the oldest pending update.
    pub fn reject(&self, code: RequestCode) -> Result<(), RejectError> {
        self.h.change(|s, e| {
            s.open()
                .map_err(|source| RejectError::Admission { source })?;
            let r = s
                .records
                .get_mut(&self.id)
                .filter(|r| r.generation == self.generation)
                .ok_or(RejectError::RequestEnded {
                    source: RequestEndedError,
                })?;
            let initial = r.phase == Phase::Pending && !r.local;
            if !(initial
                || r.phase == Phase::Live
                    && matches!(
                        r.updates.front(),
                        Some(Update {
                            decision: Decision::Application,
                            ..
                        })
                    ))
            {
                return Err(RejectError::NoResponseDue {
                    source: NoResponseDueError,
                });
            }
            if !valid_error(&r.initial, initial, code, r.publisher) {
                return Err(RejectError::InvalidRejection { code });
            }
            if initial {
                r.reject(code, s.peer_limit)
                    .map_err(|source| RejectError::Wire { source })?
            } else {
                r.reject_updates(code, &mut s.peer.tokens, &mut e.commands);
            }
            s.stop_data(self.id, StreamCode::CANCELLED, e);
            s.kick(e);
            Ok(())
        })
    }
    /// Reject an unwanted publication and stop all unshared early data.
    pub fn uninterested(&self) -> Result<(), RejectError> {
        if !matches!(
            self.initial,
            Message::Publish { .. } | Message::PublishNamespace { .. }
        ) {
            return Err(RejectError::NoResponseDue {
                source: NoResponseDueError,
            });
        }
        if !self.h.shared.with(|s| {
            s.records.get(&self.id).is_some_and(|r| {
                r.generation == self.generation && !r.local && r.phase == Phase::Pending
            })
        }) {
            return Err(RejectError::NoResponseDue {
                source: NoResponseDueError,
            });
        }
        self.reject(RequestCode::UNINTERESTED)
    }
    /// Queue an update with a fresh session request ID.
    pub fn update(&self, parameters: Vec<Parameter>) -> Result<RequestId, UpdateError> {
        self.h.change(|s, e| {
            s.open()
                .map_err(|source| UpdateError::Admission { source })?;
            let r = s
                .records
                .get_mut(&self.id)
                .filter(|r| r.generation == self.generation)
                .ok_or(UpdateError::RequestEnded {
                    source: RequestEndedError,
                })?;
            if !r.live() || r.peer_fin || !can_update(&r.initial, r.local, r.publisher) {
                return Err(UpdateError::UpdateDirection);
            }
            for p in &parameters {
                r.check_update_parameter(p, r.publisher)
                    .map_err(|source| UpdateError::Rule { source })?;
            }
            if r.out.len() >= s.cfg.events {
                return Err(UpdateError::CommandLimit {
                    source: CommandLimitError,
                });
            }
            let max = if s.peer_updates == 0 {
                s.cfg.events as u64
            } else {
                s.peer_updates.min(s.cfg.events as u64)
            };
            if (r.unsent + r.sent.len()) as u64 >= max {
                return Err(UpdateError::UpdateLimit { limit: max });
            }
            let (tokens, ranges) = s
                .peer
                .check(
                    &parameters,
                    r.ranges,
                    self.id,
                    s.next.ok_or(UpdateError::Exhausted {
                        source: ExhaustedError,
                    })?,
                )
                .map_err(|source| UpdateError::Parameters { source })?;
            let request_id = s.next.ok_or(UpdateError::Exhausted {
                source: ExhaustedError,
            })?;
            let m = Message::RequestUpdate {
                request_id: request_id.0,
                parameters: parameters.clone(),
            };
            let mut cmd =
                Command::new(&m, s.peer_limit).map_err(|source| UpdateError::Wire { source })?;
            cmd.commit = Commit::Update(request_id, parameters.clone());
            r.out.push_back(cmd);
            r.unsent += 1;
            r.ranges = ranges;
            s.peer.tokens = tokens;
            s.next = request_id.0.checked_add(2).map(RequestId);
            s.kick(e);
            Ok(request_id)
        })
    }
    /// Send a publisher state change without consuming update credit.
    pub fn notify(
        &self,
        parameters: Vec<Parameter>,
    ) -> Result<(), NotificationError<StaleLargestError>> {
        self.queue(Message::PublishStateNotify { parameters }, |r, p| {
            r.include_largest(p)
        })
    }
    /// Initiate migration on a request received from the peer.
    pub fn send_goaway(&self, uri: Bytes, timeout: u64) -> Result<(), NotificationError<!>> {
        self.queue(Message::Goaway { uri, timeout }, |_, _| Ok(()))
    }
    fn queue<L>(
        &self,
        mut m: Message,
        check: impl FnOnce(&Record<C::Instant, Z>, &mut Vec<Parameter>) -> Result<(), L>,
    ) -> Result<(), NotificationError<L>> {
        self.h.change(|s, e| {
            s.open()
                .map_err(|source| NotificationError::Admission { source })?;
            let r = s
                .records
                .get_mut(&self.id)
                .filter(|r| r.generation == self.generation)
                .ok_or(NotificationError::RequestEnded {
                    source: RequestEndedError,
                })?;
            if !r.live() {
                return Err(NotificationError::PublicationEnded {
                    source: PublicationEndedError,
                });
            }
            if r.out.len() >= s.cfg.events {
                return Err(NotificationError::CommandLimit {
                    source: CommandLimitError,
                });
            }
            if let Message::PublishStateNotify { parameters } = &mut m {
                check(r, parameters)
                    .map_err(|source| NotificationError::StaleLargest { source })?;
            }
            let cmd = Command::new(&m, s.peer_limit)
                .map_err(|source| NotificationError::Wire { source })?;
            match &m {
                Message::Goaway { uri, .. }
                    if !r.local
                        && !r.migrated
                        && (s.cfg.role == Role::Server || uri.is_empty()) =>
                {
                    r.migrated = true
                }
                Message::PublishStateNotify { parameters } if r.publisher => {
                    if !r.notify_allowed(Notification::Send, Proposer::Publisher, parameters) {
                        return Err(NotificationError::NotificationDenied);
                    }
                }
                _ => return Err(NotificationError::NotificationDenied),
            }
            r.out.push_back(cmd);
            if let Message::PublishStateNotify { parameters } = &m {
                r.announced(parameters);
                if let Some(at) = r.largest {
                    s.announce(self.id, at);
                }
            }
            s.kick(e);
            Ok(())
        })
    }
    /// Close outstanding data streams, discard queued datagrams and unwritten
    /// updates, and send PUBLISH_DONE after required replies.
    pub fn publish_done(&self, status: PublishDoneCode) -> Result<(), PublishDoneError> {
        self.h.change(|s, e| {
            s.open()
                .map_err(|source| PublishDoneError::Admission { source })?;
            let r = s
                .records
                .get_mut(&self.id)
                .filter(|r| r.generation == self.generation)
                .ok_or(PublishDoneError::RequestEnded {
                    source: RequestEndedError,
                })?;
            if !r.publisher
                || !(r.live() || r.local && r.phase == Phase::Pending)
                || !r.updates.is_empty()
            {
                return Err(PublishDoneError::PublicationEnded {
                    source: PublicationEndedError,
                });
            }
            r.withdraw_queued(&mut s.peer.tokens, &mut e.commands);
            r.prepare(status);
            s.stop_data(self.id, StreamCode::CANCELLED, e);
            s.kick(e);
            Ok(())
        })
    }
    /// Abruptly terminate remaining directions.
    pub fn cancel(&self) {
        self.h.change(|s, e| {
            if let Some(r) = s.records.get_mut(&self.id)
                && r.generation == self.generation
                && (!r.late() || r.authorization == Authorization::Pending)
                && matches!(r.phase, Phase::Pending | Phase::Live)
            {
                // Only queued commands are known to have zero progress.
                // A command borrowed by the driver is settled after its poll.
                for cmd in &r.out {
                    match cmd.commit {
                        Commit::Initial => s.peer.tokens.withdraw(self.id),
                        Commit::Update(n, _) => s.peer.tokens.withdraw(n),
                        _ => (),
                    }
                }
                r.phase = Phase::Cancel(StreamCode::CANCELLED);
                s.stop_data(self.id, StreamCode::CANCELLED, e);
                s.kick(e)
            }
        })
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for Request<T, C, Z> {
    fn drop(&mut self) {
        self.cancel()
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    /// Initiate a subscription.
    pub async fn subscribe(
        &self,
        track: Track,
        parameters: Vec<Parameter>,
    ) -> OpenResult<T, C, Z, !> {
        self.initiate(
            false,
            |request_id, _| Message::Subscribe {
                request_id,
                namespace: track.namespace,
                name: track.name,
                parameters,
            },
            |_, _| Ok(()),
        )
        .await
    }
    /// Offer a publication. Early objects are permitted unless paused.
    pub async fn publish(
        &self,
        track: Track,
        parameters: Vec<Parameter>,
        properties: PropertyIndex,
    ) -> OpenResult<T, C, Z, StaleLargestError> {
        self.initiate(
            true,
            |request_id, alias| Message::Publish {
                request_id,
                namespace: track.namespace,
                name: track.name,
                parameters,
                alias,
                properties: Ok(properties),
            },
            |r, p| r.include_largest(p),
        )
        .await
    }
    /// Advertise a namespace prefix independently of earlier offers.
    pub async fn publish_namespace(
        &self,
        namespace: Vec<Bytes>,
        parameters: Vec<Parameter>,
    ) -> OpenResult<T, C, Z, !> {
        self.initiate(
            false,
            |request_id, _| Message::PublishNamespace {
                request_id,
                namespace,
                parameters,
            },
            |_, _| Ok(()),
        )
        .await
    }
    async fn initiate<L>(
        &self,
        publish: bool,
        make: impl FnOnce(u64, u64) -> Message,
        check: impl Fn(&Record<C::Instant, Z>, &mut Vec<Parameter>) -> Result<(), L>,
    ) -> OpenResult<T, C, Z, L> {
        // Reject locally invalid messages before consuming any transport
        // credit. Rebind both identifiers after a possibly pending open.
        let (id, alias, limit) = self.shared.with(|s| {
            s.open()
                .map_err(|source| OpenRequestError::Admission { source })?;
            if s.goaway.is_some() {
                return Err(OpenRequestError::PeerMigrating);
            }
            if s.records.values().filter(|r| r.local).count() >= s.cfg.requests {
                return Err(OpenRequestError::RequestLimit);
            }
            Ok::<_, OpenRequestError<SharedTransportError<T>, L>>((
                s.next.ok_or(OpenRequestError::Exhausted {
                    source: ExhaustedError,
                })?,
                s.alias.map(|v| v.0),
                s.peer_limit,
            ))
        })?;
        let mut m = make(
            id.0,
            if publish {
                alias.ok_or(OpenRequestError::Exhausted {
                    source: ExhaustedError,
                })?
            } else {
                0
            },
        );
        if reserved(inbound::fields(&m).1) {
            return Err(OpenRequestError::ReservedNamespace);
        }
        if publish {
            let mut preview = Record::<C::Instant, Z>::new(m.clone(), true, Generation(0));
            self.shared.with(|s| s.inherit(&mut preview));
            let mut checked = m.clone();
            if let Message::Publish { parameters, .. } = &mut checked {
                check(&preview, parameters)
                    .map_err(|source| OpenRequestError::StaleLargest { source })?;
            }
            checked
                .frame(limit)
                .map_err(|source| OpenRequestError::Wire { source })?;
        } else {
            m.frame(limit)
                .map_err(|source| OpenRequestError::Wire { source })?;
        }
        self.shared
            .with(|s| s.peer.check(inbound::fields(&m).2, [0; 5], id, id))
            .map_err(|source| OpenRequestError::Parameters { source })?;
        let mut stream = Some({
            let mut opening = pin!(self.io.open_bidirectional());
            let mut revoke =
                pin!(self.wait_for(Interest::Opening, |s| s.goaway.as_ref().map(|_| ())));
            poll_fn(|cx| {
                if let Poll::Ready(v) = revoke.as_mut().poll(cx) {
                    v.map_err(|source| OpenRequestError::Wait { source })?;
                    return Poll::Ready(Err(OpenRequestError::PeerMigrating));
                }
                opening
                    .as_mut()
                    .poll(cx)
                    .map_err(|source| OpenRequestError::OpenFailed {
                        source: self.bind(TransportError::Open(source)),
                    })
            })
            .await?
        });
        let mut h = Some(self.clone());
        let result = self.change(|s, e| {
            s.open()
                .map_err(|source| OpenRequestError::Admission { source })?;
            if s.goaway.is_some() {
                return Err(OpenRequestError::PeerMigrating);
            }
            if s.records.values().filter(|r| r.local).count() >= s.cfg.requests {
                return Err(OpenRequestError::RequestLimit);
            }
            let id = s.next.ok_or(OpenRequestError::Exhausted {
                source: ExhaustedError,
            })?;
            let alias = if publish {
                s.alias
                    .ok_or(OpenRequestError::Exhausted {
                        source: ExhaustedError,
                    })?
                    .0
            } else {
                0
            };
            match &mut m {
                Message::Subscribe { request_id, .. }
                | Message::PublishNamespace { request_id, .. } => *request_id = id.0,
                Message::Publish {
                    request_id,
                    alias: a,
                    ..
                } => {
                    *request_id = id.0;
                    *a = alias
                }
                _ => unreachable!("only initiating messages are constructed here"),
            }
            let (tokens, ranges) = s
                .peer
                .check(inbound::fields(&m).2, [0; 5], id, id)
                .map_err(|source| OpenRequestError::Parameters { source })?;
            let mut r = Record::new(m.clone(), true, Generation(s.generation));
            let explicit_largest = r.largest;
            s.inherit(&mut r);
            if let Message::Publish { parameters, .. } = &mut m {
                check(&r, parameters)
                    .map_err(|source| OpenRequestError::StaleLargest { source })?;
            }
            let mut cmd = Command::new(&m, s.peer_limit)
                .map_err(|source| OpenRequestError::Wire { source })?;
            cmd.commit = Commit::Initial;
            s.generation = s
                .generation
                .checked_add(1)
                .ok_or(OpenRequestError::Exhausted {
                    source: ExhaustedError,
                })?;
            r.initial = m.clone();
            r.ranges = ranges;
            s.peer.tokens = tokens;

            r.out.push_back(cmd);
            let req = Request::from_record(h.take().expect("single request construction"), id, &r);
            s.records.insert(id, r);
            s.next = id.0.checked_add(2).map(RequestId);
            if publish {
                if let Some(at) = explicit_largest {
                    s.announce(id, at);
                }
                s.alias = alias.checked_add(1).map(TrackAlias)
            }
            s.opened.push_back((
                id,
                stream
                    .take()
                    .expect("single transfer of newly opened stream"),
            ));
            s.kick(e);
            Ok(req)
        });
        if let Some(mut orphan) = stream
            && self.shared.with(|s| s.open().is_ok())
        {
            let code = signal(StreamCode::CANCELLED);
            let reset = orphan.send.reset(code);
            let stop = orphan.receive.stop_sending(code);
            self.reset_result(reset);
            self.stop_result(stop);
        }
        result
    }
    /// Pull one new inbound request for authorization outside the session.
    pub async fn accept_request(&self) -> Result<Request<T, C, Z>, WaitError> {
        let (id, generation, initial, inbox) = self
            .wait_for(Interest::Request, |s| {
                let id = s.incoming.pop_front()?;
                let r = &s.records[&id];
                Some((id, r.generation, r.initial.clone(), r.inbox.clone()))
            })
            .await?;
        Ok(Request {
            h: self.clone(),
            id,
            generation,
            initial,
            inbox,
        })
    }
    /// Number of accepted, still live peer announcements for this exact prefix.
    pub fn announcements(&self, prefix: &[Bytes]) -> usize {
        self.shared.with(|s| {
            s.records.values().filter(|r| {
                !r.local && r.live()
                    && matches!(&r.initial, Message::PublishNamespace { namespace, .. } if namespace == prefix)
            }).count()
        })
    }
}
