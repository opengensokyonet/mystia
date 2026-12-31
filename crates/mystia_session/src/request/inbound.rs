use super::*;
use Parameter as P;
pub(super) fn fields(m: &Message) -> (u64, &[Bytes], &[Parameter]) {
    match m {
        Message::Subscribe {
            request_id,
            namespace,
            parameters,
            ..
        }
        | Message::Publish {
            request_id,
            namespace,
            parameters,
            ..
        }
        | Message::Fetch {
            request_id,
            namespace,
            parameters,
            ..
        }
        | Message::TrackStatus {
            request_id,
            namespace,
            parameters,
            ..
        }
        | Message::PublishNamespace {
            request_id,
            namespace,
            parameters,
        }
        | Message::SubscribeNamespace {
            request_id,
            namespace,
            parameters,
        }
        | Message::SubscribeTracks {
            request_id,
            namespace,
            parameters,
        } => (*request_id, namespace, parameters),
        _ => unreachable!("checked first message"),
    }
}
fn validate(p: &[Parameter]) -> core::result::Result<Option<RequestCode>, CloseCause> {
    let mut reject = None;
    let mut seen = alloc::collections::BTreeSet::new();
    for v in p {
        match v {
            P::AuthorizationToken(b) => match Token::decode(b.clone())? {
                Token::Register { .. } => return Err(ProtocolError::TokenOverflow.into()),
                Token::Delete(alias) | Token::UseAlias(alias) => {
                    return Err(ProtocolError::UnknownTokenAlias { alias }.into());
                }
                Token::UseValue { kind, value } => {
                    if !seen.insert((kind, value)) {
                        reject = Some(RequestCode::MALFORMED_AUTH_TOKEN)
                    }
                }
            },
            // Our SETUP advertises zero ranges. Even clearing a filter
            // requires a nonzero allowance (section 3.3.2).
            P::SubgroupFilter(_)
            | P::ObjectIdFilter(_)
            | P::PriorityFilter(_)
            | P::ObjectPropertyFilter(_)
            | P::TrackPropertyFilter(_) => reject = Some(RequestCode::INVALID_FILTER),
            P::FillParameters(children) => {
                if let Some(code) = validate(children)? {
                    reject = Some(code)
                } else {
                    reject.get_or_insert(RequestCode::NOT_SUPPORTED);
                }
            }
            _ => (),
        }
    }
    Ok(reject)
}
impl<T: Transport, C: Clock, Z: Synchronization> State<T, C, Z> {
    pub(super) fn apply_update(&mut self, id: RequestId, p: &[Parameter], e: &mut Effects<T, Z>) {
        let r = self.records.get_mut(&id).unwrap();
        r.apply(p);
        if r.paused {
            self.wait.signal(Interest::Revoke(id), e);
        }
        self.refilter(id, e);
    }
    pub(super) fn check_id(&mut self, id: u64) -> core::result::Result<(), CloseCause> {
        if id % 2 == u64::from(self.cfg.role == Role::Server)
            || self.records.contains_key(&RequestId(id))
        {
            return Err(ProtocolError::InvalidRequestId { id: RequestId(id) }.into());
        }
        // In-order traffic occupies just one interval. Bound disjoint
        // islands caused by cross-stream reordering and cancelled requests.
        // Active IDs above are always checked independently of this history.
        let n = id / 2;
        let mut first = n;
        let mut last = n;
        if let Some((&start, &end)) = self.peer_ids.range(..=n).next_back() {
            if n <= end {
                return Err(ProtocolError::InvalidRequestId { id: RequestId(id) }.into());
            }
            if n - end == 1 {
                first = start
            }
        }
        if let Some(end) = self.peer_ids.remove(&(n + 1)) {
            last = end
        }
        self.peer_ids.insert(first, last);
        if self.peer_ids.len() > self.cfg.requests {
            return Err(ProtocolError::InvalidRequestId { id: RequestId(id) }.into());
        }
        Ok(())
    }
    pub(super) fn check_alias(
        &self,
        alias: TrackAlias,
        track: &Option<Track>,
    ) -> core::result::Result<(), ProtocolError> {
        if self
            .records
            .values()
            .any(|r| r.receiving() && r.alias == Some(alias) && &r.track != track)
        {
            return Err(ProtocolError::DuplicateTrackAlias { alias });
        }
        Ok(())
    }
    pub(super) fn validate_start(
        &mut self,
        m: &Message,
        e: &mut Effects<T, Z>,
    ) -> core::result::Result<Option<RequestCode>, CloseCause> {
        if !m.kind().starts_request() {
            return Err(ProtocolError::UnexpectedMessage.into());
        }
        let (id, _, p) = fields(m);
        self.check_id(id)?;
        let reject = validate(p)?;
        if let Message::Publish {
            alias,
            namespace,
            name,
            ..
        } = m
            && self.records.values().any(|r| {
                r.receiving()
                    && r.alias == Some(TrackAlias(*alias))
                    && r.track
                        .as_ref()
                        .is_some_and(|t| t.name != *name || t.namespace != *namespace)
            })
        {
            return Err(ProtocolError::DuplicateTrackAlias {
                alias: TrackAlias(*alias),
            }
            .into());
        }
        if let Message::Publish {
            namespace,
            name,
            properties: Err(_),
            ..
        } = m
        {
            self.malformed_track(
                &Some(Track {
                    namespace: namespace.clone(),
                    name: name.clone(),
                }),
                e,
            );
        }
        Ok(reject)
    }
    pub(super) fn incoming(
        &mut self,
        d: DecodedMessage,
        e: &mut Effects<T, Z>,
    ) -> core::result::Result<RequestId, CloseCause> {
        let m = d.message;
        let mut error = self.validate_start(&m, e)?;
        let (id, ns, parameters) = fields(&m);
        let id = RequestId(id);
        if d.request_error.is_some() {
            error = Some(RequestCode::INVALID_FILTER)
        }
        let mut r = Record::new(m.clone(), false, Generation(self.generation));
        self.generation = self.generation.checked_add(1).ok_or(Code::INTERNAL_ERROR)?;
        self.inherit(&mut r);
        if let Message::Publish { properties, .. } = &m {
            if properties.is_err() {
                r.phase = Phase::Cancel(StreamCode::MALFORMED_TRACK);
                self.records.insert(id, r);
                self.stop_data(id, StreamCode::MALFORMED_TRACK, e);
                return Ok(id);
            }
            if properties
                .as_ref()
                .is_ok_and(|p| p.mandatory_keys().next().is_some())
            {
                error = Some(RequestCode::UNSUPPORTED_EXTENSION)
            }
        }
        if !matches!(
            m,
            Message::Subscribe { .. } | Message::Publish { .. } | Message::PublishNamespace { .. }
        ) {
            error.get_or_insert(RequestCode::NOT_SUPPORTED);
        }
        if reserved(ns) {
            error = Some(RequestCode::DOES_NOT_EXIST)
        }
        if let Some(code) = error {
            r.reject(code, self.peer_limit)
                .map_err(|source| ProtocolError::ControlEncoding { source })?;
        }
        self.records.insert(id, r);
        if error.is_some() {
            self.stop_data(id, StreamCode::CANCELLED, e)
        } else if self.receive_largest(id, parameters, e) {
            self.incoming.push_back(id);
            self.wait.signal(Interest::Request, e);
        }
        Ok(id)
    }
    pub(super) fn process(
        &mut self,
        id: RequestId,
        d: DecodedMessage,
        late: Option<Drain<C::Instant>>,
        fin_sent: bool,
        e: &mut Effects<T, Z>,
    ) -> core::result::Result<(), CloseCause> {
        let m = d.message;
        let r = &self.records[&id];
        if r.late() {
            return Err(ProtocolError::UnexpectedMessage.into());
        }
        // A read can reenter cancel() from Pending or Live. Authorization
        // still distinguishes those phases for validating the consumed frame.
        let cancelled = matches!(r.phase, Phase::Cancel(_));
        let live = r.live() || cancelled && r.authorization == Authorization::Accepted;
        let pending =
            r.phase == Phase::Pending || cancelled && r.authorization == Authorization::Pending;
        let initial = r.authorization == Authorization::Pending && r.local && r.initial_sent;
        if let Message::RequestUpdate { request_id, .. } = &m {
            if !(live || r.draining())
                || !can_update(&r.initial, !r.local, !r.publisher && r.track.is_some())
            {
                return Err(ProtocolError::UnexpectedMessage.into());
            }
            self.check_id(*request_id)?
        }
        let r = &self.records[&id];
        if let Message::SubscribeOk { alias, .. } = &m
            && initial
            && !r.namespace()
            && !r.publisher
        {
            self.check_alias(TrackAlias(*alias), &r.track)?
        }
        let r = self.records.get_mut(&id).unwrap();
        let mut deliver = true;
        let mut accepted = None;
        match &m {
            Message::Goaway { uri, .. } => {
                if !r.local {
                    return Err(ProtocolError::InitiatorGoaway.into());
                }
                if !live || r.remote_goaway {
                    return Err(ProtocolError::UnexpectedMessage.into());
                }
                if !uri.is_empty() && self.cfg.role == Role::Server {
                    return Err(ProtocolError::ClientGoawayUri.into());
                }
                if cancelled {
                    return Ok(());
                }
                r.remote_goaway = true;
            }
            Message::SubscribeOk {
                alias, properties, ..
            } if initial && !r.namespace() && !r.publisher => {
                self.peer.tokens.response(id);
                let alias = TrackAlias(*alias);
                if let Phase::Cancel(code) = r.phase {
                    // The alias was unknown when cancel() detached this request.
                    self.detach(id, Some(alias), code, e);
                } else {
                    r.alias = Some(alias);
                }
                let Ok(p) = properties else {
                    let track = self.records[&id].track.clone();
                    self.malformed_track(&track, e);
                    return Ok(());
                };
                if cancelled {
                    return Ok(());
                }
                let r = self.records.get_mut(&id).unwrap();
                if p.mandatory_keys().next().is_none() {
                    r.dynamic = dynamic(p);
                    r.authorization = Authorization::Accepted;
                    r.sender.properties(p);
                    r.priority = data::priority(p);
                    r.phase = Phase::Live;
                } else {
                    r.phase = Phase::Cancel(StreamCode::MALFORMED_TRACK);
                    deliver = false
                }
            }
            Message::RequestOk {
                properties,
                parameters,
            } if initial && (r.namespace() || r.publisher) || !r.sent.is_empty() => {
                if !matches!(properties,Ok(p) if p.entries().is_empty()) {
                    return Err(ProtocolError::ResponseProperties.into());
                }
                if initial
                    && let Some(p) = parameters
                        .iter()
                        .find(|p| !matches!(p, Parameter::Expires(_)))
                {
                    return Err(WireError::InvalidParameter { id: p.id() }.into());
                }
                if cancelled {
                    self.peer
                        .tokens
                        .response(r.sent.front().map_or(id, |u| u.id));
                    return Ok(());
                }
                if !initial {
                    accepted = r.settle_reply(true, &mut self.peer.tokens, &mut e.parameters);
                } else {
                    self.peer.tokens.response(id);
                    r.authorization = Authorization::Accepted;
                    if !matches!(r.phase, Phase::Finishing) {
                        r.phase = Phase::Live
                    }
                }
            }
            Message::RequestError { code, .. } if initial || !r.sent.is_empty() => {
                if !valid_error(&r.initial, initial, *code, !r.publisher) {
                    return Err(ProtocolError::InvalidRejection { code: *code }.into());
                }
                if initial {
                    self.peer.tokens.response(id);
                    e.commands.extend(r.out.drain(..));
                } else {
                    r.settle_reply(false, &mut self.peer.tokens, &mut e.parameters);
                }
                if let Some(redirect) = m.redirect()? {
                    redirect.validate(r.initial.kind(), self.cfg.role == Role::Server)?
                }
                if cancelled {
                    return Ok(());
                }
                if !initial {
                    if !fin_sent
                        && !r.done_committed()
                        && !matches!(r.publication, Publication::Queued(_))
                    {
                        r.reject_updates(
                            RequestCode::NOT_SUPPORTED,
                            &mut self.peer.tokens,
                            &mut e.commands,
                        );
                        let mut keep = VecDeque::new();
                        for cmd in r.out.drain(..) {
                            if matches!(cmd.commit, Commit::Answer) {
                                keep.push_back(cmd);
                            } else {
                                e.commands.push(cmd);
                            }
                        }
                        r.out = keep;
                    }
                } else {
                    r.authorization = Authorization::Rejected;
                    r.phase = Phase::Closing
                }
            }
            Message::RequestUpdate {
                request_id,
                parameters,
            } => {
                if r.last_peer.is_some_and(|n| n.0 >= *request_id) {
                    return Err(ProtocolError::InvalidRequestId {
                        id: RequestId(*request_id),
                    }
                    .into());
                }
                for p in parameters {
                    r.check_update_parameter(p, !r.publisher && r.track.is_some())
                        .map_err(|source| ProtocolError::UpdateParameter { id: p.id(), source })?;
                }
                let reject =
                    validate(parameters)?.or(d.request_error.map(|_| RequestCode::INVALID_FILTER));
                if !cancelled {
                    r.last_peer = Some(RequestId(*request_id));
                }
                if fin_sent || r.done_committed() {
                    // This update crossed a committed DONE or FIN. Validate its
                    // direction, ID and parameters without appending a reply.
                    return Ok(());
                }
                if r.updates.len() >= self.cfg.updates {
                    return Err(ProtocolError::TooManyUpdates.into());
                }
                if cancelled {
                    return Ok(());
                }
                let reject = reject.or_else(|| r.draining().then_some(RequestCode::NOT_SUPPORTED));
                let Some(charge) = r.reserve_update(parameters, d.body.len(), self.cfg.event_bytes)
                else {
                    r.phase = Phase::Cancel(StreamCode::EXCESSIVE_LOAD);
                    self.stop_data(id, StreamCode::EXCESSIVE_LOAD, e);
                    return Ok(());
                };
                deliver = reject.is_none();
                r.updates.push_back(Update {
                    charge,
                    id: RequestId(*request_id),
                    body: d.body.len(),
                    parameters: parameters.clone(),
                    decision: reject.map_or(Decision::Application, Decision::Automatic),
                });
            }
            Message::PublishStateNotify { parameters } if !r.namespace() => {
                if r.publisher {
                    return Err(ProtocolError::SubscriberNotification.into());
                }
                if !live {
                    return Err(ProtocolError::UnexpectedMessage.into());
                }
                if !r.notify_allowed(Notification::Receive, Proposer::Subscriber, parameters) {
                    return Err(ProtocolError::InvalidNotification.into());
                }
                if cancelled {
                    return Ok(());
                }
            }
            Message::PublishDone { status, .. }
                if r.track.is_some()
                    && !r.late()
                    && !r.publisher
                    && (live || r.phase == Phase::UpdateFailed || !r.local && pending) =>
            {
                if r.phase == Phase::UpdateFailed && *status != PublishDoneCode::UPDATE_FAILED {
                    return Err(ProtocolError::UpdateStatus.into());
                }
                if cancelled {
                    return Ok(());
                }
                r.withdraw_queued(&mut self.peer.tokens, &mut e.commands);
                r.publication = Publication::Received(late.ok_or(Code::INTERNAL_ERROR)?);
            }
            _ => return Err(ProtocolError::UnexpectedMessage.into()),
        }
        if let Some(p) = accepted {
            self.apply_update(id, &p, e);
            e.parameters.push(p);
        }
        if deliver
            && let Message::SubscribeOk { parameters, .. }
            | Message::RequestOk { parameters, .. }
            | Message::PublishStateNotify { parameters } = &m
            && !self.receive_largest(id, parameters, e)
        {
            return Ok(());
        }
        let r = self.records.get_mut(&id).unwrap();
        if deliver {
            if !r.inbox.with(|q| q.push(m, d.body.len(), &self.cfg)) {
                r.phase = Phase::Cancel(StreamCode::EXCESSIVE_LOAD)
            }
            self.wait.signal(Interest::Event(id), e)
        }
        if matches!(
            r.phase,
            Phase::Closing | Phase::Finishing | Phase::Cancel(_) | Phase::UpdateFailed
        ) {
            self.stop_data(id, StreamCode::CANCELLED, e)
        }
        Ok(())
    }
    pub(crate) fn remove(
        &mut self,
        id: RequestId,
        cancel: Option<StreamCode>,
        e: &mut Effects<T, Z>,
    ) {
        if let Some(r) = self.records.remove(&id) {
            self.peer.tokens.retire_stream(id);
            self.incoming.retain(|i| *i != id);
            if let Some(code) = cancel
                && !r.retained()
            {
                // One fixed-size cancellation entry is reserved per request.
                r.inbox
                    .with(|q| q.queue.push_back((Event::Cancelled(code), 0)))
            }
            self.wait.signal(Interest::Event(id), e);
            if !(r.publisher && cancel.is_none() && r.phase == Phase::Finishing) {
                self.detach(
                    id,
                    r.alias.filter(|_| !r.publisher),
                    cancel.unwrap_or(StreamCode::CANCELLED),
                    e,
                );
            }
            self.retired.push(r);
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> SessionHandle<T, C, Z> {
    pub(crate) fn expire(&self, next: &mut Option<C::Instant>) -> core::result::Result<(), Code> {
        let now = self.clock.now();
        self.change(|s, e| {
            if driver::due(s.migration, now, next) && s.records.values().any(|r| !r.late()) {
                return Err(Code::GOAWAY_TIMEOUT);
            }
            let late: Vec<_> =
                s.records
                    .iter()
                    .filter_map(|(&id, r)| match r.publication {
                        Publication::Received(Drain { hard: at, .. })
                        | Publication::Retained(at) => driver::due(at, now, next).then_some(id),
                        _ => None,
                    })
                    .collect();
            for id in late {
                s.remove(id, None, e);
                s.kick(e)
            }
            Ok(())
        })
    }
}
