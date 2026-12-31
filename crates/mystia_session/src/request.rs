use super::*;
mod inbound;
const UNSUPPORTED_PROPERTY: u64 = 2;
const LARGEST_OBJECT: u64 = 0x09;
mod policy;
pub(super) use policy::Negotiated;
use policy::*;
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Generation(u64);
#[derive(Clone, Copy, PartialEq, Eq)]
enum Authorization {
    Pending,
    Accepted,
    Rejected,
}
struct Drain<I> {
    // Both start at receipt. The hard cap also covers incomplete obligations.
    hard: Option<I>,
    retained: Option<I>,
}
enum Publication<I> {
    Open,
    Preparing(PublishDoneCode),
    Queued(PublishDoneCode),
    Prefix,
    Sent,
    Received(Drain<I>),
    Retained(Option<I>),
}
enum Decision {
    Application,
    Automatic(RequestCode),
    Writing,
}
fn coalescible(p: &[Parameter]) -> bool {
    !p.iter().any(|v| matches!(v, Parameter::FillParameters(_)))
}
// A reply proves receipt of one more message in wire order. After
// failure the peer may also have coalesced a prefix of the remaining
// messages. That upper bound controls termination, never token confirmation.
enum Replies {
    Ordered,
    Failed { covered: usize },
}
impl Replies {
    fn covered(&self) -> usize {
        match self {
            Self::Ordered => 0,
            Self::Failed { covered } => *covered,
        }
    }
}
struct Sent<I> {
    id: RequestId,
    parameters: Vec<Parameter>,
    deadline: Option<I>,
}
struct Update {
    id: RequestId,
    body: usize,
    charge: usize,
    parameters: Vec<Parameter>,
    decision: Decision,
}
enum Commit {
    Other,
    Initial,
    Update(RequestId, Vec<Parameter>),
    Answer,
    Done,
}
#[derive(Clone, Copy)]
pub(super) enum StreamCount {
    Exact(u64),
    Unknown,
}
impl StreamCount {
    pub fn opened(&mut self) {
        *self = match *self {
            Self::Exact(n) if n < u64::MAX - 1 => Self::Exact(n + 1),
            _ => Self::Unknown,
        }
    }
}
mod streams;
pub(super) use streams::{Namespaces, Requests};

/// Complete track name, scoped by an ordered namespace tuple.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Track {
    /// Namespace tuple.
    pub namespace: Vec<Bytes>,
    /// Nonempty final name.
    pub name: Bytes,
}
/// Ordered notification on a single request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A response, update, state notification, migration or publish completion.
    Message(Message),
    /// Abrupt request cancellation, including peer STOP_SENDING.
    Cancelled(StreamCode),
}
#[derive(Default)]
struct Inbox {
    queue: VecDeque<(Event, usize)>,
    used: usize,
    pending: usize,
}
impl Inbox {
    fn answered(&mut self, u: Update) {
        self.pending -= u.charge;
        // An application may answer before consuming the event.
        if let Some((_, charge)) = self.queue.iter_mut().find(|(event, _)| {
            matches!(event,
            Event::Message(Message::RequestUpdate { request_id, .. }) if *request_id == u.id.0)
        }) {
            *charge += u.body;
            self.used += u.body;
        }
    }
    fn pop(&mut self) -> Option<Event> {
        let (event, charge) = self.queue.pop_front()?;
        self.used -= charge;
        Some(event)
    }
    fn push(&mut self, m: Message, body: usize, cfg: &Config) -> bool {
        if self.queue.len() >= cfg.events {
            return false;
        }
        let Some(charge) = event_charge(&m, body) else {
            return false;
        };
        let Some(total) = self.used.checked_add(charge).filter(|n| {
            n.checked_add(self.pending)
                .is_some_and(|total| total <= cfg.event_bytes)
        }) else {
            return false;
        };
        self.used = total;
        self.queue.push_back((Event::Message(m), charge));
        true
    }
}
fn params(p: &[Parameter]) -> Option<usize> {
    let mut total = core::mem::size_of_val(p);
    for v in p {
        if let Parameter::FillParameters(nested) = v {
            total = total.checked_add(params(nested)?)?
        }
    }
    Some(total)
}
fn event_charge(m: &Message, body: usize) -> Option<usize> {
    // The pending decision owns the shared backing bytes until answered.
    let body = if matches!(m, Message::RequestUpdate { .. }) {
        0
    } else {
        body
    };
    let base = body.checked_add(core::mem::size_of::<(Event, usize)>())?;
    match m {
        Message::SubscribeOk {
            parameters,
            properties: Ok(p),
            ..
        }
        | Message::RequestOk {
            parameters,
            properties: Ok(p),
        } => base
            .checked_add(params(parameters)?)?
            .checked_add(p.index_bytes()?),
        Message::RequestUpdate { parameters, .. } => base.checked_add(params(parameters)?),
        Message::PublishStateNotify { parameters } => base.checked_add(params(parameters)?),
        Message::RequestError { details, .. } => {
            base.checked_add(core::mem::size_of_val(details.as_slice()))
        }
        _ => Some(base),
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Pending,
    Live,
    UpdateFailed,
    Closing,
    Finishing,
    Cancel(StreamCode),
}
pub(super) struct Record<I, Z: Synchronization> {
    pub initial: Message,
    pub phase: Phase,
    pub local: bool,
    pub publisher: bool,
    pub track: Option<Track>,
    pub alias: Option<TrackAlias>,
    pub priority: u8,
    pub sender: data::Limits,
    pub receiver: data::Limits,
    pub paused: bool,
    pub streams: StreamCount,
    pub completed: VecDeque<(u64, u64)>,
    pub generation: Generation,
    authorization: Authorization,
    publication: Publication<I>,
    last_peer: Option<RequestId>,
    initial_sent: bool,
    peer_fin: bool,
    ranges: [u64; 5],
    dynamic: bool,
    filter: Bounds,
    pub in_flight: usize,
    pub largest: Option<mystia_wire::params::Location>,
    inbox: Shared<Z, Inbox>,
    out: VecDeque<Command>,
    updates: VecDeque<Update>,
    sent: VecDeque<Sent<I>>,
    // Queued or partially written updates. Fully written obligations live in sent.
    unsent: usize,
    replies: Replies,
    migrated: bool,
    remote_goaway: bool,
    migration: Option<I>,
}
pub(super) struct Command {
    bytes: Bytes,
    commit: Commit,
    timeout: Option<u64>,
}
impl Command {
    fn new(m: &Message, limit: u64) -> Result<Self, WireError> {
        Ok(Self {
            bytes: frame(m, limit)?,
            commit: Commit::Other,
            timeout: match m {
                Message::Goaway { timeout, .. } => Some(*timeout),
                _ => None,
            },
        })
    }
}
fn empty() -> PropertyIndex {
    PropertyIndex::new::<CoreProperties>(vec![], Scope::Track).expect("empty property list")
}
fn failure(code: RequestCode) -> Message {
    Message::RequestError {
        code,
        retry: 0,
        reason: Bytes::new(),
        details: vec![],
    }
}
fn reserved(ns: &[Bytes]) -> bool {
    ns.first()
        .is_some_and(|x| matches!(x.as_ref(), b"." | b".session"))
}
impl<I, Z: Synchronization> Record<I, Z> {
    fn new(m: Message, local: bool, generation: Generation) -> Self {
        let mut alias = None;
        let mut sender = data::Limits::default();
        let mut priority = 128;
        let mut receiver = data::Limits::default();
        let mut paused = false;
        let mut largest = None;
        let track = match &m {
            Message::Subscribe {
                namespace,
                name,
                parameters,
                ..
            }
            | Message::Publish {
                namespace,
                name,
                parameters,
                ..
            } => {
                if let Message::Publish {
                    alias: a,
                    properties,
                    ..
                } = &m
                {
                    alias = Some(TrackAlias(*a));
                    if let Ok(p) = properties {
                        sender.properties(p);
                        priority = data::priority(p)
                    }
                }
                largest = parameters.iter().find_map(|v| {
                    if let Parameter::LargestObject(at) = v {
                        Some(*at)
                    } else {
                        None
                    }
                });
                receiver.update(parameters, &mut paused);
                Some(Track {
                    namespace: namespace.clone(),
                    name: name.clone(),
                })
            }
            _ => None,
        };
        let publisher = matches!(m, Message::Publish { .. }) == local && track.is_some();
        Self {
            initial: m.clone(),
            phase: Phase::Pending,
            local,
            publisher,
            track,
            alias,
            priority,
            sender,
            receiver,
            paused,
            streams: StreamCount::Exact(0),
            completed: Default::default(),
            generation,
            authorization: Authorization::Pending,
            publication: Publication::Open,
            initial_sent: false,
            peer_fin: false,
            ranges: [0; 5],
            last_peer: (!local).then(|| RequestId(inbound::fields(&m).0)),
            dynamic: matches!(&m,Message::Publish{properties:Ok(p),..} if dynamic(p)),
            filter: Bounds::default(),
            in_flight: 0,
            largest,
            inbox: Z::share(Inbox::default()),
            out: VecDeque::new(),
            updates: VecDeque::new(),
            sent: VecDeque::new(),
            unsent: 0,
            replies: Replies::Ordered,
            migrated: false,
            remote_goaway: false,
            migration: None,
        }
    }
    pub fn publishing(&self) -> bool {
        self.publisher
            && matches!(self.publication, Publication::Open)
            && !self.paused
            && (self.phase == Phase::Live || self.phase == Phase::Pending && self.local)
    }
    pub fn receiving(&self) -> bool {
        !self.publisher
            && self.track.is_some()
            && self.authorization == Authorization::Accepted
            && matches!(self.phase, Phase::Live | Phase::UpdateFailed)
    }
    pub fn retained(&self) -> bool {
        matches!(self.publication, Publication::Retained(_))
    }
    pub fn late(&self) -> bool {
        matches!(
            self.publication,
            Publication::Received(_) | Publication::Retained(_)
        )
    }
    pub fn live(&self) -> bool {
        self.phase == Phase::Live && !self.late()
    }
    pub fn allows(&self, group: u64, object: u64) -> bool {
        self.filter.allows(group, object)
    }
    fn apply(&mut self, p: &[Parameter]) {
        self.receiver.update(p, &mut self.paused);
        self.filter.update(p, self.largest);
    }
    pub fn observe(&mut self, group: u64, object: u64) {
        let location = mystia_wire::params::Location { group, object };
        self.largest = Some(self.largest.map_or(location, |old| old.max(location)))
    }
    fn announced(&mut self, parameters: &[Parameter]) {
        for p in parameters {
            if let Parameter::LargestObject(at) = p {
                self.observe(at.group, at.object);
            }
        }
    }
    fn include_largest(&self, p: &mut Vec<Parameter>) -> Result<(), StaleLargestError> {
        if let Some(minimum) = self.largest
            && p.iter()
                .any(|v| matches!(v,Parameter::LargestObject(l) if *l<minimum))
        {
            return Err(StaleLargestError { minimum });
        }
        if let Some(location) = self.largest
            && !p.iter().any(|v| v.id() == LARGEST_OBJECT)
        {
            let i = p.partition_point(|v| v.id() < LARGEST_OBJECT);
            p.insert(i, Parameter::LargestObject(location))
        }
        Ok(())
    }
    fn done(&self, status: PublishDoneCode) -> Message {
        Message::PublishDone {
            status,
            count: match self.streams {
                StreamCount::Exact(n) => n,
                StreamCount::Unknown => u64::MAX,
            },
            reason: Bytes::new(),
        }
    }
    fn namespace(&self) -> bool {
        matches!(self.initial, Message::PublishNamespace { .. })
    }
    fn check_update_parameter(
        &self,
        p: &Parameter,
        from_publisher: bool,
    ) -> Result<(), UpdateParameterError> {
        use Parameter::*;
        match p {
            AuthorizationToken(_) => (),
            _ if self.namespace() => {
                return Err(UpdateParameterError::UpdateParameter { id: p.id() });
            }
            ObjectDeliveryTimeout(_)
            | SubgroupDeliveryTimeout(_)
            | SubscriberPriority(_)
            | LocationFilter(_)
            | FillParameters(_) => (),
            Paused(_)
            | SubgroupFilter(_)
            | ObjectIdFilter(_)
            | PriorityFilter(_)
            | ObjectPropertyFilter(_)
                if !from_publisher => {}
            NewGroupRequest(_) if !from_publisher && self.dynamic => (),
            NewGroupRequest(_) if !from_publisher => {
                return Err(UpdateParameterError::StaticGroups);
            }
            Paused(_)
            | NewGroupRequest(_)
            | SubgroupFilter(_)
            | ObjectIdFilter(_)
            | PriorityFilter(_)
            | ObjectPropertyFilter(_) => {
                return Err(UpdateParameterError::SubscriberOnly { id: p.id() });
            }
            _ => return Err(UpdateParameterError::UpdateParameter { id: p.id() }),
        }
        Ok(())
    }
    fn reserve_update(&self, parameters: &[Parameter], body: usize, limit: usize) -> Option<usize> {
        let charge = core::mem::size_of::<Update>()
            .checked_add(body)?
            .checked_add(params(parameters)?)?;
        self.inbox.with(|q| {
            let pending = q.pending.checked_add(charge)?;
            if pending.checked_add(q.used)? > limit {
                return None;
            }
            q.pending = pending;
            Some(charge)
        })
    }
    fn withdraw_queued(&mut self, tokens: &mut Tokens, retired: &mut Vec<Command>) {
        if self.unsent == 0 {
            return;
        }
        let mut keep = VecDeque::new();
        for cmd in self.out.drain(..) {
            if let Commit::Update(id, _) = cmd.commit {
                tokens.withdraw(id);
                self.unsent -= 1;
                retired.push(cmd);
            } else {
                keep.push_back(cmd);
            }
        }
        self.out = keep;
    }
    fn reject_updates(
        &mut self,
        code: RequestCode,
        tokens: &mut Tokens,
        retired: &mut Vec<Command>,
    ) {
        self.withdraw_queued(tokens, retired);
        self.failed_update();
        for (index, u) in self.updates.iter_mut().enumerate() {
            if matches!(u.decision, Decision::Application) {
                u.decision = Decision::Automatic(if index == 0 {
                    code
                } else {
                    RequestCode::NOT_SUPPORTED
                });
            }
        }
    }
    fn draining(&self) -> bool {
        self.authorization == Authorization::Accepted
            && matches!(
                self.phase,
                Phase::Finishing | Phase::Closing | Phase::UpdateFailed
            )
    }
    fn done_committed(&self) -> bool {
        matches!(self.publication, Publication::Prefix | Publication::Sent)
    }
    fn required_reply(&self) -> Option<&Sent<I>> {
        self.sent.get(self.replies.covered())
    }
    // Only an unambiguous success during normal operation may supply
    // parameters for apply_update. All other vectors retire outside the lock.
    fn settle_reply(
        &mut self,
        success: bool,
        tokens: &mut Tokens,
        retired: &mut Vec<Vec<Parameter>>,
    ) -> Option<Vec<Parameter>> {
        let mut end = self.replies.covered();
        if let Some(next) = self.sent.get(end) {
            end += 1;
            if !success && coalescible(&next.parameters) {
                while self
                    .sent
                    .get(end)
                    .is_some_and(|u| coalescible(&u.parameters))
                {
                    end += 1;
                }
            }
        }
        let confirmed = self.sent.pop_front()?;
        tokens.response(confirmed.id);
        if success && matches!(self.replies, Replies::Ordered) {
            return Some(confirmed.parameters);
        }
        self.replies = Replies::Failed { covered: end - 1 };
        retired.push(confirmed.parameters);
        None
    }
    fn ready_done(&self) -> bool {
        self.in_flight == 0
            && self.updates.is_empty()
            && self.unsent == 0
            && self.required_reply().is_none()
    }
    fn prepare(&mut self, status: PublishDoneCode) {
        self.publication = Publication::Preparing(status);
        self.phase = Phase::Finishing;
    }
    fn failed_update(&mut self) {
        if matches!(self.replies, Replies::Ordered) {
            self.replies = Replies::Failed { covered: 0 };
        }
        if self.publisher {
            self.prepare(PublishDoneCode::UPDATE_FAILED)
        } else if self.namespace() {
            self.phase = Phase::Closing
        } else {
            self.phase = Phase::UpdateFailed
        }
    }
    fn reject(&mut self, code: RequestCode, limit: u64) -> Result<(), WireError> {
        let mut err = failure(code);
        if code == RequestCode::UNSUPPORTED_EXTENSION
            && let Message::Publish {
                properties: Ok(p), ..
            } = &self.initial
            && let Message::RequestError { details, .. } = &mut err
        {
            details.extend(p.mandatory_keys().map(|k| integer(UNSUPPORTED_PROPERTY, k)));
            if err.frame(limit).is_err() {
                err = failure(code)
            }
        }
        // One dedicated terminal response and one independent DONE slot.
        self.out.push_back(Command::new(&err, limit)?);
        self.authorization = Authorization::Rejected;
        self.phase = Phase::Closing;
        Ok(())
    }
}
mod handle;
pub use handle::Request;

#[test]
fn shared_update_budget_charges_one_body_and_two_parameter_indexes() {
    let parameters = vec![Parameter::AuthorizationToken(Bytes::from_static(b"token"))];
    let body = 1234;
    let exact =
        body + size_of::<Update>() + 2 * size_of::<Parameter>() + size_of::<(Event, usize)>();
    for limit in [exact, exact - 1] {
        let r = Record::<(), RefCellSynchronization>::new(
            Message::PublishNamespace {
                request_id: 0,
                namespace: vec![],
                parameters: vec![],
            },
            false,
            Generation(0),
        );
        let cfg = Config {
            event_bytes: limit,
            ..Default::default()
        };
        let charge = r.reserve_update(&parameters, body, limit).unwrap();
        r.inbox.with(|q| {
            let m = Message::RequestUpdate {
                request_id: 2,
                parameters: parameters.clone(),
            };
            assert_eq!(q.push(m, body, &cfg), limit == exact);
            if limit == exact {
                assert_eq!(q.pending + q.used, exact);
                q.answered(Update {
                    body,
                    charge,
                    id: RequestId(2),
                    parameters: parameters.clone(),
                    decision: Decision::Writing,
                });
                assert_eq!(
                    q.used,
                    body + size_of::<Parameter>() + size_of::<(Event, usize)>()
                );
                q.pop().unwrap();
                assert_eq!(q.used + q.pending, 0);
            }
        });
    }
}

#[cfg(test)]
fn updates_with_fill() -> Record<(), RefCellSynchronization> {
    let mut r = Record::<(), RefCellSynchronization>::new(
        Message::Publish {
            request_id: 0,
            namespace: vec![],
            name: Bytes::from_static(b"x"),
            alias: 0,
            parameters: vec![],
            properties: Ok(empty()),
        },
        true,
        Generation(0),
    );
    for (id, parameters) in [
        (2, vec![]),
        (4, vec![Parameter::SubscriberPriority(7)]),
        (
            6,
            vec![Parameter::FillParameters(vec![Parameter::GroupOrder(1)])],
        ),
    ] {
        r.sent.push_back(Sent {
            id: RequestId(id),
            parameters,
            deadline: None,
        });
    }
    r
}

#[test]
fn merged_failure_cannot_cross_fill() {
    let mut r = updates_with_fill();
    r.sent.push_back(Sent {
        id: RequestId(8),
        parameters: vec![],
        deadline: None,
    });
    let mut tokens = Tokens::default();
    let mut retired = vec![];
    for next in [Some(RequestId(6)), Some(RequestId(8)), None] {
        assert!(r.settle_reply(false, &mut tokens, &mut retired).is_none());
        assert_eq!(r.required_reply().map(|u| u.id), next);
        assert_eq!(r.ready_done(), next.is_none());
    }
}

#[test]
fn ok_after_failure_confirms_only_the_next_id_and_applies_nothing() {
    let mut r = updates_with_fill();
    let mut tokens = Tokens::default();
    let mut retired = vec![];
    assert!(r.settle_reply(false, &mut tokens, &mut retired).is_none());
    assert_eq!(r.required_reply().unwrap().id, RequestId(6));
    assert!(r.settle_reply(true, &mut tokens, &mut retired).is_none());
    assert_eq!(r.sent.front().unwrap().id, RequestId(6));
    assert_eq!(retired[1], [Parameter::SubscriberPriority(7)]);
    assert!(r.ready_done());
}
