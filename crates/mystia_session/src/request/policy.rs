use super::*;
use mystia_wire::{
    params::{Location, LocationFilter},
    vi64::decode_prefix,
};

pub(super) fn can_update(m: &Message, initiator: bool, publisher: bool) -> bool {
    match m {
        Message::Subscribe { .. } => initiator && !publisher,
        Message::Publish { .. } => initiator == publisher,
        Message::PublishNamespace { .. } => initiator && !publisher,
        _ => false,
    }
}
pub(super) fn valid_error(m: &Message, initial: bool, code: RequestCode, publisher: bool) -> bool {
    match code {
        RequestCode::UNINTERESTED => {
            initial
                && matches!(
                    m,
                    Message::Publish { .. } | Message::PublishNamespace { .. }
                )
        }
        RequestCode::DOES_NOT_EXIST | RequestCode::INVALID_RANGE => {
            initial && matches!(m, Message::Subscribe { .. })
        }
        RequestCode::INVALID_FILTER => publisher,
        RequestCode::REDIRECT => initial,
        RequestCode::MALFORMED_TRACK
        | RequestCode::CONFLICTING_FILTERS
        | RequestCode::NAMESPACE_TOO_LARGE => false,
        _ => true,
    }
}
pub(super) fn dynamic(p: &PropertyIndex) -> bool {
    const DYNAMIC_GROUPS: u64 = 0x30;
    matches!(p.get(DYNAMIC_GROUPS).next(), Some(KeyValue::Integer(_, 1)))
}
pub(super) enum Proposer {
    Subscriber,
    Publisher,
}
pub(super) enum Notification {
    Send,
    Receive,
}
impl<I, Z: Synchronization> Record<I, Z> {
    pub(super) fn notify_allowed(
        &self,
        direction: Notification,
        sent_by: Proposer,
        p: &[Parameter],
    ) -> bool {
        // Only a receiving subscriber can use its outstanding requests as evidence.
        let requested = |v: &Parameter| {
            matches!(direction, Notification::Receive)
                && matches!(sent_by, Proposer::Subscriber)
                && self.sent.iter().any(|u| u.parameters.contains(v))
        };
        p.iter().all(|v| match v {
            Parameter::Paused(n) => self.paused == (*n == 1) || requested(v),
            Parameter::LocationFilter(f) => self.filter.source.as_ref() == Some(f) || requested(v),
            _ => true,
        })
    }
}
#[derive(Default)]
pub(super) struct Bounds {
    source: Option<LocationFilter>,
    start: Option<Location>,
    after: Option<Location>,
    end: Option<Location>,
}
impl Bounds {
    pub(super) fn update(&mut self, p: &[Parameter], largest: Option<Location>) {
        for v in p {
            let Parameter::LocationFilter(f) = v else {
                continue;
            };
            *self = Self {
                source: Some(f.clone()),
                ..Self::default()
            };
            match *f {
                LocationFilter::None => (),
                LocationFilter::Start(a) => self.start = Some(a),
                LocationFilter::Next => self.after = largest,
                LocationFilter::Relative(n) => {
                    self.start = largest.map(|l| Location {
                        group: if n == 0 {
                            l.group.saturating_add(1)
                        } else {
                            l.group.saturating_sub(n - 1)
                        },
                        object: 0,
                    })
                }
                LocationFilter::Range {
                    start,
                    end_group,
                    end_object,
                } => {
                    self.start = Some(start);
                    self.end = Some(Location {
                        group: end_group,
                        object: end_object.unwrap_or(u64::MAX),
                    })
                }
            }
        }
    }
    pub(super) fn allows(&self, group: u64, object: u64) -> bool {
        let l = Location { group, object };
        self.start.is_none_or(|a| a <= l)
            && self.after.is_none_or(|a| a < l)
            && self.end.is_none_or(|b| l <= b)
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Reserved,
    Started,
    Sent,
    Uncertain,
}
#[derive(Clone, Copy)]
struct Change {
    stream: RequestId,
    id: RequestId,
    stage: Stage,
}
impl Change {
    fn abandon(&mut self, stream: RequestId) -> bool {
        if self.stream != stream {
            return false;
        }
        if self.stage == Stage::Reserved {
            return true;
        }
        self.stage = Stage::Uncertain;
        false
    }
}
#[derive(Clone)]
struct TokenEntry {
    identity: (u64, Bytes),
    registering: Option<Change>,
    deleting: Option<Change>,
    uses: Vec<Change>,
    pinned: bool,
}
#[derive(Default, Clone)]
pub(super) struct Tokens(BTreeMap<u64, TokenEntry>);
impl Tokens {
    pub(super) fn progress(&mut self, id: RequestId, complete: bool) {
        for entry in self.0.values_mut() {
            for change in entry
                .registering
                .iter_mut()
                .chain(&mut entry.deleting)
                .chain(&mut entry.uses)
            {
                if change.id == id {
                    change.stage = if complete {
                        Stage::Sent
                    } else {
                        Stage::Started
                    }
                }
            }
        }
    }
    pub(super) fn withdraw(&mut self, id: RequestId) {
        self.0.retain(|_, entry| {
            if entry
                .registering
                .is_some_and(|c| c.id == id && c.stage == Stage::Reserved)
            {
                return false;
            }
            if entry
                .deleting
                .is_some_and(|c| c.id == id && c.stage == Stage::Reserved)
            {
                entry.deleting = None
            }
            entry
                .uses
                .retain(|c| c.id != id || c.stage != Stage::Reserved);
            true
        })
    }
    pub(super) fn retire_stream(&mut self, stream: RequestId) {
        self.0.retain(|_, entry| {
            if entry
                .registering
                .as_mut()
                .is_some_and(|c| c.abandon(stream))
            {
                return false;
            }
            if entry.deleting.as_mut().is_some_and(|c| c.abandon(stream)) {
                entry.deleting = None
            }
            entry.uses.retain(|c| {
                if c.stream != stream {
                    return true;
                }
                entry.pinned |= c.stage != Stage::Reserved;
                false
            });
            true
        });
    }
    pub(super) fn response(&mut self, id: RequestId) {
        self.0.retain(|_, entry| {
            if entry.registering.is_some_and(|c| c.id == id) {
                entry.registering = None
            }
            entry.uses.retain(|c| c.id != id);
            !entry.deleting.is_some_and(|c| c.id == id)
        });
    }
    fn apply(
        &mut self,
        b: &Bytes,
        limit: u64,
        stream: RequestId,
        id: RequestId,
    ) -> Result<Option<(u64, Bytes)>, ParameterError> {
        let change = Change {
            stream,
            id,
            stage: Stage::Reserved,
        };
        match Token::decode(b.clone()).map_err(|source| ParameterError::Wire { source })? {
            Token::UseValue { kind, value } => Ok(Some((kind, value))),
            Token::Register { alias, kind, value } => {
                if self.0.contains_key(&alias) {
                    return Err(ParameterError::DuplicateAlias { alias });
                }
                let charge = value.len() as u64 + 16;
                if self
                    .0
                    .values()
                    .try_fold(charge, |sum, e| {
                        sum.checked_add(16 + e.identity.1.len() as u64)
                    })
                    .is_none_or(|n| n > limit)
                {
                    return Err(ParameterError::TokenLimit { limit });
                }
                let identity = (kind, Bytes::copy_from_slice(&value));
                self.0.insert(
                    alias,
                    TokenEntry {
                        identity: identity.clone(),
                        registering: Some(change),
                        deleting: None,
                        uses: vec![],
                        pinned: false,
                    },
                );
                Ok(Some(identity))
            }
            Token::UseAlias(alias) | Token::Delete(alias) => {
                let v = self
                    .0
                    .get_mut(&alias)
                    .filter(|v| {
                        v.deleting.is_none()
                            && v.registering
                                .is_none_or(|c| c.stream == stream && c.stage != Stage::Uncertain)
                    })
                    .ok_or(ParameterError::UnknownAlias { alias })?;
                if matches!(
                    Token::decode(b.clone()).map_err(|source| ParameterError::Wire { source })?,
                    Token::Delete(_)
                ) {
                    if v.pinned || !v.uses.is_empty() {
                        return Err(ParameterError::AliasInUse { alias });
                    }
                    v.deleting = Some(change);
                    Ok(None)
                } else {
                    v.uses.push(change);
                    Ok(Some(v.identity.clone()))
                }
            }
        }
    }
}
#[derive(Default)]
pub(crate) struct Negotiated {
    pub cache: u64,
    pub filters: u64,
    pub(super) tokens: Tokens,
}
impl Negotiated {
    pub(crate) fn setup_tokens(&mut self, options: &[KeyValue]) -> Result<(), ProtocolError> {
        for entry in options {
            if let KeyValue::Bytes(b) = entry
                && entry.key() == AUTH_TOKEN
            {
                match self
                    .tokens
                    .apply(b.value(), self.cache, RequestId(0), RequestId(0))
                {
                    Ok(_) => self.tokens.response(RequestId(0)),
                    Err(ParameterError::TokenLimit { .. }) => (),
                    Err(source) => return Err(ProtocolError::SetupToken { source }),
                }
            }
        }
        Ok(())
    }

    pub(super) fn check(
        &self,
        p: &[Parameter],
        mut ranges: [u64; 5],
        stream: RequestId,
        id: RequestId,
    ) -> Result<(Tokens, [u64; 5]), ParameterError> {
        let mut tokens = self.tokens.clone();
        let mut replaced = [false; 5];
        let mut seen = alloc::collections::BTreeSet::new();
        let invalid = || ParameterError::FilterLimit {
            limit: self.filters,
        };
        for v in p {
            use Parameter::*;
            let b = match v {
                AuthorizationToken(b) => {
                    if let Some(value) = tokens.apply(b, self.cache, stream, id)?
                        && !seen.insert(value)
                    {
                        return Err(ParameterError::DuplicateToken);
                    }
                    continue;
                }
                FillParameters(sub) => {
                    let nested = Self {
                        cache: self.cache,
                        filters: self.filters,
                        tokens,
                    };
                    // Preserve nested filter diagnostics. A valid fill still
                    // requires a fetch stream lifecycle (section 3.4.1).
                    nested.check(sub, [0; 5], stream, id)?;
                    return Err(ParameterError::UnsupportedFill);
                }
                SubgroupFilter(b)
                | ObjectIdFilter(b)
                | PriorityFilter(b)
                | ObjectPropertyFilter(b)
                | TrackPropertyFilter(b) => b,
                _ => continue,
            };
            if self.filters == 0 {
                return Err(invalid());
            }
            const SUBGROUP_FILTER: u64 = 0x25;
            let i = (v.id() - SUBGROUP_FILTER) as usize;
            if !core::mem::replace(&mut replaced[i], true) {
                ranges[i] = 0
            }
            if b.is_empty() {
                continue;
            }
            let mut fields = &b[1..];
            if matches!(v, ObjectPropertyFilter(_) | TrackPropertyFilter(_)) {
                decode_prefix(&mut fields).map_err(|source| ParameterError::Wire { source })?;
            }
            let mut count = 0u64;
            while !fields.is_empty() {
                decode_prefix(&mut fields).map_err(|source| ParameterError::Wire { source })?;
                count += 1
            }
            ranges[i] = ranges[i]
                .checked_add(count.div_ceil(2))
                .ok_or_else(invalid)?;
        }
        if ranges
            .iter()
            .try_fold(0u64, |a, n| a.checked_add(*n))
            .is_none_or(|n| n > self.filters)
        {
            return Err(invalid());
        }
        Ok((tokens, ranges))
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> State<T, C, Z> {
    pub(super) fn inherit(&self, r: &mut Record<C::Instant, Z>) {
        if r.track.is_none() {
            return;
        }
        if let Some(v) = self
            .history
            .iter()
            .find(|v| v.publisher == r.publisher && Some(&v.track) == r.track.as_ref())
        {
            r.largest = r.largest.max(v.largest)
        }
        r.largest = r.largest.max(
            self.records
                .values()
                .filter(|v| v.track == r.track && v.publisher == r.publisher)
                .filter_map(|v| v.largest)
                .max(),
        );
        r.filter.update(inbound::fields(&r.initial).2, r.largest);
    }
}
