use super::*;
use mystia_wire::{datagram::Content, params::Location, stream::ObjectStatus};

#[derive(Default)]
struct Group {
    prior_gap: Option<u64>,
    largest: u64,
    normal: Option<u64>,
    exclusive: bool,
    end: Option<u64>,
    subgroups: BTreeMap<u64, Subgroup>,
}
struct Subgroup {
    priority: u8,
    largest: u64,
    first: Option<First>,
    end: Option<u64>,
}
struct First {
    id: u64,
    overrides: TimeoutOverrides,
}
pub(crate) struct StagedHistory {
    owner: RequestId,
    facts: Facts,
    replace: Option<usize>,
    announced: bool,
}
pub(crate) struct Facts {
    pub track: Track,
    pub publisher: bool,
    pub largest: Option<Location>,
    end: Option<Location>,
    groups: BTreeMap<u64, Group>,
    entries: usize,
    normal: Option<Location>,
    recent: VecDeque<u64>,
    modes: VecDeque<Seen>,
    busy: bool,
}
#[derive(Clone, Copy)]
pub(crate) enum StreamStart {
    Original(TimeoutOverrides),
    Continuation,
    NotStart,
}
impl StreamStart {
    pub fn from_header(first_head: bool, first_object: bool, overrides: TimeoutOverrides) -> Self {
        if !first_head {
            Self::NotStart
        } else if first_object {
            Self::Original(overrides)
        } else {
            Self::Continuation
        }
    }
}
struct Seen {
    location: Location,
    subgroup: Option<u64>,
    gaps: Gaps,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Gaps {
    // Zero is an explicit claim for group consistency (§10.8).
    group: Option<u64>,
    object: u64,
}
impl Gaps {
    pub fn read(properties: &PropertyIndex) -> Self {
        Self {
            group: value(properties, 0x3c),
            object: value(properties, 0x3e).unwrap_or(0),
        }
    }
    fn covers(end: u64, gap: u64, id: u64) -> bool {
        id < end && end - id <= gap
    }
    fn conflicts(self, at: Location, other: Location) -> bool {
        Self::covers(at.group, self.group.unwrap_or(0), other.group)
            || at.group == other.group && Self::covers(at.object, self.object, other.object)
    }
}
#[derive(Clone, Copy)]
pub(crate) struct Object {
    pub gaps: Gaps,
    pub location: Location,
    pub subgroup: Option<u64>,
    pub priority: u8,
    pub start: StreamStart,
    pub status: ObjectStatus,
    pub group_end: bool,
    pub fin: bool,
}
impl Object {
    pub fn packet(packet: &Datagram) -> Option<Self> {
        let Datagram::Object {
            group_id,
            object_id,
            content,
            priority,
            properties: Ok(properties),
            ..
        } = packet
        else {
            return None;
        };
        Some(Self {
            gaps: Gaps::read(properties),
            location: Location {
                group: *group_id,
                object: *object_id,
            },
            subgroup: None,
            priority: priority.unwrap_or(128),
            start: StreamStart::NotStart,
            status: match content {
                Content::Status(s) => *s,
                _ => ObjectStatus::Normal,
            },
            group_end: matches!(
                content,
                Content::Object {
                    end_of_group: true,
                    ..
                }
            ),
            fin: false,
        })
    }
}
impl Facts {
    fn new(track: &Track, publisher: bool, largest: Option<Location>) -> Self {
        Self {
            track: Track {
                name: Bytes::copy_from_slice(&track.name),
                namespace: track
                    .namespace
                    .iter()
                    .map(|v| Bytes::copy_from_slice(v))
                    .collect(),
            },
            publisher,
            largest,
            end: None,
            normal: None,
            groups: BTreeMap::new(),
            entries: 0,
            busy: false,
            recent: VecDeque::new(),
            modes: VecDeque::new(),
        }
    }
    fn in_gap(&self, at: Location) -> bool {
        self.modes
            .iter()
            .any(|seen| seen.gaps.conflicts(seen.location, at))
            || self
                .groups
                .iter()
                .any(|(&id, group)| Gaps::covers(id, group.prior_gap.unwrap_or(0), at.group))
    }
    // §§10.8–10.9. A claim can precede or follow the object that disproves it.
    // Group facts and object modes have independent eviction budgets.
    fn check_history(&self, v: Object) -> Result<(), TrackError> {
        let at = v.location;
        let gaps = v.gaps;
        let inconsistent = |old| matches!((gaps.group, old), (Some(a), Some(b)) if a != b);
        if gaps.group.is_some_and(|n| n > at.group)
            || gaps.object > at.object
            || self.in_gap(at)
            || self.modes.iter().any(|seen| {
                gaps.conflicts(at, seen.location)
                    || at.group == seen.location.group && inconsistent(seen.gaps.group)
                    || at == seen.location && seen.subgroup != v.subgroup
            })
            || gaps.group.is_some_and(|gap| {
                gap != 0
                    && self
                        .groups
                        .keys()
                        .any(|&id| Gaps::covers(at.group, gap, id))
            })
            || self.largest.is_some_and(|l| gaps.conflicts(at, l))
            || self.normal.is_some_and(|l| gaps.conflicts(at, l))
            || self.end.is_some_and(|l| gaps.conflicts(at, l))
        {
            return Err(TrackError::MalformedTrack);
        }
        if let Some(group) = self.groups.get(&at.group) {
            let covered = |id| Gaps::covers(at.object, gaps.object, id);
            if inconsistent(group.prior_gap)
                || gaps.object != 0
                    && (covered(group.largest)
                        || group.normal.is_some_and(covered)
                        || group.end.is_some_and(covered)
                        || group.subgroups.values().any(|sub| {
                            covered(sub.largest)
                                || sub.first.as_ref().is_some_and(|f| covered(f.id))
                                || sub.end.is_some_and(covered)
                        }))
            {
                return Err(TrackError::MalformedTrack);
            }
        }
        Ok(())
    }
    fn check(&self, v: Object) -> Result<(), TrackError> {
        let at = v.location;
        let id = at.object;
        let group = self.groups.get(&at.group);
        let sub = group.and_then(|g| v.subgroup.and_then(|n| g.subgroups.get(&n)));
        let normal = !v.fin && v.status == ObjectStatus::Normal;
        if !v.fin {
            self.check_history(v)?;
        }
        if normal && self.end.is_some_and(|end| at >= end)
            || normal && group.is_some_and(|g| g.exclusive && g.end.is_some_and(|n| id >= n))
            || v.status == ObjectStatus::EndOfTrack && self.normal.is_some_and(|l| l >= at)
            || v.status == ObjectStatus::EndOfGroup
                && group.is_some_and(|g| g.normal.is_some_and(|n| n >= id))
        {
            return Err(TrackError::MalformedTrack);
        }
        let ends = v.group_end || v.status == ObjectStatus::EndOfGroup;
        if self.end.is_some_and(|end| at > end)
            || v.status == ObjectStatus::EndOfTrack
                && (self.largest.is_some_and(|l| l > at) || self.end.is_some_and(|l| l != at))
            || group.is_some_and(|g| {
                g.end.is_some_and(|n| id > n || ends && id != n) || ends && g.largest > id
            })
            || sub.is_some_and(|s| {
                s.priority != v.priority
                    || s.end.is_some_and(|n| id > n || v.fin && n != id)
                    || v.fin && s.largest > id
                    || s.first.as_ref().is_some_and(|first| {
                        id < first.id
                            || matches!(v.start, StreamStart::Original(_)) && first.id != id
                            || matches!(v.start, StreamStart::Continuation) && id == first.id
                    })
            })
        {
            return Err(TrackError::MalformedTrack);
        }
        Ok(())
    }
    fn record(&mut self, v: Object, discard: Option<Location>) {
        let at = v.location;
        self.largest = self.largest.max(Some(at));
        self.recent.retain(|n| *n != at.group);
        self.recent.push_back(at.group);
        if !v.fin {
            let mut gaps = v.gaps;
            self.modes.retain(|seen| {
                if seen.location == at {
                    gaps.group = gaps.group.or(seen.gaps.group);
                    gaps.object = gaps.object.max(seen.gaps.object);
                    false
                } else {
                    Some(seen.location) != discard
                }
            });
            self.modes.push_back(Seen {
                location: at,
                subgroup: v.subgroup,
                gaps,
            });
        }
        if v.status == ObjectStatus::EndOfTrack {
            self.end = Some(at)
        }
        let group = self.groups.entry(at.group).or_insert_with(|| {
            self.entries += 1;
            Group::default()
        });
        group.prior_gap = group.prior_gap.or(v.gaps.group);
        group.largest = group.largest.max(at.object);
        if !v.fin && v.status == ObjectStatus::Normal {
            group.normal = group.normal.max(Some(at.object));
            self.normal = self.normal.max(Some(at))
        }
        group.exclusive |= v.status == ObjectStatus::EndOfGroup;
        if v.group_end || v.status == ObjectStatus::EndOfGroup {
            group.end = Some(at.object)
        }
        if let Some(n) = v.subgroup {
            let sub = group.subgroups.entry(n).or_insert_with(|| {
                self.entries += 1;
                Subgroup {
                    priority: v.priority,
                    largest: at.object,
                    first: None,
                    end: None,
                }
            });
            sub.largest = sub.largest.max(at.object);
            if let StreamStart::Original(overrides) = v.start {
                sub.first.get_or_insert(First {
                    id: at.object,
                    overrides,
                });
            }
            if v.fin {
                sub.end = Some(at.object)
            }
        }
    }
}
// A new history is staged separately. Its victim remains visible until
// transport progress confirms replacement. Existing slots never move.
enum HistorySlot {
    Existing(usize),
    Staged,
}
pub(crate) struct Reservation {
    slot: HistorySlot,
    discard: Option<Location>,
    owner: RequestId,
    object: Object,
    evict: Vec<(u64, Option<u64>)>,
}
impl Facts {
    fn plan(
        &self,
        v: Object,
        limit: usize,
        active: impl Fn(u64, Option<u64>) -> bool,
    ) -> Result<Vec<(u64, Option<u64>)>, TrackError> {
        self.check(v)?;
        let group = self.groups.get(&v.location.group);
        let need = usize::from(group.is_none())
            + usize::from(
                v.subgroup
                    .is_some_and(|n| group.is_none_or(|g| !g.subgroups.contains_key(&n))),
            );
        let mut excess = self
            .entries
            .checked_add(need)
            .ok_or(TrackError::TrackCapacity)?
            .saturating_sub(limit);
        let mut evict = vec![];
        // Keep live streams pinned. Only evict cold history on commit.
        for &id in &self.recent {
            if excess == 0 {
                break;
            }
            let g = &self.groups[&id];
            if id != v.location.group && !active(id, None) {
                evict.push((id, None));
                excess = excess.saturating_sub(1 + g.subgroups.len());
            } else {
                for &n in g.subgroups.keys() {
                    if excess == 0 {
                        break;
                    }
                    if (id != v.location.group || Some(n) != v.subgroup) && !active(id, Some(n)) {
                        evict.push((id, Some(n)));
                        excess -= 1
                    }
                }
            }
        }
        if excess == 0 {
            Ok(evict)
        } else {
            Err(TrackError::TrackCapacity)
        }
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> State<T, C, Z> {
    pub(crate) fn observe(&mut self, owner: RequestId, group: u64, object: u64) {
        let Some(r) = self.records.get(&owner) else {
            return;
        };
        let track = r.track.clone();
        let publisher = r.publisher;
        for r in self
            .records
            .values_mut()
            .filter(|v| v.publisher == publisher && v.track == track)
        {
            r.observe(group, object)
        }
    }
    pub(crate) fn facts(
        &mut self,
        id: RequestId,
        object: Object,
        commit: bool,
    ) -> Result<(), TrackError> {
        let reservation = self.reserve_object(id, object)?;
        self.settle(reservation, commit)
    }
    pub(crate) fn subgroup_overrides(
        &self,
        id: RequestId,
        group: u64,
        subgroup: u64,
    ) -> Option<TimeoutOverrides> {
        let r = self.records.get(&id)?;
        let facts = self
            .history
            .iter()
            .find(|v| v.publisher == r.publisher && Some(&v.track) == r.track.as_ref())?;
        let sub = facts.groups.get(&group)?.subgroups.get(&subgroup)?;
        Some(sub.first.as_ref()?.overrides)
    }
    fn active_history(&self, facts: &Facts) -> bool {
        self.records
            .values()
            .any(|r| r.publisher == facts.publisher && r.track.as_ref() == Some(&facts.track))
    }
    fn history_slot(&self) -> Result<Option<usize>, TrackError> {
        if self.history.len() + self.staging.iter().filter(|v| v.replace.is_none()).count()
            < self.cfg.requests.saturating_mul(2)
        {
            return Ok(None);
        }
        self.history
            .iter()
            .position(|v| !v.busy && !self.active_history(v))
            .map(Some)
            .ok_or(TrackError::TrackCapacity)
    }
    // A publisher can announce an object before its data arrives, or after
    // another stream has already delivered a gap covering that location.
    pub(crate) fn receive_largest(
        &mut self,
        owner: RequestId,
        parameters: &[Parameter],
        e: &mut Effects<T, Z>,
    ) -> bool {
        let r = &self.records[&owner];
        if r.publisher || r.track.is_none() {
            return true;
        }
        let Some(at) = parameters.iter().find_map(|p| match p {
            Parameter::LargestObject(at) => Some(*at),
            _ => None,
        }) else {
            return true;
        };
        if self
            .history
            .iter()
            .any(|f| !f.publisher && Some(&f.track) == r.track.as_ref() && f.in_gap(at))
        {
            let track = r.track.clone();
            self.malformed_track(&track, e);
            return false;
        }
        self.announce(owner, at);
        true
    }
    pub(crate) fn announce(&mut self, owner: RequestId, at: Location) {
        self.observe(owner, at.group, at.object);
        let r = &self.records[&owner];
        let Some(track) = r.track.as_ref() else {
            return;
        };
        if let Some(f) = self
            .history
            .iter_mut()
            .find(|v| v.publisher == r.publisher && v.track == *track)
        {
            f.largest = f.largest.max(Some(at));
        } else if let Some(staged) = self
            .staging
            .iter_mut()
            .find(|v| v.facts.track == *track && v.facts.publisher == r.publisher)
        {
            staged.facts.largest = staged.facts.largest.max(Some(at));
            staged.announced = true;
        } else if let Ok(index) = self.history_slot() {
            let facts = Facts::new(track, r.publisher, Some(at));
            if let Some(i) = index {
                self.history[i] = facts
            } else {
                self.history.push(facts)
            }
        }
    }
    pub(crate) fn reserve_object(
        &mut self,
        id: RequestId,
        object: Object,
    ) -> Result<Reservation, TrackError> {
        let r = self.records.get(&id).ok_or(TrackError::RequestEnded {
            source: RequestEndedError,
        })?;
        let publisher = r.publisher;
        let track = r.track.as_ref().ok_or(TrackError::NotPublishing {
            source: NotPublishingError,
        })?;
        if self
            .staging
            .iter()
            .any(|v| v.facts.track == *track && v.facts.publisher == publisher)
        {
            return Err(TrackError::TrackBusy);
        }
        let existing = self
            .history
            .iter()
            .position(|v| v.publisher == publisher && v.track == *track);
        let mut fresh = None;
        let facts = if let Some(i) = existing {
            &self.history[i]
        } else {
            fresh.insert(Facts::new(track, publisher, r.largest))
        };
        if facts.busy {
            return Err(TrackError::TrackBusy);
        }
        let protected = |at: Location| {
            if publisher {
                self.plane.writers.values().any(|w| {
                    matches!(w.position, Position::Prefix(o) if o.location == at)
                        && self
                            .records
                            .get(&w.owner)
                            .is_some_and(|r| r.track.as_ref() == Some(track))
                })
            } else {
                self.plane.readers.values().any(|w| {
                    w.active == Some(at)
                        && self.records.values().any(|r| {
                            r.receiving()
                                && r.alias == Some(TrackAlias(w.header.track_alias))
                                && r.track.as_ref() == Some(track)
                        })
                })
            }
        };
        let discard = if !object.fin
            && facts.modes.len() >= self.cfg.track_entries
            && !facts
                .modes
                .iter()
                .any(|seen| seen.location == object.location)
        {
            Some(
                facts
                    .modes
                    .iter()
                    .find(|seen| !protected(seen.location))
                    .ok_or(TrackError::TrackCapacity)?
                    .location,
            )
        } else {
            None
        };
        let evict = facts.plan(object, self.cfg.track_entries, |group, sub| {
            if publisher {
                self.plane.writers.values().any(|w| {
                    w.group == group
                        && sub.is_none_or(|n| w.subgroup == Some(n))
                        && self
                            .records
                            .get(&w.owner)
                            .is_some_and(|r| r.track.as_ref() == Some(track))
                })
            } else {
                self.plane.readers.values().any(|w| {
                    w.header.group_id == group
                        && sub.is_none_or(|n| w.subgroup == Some(n))
                        && self.records.values().any(|r| {
                            r.receiving()
                                && r.alias == Some(TrackAlias(w.header.track_alias))
                                && r.track.as_ref() == Some(track)
                        })
                })
            }
        })?;
        let slot = if let Some(i) = existing {
            self.history[i].busy = true;
            HistorySlot::Existing(i)
        } else {
            let replace = self.history_slot()?;
            if let Some(i) = replace {
                self.history[i].busy = true;
            }
            self.staging.push(StagedHistory {
                owner: id,
                facts: fresh.expect("new track was planned against empty history"),
                replace,
                announced: false,
            });
            HistorySlot::Staged
        };
        Ok(Reservation {
            slot,
            discard,
            owner: id,
            object,
            evict,
        })
    }
    pub(crate) fn settle_io(
        &mut self,
        reservation: Reservation,
        commit: bool,
        e: &mut Effects<T, Z>,
    ) {
        // Transport progress is irreversible. Never continue with missing
        // facts if concurrent admission exhausted all replacement slots.
        if self.settle(reservation, commit).is_err() {
            self.fail(Code::INTERNAL_ERROR, e)
        }
    }
    fn settle(&mut self, reservation: Reservation, commit: bool) -> Result<(), TrackError> {
        let Reservation {
            slot,
            discard,
            owner,
            object,
            evict,
        } = reservation;
        let i = match slot {
            HistorySlot::Existing(i) => {
                self.history[i].busy = false;
                i
            }
            HistorySlot::Staged => {
                // Each request belongs to exactly one track, and only one
                // reservation per track can enter a transport poll.
                let pos = self
                    .staging
                    .iter()
                    .position(|v| v.owner == owner)
                    .expect("fresh track has a staging slot");
                let staged = self.staging.swap_remove(pos);
                if let Some(i) = staged.replace {
                    self.history[i].busy = false;
                }
                if !commit && !staged.announced {
                    return Ok(());
                }
                // An open on another request can reactivate the old track
                // while the transport owns the poll, even without writing data.
                let replace = match staged.replace {
                    Some(i) if self.active_history(&self.history[i]) => self.history_slot()?,
                    slot => slot,
                };
                if let Some(i) = replace {
                    self.history[i] = staged.facts;
                    i
                } else {
                    self.history.push(staged.facts);
                    self.history.len() - 1
                }
            }
        };
        if commit {
            let facts = &mut self.history[i];
            for (group, sub) in evict {
                if let Some(n) = sub {
                    facts.groups.get_mut(&group).unwrap().subgroups.remove(&n);
                    facts.entries -= 1;
                } else {
                    facts.entries -= 1 + facts.groups.remove(&group).unwrap().subgroups.len();
                    facts.recent.retain(|g| *g != group);
                }
            }
            facts.record(object, discard);
            debug_assert!(facts.entries <= self.cfg.track_entries);
            debug_assert_eq!(
                facts.entries,
                facts
                    .groups
                    .values()
                    .map(|g| 1 + g.subgroups.len())
                    .sum::<usize>()
            );
            debug_assert_eq!(facts.groups.len(), facts.recent.len());
            debug_assert!(facts.modes.len() <= self.cfg.track_entries);
            self.observe(owner, object.location.group, object.location.object)
        }
        Ok(())
    }
    pub(crate) fn observe_packet(&mut self, packet: &Datagram, e: &mut Effects<T, Z>) -> bool {
        let Datagram::Object { track_alias, .. } = packet else {
            return false;
        };
        let Some((&id, _)) = self
            .records
            .iter()
            .find(|(_, r)| r.receiving() && r.alias == Some(TrackAlias(*track_alias)))
        else {
            return false;
        };
        if let Err(err) = self.facts(id, Object::packet(packet).unwrap(), true) {
            if err == TrackError::MalformedTrack {
                self.malformed(TrackAlias(*track_alias), e)
            }
            return false;
        }
        true
    }
}
