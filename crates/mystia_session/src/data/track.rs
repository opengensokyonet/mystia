use super::*;
use mystia_wire::{datagram::Content, params::Location, stream::ObjectStatus};

#[derive(Default)]
struct Group {
    largest: u64,
    normal: Option<u64>,
    exclusive: bool,
    end: Option<u64>,
    subgroups: BTreeMap<u64, Subgroup>,
}
struct Subgroup {
    priority: u8,
    largest: u64,
    first: Option<u64>,
    end: Option<u64>,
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
    modes: VecDeque<(Location, Option<u64>)>,
    busy: bool,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamStart {
    Original,
    Continuation,
    NotStart,
}
impl StreamStart {
    pub fn from_header(first_head: bool, first_object: bool) -> Self {
        if !first_head {
            Self::NotStart
        } else if first_object {
            Self::Original
        } else {
            Self::Continuation
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct Object {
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
            ..
        } = packet
        else {
            return None;
        };
        Some(Self {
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
    fn check(&self, v: Object) -> Result<()> {
        let at = v.location;
        let id = at.object;
        let group = self.groups.get(&at.group);
        let sub = group.and_then(|g| v.subgroup.and_then(|n| g.subgroups.get(&n)));
        let normal = !v.fin && v.status == ObjectStatus::Normal;
        if !v.fin
            && self
                .modes
                .iter()
                .any(|(l, sg)| *l == at && *sg != v.subgroup)
            || normal && self.end.is_some_and(|end| at >= end)
            || normal && group.is_some_and(|g| g.exclusive && g.end.is_some_and(|n| id >= n))
            || v.status == ObjectStatus::EndOfTrack && self.normal.is_some_and(|l| l >= at)
            || v.status == ObjectStatus::EndOfGroup
                && group.is_some_and(|g| g.normal.is_some_and(|n| n >= id))
        {
            return Err(SessionError::MalformedTrack);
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
                    || s.first.is_some_and(|n| {
                        id < n
                            || v.start == StreamStart::Original && n != id
                            || v.start == StreamStart::Continuation && id == n
                    })
            })
        {
            return Err(SessionError::MalformedTrack);
        }
        Ok(())
    }
    fn record(&mut self, v: Object, discard: Option<Location>) {
        let at = v.location;
        self.largest = self.largest.max(Some(at));
        self.recent.retain(|n| *n != at.group);
        self.recent.push_back(at.group);
        if !v.fin {
            self.modes.retain(|(l, _)| *l != at && Some(*l) != discard);
            self.modes.push_back((at, v.subgroup));
        }
        if v.status == ObjectStatus::EndOfTrack {
            self.end = Some(at)
        }
        let group = self.groups.entry(at.group).or_insert_with(|| {
            self.entries += 1;
            Group::default()
        });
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
            if v.start == StreamStart::Original {
                sub.first = Some(at.object)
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
    ) -> Result<Vec<(u64, Option<u64>)>> {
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
            .ok_or(SessionError::TrackCapacity)?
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
            Err(SessionError::TrackCapacity)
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
    pub(crate) fn facts(&mut self, id: RequestId, object: Object, commit: bool) -> Result<()> {
        let reservation = self.reserve_object(id, object)?;
        self.settle(reservation, commit)
    }
    pub(crate) fn started(&self, id: RequestId, group: u64, subgroup: u64) -> bool {
        let Some(r) = self.records.get(&id) else {
            return false;
        };
        self.history.iter().any(|v| {
            v.publisher == r.publisher
                && Some(&v.track) == r.track.as_ref()
                && v.groups
                    .get(&group)
                    .is_some_and(|g| g.subgroups.contains_key(&subgroup))
        })
    }
    fn active_history(&self, facts: &Facts) -> bool {
        self.records
            .values()
            .any(|r| r.publisher == facts.publisher && r.track.as_ref() == Some(&facts.track))
    }
    fn history_slot(&self) -> Result<Option<usize>> {
        if self.history.len() + self.staging.iter().filter(|v| v.replace.is_none()).count()
            < self.cfg.requests.saturating_mul(2)
        {
            return Ok(None);
        }
        self.history
            .iter()
            .position(|v| !v.busy && !self.active_history(v))
            .map(Some)
            .ok_or(SessionError::TrackCapacity)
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
    pub(crate) fn reserve_object(&mut self, id: RequestId, object: Object) -> Result<Reservation> {
        let r = self.records.get(&id).ok_or(SessionError::Closed)?;
        let publisher = r.publisher;
        let track = r.track.as_ref().ok_or(SessionError::Closed)?;
        if self
            .staging
            .iter()
            .any(|v| v.facts.track == *track && v.facts.publisher == publisher)
        {
            return Err(SessionError::TrackBusy);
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
            return Err(SessionError::TrackBusy);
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
            && !facts.modes.iter().any(|(l, _)| *l == object.location)
        {
            Some(
                facts
                    .modes
                    .iter()
                    .find(|(l, _)| !protected(*l))
                    .ok_or(SessionError::TrackCapacity)?
                    .0,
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
    fn settle(&mut self, reservation: Reservation, commit: bool) -> Result<()> {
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
            if err == SessionError::MalformedTrack {
                self.malformed(TrackAlias(*track_alias), e)
            }
            return false;
        }
        true
    }
}
