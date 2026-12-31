use super::*;
use alloc::collections::BTreeMap;

/// A read-only cross-list index. The outer sequence retains the complete
/// immutable value, including the original widths and ordering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertyIndex<B = Bytes> {
    scope: Scope,
    outer: Vec<KeyValue<B>>,
    inner: Vec<KeyValue<B>>,
    index: BTreeMap<u64, Vec<Position>>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    Outer(usize),
    Inner(usize),
}
fn validate_values<B>(entries: &[KeyValue<B>]) -> Result<(), WireError> {
    for entry in entries {
        if let KeyValue::Integer(key, value) = entry {
            match key.0 {
                14 if *value > 255 => return Err(WireError::MalformedKeyValue),
                34 if !(1..=2).contains(value) => return Err(WireError::MalformedKeyValue),
                48 if *value > 1 => return Err(WireError::MalformedKeyValue),
                _ => {}
            }
        }
    }
    Ok(())
}
fn mandatory_track(key: u64) -> bool {
    (0x4000..=0x7fff).contains(&key) && !(key - 0x9d).is_multiple_of(0x7f)
}
impl<B: Buf + SplitTo + Clone> PropertyIndex<B> {
    // Messages and datagrams carry the identity needed to handle a malformed
    // track. Preserve that identity only for track-scoped failures.
    pub(crate) fn with_diagnostics(
        entries: Vec<KeyValue<B>>,
        scope: Scope,
    ) -> Result<Result<Self, WireError>, WireError> {
        match Self::new::<CoreProperties>(entries, scope) {
            Err(e) if e.scope() != crate::ErrorScope::Track => Err(e),
            result => Ok(result),
        }
    }
    /// Check both lists against a single registry. Use Track or Object for placement.
    pub fn new<L: Registry>(outer: Vec<KeyValue<B>>, scope: Scope) -> Result<Self, WireError> {
        let () = L::VALID;
        // Do not let a track-level error hide a later session violation.
        validate_values(&outer)?;
        let mut inner = Vec::new();
        let mut malformed = None;
        let mut index = BTreeMap::<u64, Vec<Position>>::new();
        let mut prev = 0;
        for (i, e) in outer.iter().enumerate() {
            let key = e.key();
            if key < prev {
                return Err(WireError::Sequence {
                    source: SequenceError::OutOfOrder,
                });
            }
            prev = key;
            if let KeyValue::Bytes(b) = e
                && b.key == IMMUTABLE_PROPERTIES
            {
                if index.contains_key(&key) {
                    malformed = Some(WireError::Property {
                        source: SequenceError::Duplicate { key },
                    });
                }
                inner.clear();
                match decode_list_into(b.value.clone(), &mut inner) {
                    Ok(()) => {}
                    Err(WireError::Truncated { missing }) => {
                        malformed = Some(WireError::TruncatedImmutable { missing })
                    }
                    Err(e) => return Err(e),
                }
                validate_values(&inner)?;
            }
            index.entry(key).or_default().push(Position::Outer(i));
        }
        if let Some(error) = malformed {
            return Err(error);
        }
        for (i, e) in inner.iter().enumerate() {
            if e.key() == IMMUTABLE_PROPERTIES.0 {
                return Err(WireError::Property {
                    source: SequenceError::NestedImmutable,
                });
            }
            index.entry(e.key()).or_default().push(Position::Inner(i));
        }
        for (&key, places) in &index {
            if scope == Scope::Object && mandatory_track(key) {
                return Err(WireError::Property {
                    source: SequenceError::WrongScope { key },
                });
            }
            if let Some(rule) = L::rule(key) {
                if rule.scope != scope && rule.scope != Scope::Both {
                    return Err(WireError::Property {
                        source: SequenceError::WrongScope { key },
                    });
                }
                if !rule.repeatable && places.len() > 1 {
                    return Err(WireError::Property {
                        source: SequenceError::Duplicate { key },
                    });
                }
            }
        }
        Ok(Self {
            scope,
            outer,
            inner,
            index,
        })
    }
}
impl<B> PropertyIndex<B> {
    /// Mandatory track property identifiers across both lists, excluding GREASE.
    pub fn mandatory_keys(&self) -> impl Iterator<Item = u64> + '_ {
        self.index
            .keys()
            .copied()
            .filter(|key| mandatory_track(*key))
    }
    /// All instances, mutable list first, then immutable list.
    pub fn get(&self, key: u64) -> impl Iterator<Item = &KeyValue<B>> {
        self.index
            .get(&key)
            .into_iter()
            .flatten()
            .map(|p| match *p {
                Position::Outer(i) => &self.outer[i],
                Position::Inner(i) => &self.inner[i],
            })
    }
    pub(crate) fn object_entries(&self) -> Result<&[KeyValue<B>], WireError> {
        if self.scope != Scope::Object {
            for key in self.index.keys().copied() {
                if mandatory_track(key)
                    || CoreProperties::rule(key).is_some_and(|rule| rule.scope == Scope::Track)
                {
                    return Err(WireError::Property {
                        source: SequenceError::WrongScope { key },
                    });
                }
            }
        }
        Ok(&self.outer)
    }
    /// Estimated heap charge for the decoded vectors and cross-list index.
    /// Payload bytes are shared with the input and charged by its owner.
    /// Allow 96 bytes per distinct key for the map node and spare capacity.
    pub fn index_bytes(&self) -> Option<usize> {
        let entries = self.outer.capacity().checked_add(self.inner.capacity())?;
        let base = entries.checked_mul(core::mem::size_of::<KeyValue<B>>())?;
        self.index.values().try_fold(base, |sum, positions| {
            sum.checked_add(96)?.checked_add(
                positions
                    .capacity()
                    .checked_mul(core::mem::size_of::<Position>())?,
            )
        })
    }
    /// Original list including the opaque immutable block.
    pub fn entries(&self) -> &[KeyValue<B>] {
        &self.outer
    }
}
