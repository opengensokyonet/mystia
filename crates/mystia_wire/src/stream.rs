//! Unidirectional classification and subgroup headers.
use crate::{fields::*, kvp::*};
use alloc::vec::Vec;
use bytes::{Buf, Bytes};
use nitori_bytes::SplitTo;

/// Table 2. Discard padding until FIN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamType {
    /// Fetch header.
    Fetch,
    /// A subgroup with validated type flags.
    Subgroup(SubgroupFlags),
    /// The type already consumed the first SETUP field.
    Setup,
    /// No semantic content.
    Padding,
}
/// A validated subgroup flag word.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubgroupFlags(u8);
impl TryFrom<u64> for StreamType {
    type Error = WireError;
    fn try_from(n: u64) -> Result<Self> {
        Ok(match n {
            5 => Self::Fetch,
            0x2f00 => Self::Setup,
            0x132b3e28 => Self::Padding,
            0..=127 if n & 16 != 0 && n & 6 != 6 => Self::Subgroup(SubgroupFlags(n as u8)),
            _ => return Err(WireError::InvalidStreamHeader),
        })
    }
}
/// How to recover the subgroup identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubgroupId {
    /// Omitted, equivalent to zero.
    Zero,
    /// Same as the first object identifier.
    FirstObject,
    /// Explicitly encoded.
    Explicit(u64),
}
/// Stream-wide context for subsequent object headers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubgroupHeader {
    /// Subscription alias.
    pub track_alias: u64,
    /// Group identifier.
    pub group_id: u64,
    /// Mode and optional explicit subgroup identifier.
    pub subgroup_id: SubgroupId,
    /// Omitted when inherited.
    pub priority: Option<u8>,
    /// Every object has a property length.
    pub properties: bool,
    /// FIN identifies the final object of this group.
    pub end_of_group: bool,
    /// First object was the first published by the origin.
    pub first_object: bool,
}
impl SubgroupHeader {
    /// Decode after classification, leaving the first object untouched.
    pub fn decode(flags: SubgroupFlags, b: &mut (impl Buf + Clone)) -> Result<Self> {
        header(b, |b| {
            let f = flags.0;
            Ok(Self {
                track_alias: number(b)?,
                group_id: number(b)?,
                subgroup_id: match f & 6 {
                    0 => SubgroupId::Zero,
                    2 => SubgroupId::FirstObject,
                    _ => SubgroupId::Explicit(number(b)?),
                },
                priority: if f & 32 == 0 { Some(byte(b)?) } else { None },
                properties: f & 1 != 0,
                end_of_group: f & 8 != 0,
                first_object: f & 64 != 0,
            })
        })
    }
    /// Encode the complete stream header, including its discriminator.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let mode = match self.subgroup_id {
            SubgroupId::Zero => 0,
            SubgroupId::FirstObject => 2,
            SubgroupId::Explicit(_) => 4,
        };
        out.push(
            16 | mode
                | u8::from(self.properties)
                | (u8::from(self.end_of_group) << 3)
                | (u8::from(self.priority.is_none()) << 5)
                | (u8::from(self.first_object) << 6),
        );
        put(&mut out, self.track_alias);
        put(&mut out, self.group_id);
        if let SubgroupId::Explicit(id) = self.subgroup_id {
            put(&mut out, id)
        }
        if let Some(p) = self.priority {
            out.push(p)
        }
        out
    }
}
/// Registered object statuses (§11.1.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u64)]
pub enum ObjectStatus {
    /// An ordinary object, possibly empty.
    Normal = 0,
    /// No object at this or a later ID in this group.
    EndOfGroup = 3,
    /// No object at this or a later location.
    EndOfTrack = 4,
}
impl TryFrom<u64> for ObjectStatus {
    type Error = WireError;
    fn try_from(v: u64) -> Result<Self> {
        match v {
            0 => Ok(Self::Normal),
            3 => Ok(Self::EndOfGroup),
            4 => Ok(Self::EndOfTrack),
            _ => Err(WireError::InvalidObjectStatus),
        }
    }
}
impl ObjectStatus {
    pub(crate) fn check_properties<B>(self, entries: &[KeyValue<B>]) -> Result<()> {
        if self != Self::Normal && !entries.is_empty() {
            return Err(WireError::InvalidObjectStatus);
        }
        Ok(())
    }
}
/// An object header without its payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectHead<B = Bytes> {
    /// Absolute object identifier.
    pub object_id: u64,
    /// Properties, including immutable bytes.
    pub properties: PropertyIndex<B>,
    /// Remaining payload byte count.
    pub length: u64,
    /// Implicitly normal for a nonempty payload.
    pub status: ObjectStatus,
}
impl<B: Buf + SplitTo + Clone> ObjectHead<B> {
    /// Decode a single header and commit its ID only on success. Supply None
    /// for the first object and skip the payload before reading another header.
    /// The limit bounds the entire property block in bytes. On any failure
    /// both cursors are unchanged. Retry only on [`WireError::NeedMore`].
    pub fn decode(
        b: &mut B,
        properties: bool,
        previous: &mut Option<u64>,
        property_limit: u64,
    ) -> Result<Self> {
        header(b, |b| {
            let delta = number(b)?;
            let object_id = match *previous {
                None => delta,
                Some(id) => id
                    .checked_add(delta)
                    .and_then(|v| v.checked_add(1))
                    .ok_or(WireError::DeltaEncodingOverflow)?,
            };
            let entries = if properties {
                decode_list(binary(b, property_limit)?).map_err(WireError::object)?
            } else {
                Vec::new()
            };
            let length = number(b)?;
            let status = if length == 0 {
                number(b)?.try_into()?
            } else {
                ObjectStatus::Normal
            };
            status.check_properties(&entries)?;
            let properties = PropertyIndex::new::<CoreProperties>(entries, Scope::Object)?;
            *previous = Some(object_id);
            Ok(Self {
                object_id,
                properties,
                length,
                status,
            })
        })
    }
}
impl<B: AsRef<[u8]>> ObjectHead<B> {
    /// Encode the header relative to the previous absolute object ID.
    pub fn encode(&self, properties: bool, previous: Option<u64>) -> Result<Vec<u8>> {
        Ok(self.encode_with_property_size(properties, previous)?.value)
    }
    /// Encode and report the property block length used in the header.
    pub fn encode_with_property_size(
        &self,
        properties: bool,
        previous: Option<u64>,
    ) -> Result<WithPropertySize<Vec<u8>>> {
        let mut out = Vec::new();
        let mut property_size = 0;
        let delta = match previous {
            None => self.object_id,
            Some(n) => self
                .object_id
                .checked_sub(n)
                .and_then(|v| v.checked_sub(1))
                .ok_or(WireError::ObjectOrder)?,
        };
        put(&mut out, delta);
        let entries = self.properties.object_entries()?;
        self.status.check_properties(entries)?;
        if self.status != ObjectStatus::Normal && self.length != 0 {
            return Err(WireError::InvalidObjectStatus);
        }
        if properties {
            property_size = write_properties(&mut out, entries)?;
        } else if !entries.is_empty() {
            return Err(WireError::PropertiesDisabled);
        }
        put(&mut out, self.length);
        if self.length == 0 {
            put(&mut out, self.status as u64)
        }
        Ok(WithPropertySize {
            value: out,
            property_size,
        })
    }
}
