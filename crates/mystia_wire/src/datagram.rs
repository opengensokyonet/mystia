//! Object datagrams have no subgroup identifier.
use crate::{fields::*, kvp::*, stream::ObjectStatus};
use alloc::vec::Vec;
use bytes::{Buf, Bytes};
use nitori_bytes::SplitTo;
/// Exactly one of a status or an implicit-length payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Content<B = Bytes> {
    /// An explicit status without a payload.
    Status(ObjectStatus),
    /// An object with implicit normal status.
    Object {
        /// Entire remainder of the datagram.
        payload: B,
        /// This is the group's largest object.
        end_of_group: bool,
    },
}
/// A classified datagram with padding discarded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Datagram<B = Bytes> {
    /// No retained bytes.
    Padding,
    /// Object or status datagram.
    Object {
        /// Subscription alias.
        track_alias: u64,
        /// Absolute group identifier.
        group_id: u64,
        /// Absolute object identifier.
        object_id: u64,
        /// None inherits the subscription priority.
        priority: Option<u8>,
        /// Indexed properties or a malformed-track diagnosis (§12.1).
        /// Check this result before delivering or caching the object.
        properties: Result<PropertyIndex<B>>,
        /// Status or payload.
        content: Content<B>,
    },
}
impl<B: Buf + SplitTo + Clone> Datagram<B> {
    /// Decode a complete datagram. Session violations fail decoding.
    /// Track violations retain the alias and object location in the result.
    pub fn decode(b: B) -> Result<Self> {
        Ok(Self::decode_with_property_size(b)?.value)
    }
    /// Decode and retain the actual property length, including non-minimal encodings.
    pub fn decode_with_property_size(b: B) -> Result<WithPropertySize<Self>> {
        Self::parse(b).map_err(WireError::object)
    }
    fn parse(mut b: B) -> Result<WithPropertySize<Self>> {
        let f = number(&mut b)?;
        if f == 0x132b3e29 {
            return Ok(WithPropertySize {
                value: Self::Padding,
                property_size: 0,
            });
        }
        if f & !0x2f != 0 || f & 34 == 34 {
            return Err(WireError::InvalidStreamHeader);
        }
        let track_alias = number(&mut b)?;
        let group_id = number(&mut b)?;
        let object_id = if f & 4 == 0 { number(&mut b)? } else { 0 };
        let priority = if f & 8 == 0 {
            Some(byte(&mut b)?)
        } else {
            None
        };
        let mut property_size = 0;
        let entries = if f & 1 != 0 {
            // The complete datagram is the outer bound.
            property_size = number(&mut b)?;
            let raw = take(&mut b, property_size)?;
            if !raw.has_remaining() {
                return Err(WireError::EmptyDatagramProperties);
            }
            decode_list(raw)?
        } else {
            Vec::new()
        };
        let content = if f & 32 != 0 {
            let status = ObjectStatus::try_from(number(&mut b)?)?;
            end(&b)?;
            status.check_properties(&entries)?;
            Content::Status(status)
        } else {
            Content::Object {
                payload: b,
                end_of_group: f & 2 != 0,
            }
        };
        Ok(WithPropertySize {
            property_size,
            value: Self::Object {
                track_alias,
                group_id,
                object_id,
                priority,
                properties: PropertyIndex::with_diagnostics(entries, Scope::Object)?,
                content,
            },
        })
    }
}
impl<B: AsRef<[u8]>> Datagram<B> {
    /// Encode using implicit zero IDs when possible. Padding has no additional bytes.
    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.encode_with_property_size()?.value)
    }
    /// Encode and report the property block length used in the datagram.
    pub fn encode_with_property_size(&self) -> Result<WithPropertySize<Vec<u8>>> {
        let mut out = Vec::new();
        let mut property_size = 0;
        let Self::Object {
            track_alias,
            group_id,
            object_id,
            priority,
            properties,
            content,
        } = self
        else {
            put(&mut out, 0x132b3e29);
            return Ok(WithPropertySize {
                value: out,
                property_size,
            });
        };
        let props = properties
            .as_ref()
            .map_err(Clone::clone)?
            .object_entries()?;
        let mut flags = u8::from(!props.is_empty())
            | (u8::from(*object_id == 0) << 2)
            | (u8::from(priority.is_none()) << 3);
        flags |= match content {
            Content::Object { end_of_group, .. } => u8::from(*end_of_group) << 1,
            Content::Status(status) => {
                status.check_properties(props)?;
                32
            }
        };
        out.push(flags);
        put(&mut out, *track_alias);
        put(&mut out, *group_id);
        if *object_id != 0 {
            put(&mut out, *object_id)
        }
        if let Some(p) = priority {
            out.push(*p)
        }
        if !props.is_empty() {
            property_size = write_properties(&mut out, props)?;
        }
        match content {
            Content::Object { payload, .. } => out.extend_from_slice(payload.as_ref()),
            Content::Status(s) => put(&mut out, *s as u64),
        }
        Ok(WithPropertySize {
            value: out,
            property_size,
        })
    }
}
