//! Count-delimited message parameters (§9.19). Their values are selected by
//! definition, independently of the parity of either key or delta.
use crate::fields::*;
use alloc::{collections::BTreeSet, vec::Vec};
use bytes::{Buf, Bytes};
use nitori_bytes::SplitTo;

/// An absolute group and object coordinate.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Location {
    /// Group identifier.
    pub group: u64,
    /// Object identifier within the group.
    pub object: u64,
}
impl Location {
    fn read(b: &mut impl Buf) -> Result<Self> {
        Ok(Self {
            group: number(b)?,
            object: number(b)?,
        })
    }
    fn write(self, out: &mut Vec<u8>) {
        put(out, self.group);
        put(out, self.object)
    }
}
/// The six location filter forms in Table 6.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocationFilter {
    /// No filtering.
    None,
    /// Start relative to the next group.
    Relative(u64),
    /// Absolute start without an explicit end.
    Start(Location),
    /// Inclusive end group, optionally limited to an object.
    Range {
        /// First position.
        start: Location,
        /// Inclusive absolute group.
        end_group: u64,
        /// Last object, if specified.
        end_object: Option<u64>,
    },
    /// The next object.
    Next,
}
impl LocationFilter {
    fn read(b: &mut impl Buf) -> Result<Self> {
        Ok(match number(b)? {
            0 => Self::None,
            1 => Self::Relative(number(b)?),
            2 => Self::Start(Location::read(b)?),
            kind @ (3 | 4) => {
                let start = Location::read(b)?;
                Self::Range {
                    start,
                    end_group: start
                        .group
                        .checked_add(number(b)?)
                        .ok_or(WireError::DeltaEncodingOverflow)?,
                    end_object: if kind == 4 { Some(number(b)?) } else { None },
                }
            }
            5 => Self::Next,
            _ => return Err(WireError::InvalidParameter { id: 33 }),
        })
    }
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::None => put(out, 0),
            Self::Next => put(out, 5),
            Self::Relative(n) => {
                put(out, 1);
                put(out, *n)
            }
            Self::Start(start) => {
                put(out, 2);
                start.write(out)
            }
            Self::Range {
                start,
                end_group,
                end_object,
            } => {
                put(out, if end_object.is_some() { 4 } else { 3 });
                start.write(out);
                put(
                    out,
                    end_group
                        .checked_sub(start.group)
                        .ok_or(WireError::InvalidParameter { id: 33 })?,
                );
                if let Some(n) = end_object {
                    put(out, *n)
                }
            }
        }
        Ok(())
    }
}
/// Authorization token structure (§8.9), before session alias processing.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum Token<B = Bytes> {
    /// Retire this alias.
    Delete(u64),
    /// Store an association.
    Register {
        /// Session alias.
        alias: u64,
        /// Token type.
        kind: u64,
        /// Remaining token bytes.
        value: B,
    },
    /// Refer to a previously registered value.
    UseAlias(u64),
    /// Use an explicit token once.
    UseValue {
        /// Token type.
        kind: u64,
        /// Remaining token bytes.
        value: B,
    },
}
impl<B: Buf> Token<B> {
    /// Decode a complete token without consulting the alias cache.
    pub fn decode(mut b: B) -> Result<Self> {
        let mut read = || number(&mut b).map_err(|_| WireError::MalformedAuthToken);
        Ok(match read()? {
            0 => {
                let v = read()?;
                if b.has_remaining() {
                    return Err(WireError::MalformedAuthToken);
                }
                Self::Delete(v)
            }
            1 => Self::Register {
                alias: read()?,
                kind: read()?,
                value: b,
            },
            2 => {
                let v = read()?;
                if b.has_remaining() {
                    return Err(WireError::MalformedAuthToken);
                }
                Self::UseAlias(v)
            }
            3 => Self::UseValue {
                kind: read()?,
                value: b,
            },
            _ => return Err(WireError::MalformedAuthToken),
        })
    }
}

macro_rules! parameters{
 ($($variant:ident=$id:literal => $ty:ty),+ $(,)?)=>{
 /// The 21 parameters of Table 14. Length-prefixed values retain their bytes.
 #[derive(Clone,Debug,PartialEq,Eq)]
 pub enum Parameter<B=Bytes>{$(
 #[doc=concat!("The ",stringify!($variant)," parameter (",stringify!($id),").")]
 $variant($ty)),+}
 impl<B> Parameter<B>{
 /// Absolute type, before delta encoding.
 pub fn id(&self)->u64{match self{$(Self::$variant(_)=>$id),+}}
 }
 }
}
parameters! {
 ObjectDeliveryTimeout=0x02=>u64,AuthorizationToken=0x03=>B,RendezvousTimeout=0x04=>u64,
 SubgroupDeliveryTimeout=0x06=>u64,Expires=0x08=>u64,LargestObject=0x09=>Location,
 FillTimeout=0x0a=>u64,Paused=0x11=>u8,SubscriberPriority=0x20=>u8,
 LocationFilter=0x21=>LocationFilter,GroupOrder=0x22=>u8,FillParameters=0x23=>Vec<Parameter<B>>,
 SubgroupFilter=0x25=>B,ObjectIdFilter=0x26=>B,PriorityFilter=0x27=>B,
 ObjectPropertyFilter=0x28=>B,TrackPropertyFilter=0x29=>B,NewGroupRequest=0x32=>u64,
 TrackNamespacePrefix=0x34=>Vec<B>,IncludeProperties=0x35=>u8,SubscribeTracksId=0x36=>u64,
}
/// Validate the range filters in one structurally decoded parameter block.
/// A bounded field ending inside a vi64 is a session error, even when an
/// earlier range was invalid. Each FILL_PARAMETERS has its own set space.
pub fn validate_filters<B: AsRef<[u8]>>(parameters: &[Parameter<B>]) -> Result<()> {
    use Parameter as P;
    let mut seen = BTreeSet::new();
    let mut invalid = false;
    for parameter in parameters {
        let mut b = match parameter {
            P::SubgroupFilter(raw)
            | P::ObjectIdFilter(raw)
            | P::PriorityFilter(raw)
            | P::ObjectPropertyFilter(raw)
            | P::TrackPropertyFilter(raw) => raw.as_ref(),
            P::FillParameters(children) => {
                match validate_filters(children) {
                    Err(WireError::InvalidFilter) => invalid = true,
                    other => other?,
                }
                continue;
            }
            _ => continue,
        };
        if !b.has_remaining() {
            continue;
        }
        let id = parameter.id();
        let set = byte(&mut b)?;
        let property = if matches!(id, 40 | 41) {
            let key = number(&mut b)?;
            invalid |= !key.is_multiple_of(2);
            Some(key)
        } else {
            None
        };
        invalid |= !seen.insert((id, set, property));
        let mut position = 0u64;
        while b.has_remaining() {
            let delta = number(&mut b)?;
            if let Some(next) = position.checked_add(delta) {
                position = next;
                invalid |= id == 39 && position > 255;
            } else {
                invalid = true
            }
        }
    }
    if invalid {
        Err(WireError::InvalidFilter)
    } else {
        Ok(())
    }
}
/// Decode a parameter count and that many values, leaving subsequent fields.
/// This structural pass preserves all token and filter bytes. Run
/// [`validate_filters`] after checking the enclosing message boundary.
pub fn decode<B: Buf + SplitTo + AsRef<[u8]>>(b: &mut B) -> Result<Vec<Parameter<B>>> {
    read(b, false)
}
fn read<B: Buf + SplitTo + AsRef<[u8]>>(b: &mut B, fill: bool) -> Result<Vec<Parameter<B>>> {
    let mut result = Vec::new();
    let mut id = 0;
    for i in 0..number(b)? {
        id = parameter_id(id, number(b)?, fill, i == 0)?;
        result.push(if id == 35 {
            Parameter::FillParameters(read(b, true)?)
        } else {
            parameter_value(b, id)?
        });
    }
    Ok(result)
}

pub(crate) fn parameter_id(previous: u64, delta: u64, fill: bool, first: bool) -> Result<u64> {
    let id = previous
        .checked_add(delta)
        .ok_or(WireError::DeltaEncodingOverflow)?;
    if fill && !matches!(id,10|32..=34|37..=40) {
        return Err(WireError::InvalidParameter { id });
    }
    if delta == 0 && !first && !matches!(id, 3 | 37..=41) {
        return Err(WireError::DuplicateParameter { id });
    }
    Ok(id)
}

// FILL_PARAMETERS has its own counted list. All other values have a
// bounded number of fields regardless of the size of the parameter list.
pub(crate) fn parameter_value<B: Buf + SplitTo + AsRef<[u8]>>(
    b: &mut B,
    id: u64,
) -> Result<Parameter<B>> {
    use Parameter as P;
    Ok(match id {
        2 => P::ObjectDeliveryTimeout(number(b)?),
        3 => {
            let raw = binary(b, u64::MAX)?;
            Token::decode(raw.as_ref())?;
            P::AuthorizationToken(raw)
        }
        4 => P::RendezvousTimeout(number(b)?),
        6 => P::SubgroupDeliveryTimeout(number(b)?),
        8 => P::Expires(number(b)?),
        9 => P::LargestObject(Location::read(b)?),
        10 => P::FillTimeout(number(b)?),
        17 | 34 | 53 => match (id, byte(b)?) {
            (17, v @ 0..=1) => P::Paused(v),
            (34, v @ 1..=2) => P::GroupOrder(v),
            (53, v @ 0..=1) => P::IncludeProperties(v),
            _ => return Err(WireError::InvalidParameter { id }),
        },
        32 => P::SubscriberPriority(byte(b)?),
        33 => P::LocationFilter(LocationFilter::read(b)?),
        37..=41 => {
            let raw = binary(b, u64::MAX)?;
            match id {
                37 => P::SubgroupFilter(raw),
                38 => P::ObjectIdFilter(raw),
                39 => P::PriorityFilter(raw),
                40 => P::ObjectPropertyFilter(raw),
                _ => P::TrackPropertyFilter(raw),
            }
        }
        50 => P::NewGroupRequest(number(b)?),
        52 => P::TrackNamespacePrefix(namespace(b)?),
        54 => P::SubscribeTracksId(number(b)?),
        _ => return Err(WireError::UnknownParameter { id }),
    })
}
pub(crate) fn write<B: AsRef<[u8]>>(
    out: &mut Vec<u8>,
    items: &[Parameter<B>],
    fill: bool,
) -> Result<()> {
    use Parameter::*;
    put(out, items.len() as u64);
    let mut prev = 0;
    for p in items {
        let id = p.id();
        put(out, id.checked_sub(prev).ok_or(WireError::ParameterOrder)?);
        prev = id;
        match p {
            ObjectDeliveryTimeout(n)
            | RendezvousTimeout(n)
            | SubgroupDeliveryTimeout(n)
            | Expires(n)
            | FillTimeout(n)
            | NewGroupRequest(n)
            | SubscribeTracksId(n) => put(out, *n),
            AuthorizationToken(b)
            | SubgroupFilter(b)
            | ObjectIdFilter(b)
            | PriorityFilter(b)
            | ObjectPropertyFilter(b)
            | TrackPropertyFilter(b) => append(out, b),
            Paused(v) | SubscriberPriority(v) | GroupOrder(v) | IncludeProperties(v) => {
                out.push(*v)
            }
            LargestObject(pos) => pos.write(out),
            LocationFilter(loc) => loc.write(out)?,
            TrackNamespacePrefix(fields) => put_namespace(out, fields),
            FillParameters(children) => {
                if fill {
                    return Err(WireError::InvalidParameter { id });
                }
                write(out, children, true)?
            }
        }
    }
    Ok(())
}
