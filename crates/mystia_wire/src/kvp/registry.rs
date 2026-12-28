//! Static ownership of extensible KVP registries.
use alloc::vec::Vec;
use core::marker::PhantomData;
use nitori_hetero::{
    list::{List, List0, NonEmpty},
    sum::{Sum, Sum0},
};
use nitori_tlv::ClaimedValues;

/// The contexts in which an entry may appear.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Setup options only.
    Setup,
    /// Track properties only.
    Track,
    /// Object properties only.
    Object,
    /// Both track and object properties.
    Both,
}
/// One contribution to a setup or properties registry.
pub trait Part {
    /// Absolute keys owned by this part.
    const CLAIMED: ClaimedValues<u64>;
    /// Permitted placement of a claimed key.
    fn scope(key: u64) -> Scope;
    /// Whether this key may appear repeatedly, including across property lists.
    fn repeatable(_key: u64) -> bool {
        false
    }
}
/// Draft-23 setup option ownership.
pub enum SetupOptions {}
impl Part for SetupOptions {
    const CLAIMED: ClaimedValues<u64> = ClaimedValues::new(&[1..=1, 3..=9]);
    fn scope(_: u64) -> Scope {
        Scope::Setup
    }
    fn repeatable(key: u64) -> bool {
        key == 3
    }
}
/// Draft-23 property ownership.
pub enum Properties {}
impl Part for Properties {
    const CLAIMED: ClaimedValues<u64> = ClaimedValues::new(&[
        2..=2,
        4..=4,
        6..=6,
        11..=11,
        14..=14,
        34..=34,
        48..=48,
        60..=60,
        62..=62,
    ]);
    fn scope(key: u64) -> Scope {
        match key {
            4 | 14 | 34 | 48 => Scope::Track,
            60 | 62 => Scope::Object,
            _ => Scope::Both,
        }
    }
}
/// Setup list without extensions.
pub type CoreSetupOptions = List![SetupOptions];
/// Property list without extensions.
pub type CoreProperties = List![Properties];

/// Indices into the original sequence claimed by one part.
pub struct Indices<P> {
    positions: Vec<usize>,
    part: PhantomData<P>,
}
impl<P> Indices<P> {
    /// Sequence positions in wire order.
    pub fn positions(&self) -> &[usize] {
        &self.positions
    }
}
/// Typed ownership of one absolute key.
pub struct Claim<P> {
    key: u64,
    part: PhantomData<P>,
}
impl<P> Claim<P> {
    /// Absolute key recognized by this alternative.
    pub fn key(&self) -> u64 {
        self.key
    }
}
/// Composition of parts. Construction evaluates the disjointness assertion.
///
/// ```compile_fail,E0080
/// use mystia_wire::kvp::{Registry, Properties};
/// use nitori_hetero::List;
/// type Overlap = List![Properties, Properties];
/// const _: () = Overlap::VALID;
/// ```
pub trait Registry: List {
    /// All claimed absolute keys.
    const CLAIMED: ClaimedValues<u64>;
    /// Fails at compile time when two parts own the same key.
    const VALID: ();
    /// Flat list of indices, one per part.
    type Slots: List;
    /// Alternative per part.
    type Owner: Sum;
    /// Find the owner, leaving unclaimed keys opaque.
    fn owner(key: u64) -> Option<Self::Owner>;
    /// Scope and repeatability of known keys.
    fn rule(key: u64) -> Option<Rule>;
    /// Make an empty index.
    fn slots() -> Self::Slots;
    /// Append an entry to its owner's slot.
    fn record(slots: &mut Self::Slots, key: u64, index: usize);
}
/// Constraints on one recognized key.
pub struct Rule {
    /// Permitted placement.
    pub scope: Scope,
    /// True if multiple instances may occur.
    pub repeatable: bool,
}
impl Registry for List0 {
    const CLAIMED: ClaimedValues<u64> = ClaimedValues::NONE;
    const VALID: () = ();
    type Slots = List0;
    type Owner = Sum0;
    fn owner(_: u64) -> Option<Sum0> {
        None
    }
    fn rule(_: u64) -> Option<Rule> {
        None
    }
    fn slots() -> List0 {
        List0
    }
    fn record(_: &mut List0, _: u64, _: usize) {}
}
macro_rules! registries {
    (empty $list:path) => {};
    (segment $l:ident::list::$list:ident; $rest:ident $tail:ident;
        ($head:ident $value:ident) $(($item:ident $other:ident))*) => {
        impl<P: Part, $($item,)* $rest: nitori_hetero::list::FullList, T: Registry>
            Registry for $l::list::$list<P, $($item,)* $rest>
        where
            Self: NonEmpty<Tail = T>,
            <T::Slots as List>::Prepended<Indices<P>>: NonEmpty<Head = Indices<P>, Tail = T::Slots>,
        {
            const CLAIMED: ClaimedValues<u64> = ClaimedValues::join(&P::CLAIMED, &T::CLAIMED);
            const VALID: () = {
                let () = T::VALID;
                assert!(P::CLAIMED.is_disjoint(&T::CLAIMED))
            };
            type Slots = <T::Slots as List>::Prepended<Indices<P>>;
            type Owner = <T::Owner as Sum>::Prepended<Claim<P>>;
            fn owner(key: u64) -> Option<Self::Owner> {
                let () = Self::VALID;
                if P::CLAIMED.contains(key) {
                    Some(T::Owner::inject_head(Claim {
                        key,
                        part: PhantomData,
                    }))
                } else {
                    T::owner(key).map(Sum::inject_tail)
                }
            }
            fn rule(key: u64) -> Option<Rule> {
                let () = Self::VALID;
                if P::CLAIMED.contains(key) {
                    Some(Rule {
                        scope: P::scope(key),
                        repeatable: P::repeatable(key),
                    })
                } else {
                    T::rule(key)
                }
            }
            fn slots() -> Self::Slots {
                T::slots().prepend(Indices {
                    positions: Vec::new(),
                    part: PhantomData,
                })
            }
            fn record(slots: &mut Self::Slots, key: u64, index: usize) {
                let mut parts = core::mem::replace(slots, Self::slots()).pop_head();
                if P::CLAIMED.contains(key) {
                    parts.head.positions.push(index)
                } else {
                    T::record(&mut parts.tail, key, index)
                }
                *slots = parts.tail.prepend(parts.head);
            }
        }
    };
}
nitori_hetero::for_list_shapes!(registries);
