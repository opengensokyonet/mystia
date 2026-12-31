//! Static ownership of extensible KVP registries.
use alloc::vec::Vec;
use core::marker::PhantomData;
use nitori_hetero::{
    list::{FullList, List, List0},
    sum::{FullSum, Sum, Sum0},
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
///
/// First use also checks claims across segment boundaries, even if the
/// caller never reads [`Registry::VALID`] explicitly.
///
/// ```compile_fail,E0080
/// use mystia_wire::kvp::{Part, Properties, Registry, Scope};
/// use nitori_hetero::List;
/// use nitori_tlv::ClaimedValues;
/// enum Empty {}
/// impl Part for Empty {
///     const CLAIMED: ClaimedValues<u64> = ClaimedValues::NONE;
///     fn scope(_: u64) -> Scope { Scope::Both }
/// }
/// type Overlap = List![Properties, Empty, Empty, Empty, Empty, Empty, Empty, Properties];
/// let _ = Overlap::slots();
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
// Compare each part with its peers and the union of all later segments.
// The tail checks its own internal overlaps.
const fn disjoint(claims: &[&ClaimedValues<u64>]) -> bool {
    let mut i = 0;
    while i < claims.len() {
        let mut j = i + 1;
        while j < claims.len() {
            if !claims[i].is_disjoint(claims[j]) {
                return false;
            }
            j += 1;
        }
        i += 1;
    }
    true
}

macro_rules! registries {
    (@join $rest:ident;) => { $rest::CLAIMED };
    (@join $rest:ident; $first:ident, $($item:ident,)*) => {
        ClaimedValues::Join(&$first::CLAIMED, &registries!(@join $rest; $($item,)*))
    };
    (empty $list:path, $sum:path) => {};
    (segment $l:ident::list::$list:ident, $s:ident::sum::$sum:ident;
        $rest:ident $tail:ident, $remaining:ident $next:ident;
        $(($item:ident $ty:ident $value:ident $variant:ident $index:literal))+) => {
        impl<$($item: Part,)+ $rest> Registry for $l::list::$list<$($item,)+ $rest>
        where
            $rest: FullList + Registry<Slots: FullList, Owner: FullSum>,
        {
            const CLAIMED: ClaimedValues<u64> = {
                let () = Self::VALID;
                registries!(@join $rest; $($item,)+)
            };
            const VALID: () = const {
                let () = $rest::VALID;
                assert!(disjoint(&[$(&$item::CLAIMED,)+ &$rest::CLAIMED]), "overlapping KVP claims");
            };
            type Slots = $l::list::$list<$(Indices<$item>,)+ $rest::Slots>;
            type Owner = $s::sum::$sum<$(Claim<$item>,)+ $rest::Owner>;

            fn owner(key: u64) -> Option<Self::Owner> {
                let () = Self::VALID;
                $(if $item::CLAIMED.contains(key) {
                    return Some($s::sum::$sum::$variant(Claim { key, part: PhantomData }));
                })+
                $rest::owner(key).map($s::sum::$sum::$next)
            }
            fn rule(key: u64) -> Option<Rule> {
                let () = Self::VALID;
                $(if $item::CLAIMED.contains(key) {
                    return Some(Rule {
                        scope: $item::scope(key),
                        repeatable: $item::repeatable(key),
                    });
                })+
                $rest::rule(key)
            }
            fn slots() -> Self::Slots {
                let () = Self::VALID;
                $l::list::$list($(Indices::<$item> {
                    positions: Vec::new(),
                    part: PhantomData,
                },)+ $rest::slots())
            }
            fn record(slots: &mut Self::Slots, key: u64, index: usize) {
                let () = Self::VALID;
                let $l::list::$list($($value,)+ $tail) = slots;
                $(if $item::CLAIMED.contains(key) {
                    $value.positions.push(index);
                    return;
                })+
                $rest::record($tail, key, index);
            }
        }
    };
}
nitori_hetero::for_list_sum_shapes!(registries);
