//! Wire format for Media over QUIC Transport (`draft-ietf-moq-transport-23`).
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental preview release tracking
//! `draft-ietf-moq-transport-23`. Public APIs and wire encodings may change
//! before stability. Requires nightly Rust (`impl_trait_in_assoc_type` and
//! `const_trait_impl`). Also re-exported as `mystia::wire` from the
//! [`mystia`](https://docs.rs/mystia) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code.
//!
//! # Feature flags
//!
//! - `std` *(enabled by default)*: enables `std` support in `bytes`, `snafu`,
//!   `nitori_io`, `nitori_call`, and `nitori_codec`.
//!
//! # Modules and key types
//!
//! - [`vi64`]: MOQT §8.1 variable-length integers ([`vi64::VarInt`] and
//!   width-preserving [`vi64::VarIntField`]) with `nitori_codec` support.
//! - [`kvp`]: MOQT §8.3 key-value pairs, registries, property indexes, and
//!   streaming readers.
//! - [`params`]: message parameters, [`params::Location`],
//!   [`params::LocationFilter`], and authorization [`params::Token`]s.
//! - [`message`]: control and request [`message::Message`]s,
//!   [`message::MessageType`], [`message::DecodedMessage`], framing, and
//!   redirect validation.
//! - [`stream`]: data stream types ([`stream::StreamType`]), subgroup
//!   headers ([`stream::SubgroupHeader`]), object headers, and statuses.
//! - [`datagram`]: MOQT datagram headers and payloads
//!   ([`datagram::Datagram`], [`datagram::Content`]).
//! - [`error_code`]: typed error code wrappers ([`error_code::SessionCode`],
//!   [`error_code::RequestCode`], [`error_code::PublishDoneCode`],
//!   [`error_code::StreamCode`], [`error_code::NamespaceCode`]).
//! - Root diagnostics: [`ErrorScope`] and [`WireError`].
//!
//! # Example
//!
//! ```
//! use bytes::Bytes;
//! use mystia_wire::message::{Message, MessageType};
//!
//! let outgoing = Message::Goaway {
//!     uri: Bytes::from_static(b"https://example.org/moq"),
//!     timeout: 5_000,
//! };
//! let body = outgoing.encode_body()?;
//! let decoded = Message::decode_body(MessageType::Goaway, body)?;
//! assert_eq!(decoded.message, outgoing);
//! # Ok::<(), mystia_wire::WireError>(())
//! ```

#![no_std]
#![feature(impl_trait_in_assoc_type, const_trait_impl)]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

extern crate alloc;
#[cfg(test)]
extern crate std;

pub mod error_code;
mod fields;
pub mod kvp;
pub mod vi64;
pub use fields::{ErrorScope, WireError};
pub mod datagram;
pub mod message;
pub mod params;
pub mod stream;
