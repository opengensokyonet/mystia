//! Wire format for Media over QUIC Transport (`draft-ietf-moq-transport-23`).

#![no_std]
#![feature(impl_trait_in_assoc_type, const_trait_impl)]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

extern crate alloc;

pub mod error_code;
mod fields;
pub mod kvp;
pub mod vi64;
pub use fields::{Binary, ErrorScope, WireError};
pub mod datagram;
pub mod message;
pub mod params;
pub mod stream;
