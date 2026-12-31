//! Media over QUIC Transport (MOQT, `draft-ietf-moq-transport-23`) wire
//! format, transport traits, and endpoint session layer for Open Gensokyo
//! Network.
//!
//! This crate is a thin `no_std` (with `alloc`) umbrella over four protocol
//! subcrates (`mystia_wire`, `mystia_transport`, `mystia_transport_memory`,
//! and `mystia_session`), forbidding `unsafe` code. Depend on `mystia` for a
//! single entry point with Cargo feature selection, or depend on the
//! fine-grained `mystia_*` subcrates directly (for example, `mystia_transport`
//! alone when writing a custom transport adapter).
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental preview release tracking
//! `draft-ietf-moq-transport-23`. Public APIs and wire formats may change
//! before stability. Consumer builds require nightly Rust
//! (`nightly-2026-12-22`): `mystia_wire`, `mystia_transport_memory`, and
//! `mystia_session` use nightly language features directly
//! (`impl_trait_in_assoc_type`, plus `const_trait_impl` in `mystia_wire`), and `mystia_transport`
//! depends transitively on `nitori_call` and `nitori_io`.
//!
//! # Feature flags
//!
//! - `wire` *(enabled by default)*: re-exports `mystia_wire` as
//!   `mystia::wire`, implementing MOQT `draft-23` `vi64` integers, key-value
//!   pairs, parameters, control/request messages, subgroup headers, datagram
//!   headers, and error codes.
//! - `transport` *(enabled by default)*: re-exports `mystia_transport` as
//!   `mystia::transport`, defining protocol-neutral stream and datagram
//!   session transport traits (`Transport`, `ReceiveStream`, `SendStream`,
//!   `ReliableReset`, `StreamCredit`).
//! - `session` *(enabled by default; implies `wire` and `transport`)*:
//!   re-exports `mystia_session` as `mystia::session`, providing the
//!   bidirectional MOQT `draft-23` endpoint session driver and handles.
//! - `transport-memory` *(opt-in; implies `transport`)*: re-exports
//!   `mystia_transport_memory` as `mystia::transport_memory`, providing a
//!   deterministic in-memory peer-to-peer transport with fault injection.
//! - `std` *(enabled by default)*: forwards `std` to all enabled `mystia_*` crates,
//!   adding `MutexSynchronization` alongside `RefCellSynchronization`.
//!   Select each family explicitly at transport and session construction.
//!
//! # Module overview
//!
//! - `wire` (`feature = "wire"`): `vi64`, `kvp`, `params`, `message`,
//!   `stream`, `datagram`, `error_code`, `ErrorScope`, and
//!   `WireError`.
//! - `transport` (`feature = "transport"`): `Transport`, `StreamCredit`,
//!   `ReceiveStream`, `SendStream`, `ReliableReset`, `BidirectionalStream`,
//!   `DatagramLimits`, `Observation`, `SessionEnd`, `CloseState`, and
//!   `CommittedEnd`.
//! - `transport_memory` (`feature = "transport-memory"`): `pair`, `Pair`,
//!   `Config`, `MemoryTransport`, `MemoryReceive`, `MemorySend`,
//!   `MemoryDatagrams`, `PeerCode`, `MemoryError`, and `CloseError`.
//! - `session` (`feature = "session"`): `Session`, `SessionDriver`,
//!   `SessionHandle`, `StartedSession`, `Config`, `Role`, `Request`, `Track`,
//!   `Event`, `SubgroupReader`, `SubgroupWriter`, `ObjectPayload`,
//!   `ObjectPayloadSink`, `Delivery`, `DeliveryReport`, and session error
//!   types.
//!
//! # Examples
//!
//! Creating a deterministic in-memory transport pair for protocol tests:
//!
//! ```rust
//! # #[cfg(feature = "transport-memory")]
//! # fn main() {
//! use mystia::transport::{CloseState, Transport};
//! use mystia::transport_memory::{Config, Pair, RefCellSynchronization, pair};
//!
//! let Pair { first, second } = pair::<RefCellSynchronization>(Config::default());
//! assert_eq!(first.close_state(), CloseState::Open);
//! assert_eq!(second.close_state(), CloseState::Open);
//! # }
//! # #[cfg(not(feature = "transport-memory"))]
//! # fn main() {}
//! ```
//!
//! Complete asynchronous integration example (not run as an inline doctest
//! because it requires external `tokio` and `nitori_clock_tokio`
//! dependencies; see the repository `README.md` for the copy-pasteable
//! manifest and runnable walkthrough). With
//! `mystia = { version = "0.1.0-alpha.1", features = ["transport-memory"] }`,
//! `bytes = "1"`, `nitori_clock_tokio = "0.1.0-alpha.2"`, and
//! `tokio = { version = "1", features = ["macros", "rt", "time"] }`, this
//! establishes a client/server MOQT `draft-23` session, drives both
//! `SessionDriver` futures concurrently with a `SUBSCRIBE` + subgroup object
//! exchange, and shuts down cleanly:
//!
//! ```rust,ignore
//! use bytes::Bytes;
//! use mystia::session::{Config, Event, RefCellSynchronization, Role, Session, StartedSession, Track};
//! use mystia::transport::SessionEnd;
//! use mystia::transport_memory::{Config as MemoryConfig, Pair, pair};
//! use mystia::wire::{
//!     error_code::SessionCode,
//!     kvp::{CoreProperties, PropertyIndex, Scope},
//!     message::Message,
//!     stream::{ObjectHead, ObjectStatus, SubgroupHeader, SubgroupId},
//! };
//! use nitori_clock_tokio::TokioClock;
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let Pair { first, second } = pair::<RefCellSynchronization>(MemoryConfig::default());
//!     let clock = TokioClock;
//!
//!     let StartedSession { driver: client_driver, handle: client } = Session::new::<RefCellSynchronization, _, _>(
//!         first,
//!         clock,
//!         Config {
//!             role: Role::Client,
//!             ..Default::default()
//!         },
//!     )?;
//!     let StartedSession { driver: server_driver, handle: server } = Session::new::<RefCellSynchronization, _, _>(
//!         second,
//!         clock,
//!         Config {
//!             role: Role::Server,
//!             ..Default::default()
//!         },
//!     )?;
//!
//!     let track = Track {
//!         namespace: vec![Bytes::from_static(b"live")],
//!         name: Bytes::from_static(b"sound"),
//!     };
//!
//!     let (client_end, server_end, app_result) = tokio::join!(client_driver, server_driver, async {
//!         let result: Result<(), Box<dyn std::error::Error>> = async {
//!             let _ = tokio::try_join!(client.peer_setup(), server.peer_setup())?;
//!
//!             let mut sub = client.subscribe(track.clone(), vec![]).await?;
//!             let publisher = server.accept_request().await?;
//!             publisher.accept()?;
//!             assert!(matches!(
//!                 sub.next().await?,
//!                 Some(Event::Message(Message::SubscribeOk { .. }))
//!             ));
//!
//!             let mut writer = publisher
//!                 .open_subgroup(SubgroupHeader {
//!                     track_alias: publisher.alias().expect("assigned on accept").get(),
//!                     group_id: 17,
//!                     subgroup_id: SubgroupId::FirstObject,
//!                     priority: Some(25),
//!                     properties: true,
//!                     end_of_group: false,
//!                     first_object: true,
//!                 })
//!                 .await?;
//!             writer
//!                 .object(
//!                     ObjectHead {
//!                         object_id: 7,
//!                         length: 5,
//!                         properties: PropertyIndex::new::<CoreProperties>(vec![], Scope::Object)?,
//!                         status: ObjectStatus::Normal,
//!                     },
//!                     Bytes::from_static(b"hello"),
//!                 )
//!                 .await?;
//!             writer.finish()?;
//!
//!             let mut reader = client.accept_subgroup().await?;
//!             assert_eq!(reader.track(), &track);
//!             let obj = reader.next().await?.expect("object");
//!             assert_eq!(obj.collect(5).await?, Bytes::from_static(b"hello"));
//!             Ok(())
//!         }
//!         .await;
//!
//!         let code = if result.is_ok() {
//!             SessionCode::NO_ERROR
//!         } else {
//!             SessionCode::INTERNAL_ERROR
//!         };
//!         let close_result = client.close(code, Bytes::new()).await;
//!         result?;
//!         close_result?;
//!         Ok::<(), Box<dyn std::error::Error>>(())
//!     });
//!
//!     app_result?;
//!     assert!(matches!(client_end, SessionEnd::Local));
//!     assert!(matches!(server_end, SessionEnd::Peer { .. }));
//!     Ok(())
//! }
//! ```

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[cfg(test)]
extern crate std;

#[cfg(feature = "wire")]
pub use mystia_wire as wire;

#[cfg(feature = "transport")]
pub use mystia_transport as transport;

#[cfg(feature = "transport-memory")]
pub use mystia_transport_memory as transport_memory;

#[cfg(feature = "session")]
pub use mystia_session as session;
