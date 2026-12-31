# mystia

Media over QUIC Transport (MOQT, `draft-ietf-moq-transport-23`) for [Open Gensokyo Network](https://github.com/opengensokyonet), administratively supported by Starspun Works.

`mystia` is a standalone Media over QUIC Transport (`draft-ietf-moq-transport-23`) implementation organized as four protocol subcrates plus the umbrella crate. It provides the MOQT `draft-23` wire format, protocol-neutral stream and datagram session transport traits, a deterministic in-memory transport with fault injection for protocol verification, and an endpoint session layer driven by `nitori_driver`. Because the session layer programs against `mystia_transport`, it is decoupled from concrete QUIC or HTTP/3/WebTransport stacks (it does not depend on `hatate`). All crates support `no_std` with `alloc` and forbid `unsafe` code.

> **Early preview (`0.1.0-alpha.1`):** All crates in this repository are experimental preview releases tracking an evolving IETF draft (`draft-ietf-moq-transport-23`). Public APIs, wire details, and feature sets may change before stability. Nightly Rust (`nightly-2026-12-22`) is required across consumer builds (see [Development](#development)). Concrete QUIC and WebTransport transport adapters are not included in this release.

Source: [opengensokyonet/mystia](https://github.com/opengensokyonet/mystia).

## Crates

| Crate | Purpose | `no_std` |
| --- | --- | --- |
| [`mystia`](crates/mystia/README.md) | Thin umbrella crate re-exporting all four protocol subcrates behind Cargo features. | yes (`alloc`) |
| [`mystia_wire`](crates/mystia_wire/README.md) | MOQT `draft-23` wire format: `vi64` variable-length integers, §8.3 key-value pairs, parameters, control/request messages, subgroup stream headers, datagram headers, and error codes. | yes (`alloc`; default `std`) |
| [`mystia_transport`](crates/mystia_transport/README.md) | Protocol-neutral stream and datagram session transport traits (`Transport`, `ReceiveStream`, `SendStream`, `ReliableReset`, `StreamCredit`) shared across memory, QUIC, and WebTransport backends. | yes (`alloc`; default `std`) |
| [`mystia_transport_memory`](crates/mystia_transport_memory/README.md) | Deterministic in-memory peer-to-peer implementation of `mystia_transport` with bounded windows, manual acknowledgement/close control, and fault injection. | yes (`alloc`; default `std`) |
| [`mystia_session`](crates/mystia_session/README.md) | Bidirectional MOQT `draft-23` endpoint session layer (`Session`, `SessionDriver`, `SessionHandle`, requests, tracks, subgroups, and datagrams) driven by `nitori_driver`. | yes (`alloc`; default `std`) |

### Choosing between `mystia` and individual crates

- **Use `mystia`** when you want one dependency exposing `mystia::wire`, `mystia::transport`, `mystia::session`, and optionally `mystia::transport_memory`.
- **Use fine-grained subcrates directly** when implementing a custom transport adapter (`mystia_transport` has minimal coupling and no nightly syntax of its own, though consumer builds still require `nightly-2026-12-22` through its transitive `nitori_call`/`nitori_io` dependencies) or when you only need MOQT wire encoding and decoding (`mystia_wire`).

## Installation

The default features are `std`, `wire`, `transport`, and `session`. For `no_std + alloc`, set `default-features = false` and select modules explicitly, for example `features = ["session"]`.

```toml
[dependencies]
mystia = "0.1.0-alpha.1"
```

With `std` and the in-memory transport for local testing:

```toml
[dependencies]
mystia = { version = "0.1.0-alpha.1", features = ["transport-memory"] }
```

Or depend on an individual crate directly:

```toml
[dependencies]
mystia_transport = "0.1.0-alpha.1"
```

## Quick start

Choose synchronization separately for the transport and session. The example uses `RefCellSynchronization` on one thread. With `std`, use `pair::<MutexSynchronization>` and `Session::new::<MutexSynchronization, _, _>` for cross-thread use when the transport, clock, and stored diagnostics support it.

### End-to-end MOQT `draft-23` session over `mystia::transport_memory`

**Runnable example** — `Session::new` returns `StartedSession` and requires a `MonotonicClock + 'static` (here `TokioClock`). Both `client_driver` and `server_driver` must be polled concurrently with application operations until the session closes.

Direct Cargo dependencies:

```toml
[dependencies]
bytes = "1"
mystia = { version = "0.1.0-alpha.1", features = ["transport-memory"] }
nitori_clock_tokio = "0.1.0-alpha.2"
tokio = { version = "1", features = ["macros", "rt", "time"] }
```

```rust
use bytes::Bytes;
use mystia::session::{Config, Event, RefCellSynchronization, Role, Session, StartedSession, Track};
use mystia::transport::SessionEnd;
use mystia::transport_memory::{Config as MemoryConfig, Pair, pair};
use mystia::wire::{
    datagram::{Content, Datagram},
    error_code::SessionCode,
    kvp::{CoreProperties, PropertyIndex, Scope},
    message::Message,
    stream::{ObjectHead, ObjectStatus, SubgroupHeader, SubgroupId},
};
use nitori_clock_tokio::TokioClock;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let Pair { first, second } = pair::<RefCellSynchronization>(MemoryConfig::default());
    let clock = TokioClock;

    let StartedSession { driver: client_driver, handle: client } = Session::new::<RefCellSynchronization, _, _>(
        first,
        clock,
        Config {
            role: Role::Client,
            ..Default::default()
        },
    )?;
    let StartedSession { driver: server_driver, handle: server } = Session::new::<RefCellSynchronization, _, _>(
        second,
        clock,
        Config {
            role: Role::Server,
            ..Default::default()
        },
    )?;

    let track = Track {
        namespace: vec![Bytes::from_static(b"live")],
        name: Bytes::from_static(b"sound"),
    };

    // Drive both session drivers concurrently with application operations and clean shutdown.
    let (client_end, server_end, app_result) = tokio::join!(client_driver, server_driver, async {
        let result: Result<(), Box<dyn std::error::Error>> = async {
            // Wait for both sides to finish SETUP negotiation.
            let _ = tokio::try_join!(client.peer_setup(), server.peer_setup())?;

            // Client subscribes; server accepts explicitly after authorization.
            let mut sub = client.subscribe(track.clone(), vec![]).await?;
            let publisher = server.accept_request().await?;
            publisher.accept()?;
            assert!(matches!(
                sub.next().await?,
                Some(Event::Message(Message::SubscribeOk { .. }))
            ));

            // Publisher opens a subgroup stream and writes both streamed and whole objects.
            let alias = publisher.alias().expect("assigned on accept").get();
            let mut writer = publisher
                .open_subgroup(SubgroupHeader {
                    track_alias: alias,
                    group_id: 17,
                    subgroup_id: SubgroupId::FirstObject,
                    priority: Some(25),
                    properties: true,
                    end_of_group: false,
                    first_object: true,
                })
                .await?;

            let object_head = |object_id, length| -> Result<ObjectHead, mystia::wire::WireError> {
                Ok(ObjectHead {
                    object_id,
                    length,
                    properties: PropertyIndex::new::<CoreProperties>(vec![], Scope::Object)?,
                    status: ObjectStatus::Normal,
                })
            };

            {
                let mut sink = writer.begin(object_head(7, 6)?).await?;
                sink.write(Bytes::from_static(b"abc")).await?;
                sink.write(Bytes::from_static(b"def")).await?;
            }
            writer
                .object(object_head(12, 3)?, Bytes::from_static(b"end"))
                .await?;
            writer.finish()?;

            // Subscriber receives the subgroup stream and collects each object payload.
            let mut reader = client.accept_subgroup().await?;
            assert_eq!(reader.track(), &track);
            assert_eq!(reader.header().group_id, 17);

            let first_obj = reader.next().await?.expect("first object");
            assert_eq!(first_obj.collect(6).await?, Bytes::from_static(b"abcdef"));

            let second_obj = reader.next().await?.expect("second object");
            assert_eq!(second_obj.head.object_id, 12);
            assert_eq!(second_obj.collect(3).await?, Bytes::from_static(b"end"));
            assert!(reader.next().await?.is_none());

            // Publisher can also send MOQT object datagrams on the same track alias.
            let datagram = Datagram::Object {
                track_alias: alias,
                group_id: 37,
                object_id: 4,
                priority: Some(2),
                properties: Ok(PropertyIndex::new::<CoreProperties>(vec![], Scope::Object)?),
                content: Content::Object {
                    payload: Bytes::from_static(b"data"),
                    end_of_group: false,
                },
            };
            publisher.send_datagram(datagram.clone()).await?;
            assert_eq!(client.receive_datagram().await?, datagram);
            Ok(())
        }
        .await;

        let code = if result.is_ok() {
            SessionCode::NO_ERROR
        } else {
            SessionCode::INTERNAL_ERROR
        };
        let close_result = client.close(code, Bytes::new()).await;
        result?;
        close_result?;
        Ok::<(), Box<dyn std::error::Error>>(())
    });

    app_result?;
    assert!(matches!(client_end, SessionEnd::Local));
    assert!(matches!(server_end, SessionEnd::Peer { .. }));
    Ok(())
}
```

### Session operations and `PUBLISH_NAMESPACE`

`SessionHandle` separates track subscriptions, active publications, and namespace announcements:

| Operation | Semantics |
| --- | --- |
| `subscribe` | Subscribe to a specific `Track` (namespace + track name). |
| `publish` | Proactively offer a specific `Track` for publication. |
| `publish_namespace` | Advertise a namespace prefix independently of individual tracks; a peer may hold multiple independent announcements for the same prefix, each with its own update, cancellation, and rejection lifecycle. |
| `open_subgroup` | Open a unidirectional subgroup object stream on an established request. |
| `send_datagram` | Send an unreliable MOQT object datagram on an established request. |

See [`crates/mystia_session/README.md`](crates/mystia_session/README.md) and [`crates/mystia_session/tests/session.rs`](crates/mystia_session/tests/session.rs) for a complete runnable `PUBLISH_NAMESPACE` example demonstrating multiple independent announcements for the same prefix.

### Encoding and decoding a MOQT wire message (`mystia::wire`)

**Runnable example** — requires `bytes = "1"` and `mystia = "0.1.0-alpha.1"` (default features):

```rust
use bytes::Bytes;
use mystia::wire::message::{Message, MessageType};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let outgoing = Message::Goaway {
        uri: Bytes::from_static(b"https://example.org/moq"),
        timeout: 5_000,
    };

    let encoded = outgoing.encode_body()?;
    let decoded = Message::decode_body(MessageType::Goaway, encoded)?;
    assert_eq!(decoded.message, outgoing);
    Ok(())
}
```

For full runnable bidirectional session tests covering `PUBLISH`, `SUBSCRIBE`, `PUBLISH_NAMESPACE`, `REQUEST_UPDATE`, subgroup streaming, datagrams, flow-control windows, and drain lifecycles, see [`crates/mystia_session/tests/session.rs`](crates/mystia_session/tests/session.rs), [`crates/mystia_session/tests/session/lifecycle.rs`](crates/mystia_session/tests/session/lifecycle.rs), and [`crates/mystia_wire/tests/codec.rs`](crates/mystia_wire/tests/codec.rs).

## Specifications

| Specification | Status | Crates | Notes |
| --- | --- | --- | --- |
| [draft-ietf-moq-transport-23](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/23/) Media over QUIC Transport | In progress | `mystia_wire`, `mystia_session` | Covers the `no_std + alloc` wire format, protocol-neutral transport traits, deterministic in-memory transport, and bidirectional publish/subscribe and `PUBLISH_NAMESPACE` endpoint session layer over an already negotiated transport. Concrete QUIC and WebTransport transport adapters are not included in this release. |

## Development

Install [rustup](https://rustup.rs/) and Python 3. `rust-toolchain.toml` pins `nightly-2026-12-22` with `rustfmt`, `clippy`, and the `x86_64-unknown-none` target. Run commands from the repository root so `rustup` selects the pinned toolchain. Nightly language features are required by `mystia_wire` (`impl_trait_in_assoc_type`, `const_trait_impl`), `mystia_transport_memory` (`impl_trait_in_assoc_type`), `mystia_session` (`impl_trait_in_assoc_type`), and transitively by `mystia_transport` via `nitori_call` and `nitori_io`.

Build local API documentation:

```sh
cargo doc --workspace --all-features --no-deps --open
```

Run the full repository verification script from the repository root:

```sh
scripts/check.sh
```

`scripts/check.sh` verifies dependency pins against `Cargo.toml` and `Cargo.lock`, runs `cargo fmt --all --check`, Clippy (default and all features), unit/integration tests and doctests (default and all features), documentation generation with `-D warnings`, and `x86_64-unknown-none` `no_std` builds and lints (including `mystia --no-default-features --features transport-memory`). Cargo honors standard environment variables such as `CARGO_NET_OFFLINE`, `CARGO_BUILD_JOBS`, `RUST_TEST_THREADS`, and `CARGO_TARGET_DIR`.

## License

Software and code examples are licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY). Contributors retain copyright in their contributions. Project names and logos are not licensed as trademarks by these licenses.
