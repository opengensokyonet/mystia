# mystia

Media over QUIC Transport (MOQT, `draft-ietf-moq-transport-23`) for [Open Gensokyo Network](https://github.com/opengensokyonet), administratively supported by Starspun Works.

`mystia` is a thin `no_std` (with `alloc`) umbrella crate re-exporting four protocol subcrates (`mystia_wire`, `mystia_transport`, `mystia_transport_memory`, and `mystia_session`) behind Cargo features. The workspace forbids `unsafe` code.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release tracking `draft-ietf-moq-transport-23`. Public APIs and wire formats may change before stability. Nightly Rust (`nightly-2026-12-22`) is required across consumer builds (even when depending on `mystia_transport` alone, which uses no nightly syntax itself but depends transitively on `nitori_call` and `nitori_io`). Concrete QUIC and WebTransport adapters are not included in this release.

## Feature flags

| Feature | Default | Re-exported module | Underlying crate | Notes |
| --- | --- | --- | --- | --- |
| `wire` | yes | `mystia::wire` | [`mystia_wire`](https://docs.rs/mystia_wire) | MOQT `draft-23` wire format (`vi64`, key-value pairs, messages, subgroups, datagrams, error codes). |
| `transport` | yes | `mystia::transport` | [`mystia_transport`](https://docs.rs/mystia_transport) | Protocol-neutral stream and datagram session transport traits. |
| `session` | yes | `mystia::session` | [`mystia_session`](https://docs.rs/mystia_session) | Bidirectional MOQT `draft-23` endpoint session driver and handles. Implies `wire` and `transport`. |
| `transport-memory` | no | `mystia::transport_memory` | [`mystia_transport_memory`](https://docs.rs/mystia_transport_memory) | Deterministic in-memory peer-to-peer transport with fault injection. Implies `transport`. |
| `std` | yes | — | — | Adds `MutexSynchronization` to enabled session and memory transport modules. Local synchronization remains available. |

## Installation

The default features are `std`, `wire`, `transport`, and `session`. For `no_std + alloc`, set `default-features = false` and select modules explicitly, for example `features = ["session"]`.

```toml
[dependencies]
mystia = "0.1.0-alpha.1"
```

With `std` and the in-memory transport for testing:

```toml
[dependencies]
mystia = { version = "0.1.0-alpha.1", features = ["transport-memory"] }
```

Transport traits only (no nightly syntax in `mystia_transport` itself; consumer builds still require `nightly-2026-12-22` through transitive `nitori_call`/`nitori_io` dependencies):

```toml
[dependencies]
mystia_transport = "0.1.0-alpha.1"
```

## Choosing `mystia` vs subcrates

Use `mystia` for a single dependency covering all four protocol subcrates. Depend directly on `mystia_transport` when writing a custom QUIC or WebTransport backend adapter, or on `mystia_wire` when you only need wire codecs.

## Quick start

Choose synchronization separately for the transport and session. The example uses `RefCellSynchronization` on one thread. With `std`, use `pair::<MutexSynchronization>` and `Session::new::<MutexSynchronization, _, _>` for cross-thread use when the transport, clock, and stored diagnostics support it.

**Runnable example** — establish a client/server MOQT `draft-23` session over `mystia::transport_memory`, poll both `SessionDriver` futures concurrently with a `SUBSCRIBE` + subgroup object exchange, and shut down cleanly.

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

    let (client_end, server_end, app_result) = tokio::join!(client_driver, server_driver, async {
        let result: Result<(), Box<dyn std::error::Error>> = async {
            let _ = tokio::try_join!(client.peer_setup(), server.peer_setup())?;

            let mut sub = client.subscribe(track.clone(), vec![]).await?;
            let publisher = server.accept_request().await?;
            publisher.accept()?;
            assert!(matches!(
                sub.next().await?,
                Some(Event::Message(Message::SubscribeOk { .. }))
            ));

            let mut writer = publisher
                .open_subgroup(SubgroupHeader {
                    track_alias: publisher.alias().expect("assigned on accept").get(),
                    group_id: 17,
                    subgroup_id: SubgroupId::FirstObject,
                    priority: Some(25),
                    properties: true,
                    end_of_group: false,
                    first_object: true,
                })
                .await?;
            writer
                .object(
                    ObjectHead {
                        object_id: 7,
                        length: 5,
                        properties: PropertyIndex::new::<CoreProperties>(vec![], Scope::Object)?,
                        status: ObjectStatus::Normal,
                    },
                    Bytes::from_static(b"hello"),
                )
                .await?;
            writer.finish()?;

            let mut reader = client.accept_subgroup().await?;
            assert_eq!(reader.track(), &track);
            let obj = reader.next().await?.expect("object");
            assert_eq!(obj.collect(5).await?, Bytes::from_static(b"hello"));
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

For streamed subgroup objects, datagrams, and `PUBLISH_NAMESPACE` announcements, see the [repository README](https://github.com/opengensokyonet/mystia#readme), [`mystia_session`](https://docs.rs/mystia_session), and `crates/mystia_session/tests/session.rs`.

## Links

- Documentation: [docs.rs/mystia](https://docs.rs/mystia)
- Repository: [opengensokyonet/mystia](https://github.com/opengensokyonet/mystia)

## License

Licensed under either [Apache-2.0](https://github.com/opengensokyonet/mystia/blob/main/LICENSE-APACHE) or [MIT](https://github.com/opengensokyonet/mystia/blob/main/LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](https://github.com/opengensokyonet/mystia/blob/main/LICENSE-CC-BY).
