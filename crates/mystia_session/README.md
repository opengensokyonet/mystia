# mystia_session

Bidirectional Media over QUIC Transport (`draft-ietf-moq-transport-23`) endpoint session layer over an already negotiated `mystia_transport::Transport`.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release tracking `draft-ietf-moq-transport-23`. Public APIs may change before stability. Builds in `no_std` environments with `alloc` (default `std` for `MutexSynchronization`), forbids `unsafe` code, and requires nightly Rust (`nightly-2026-12-22`, `impl_trait_in_assoc_type`). Also re-exported as `mystia::session` from [`mystia`](https://docs.rs/mystia).

## Driving contract and operation model

Choose synchronization separately for the transport and session. The example uses `RefCellSynchronization` on one thread. With `std`, use `pair::<MutexSynchronization>` and `Session::new::<MutexSynchronization, _, _>` for cross-thread use when the transport, clock, and stored diagnostics support it.

- **Concurrent driver ownership**: `Session::new` takes a `Transport`, a `MonotonicClock + 'static`, and a `Config`, returning `StartedSession`. You **must** poll `SessionDriver` concurrently with application calls on `SessionHandle` and the underlying transport until shutdown completes (`SessionHandle::close`), otherwise no `SETUP`, request, subgroup, or datagram traffic can make progress. Dropping `SessionDriver` before transport completion ends pending closes with `CloseError::DriverDropped`.
- **Failure reporting**: each operation returns a typed error. Follow `Error::source()` to the underlying cause. A `SharedTransportError` exposes the original `TransportError` via `as_ref()`, even after the session ends. Use `take_driver_failure()` for unsolicited driver diagnostics.
- **Explicit request authorization**: inbound requests arrive through `SessionHandle::accept_request()`. Keep the returned `Request` handle alive for the lifetime of the request (dropping it cancels the request) and call `accept()` / `respond(...)` or `reject(...)` explicitly.
- **Session operations**:

| Operation | Semantics |
| --- | --- |
| `SessionHandle::subscribe` | Subscribe to a specific `Track` (namespace + track name). |
| `SessionHandle::publish` | Proactively offer a specific `Track` for publication. |
| `SessionHandle::publish_namespace` | Advertise a namespace prefix independently of individual tracks; a peer may hold multiple independent announcements for the same prefix with independent cancellation, update, and rejection lifecycles. |
| `Request::open_subgroup` | Open a unidirectional subgroup object stream (`begin`/`write` for streamed objects, `object` for whole objects, `finish` to commit FIN). |
| `Request::send_datagram` | Send an unreliable MOQT object datagram on an established request. |

## Installation

Direct dependencies for the runnable example below:

```toml
[dependencies]
bytes = "1"
mystia_session = "0.1.0-alpha.1"
mystia_transport = "0.1.0-alpha.1"
mystia_transport_memory = "0.1.0-alpha.1"
mystia_wire = "0.1.0-alpha.1"
nitori_clock_tokio = "0.1.0-alpha.2"
tokio = { version = "1", features = ["macros", "rt", "time"] }
```

## Quick start: multiple independent `PUBLISH_NAMESPACE` announcements

**Runnable example** — drive both `SessionDriver` futures concurrently with `tokio::join!`, advertise two independent `PUBLISH_NAMESPACE` announcements for the same prefix (`["live"]`), cancel one while updating and rejecting the other, and close the session cleanly. (For track `SUBSCRIBE`, subgroup streaming, and datagrams, see the [repository README](https://github.com/opengensokyonet/mystia#readme) and `crates/mystia_session/tests/session.rs`.)

```rust
use bytes::Bytes;
use mystia_session::{Config, Event, RefCellSynchronization, Role, Session, StartedSession};
use mystia_transport::SessionEnd;
use mystia_transport_memory::{Config as MemoryConfig, Pair, pair};
use mystia_wire::{
    error_code::{RequestCode, SessionCode},
    message::Message,
    params::Parameter,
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

    let (client_end, server_end, app_result) = tokio::join!(client_driver, server_driver, async {
        let result: Result<(), Box<dyn std::error::Error>> = async {
            let _ = tokio::try_join!(client.peer_setup(), server.peer_setup())?;

            let ns = vec![Bytes::from_static(b"live")];
            let mut first_ann = client.publish_namespace(ns.clone(), vec![]).await?;
            let second_ann = client.publish_namespace(ns.clone(), vec![]).await?;

            let mut srv_first = server.accept_request().await?;
            let mut srv_second = server.accept_request().await?;
            srv_first.accept()?;
            srv_second.accept()?;
            assert_eq!(server.announcements(&ns), 2);

            // Cancelling the second announcement leaves the first active.
            second_ann.cancel();
            while srv_second.next().await?.is_some() {}
            assert_eq!(server.announcements(&ns), 1);

            // Updating the remaining announcement can be rejected independently.
            first_ann.update(vec![Parameter::AuthorizationToken(Bytes::from_static(&[
                3, 0, 7,
            ]))])?;
            assert!(matches!(
                srv_first.next().await?,
                Some(Event::Message(Message::RequestUpdate { .. }))
            ));
            srv_first.reject(RequestCode::UNAUTHORIZED)?;
            assert_eq!(server.announcements(&ns), 0);

            assert!(matches!(
                first_ann.next().await?,
                Some(Event::Message(Message::RequestOk { .. }))
            ));
            assert!(matches!(
                first_ann.next().await?,
                Some(Event::Message(Message::RequestError {
                    code: RequestCode::UNAUTHORIZED,
                    ..
                }))
            ));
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

See `crates/mystia_session/tests/session.rs` in the repository for full runnable tests covering `PUBLISH`, `SUBSCRIBE`, `PUBLISH_NAMESPACE`, `REQUEST_UPDATE`, subgroup streaming, datagrams, and flow-control windows, and [docs.rs/mystia_session](https://docs.rs/mystia_session) for API documentation.
