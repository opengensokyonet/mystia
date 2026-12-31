# mystia_transport_memory

Deterministic in-memory peer-to-peer implementation of `mystia_transport` with bounded flow-control windows, manual acknowledgement/close stepping, and fault injection.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability. Builds in `no_std` environments with `alloc` (opt-in `std` for `Arc<Mutex<_>>`), forbids `unsafe` code, and requires nightly Rust (`nightly-2026-12-22`, `impl_trait_in_assoc_type`). Also re-exported as `mystia::transport_memory` from [`mystia`](https://docs.rs/mystia) when the `transport-memory` feature is enabled.

## Installation

Direct dependencies for the runnable example below:

```toml
[dependencies]
mystia_transport = "0.1.0-alpha.1"
mystia_transport_memory = "0.1.0-alpha.1"
nitori_io = "0.1.0-alpha.2"
```

Use `pair::<RefCellSynchronization>` for single-threaded endpoints with or without `std`. For cross-thread endpoints, enable `features = ["std"]` and call `pair::<MutexSynchronization>`. Streams and datagrams inherit the endpoint’s synchronization family.

## Quick start: pairing, bounded windows, and delayed acknowledgement

**Runnable example** — construct a symmetric pair with a 1-stream credit limit, a 2-byte per-stream flow-control window (1-byte fragments), and `manual_ack: true` so terminal `FIN` commitment waits for an explicit `acknowledge()` call:

```rust
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use mystia_transport::{CommittedEnd, SendStream, StreamCredit, StreamDirection, Transport};
use mystia_transport_memory::{Config, Pair, RefCellSynchronization, pair};
use nitori_io::{PollReadExt, PollWriteExt};

fn poll_ready<F: Future>(fut: F) -> F::Output {
    match pin!(fut).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("expected immediate readiness"),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let Pair {
        first: a,
        second: b,
    } = pair::<RefCellSynchronization>(Config {
        unidirectional: 1,
        window: 2,
        fragment: NonZeroUsize::new(1).expect("non-zero"),
        manual_ack: true,
        ..Config::default()
    });

    // Stream credit is bounded to one live unidirectional stream per endpoint.
    let mut tx = poll_ready(a.open_unidirectional())?;
    assert!(!a.can_open(StreamDirection::Unidirectional)?);

    // Fill the 2-byte per-stream window (1 byte per fragment).
    let mut cx = Context::from_waker(Waker::noop());
    let mut input = b"abc".as_slice();
    assert!(matches!(
        Pin::new(&mut tx).poll_write(&mut cx, &mut input, &()),
        Poll::Ready(Ok(Some(_)))
    ));
    assert!(matches!(
        Pin::new(&mut tx).poll_write(&mut cx, &mut input, &()),
        Poll::Ready(Ok(Some(_)))
    ));
    // Window is full: the 3rd byte stalls with Pending until the peer reads.
    assert!(
        Pin::new(&mut tx)
            .poll_write(&mut cx, &mut input, &())
            .is_pending()
    );
    assert_eq!(input, b"c");

    // Reading on the peer frees window space so the final byte and FIN succeed.
    let mut rx = poll_ready(b.accept_unidirectional())?;
    let mut received = Vec::new();
    assert!(matches!(
        Pin::new(&mut rx).poll_read(&mut cx, &mut received),
        Poll::Ready(Ok(Some(_)))
    ));
    assert_eq!(received, b"a");
    assert!(matches!(
        Pin::new(&mut tx).poll_write(&mut cx, &mut input, &()),
        Poll::Ready(Ok(Some(_)))
    ));
    tx.finish()?;

    // Under `manual_ack: true`, terminal acknowledgement stays Pending until released.
    let mut commit = pin!(tx.all_data_committed());
    assert!(commit.as_mut().poll(&mut cx).is_pending());
    a.acknowledge();
    assert_eq!(commit.poll(&mut cx), Poll::Ready(Ok(CommittedEnd::Fin)));
    Ok(())
}
```

## Fault injection and manual stepping

`MemoryTransport` exposes deterministic hooks for protocol testing:

- `manual_ack: true` + `acknowledge()`: hold and release `SendStream::all_data_committed()` confirmations.
- `manual_close: true` + `advance_close()`: step through shutdown milestones (`Closing` → peer `Ended` → both `ended()` resolved).
- `fail_next_finish()`, `fail_next_reset()`, `fail_next_ack()`, `reverse_streams(true)`, `inject_failure()`, and `inject_peer_close(code, reason)`.

See `crates/mystia_transport_memory/tests/streams.rs` and `crates/mystia_transport_memory/tests/datagrams.rs` for full test suites, and [docs.rs/mystia_transport_memory](https://docs.rs/mystia_transport_memory) for API documentation.
