# mystia_transport

Protocol-neutral stream and datagram session transport traits (`Transport`, `StreamCredit`, `ReceiveStream`, `SendStream`, `ReliableReset`, `BidirectionalStream`) for Media over QUIC Transport (`mystia`).

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability. Builds in `no_std` environments with `alloc` (opt-in `std`) and forbids `unsafe` code. `mystia_transport` declares no nightly language features itself, but depends transitively on `nitori_call` and `nitori_io`, so consumer builds require nightly Rust (`nightly-2026-12-22`). Also re-exported as `mystia::transport` from [`mystia`](https://docs.rs/mystia).

## Installation

```toml
[dependencies]
mystia_transport = "0.1.0-alpha.1"
```

With `std` support forwarded to `bytes`, `snafu`, and `nitori_io`:

```toml
[dependencies]
mystia_transport = { version = "0.1.0-alpha.1", features = ["std"] }
```

## Implementer contract

Concrete backends (such as `mystia_transport_memory`, or future QUIC and WebTransport adapters) implement `Transport`, `ReceiveStream`, and `SendStream` (and optionally `StreamCredit` and `ReliableReset`) under the following invariants:

### Session handle and stream admission (`Transport`, `StreamCredit`)

- `Transport: Clone + 'static` is a cloneable handle to an already negotiated session.
- `open_unidirectional`, `accept_unidirectional`, `open_bidirectional`, and `accept_bidirectional` must **commit only on successful completion**: dropping a pending future must leave stream credit and unaccepted peer streams intact.
- `StreamCredit` optionally lets callers inspect (`can_open`) or await (`wait_for_credit`) stream-opening credit by `StreamDirection`.

### Stream halves and reset semantics (`ReceiveStream`, `SendStream`, `ReliableReset`)

- `ReceiveStream` builds on `nitori_call::Receiver` with `nitori_io::Read<Metadata = ()> + ReadChunk<Chunk = Bytes> + Skip<Count = usize>`.
  - `stop_sending(code)` abandons reads and asks the peer to stop writing; it must also return `Ok(())` when the receive direction is already confirmed terminal, returning `Err` only if termination cannot be established.
  - `peer_reset_code(error)` classifies a read failure into `Observation` without consulting mutable stream state.
- `SendStream` builds on `nitori_call::Receiver` with `nitori_io::Write<(), Report: Combine>`.
  - `finish()` submits FIN without waiting for peer acknowledgement.
  - `reset(code)` must work even after an unacknowledged FIN and return `Ok(())` for an already confirmed terminal send direction (a peer `STOP_SENDING` alone does not prove termination).
  - `all_data_committed()` waits for peer transport acknowledgement of the terminal prefix (`CommittedEnd::Fin` or `CommittedEnd::Reset { code, app_offset }`).
  - `stopped()` waits for `STOP_SENDING` independently of application writes; dropping the future withdraws only that observation.
  - `peer_stop_code(error)` classifies a write failure into `Observation` without consulting mutable stream state.
- `Observation` preserves application code `0` and grease values verbatim and must never map transport-specific codes to `0`.
- `ReliableReset` extends `SendStream` with `supports_reliable_reset()` and `reset_at(code, app_offset)` for retaining a prefix below `app_offset` while resetting the remainder.

### Datagrams (`Transport::Datagrams`, `DatagramLimits`, `DatagramErrorKind`)

- `datagrams()` returns an independently cancellable handle whose family implements `nitori_io::ReceiveItem<Item = Bytes>` and `nitori_io::SendItem<Bytes, ()>`. Dropping the handle withdraws any pending poll per the `nitori_io` item I/O contract.
- `datagram_limits()` returns `DatagramLimits { guaranteed, peer }` (a payload limit of `0` still allows empty datagrams), or `DatagramLimitsError::Unsupported` / `Ended`.
- `classify_datagram_error(error)` maps concrete errors to `DatagramErrorKind` (`TooLarge`, `NotSupported`, `QueueFull`, `SessionEnded`, `Other`) without mutating or rechecking session state.

### Shutdown and backpressure (`CloseState`, `SessionEnd`)

- `close(code, reason)` stops new admission (`CloseState::Open` → `Closing` → `Written`) and waits for the close write. Dropping the close future after admission must never reopen the session.
- `ended()` awaits full transport driver completion (`SessionEnd::Local`, `SessionEnd::Peer { signal, reason }`, or `SessionEnd::Failed`), observed separately from `close_state()`.

See [`mystia_transport_memory`](https://docs.rs/mystia_transport_memory) for a complete reference implementation and [docs.rs/mystia_transport](https://docs.rs/mystia_transport) for API documentation.
