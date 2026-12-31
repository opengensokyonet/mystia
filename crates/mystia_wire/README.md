# mystia_wire

Wire format for Media over QUIC Transport (`draft-ietf-moq-transport-23`): `vi64` variable-length integers, key-value pairs, parameters, control/request messages, subgroup headers, datagram headers, and error codes.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release tracking `draft-ietf-moq-transport-23`. Public APIs and wire encodings may change before stability. Builds in `no_std` environments with `alloc` (default `std`), forbids `unsafe` code, and requires nightly Rust (`nightly-2026-12-22`, `impl_trait_in_assoc_type`, `const_trait_impl`). Also re-exported as `mystia::wire` from [`mystia`](https://docs.rs/mystia).

## Installation

Direct dependencies for the runnable example below:

```toml
[dependencies]
bytes = "1"
mystia_wire = "0.1.0-alpha.1"
```

## Quick start

**Runnable example**:

```rust
use bytes::Bytes;
use mystia_wire::message::{Message, MessageType};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let outgoing = Message::Goaway {
        uri: Bytes::from_static(b"https://example.org/moq"),
        timeout: 5_000,
    };
    let body = outgoing.encode_body()?;
    let decoded = Message::decode_body(MessageType::Goaway, body)?;
    assert_eq!(decoded.message, outgoing);
    Ok(())
}
```

See [docs.rs/mystia_wire](https://docs.rs/mystia_wire) for API documentation.
