# mystia

mystia implements Media over QUIC Transport (MOQT, `draft-ietf-moq-transport-23`) for Open Gensokyo Network, administratively supported by Starspun Works. The current APIs are experimental and are not stable production APIs, and the packages are not published.

## Layout

Each package documents itself in its crate documentation; `cargo doc --workspace --no-deps --open` builds it. The four core packages support `no_std` with `alloc`.

| Package | What it is | `no_std` |
| --- | --- | --- |
| [`crates/mystia_wire`](crates/mystia_wire/src/lib.rs) | MOQT `draft-23` wire format: `vi64` prefixed integers, §8.3 key-value pairs, control and request messages, subgroup headers, datagram headers and error codes. | yes |
| [`crates/mystia_transport`](crates/mystia_transport/src/lib.rs) | Protocol-neutral stream and datagram session transport traits shared across memory, Raw QUIC and WebTransport backends. | yes |
| [`crates/mystia_transport_memory`](crates/mystia_transport_memory/src/lib.rs) | Deterministic in-memory peer-to-peer implementation of `mystia_transport` with fault injection for protocol verification. | yes |
| [`crates/mystia_session`](crates/mystia_session/src/lib.rs) | Thin MOQT `draft-23` endpoint session protocol layer driven by `nitori_driver`. | yes |

## Specifications

| Specification | Status | Packages | Notes |
| --- | --- | --- | --- |
| [draft-ietf-moq-transport-23](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/23/) Media over QUIC Transport | In progress | `mystia_wire`, `mystia_session` | First stage covers the `no_std + alloc` wire format, unified transport traits, deterministic in-memory transport and the thin bidirectional pub/sub + `PUBLISH_NAMESPACE` endpoint session layer. Raw QUIC (`sakuya`) and WebTransport (`hatate`) thin adapters follow in stage 2. |

## Development

Install [rustup](https://rustup.rs/) and Python 3. The repository pins `nightly-2026-12-22` with rustfmt, Clippy and the `x86_64-unknown-none` target in `rust-toolchain.toml`. Run commands from the repository root so rustup selects this toolchain. Packages remain unpublished (`publish = false`).

SNAFU is pinned to commit `03cb8d2e52a3b0b33a39cc3d4ce8a7075fa4ab58` in the public [Open Gensokyo Network fork](https://github.com/opengensokyonet/snafu), pending [upstream PR #565](https://github.com/shepmaster/snafu/pull/565). The `nitori` packages are Git dependencies pinned to commit `a17d30a1b16e83c30a168e2d8cb42613a31b0113`. Cargo fetches these sources automatically; no sibling checkout is needed.

From the repository root:

```sh
scripts/check.sh
```

For local development against sibling checkouts of SNAFU or nitori, an ignored `.cargo/config.toml` may patch their Git sources under `[patch."https://github.com/opengensokyonet/snafu"]` and `[patch."https://github.com/opengensokyonet/nitori"]`. Keep that configuration and the resulting lockfile changes out of commits; the committed lockfile records the public Git sources.

## License

Software and code examples are licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY). Contributors retain copyright in their contributions. Project names and logos are not licensed as trademarks by these licenses.
