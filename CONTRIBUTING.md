# Contributing

## Building against a local vayumq-client

`Cargo.toml` depends on `vayumq-client` from crates.io. To build against a local checkout of the
VayuMQ repo instead, create `.cargo/config.toml` (gitignored) with:

```toml
[patch.crates-io]
vayumq-client = { path = "/path/to/vayumq/crates/vayumq-client" }
vayumq-protocol = { path = "/path/to/vayumq/crates/vayumq-protocol" }
```

## Tests

```sh
cargo test
# Against a real Postgres (wal_level=logical, user cdc, password pw, db app) and a real broker:
VAYU_CONNECT_TEST_PG=127.0.0.1:50432 VAYU_CONNECT_TEST_KAFKA=127.0.0.1:50092 cargo test -- --include-ignored
# End to end: 3 brokers, Postgres in Docker, two vayu-connect, kill -9 and failover, then a
# read_committed consumer checks every change. VAYU points at a `vayu` broker binary.
VAYU=/path/to/vayu tests/e2e.sh
```

New files start with:

```rust
// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
```
