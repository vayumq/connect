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
# Postgres wire protocol against a real Postgres (wal_level=logical, user cdc, password pw, db app):
docker run -d --name pg -e POSTGRES_USER=cdc -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=app \
  -p 127.0.0.1:50432:5432 postgres:17 -c wal_level=logical
VAYU_CONNECT_TEST_PG=127.0.0.1:50432 cargo test -- --include-ignored
```

New files start with:

```rust
// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
```
