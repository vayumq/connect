# Contributing

## Building against a local vayumq-client

`Cargo.toml` depends on `vayumq-client` from crates.io. To build against a local checkout of the
VayuMQ repo instead, create `.cargo/config.toml` (gitignored) with:

```toml
[patch.crates-io]
vayumq-client = { path = "/path/to/vayumq/crates/vayumq-client" }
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

## vayu-flow (Go, under `bento/`)

```sh
cd bento && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o vayu-flow ./cmd/vayu-flow
./vayu-flow lint examples/*.yaml
# A VayuMQ broker, Postgres in Docker and vayu-flow, checked by record counts. Downloads the
# v0.5.0 broker and builds vayu-flow unless VAYU / FLOW point at binaries; ports 59300-59320, 4195.
tests/flow.sh
# License check of every Go package in the binary; rewrites bento/THIRD_PARTY.csv.
tests/licenses.sh
```

Bento is a normal module dependency pinned in `bento/go.mod`; upgrade it with
`go get github.com/warpstreamlabs/bento@vX.Y.Z`, copy any `replace` lines from Bento's own
`go.mod` (Go ignores a dependency's replaces), then run `tests/licenses.sh`. Release archives of
`vayu-flow` must carry the dependency license texts:
`go-licenses save ./cmd/vayu-flow --save_path third_party`.

New files start with:

```rust
// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
```
