# shuftle-server

The Shuftle multiplayer server: one gRPC binary keeping live tables in Valkey.

`crates/domain` holds the game server's domain, free of I/O; `crates/adapters` connects it to the
outside: `grpc` serves clients, `proto` holds the wire types, `valkey` stores live state.

The tests need a local Valkey: `scripts/db.sh start` runs one with podman or docker, and
`scripts/db.sh stop` removes it.

Licensed under the AGPL-3.0-only, see LICENSE.
