# shuftle-server

The Shuftle multiplayer server: one gRPC binary.

`crates/domain` holds the game server's domain, free of I/O; `crates/adapters` connects it to the
outside: `grpc` serves clients, `proto` holds the wire types.

Licensed under the AGPL-3.0-only, see LICENSE.
