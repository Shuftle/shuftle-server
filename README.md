# shuftle-server

The Shuftle multiplayer server: one gRPC binary keeping live tables in Valkey.

`crates/domain` holds the game server's domain, free of I/O; `crates/adapters` connects it to the
outside: `grpc` serves clients, `proto` holds the wire types, `valkey` stores live state.
`crates/test-utils` holds what the tests share.

The wire protocol is a git submodule, so clone with `git clone --recurse-submodules`, or run
`git submodule update --init` in an existing clone.

## Running

The server needs two other services:

- **Valkey**, where it keeps the games.
- **A login server** (OpenID Connect, for example Keycloak), which says who each player is.
  It isn't included here.

`scripts/db.sh start` runs a Valkey for local use and for the tests, with podman or docker, and
`scripts/db.sh stop` removes it.

Settings go in a config file. Copy `config/local.toml` to `config.toml` and change what differs:

- `listen`: where players connect. Use `0.0.0.0:50051` to accept other machines.
- `[cors] allowed_origins`: the web pages that may call the server from a browser.
- `[auth] issuer` and `jwks_url`: your login server.
- `[auth] audience`: the name your login server gives this server.
- `[valkey] url`: your Valkey.
- `[telemetry] metrics_listen`: where the metrics page is served.
- `[telemetry] traces`: where to send traces, or `none`.

To run from source:

```sh
cargo run --bin shuftle-server -- --config config.toml
```

To run the published image, which is for Arm Linux only, pick a tag. It reads
`main-<commit time>-<commit>`, so the newest sorts last:

```sh
docker run --network host -v ./config.toml:/config.toml:ro \
  ghcr.io/shuftle/shuftle-server:<tag> --config /config.toml
```

On Linux, `nix build .#image` builds an image for your own machine, in `result`.

Licensed under the AGPL-3.0-only, see LICENSE.
