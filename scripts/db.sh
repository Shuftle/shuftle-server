#!/bin/sh
# Starts or stops the services the tests and local development use, with podman or docker.
set -eu

VALKEY_IMAGE=docker.io/valkey/valkey:9.0.8-alpine
# The port config/test.toml and config/local.toml name.
VALKEY_PORT=56379
# Each test takes a database of its own and none is reused: restarting frees them all.
VALKEY_DATABASES=100000
CONTAINER=shuftle-valkey
# How many times start checks, a second apart, that Valkey answers before giving up.
READY_ATTEMPTS=30

if command -v podman >/dev/null 2>&1; then
    runtime=podman
elif command -v docker >/dev/null 2>&1; then
    runtime=docker
else
    echo "neither podman nor docker is installed" >&2
    exit 1
fi

case "${1:-}" in
start)
    # Connections reach the container from an address that is not its loopback, so each closed one
    # would hold a port for a minute, and the tests open more of them than there are ports.
    "$runtime" run --detach --rm --name "$CONTAINER" --sysctl net.ipv4.tcp_tw_reuse=1 \
        --publish "127.0.0.1:$VALKEY_PORT:6379" "$VALKEY_IMAGE" \
        valkey-server --databases "$VALKEY_DATABASES"
    attempt=1
    until "$runtime" exec "$CONTAINER" valkey-cli ping >/dev/null 2>&1; do
        if [ "$attempt" -ge "$READY_ATTEMPTS" ]; then
            echo "Valkey did not answer after $READY_ATTEMPTS attempts" >&2
            exit 1
        fi
        attempt=$((attempt + 1))
        sleep 1
    done
    ;;
stop)
    "$runtime" stop "$CONTAINER"
    ;;
*)
    echo "usage: $0 start|stop" >&2
    exit 2
    ;;
esac
