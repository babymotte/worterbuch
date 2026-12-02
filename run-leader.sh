#!/bin/bash


[ -z "$WORTERBUCH_LOG" ] && {
    export WORTERBUCH_LOG=info
}

[ -z "$WORTERBUCH_DATA_DIR" ] && {
    export WORTERBUCH_DATA_DIR=./data/leader
}

WORTERBUCH_TCP_SERVER_PORT=9090 \
WORTERBUCH_WS_SERVER_PORT=8080 \
cargo run -p worterbuch "$@" -- leader --sync-port 6060