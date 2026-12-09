#!/bin/bash

WORTERBUCH_LOG=info \
WORTERBUCH_DATA_DIR=./data/primary \
WORTERBUCH_WS_SERVER_PORT=8080 \
WORTERBUCH_TCP_SERVER_PORT=9090 \
WORTERBUCH_QUIC_SERVER_PORT=5050 \
WORTERBUCH_DISABLE_UNIX=true \
cargo run -- primary \
    --peer-address 127.0.0.1 \
    --negotiation-port 8181 --peer-negotiation-port 8182 \
    --sync-port 8282 --peer-sync-port 8283 \
    --stats-port 8383 \
    -w ../target/debug/worterbuch
