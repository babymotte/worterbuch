#!/bin/bash

WORTERBUCH_LOG=info \
WORTERBUCH_DATA_DIR=./data/secondary \
WORTERBUCH_WS_SERVER_PORT=8081 \
WORTERBUCH_TCP_SERVER_PORT=9091 \
WORTERBUCH_QUIC_SERVER_PORT=5051 \
WORTERBUCH_DISABLE_UNIX=true \
cargo run -- secondary \
    --peer-address 127.0.0.1 \
    --negotiation-port 8182 --peer-negotiation-port 8181 \
    --sync-port 8283 --peer-sync-port 8282 \
    --stats-port 8384 \
    -w ../target/debug/worterbuch
