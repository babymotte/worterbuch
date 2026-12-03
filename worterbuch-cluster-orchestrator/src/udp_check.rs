/*
 *  Copyright (C) 2025 Michael Bachmann
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU Affero General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

use crate::{
    PeerMessage, Ping,
    config::{self},
    socket::init_socket,
};
use miette::{Context, IntoDiagnostic, bail};
use serde_json::json;
use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
    ops::ControlFlow,
    time::Duration,
};
use tosub::Subsystem;
use totils::while_select;
use tracing::{info, warn};

pub async fn run_udp_check(
    subsys: &Subsystem,
    addr: &str,
    config: &config::Config,
) -> miette::Result<()> {
    let udp_check_address: Vec<SocketAddr> = addr
        .to_socket_addrs()
        .into_diagnostic()
        .wrap_err("UDP check address is not a valid socket address")?
        .collect();

    let mut socket = init_socket(config)
        .await
        .wrap_err("failed to create raft UDP socket")?;

    let mut buf = [0u8; 65507];

    let mut interval = tokio::time::interval(Duration::from_secs(1));

    // Random per-run base so that only pings sent by *this* check run are accepted
    // (a heartbeat/vote of the peer or a ping of a previous container run must not pass the check).
    let base = rand::random::<u32>() as usize;
    let mut counter = 0;

    while_select! {
        _ = subsys.shutdown_requested() => break,
        _ = interval.tick() => {
            send_ping(base, counter, &udp_check_address).await.wrap_err("failed to send ping")?;
            counter += 1;
            ControlFlow::Continue(())
        },
        recv = socket.recv(&mut buf) => receive_ping(recv, &buf, base, counter).await.wrap_err("failed to receive ping")?,
    }

    Ok(())
}

async fn send_ping(base: usize, counter: usize, addrs: &[SocketAddr]) -> miette::Result<()> {
    let max = 60;
    if counter > max {
        bail!("Max ping attempts ({max}) exceeded.");
    }

    let msg = PeerMessage::Ping(Ping(base.wrapping_add(counter)));
    let msg = json!(msg).to_string();

    for addr in addrs {
        // Send every ping from a fresh ephemeral socket. Sending from the raft socket reuses the
        // same 5-tuple (pod-ip:raft -> node-ip:node-port) on every attempt and across container
        // restarts (same pod IP); with pings every second a stale UDP conntrack/DNAT entry (e.g.
        // pointing to a previous endpoint) never expires and all pings get lost. A new source
        // port forces a fresh conntrack lookup per attempt. Replies are not needed: the ping is
        // expected to arrive at our own raft socket via the node port.
        let bind_addr: SocketAddr = if addr.is_ipv4() {
            SocketAddr::from(([0, 0, 0, 0], 0))
        } else {
            SocketAddr::from(([0u16; 8], 0))
        };
        let sender = tokio::net::UdpSocket::bind(bind_addr)
            .await
            .into_diagnostic()
            .wrap_err("failed to bind ephemeral UDP socket for ping")?;
        info!("Sending ping message '{}' to {} …", msg, addr);
        sender
            .send_to(msg.as_bytes(), addr)
            .await
            .into_diagnostic()
            .wrap_err("failed to send UDP message")?;
    }

    Ok(())
}

async fn receive_ping(
    received: io::Result<usize>,
    buf: &[u8],
    base: usize,
    sent: usize,
) -> miette::Result<ControlFlow<()>> {
    let received = received
        .into_diagnostic()
        .wrap_err("failed to received UDP message")?;
    match serde_json::from_slice::<PeerMessage>(&buf[..received]) {
        // Only our own ping (sent in this run) proves that the node-port path to this pod works.
        Ok(PeerMessage::Ping(Ping(n))) if n.wrapping_sub(base) < sent => {
            info!("Received own ping {n}, UDP check passed.");
            return Ok(ControlFlow::Break(()));
        }
        Ok(msg) => info!("Ignoring peer message during UDP check: {}", json!(msg)),
        Err(e) => warn!("received invalid ping: {}", e),
    }
    Ok(ControlFlow::Continue(()))
}
