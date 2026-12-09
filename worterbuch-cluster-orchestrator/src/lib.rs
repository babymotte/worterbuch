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

mod config;
mod election;
mod follower;
mod leader;
mod socket;
mod udp_check;
mod utils;

use crate::{config::Peers, udp_check::run_udp_check};
use config::instrument_and_load_config;
use election::{ElectionOutcome, elect_leader};
use follower::follow;
use leader::lead;
use miette::{Context, Result, miette};
use serde::{Deserialize, Serialize};
use socket::init_socket;
use std::{
    cmp::Ordering,
    net::{IpAddr, SocketAddr},
    path::Path,
};
use tokio::{fs::File, sync::mpsc};
use tosub::Subsystem;
use totils::CancelOn;
use tracing::{debug, instrument};
use worterbuch_orchestrator_common::stats::{StatsSender, start_stats_endpoint};

/// Size of the buffers peer messages are received into. Peer messages are small JSON objects whose
/// size mostly depends on the length of the node ID; the config is validated so that every
/// message sent by a configured node fits (see [`PeerMessage::max_size_for`]). Larger datagrams
/// are dropped.
pub const MAX_PEER_MESSAGE_SIZE: usize = 1024;

/// Returns `true` if a datagram of the given size filled the whole receive buffer and may thus
/// have been truncated.
pub fn possibly_truncated(received: usize) -> bool {
    received >= MAX_PEER_MESSAGE_SIZE
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PeerMessage {
    Vote(Vote),
    Heartbeat(Heartbeat),
    Ping(Ping),
}

impl PeerMessage {
    /// The size of the largest message the node with the given ID can send.
    pub fn max_size_for(node_id: &str) -> usize {
        // a vote request with the longest possible priority is the largest message
        let msg = PeerMessage::Vote(Vote::Request(VoteRequest {
            node_id: node_id.to_owned(),
            priority: Priority(i64::MIN),
        }));
        serde_json::to_vec(&msg)
            .expect("PeerMessage not serializeable")
            .len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Vote {
    Request(VoteRequest),
    Response(VoteResponse),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoteRequest {
    node_id: String,
    priority: Priority,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Priority(i64);

impl PartialOrd for Priority {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Priority {
    fn cmp(&self, other: &Self) -> Ordering {
        other.0.cmp(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoteResponse {
    node_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Heartbeat {
    Request(HeartbeatRequest),
    Response(HeartbeatResponse),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ping(usize);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatRequest {
    node_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatResponse {
    node_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerInfo {
    node_id: String,
    address: IpAddr,
    raft_port: u16,
    sync_port: u16,
    priority: Option<i64>,
    suicide_on_split_brain: bool,
}

impl PeerInfo {
    pub fn raft_addr(&self) -> SocketAddr {
        SocketAddr::new(self.address, self.raft_port)
    }

    pub fn sync_addr(&self) -> SocketAddr {
        SocketAddr::new(self.address, self.sync_port)
    }
}

pub async fn instrument_and_run_main(subsys: Subsystem) -> Result<()> {
    let (config, peers_rx) = instrument_and_load_config(&subsys)
        .await
        .wrap_err("failed to init telemetry and config")?;

    let stats = start_stats_endpoint(&subsys, config.stats_port)
        .await
        .wrap_err("failed to create stats endpoint")?;
    stats.candidate().await;

    if let Some(udp_check_addr) = &config.udp_check {
        run_udp_check(&subsys, udp_check_addr, &config).await?;
    }
    run_main(subsys, config, peers_rx, stats).await
}

async fn run_main(
    subsys: Subsystem,
    mut config: config::Config,
    mut peers_rx: mpsc::Receiver<(Peers, PeerInfo, Option<usize>)>,
    stats: StatsSender,
) -> Result<()> {
    let (mut peers, mut me, _) = peers_rx
        .recv()
        .await
        .ok_or_else(|| miette!("peers sender dropped"))?;

    let mut socket = init_socket(&config)
        .await
        .wrap_err("failed to create raft UDP socket")?;

    while !subsys.is_shut_down() {
        let prio = config.priority().await;

        stats.candidate().await;

        let outcome = match elect_leader(
            &subsys,
            &mut socket,
            &mut config,
            &mut peers,
            &mut peers_rx,
            prio,
        )
        .or_cancel_on(subsys.shutdown_requested())
        .await
        {
            Some(it) => it.wrap_err("leader election failed")?,
            None => break,
        };

        match outcome {
            ElectionOutcome::Leader => {
                stats.leader().await;
                match lead(
                    &subsys,
                    &mut socket,
                    &mut config,
                    &mut me,
                    &mut peers,
                    &mut peers_rx,
                )
                .or_cancel_on(subsys.shutdown_requested())
                .await
                {
                    Some(it) => it.wrap_err("error while running as leader")?,
                    None => break,
                }
            }
            ElectionOutcome::Follower(heartbeat) => {
                stats.follower().await;
                match follow(&subsys, &mut socket, &config, &peers, heartbeat)
                    .or_cancel_on(subsys.shutdown_requested())
                    .await
                {
                    Some(it) => it.wrap_err("error while running as follower")?,
                    None => break,
                }
            }
            ElectionOutcome::Cancelled => break,
        }
    }

    Ok(())
}

const TIMESTAMP_FILE_NAME: &str = "last-persisted";

#[instrument(ret)]
pub async fn load_millis_since_active(path: &Path) -> Option<i64> {
    let path = path.join(TIMESTAMP_FILE_NAME);
    debug!("getting metadata of file {path:?}");
    let file = File::open(&path).await.ok()?;
    let last_modified = file.metadata().await.ok()?.modified().ok()?;
    debug!("{path:?} last modified: {last_modified:?}");
    let elapsed = last_modified.elapsed().ok()?;
    Some(elapsed.as_millis() as i64)
}

#[cfg(test)]
mod lib_test {

    use super::*;

    #[test]
    fn max_message_size_covers_all_messages() {
        let node_id = "x".repeat(100);
        let max = PeerMessage::max_size_for(&node_id);
        let messages = [
            PeerMessage::Vote(Vote::Request(VoteRequest {
                node_id: node_id.clone(),
                priority: Priority(i64::MAX),
            })),
            PeerMessage::Vote(Vote::Response(VoteResponse {
                node_id: node_id.clone(),
            })),
            PeerMessage::Heartbeat(Heartbeat::Request(HeartbeatRequest {
                node_id: node_id.clone(),
            })),
            PeerMessage::Heartbeat(Heartbeat::Response(HeartbeatResponse {
                node_id: node_id.clone(),
            })),
            PeerMessage::Ping(Ping(usize::MAX)),
        ];
        for msg in messages {
            let size = serde_json::to_vec(&msg).expect("not serializeable").len();
            assert!(size <= max, "{msg:?} is {size} bytes, max is {max}");
        }
    }

    #[test]
    fn typical_messages_fit_into_buffer() {
        assert!(PeerMessage::max_size_for("worterbuch-10-240-1-51") < MAX_PEER_MESSAGE_SIZE);
        assert!(PeerMessage::max_size_for(&"x".repeat(900)) < MAX_PEER_MESSAGE_SIZE);
        assert!(PeerMessage::max_size_for(&"x".repeat(1000)) >= MAX_PEER_MESSAGE_SIZE);
    }

    #[test]
    fn priorities_are_ordered_by_reverse_value() {
        assert!(Priority(i64::MIN) > Priority(i64::MAX));
        assert!(Priority(i64::MAX) < Priority(i64::MIN));
        assert!(Priority(10) > Priority(200));
        assert!(Priority(200) < Priority(10));
        assert!(Priority(-10) > Priority(200));
        assert!(Priority(200) < Priority(-10));
        assert!(Priority(0) == Priority(0));
    }
}
