/*
 *  Helper functions for follower mode
 *
 *  Copyright (C) 2024 Michael Bachmann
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
    Config, INTERNAL_CLIENT_ID, Servers, Worterbuch,
    cluster::{
        Mode,
        protocol::{
            ClientWriteCommand, ClusterStateChange, FollowerHandshake, Handshake, InitStart,
            LeaderMessage, LeaderWelcome, ProxyMessage,
        },
        shutdown,
        sync::{IncrementalSync, SyncComplete, SyncError},
    },
    error::{IntoWbAppResult, WorterbuchAppError, WorterbuchAppResult, WrappedResult},
    persistence::unlock_persistence,
    worterbuch_version,
};
use serde_json::json;
use std::{io, net::SocketAddr, ops::ControlFlow, time::Duration};
use tokio::{
    io::{BufReader, BufWriter, Lines},
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
    sync::mpsc,
};
use tosub::{CancelOnShutdown, Subsystem};
use totils::while_select;
use tracing::{debug, error, info, trace, warn};
use worterbuch_common::{
    error::ConnectionResult,
    protocol::v1::{
        InternalAction, SYSTEM_TOPIC_CLIENTS, SYSTEM_TOPIC_GRAVE_GOODS, SYSTEM_TOPIC_LAST_WILL,
        SYSTEM_TOPIC_MODE, SYSTEM_TOPIC_ROOT, Trace,
    },
    receive_msg, receive_msg_blocking,
    socket::{TcpSocketConfig, connect_to_tcp_server_socket},
    topic, write_line_and_flush,
};

pub(crate) async fn run(
    subsys: &Subsystem,
    mut worterbuch: Worterbuch,
    config: Config,
    web_server: Option<Subsystem>,
    leader_address: String,
) -> WorterbuchAppResult<()> {
    #[cfg(feature = "commercial")]
    if !config.license.features.clustering {
        return Err(crate::error::WorterbuchAppError::NoLicense(
            "clustering".to_owned(),
        ));
    }

    info!("Running in FOLLOWER mode. Leader: {}", leader_address,);

    worterbuch
        .internal_set(
            topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_MODE),
            json!(Mode::Follower),
            INTERNAL_CLIENT_ID,
            Trace::InternalAction(InternalAction::Startup),
            true,
        )
        .await
        .into_wb_app_result()
        .wrap("failed to set internal mode entry")?;

    let mut persistence_interval = config.persistence_interval();

    // TODO should this be configurable?
    let timeout_duration = Duration::from_secs(1);
    let tcp_config = TcpSocketConfig::from(&config);
    let (lines, leader_tx, leader_address) =
        connect_to_tcp_server_socket(&leader_address, timeout_duration, tcp_config)
            .await
            .wrap_with(|| format!("failed to connect to leader {}", leader_address))?;

    let (line_tx, mut line_rx) = mpsc::channel(config.channel_buffer_size);
    subsys.spawn("receiver", |s| recevie_messages(s, lines, line_tx));

    let follower_request_tx = init_request_sender(subsys, leader_tx, &config, leader_address);

    let timeout = Some(config.initial_sync_timeout);

    info!("Successfully connected to leader {leader_address}. Waiting for initial sync message …");

    let Some(recv) = receive_msg(&mut line_rx, timeout)
        .or_cancel_on_shutdown(subsys)
        .await
    else {
        warn!("Shutdown requested before receiving leader welcome message.");
        return Err(WorterbuchAppError::ClusterError(
            "shut down before receiving leader welcome message".to_owned(),
        ));
    };

    debug!("Received leader message");
    let welcome = match recv {
        Ok(Some(msg)) => {
            if let LeaderMessage::Welcome(welcome) = msg {
                debug!("Received welcome message from leader");
                trace!(?welcome);
                welcome
            } else {
                warn!("Expected welcome message from leader, but got something different");
                trace!(?msg);
                return Err(WorterbuchAppError::ClusterError(
                    "Expected welcome message from leader, but got something different".to_owned(),
                ));
            }
        }
        Ok(None) => {
            warn!("Leader closed connection before sending welcome message.");
            return Err(WorterbuchAppError::ClusterError(
                "Leader closed connection before sending welcome message.".to_owned(),
            ));
        }
        Err(e) => {
            warn!("Error receiving welcome message from leader: {e}");
            trace!(err=?e);
            return Err(WorterbuchAppError::ClusterError(format!(
                "Error receiving welcome message from leader: {e}"
            )));
        }
    };

    send_handshake(welcome, &config, &follower_request_tx).await?;

    info!("Handshake complete. Waiting for initial sync message …");

    let mut sync = IncrementalSync::new(false);
    let SyncComplete {
        start,
        pending_changes,
    } = loop {
        // initial sync chunks may be large and take a while to parse, so we don't want to do
        // that on the async runtime
        let Some(recv) = receive_msg_blocking(&mut line_rx, timeout)
            .or_cancel_on_shutdown(subsys)
            .await
        else {
            warn!("Shutdown requested before initial sync completed.");
            return Err(WorterbuchAppError::ClusterError(
                "shut down before initial sync".to_owned(),
            ));
        };

        debug!("Received leader message");
        match recv {
            Ok(Some(msg)) => match sync.process(msg, &mut worterbuch).await {
                Ok(Some(start)) => break start,
                Ok(None) => continue,
                Err(SyncError::Protocol(e)) => return Err(WorterbuchAppError::ClusterError(e)),
                Err(SyncError::Worterbuch(e)) => {
                    return Err::<(), _>(e)
                        .into_wb_app_result()
                        .wrap("failed to apply initial sync");
                }
            },
            Ok(None) => {
                return Err(WorterbuchAppError::ClusterError(
                    "connection to leader closed before initial sync".to_owned(),
                ));
            }
            Err(e) => {
                return Err(WorterbuchAppError::ClusterError(format!(
                    "error receiving initial sync message from leader: {e}"
                )));
            }
        }
    };

    info!(
        "Received initial sync from leader in {} chunk(s).",
        sync.chunks()
    );
    initial_sync(start, &mut worterbuch)
        .await
        .into_wb_app_result()
        .wrap("failed to perform initial sync")?;
    // changes the leader made during the sync must be applied before anything received later
    info!(
        "Applying {} change(s) received during the initial sync …",
        pending_changes.len()
    );
    for change in pending_changes {
        process_leader_message(LeaderMessage::Mut(change), &mut worterbuch)
            .await
            .wrap("failed to apply change received during initial sync")?;
    }
    persistence_interval.reset();
    worterbuch
        .flush_unless_continuous()
        .await
        .into_wb_app_result()
        .wrap("failed to flush worterbuch")?;
    info!("Successfully synced with leader.");

    // the ack is informational only, the leader forwards changes during the sync already
    if follower_request_tx
        .send(ProxyMessage::InitAck)
        .await
        .is_err()
    {
        return Err(WorterbuchAppError::ClusterError(
            "could not acknowledge initial sync, connection to leader closed".to_owned(),
        ));
    }

    while_select! {
        biased;
        _ = subsys.shutdown_requested() => break,
        _ = persistence_interval.tick() => try_flush(&mut worterbuch).await?,
        recv = receive_msg(&mut line_rx, None) => try_process_leader_message(recv, &mut worterbuch).await?,
    }

    info!("Main loop stopped, shutting down.");

    shutdown(
        subsys,
        worterbuch,
        config,
        Servers {
            web_server,
            ..Default::default()
        },
    )
    .await
}

async fn recevie_messages(
    s: Subsystem,
    mut lines: Lines<BufReader<OwnedReadHalf>>,
    line_tx: mpsc::Sender<io::Result<Option<String>>>,
) -> miette::Result<()> {
    while_select! {
        biased;
        _ = s.shutdown_requested() => break,
        recv = lines.next_line() => {
            match recv {
                Ok(Some(line)) => {
                    if let Err(e) = line_tx.send(Ok(Some(line))).await {
                        error!("Failed to send received line to channel: {e}");
                        break;
                    }
                }
                Ok(None) => {
                    info!("Leader closed connection.");
                    if let Err(e) = line_tx.send(Ok(None)).await {
                        error!("Failed to send received line to channel: {e}");
                        break;
                    }
                    break;
                }
                Err(e) => {
                    error!("Error receiving line from leader: {e}");
                    if let Err(e) = line_tx.send(Err(e)).await {
                        error!("Failed to send received line to channel: {e}");
                        break;
                    }
                    break;
                }
            }
        }
    }

    Ok(())
}

async fn send_handshake(
    welcome: LeaderWelcome,
    config: &Config,
    follower_request_tx: &mpsc::Sender<ProxyMessage>,
) -> WorterbuchAppResult<()> {
    let version = worterbuch_version();

    if welcome.version != version {
        error!("Leader is running a different version: {}", welcome.version);
        return Err(WorterbuchAppError::ClusterError(format!(
            "Version mismatch: Leader :{} vs Local: {}",
            welcome.version, version
        )));
    }

    let auth_token = if welcome.authentication_required {
        config.follower_auth_token.clone()
    } else {
        None
    };

    let handshake = ProxyMessage::Handshake(Handshake::Follower(FollowerHandshake {
        version,
        auth_token,
    }));

    let _ = follower_request_tx.send(handshake).await;
    Ok(())
}

async fn try_process_leader_message(
    recv: ConnectionResult<Option<LeaderMessage>>,
    worterbuch: &mut Worterbuch,
) -> WorterbuchAppResult<ControlFlow<()>> {
    match recv {
        Ok(Some(msg)) => {
            process_leader_message(msg, worterbuch)
                .await
                .wrap("failed to process leader message")?;
            Ok(ControlFlow::Continue(()))
        }
        Ok(None) => Ok(ControlFlow::Break(())),
        Err(e) => {
            error!("Error receiving update from leader: {e}");
            Ok(ControlFlow::Break(()))
        }
    }
}

async fn try_flush(worterbuch: &mut Worterbuch) -> WorterbuchAppResult<ControlFlow<()>> {
    debug!("Follower persistence interval triggered");
    worterbuch
        .flush_unless_continuous()
        .await
        .into_wb_app_result()
        .wrap("failed to flush worterbuch")?;
    Ok(ControlFlow::Continue(()))
}

fn init_request_sender(
    subsys: &Subsystem,
    leader_tx: BufWriter<OwnedWriteHalf>,
    config: &Config,
    leader_addr: SocketAddr,
) -> mpsc::Sender<ProxyMessage> {
    let (tx, rx) = mpsc::channel(config.channel_buffer_size);
    let send_timeout = config.send_timeout;
    subsys.spawn("follower_request_sender", move |s| {
        request_sender_loop(s, leader_tx, rx, send_timeout, leader_addr)
    });
    tx
}

async fn request_sender_loop(
    subsys: Subsystem,
    mut leader_tx: BufWriter<OwnedWriteHalf>,
    mut rx: mpsc::Receiver<ProxyMessage>,
    timeout: Duration,
    leader_addr: SocketAddr,
) -> miette::Result<()> {
    while_select! {
        biased;
        _ = subsys.shutdown_requested() => break,
        recv = rx.recv() => forward_client_request(&subsys, recv, &mut leader_tx, timeout, leader_addr).await,
    }
    Ok(())
}

async fn forward_client_request(
    subsys: &Subsystem,
    recv: Option<ProxyMessage>,
    leader_tx: &mut BufWriter<OwnedWriteHalf>,
    timeout: Duration,
    leader_addr: SocketAddr,
) -> ControlFlow<()> {
    let Some(request) = recv else {
        return ControlFlow::Break(());
    };

    debug!("Forwarding client request to leader: {request:?}");

    if let Err(e) =
        write_line_and_flush(|| subsys.shutdown_requested(), request, leader_tx, timeout).await
    {
        error!(
            "Failed to forward client request to leader {}: {e}",
            leader_addr
        );
        return ControlFlow::Break(());
    }

    trace!("Client request forwarded to leader.");

    ControlFlow::Continue(())
}

/// Completes the initial sync after the store has been synced with the leader.
async fn initial_sync(start: InitStart, worterbuch: &mut Worterbuch) -> WorterbuchAppResult<()> {
    for (client, grave_goods) in start.grave_goods {
        worterbuch
            .internal_set(
                topic!(
                    SYSTEM_TOPIC_ROOT,
                    SYSTEM_TOPIC_CLIENTS,
                    client,
                    SYSTEM_TOPIC_GRAVE_GOODS
                ),
                json!(grave_goods),
                client,
                Trace::InternalAction(InternalAction::LeaderSync),
                true,
            )
            .await
            .into_wb_app_result()
            .wrap("failed to set grave goods in worterbuch")?;
    }
    for (client, last_will) in start.last_wills {
        worterbuch
            .internal_set(
                topic!(
                    SYSTEM_TOPIC_ROOT,
                    SYSTEM_TOPIC_CLIENTS,
                    client,
                    SYSTEM_TOPIC_LAST_WILL
                ),
                json!(last_will),
                client,
                Trace::InternalAction(InternalAction::LeaderSync),
                true,
            )
            .await
            .into_wb_app_result()
            .wrap("failed to set last will in worterbuch")?;
    }

    worterbuch
        .internal_set(
            topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_MODE),
            json!(Mode::Follower),
            INTERNAL_CLIENT_ID,
            Trace::InternalAction(InternalAction::LeaderSync),
            true,
        )
        .await
        .into_wb_app_result()
        .wrap("failed to set mode in worterbuch")?;

    unlock_persistence();

    worterbuch
        .flush_unless_continuous()
        .await
        .into_wb_app_result()
        .wrap("failed to flush worterbuch after initial sync")?;
    Ok(())
}

async fn process_leader_message(
    msg: LeaderMessage,
    worterbuch: &mut Worterbuch,
) -> WorterbuchAppResult<()> {
    trace!("Received leader sync message: {msg:?}");

    let res = match msg {
        LeaderMessage::Welcome(_) => {
            return Err(crate::error::WorterbuchAppError::ClusterError(
                "already received welcome message".to_owned(),
            ));
        }
        LeaderMessage::InitStart(_) | LeaderMessage::InitChunk(_) | LeaderMessage::InitEnd => {
            return Err(crate::error::WorterbuchAppError::ClusterError(
                "already synced".to_owned(),
            ));
        }
        LeaderMessage::Mut(ClusterStateChange { command, trace, .. }) => match command {
            ClientWriteCommand::Set(key, value) => {
                worterbuch
                    .internal_set(
                        key,
                        value,
                        trace.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                        trace,
                        true,
                    )
                    .await
            }
            ClientWriteCommand::CSet(key, value, versions) => {
                worterbuch
                    .internal_cset(
                        key,
                        value,
                        versions,
                        trace.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                        trace,
                        true,
                    )
                    .await
            }
            ClientWriteCommand::Delete(key) => worterbuch
                .internal_delete(key, trace.client_id().unwrap_or(INTERNAL_CLIENT_ID), trace)
                .await
                .map(|_| ()),
            ClientWriteCommand::PDelete(pattern) => worterbuch
                .internal_pdelete(
                    pattern,
                    trace.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                    trace,
                )
                .await
                .map(|_| ()),
            ClientWriteCommand::Publish(..) => {
                panic!("leader should never forward a Publish command to a follower")
            }
            ClientWriteCommand::Import(persisted_store) => worterbuch
                .internal_import(
                    persisted_store,
                    trace.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                    trace,
                )
                .await
                .map(|_| ()),
        },
        LeaderMessage::ClientResponse(..) | LeaderMessage::EjectClient(..) => {
            return Err(crate::error::WorterbuchAppError::ClusterError(
                "leader should never send a ClientResponse to a follower".to_owned(),
            ));
        }
    };

    if let Err(e) = res {
        error!("Error applying leader sync message: {e}");
    }

    Ok(())
}
