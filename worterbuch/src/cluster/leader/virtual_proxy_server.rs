/*
 *  Virtual Proxy Server for the Worterbuch cluster leader.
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
    Config,
    auth::JwtClaims,
    cluster::protocol::{Connected, Disconnected, ProxyMessage, Request, locks::Locks},
    server::common::{
        self, CloneableWbApi,
        protocol::{Proto, ServerMessageBroadcaster},
    },
};
use hashbrown::HashMap;
use miette::{Context, IntoDiagnostic, bail};
use serde_json::json;
use std::{
    io::{self},
    net::SocketAddr,
    ops::ControlFlow,
};
use tokio::{spawn, sync::mpsc, time::Instant};
use tosub::Subsystem;
use totils::while_select;
use tracing::{Level, debug, enabled, error, info, instrument, trace, warn};
use worterbuch_common::{
    ClientId, Protocol, WbApi,
    protocol::v1::{
        ClientInfo, ClientMessage, GraveGoods, LastWill, SYSTEM_TOPIC_CLIENT_NAME,
        SYSTEM_TOPIC_CLIENTS, SYSTEM_TOPIC_GRAVE_GOODS, SYSTEM_TOPIC_LAST_WILL, SYSTEM_TOPIC_ROOT,
        ServerMessage, Set,
    },
    topic,
};

pub struct VirtualProxyClientHandler {
    authorized: Option<JwtClaims>,
    proto: Proto,
    protocol: Protocol,
}

impl VirtualProxyClientHandler {
    pub fn info(&self, client_id: ClientId) -> ClientInfo {
        ClientInfo {
            client_id,
            protocol: self.protocol.clone(),
            client_name: None,
        }
    }
}

#[derive(Debug)]
pub enum VirtualServerMessage {
    ServerMessage((ClientId, ServerMessage)),
    Disconnect(ClientId),
}

pub struct VirtualProxyServer<'a> {
    pub subsys: &'a Subsystem,
    pub clients: HashMap<ClientId, VirtualProxyClientHandler>,
    pub worterbuch: CloneableWbApi,
    pub config: Config,
    pub proxy_address: SocketAddr,
    pub send_tx: mpsc::Sender<VirtualServerMessage>,
    /// when the end of the initial sync was sent, until the follower/proxy acknowledges it
    pub sync_sent: Option<Instant>,
}

impl<'a> Drop for VirtualProxyServer<'a> {
    fn drop(&mut self) {
        if self.clients.is_empty() {
            return;
        }

        // this should only happen if the connection's task was aborted before it could call disconnect_all
        warn!(
            "Virtual proxy server for {} dropped with {} client(s) still registered, disconnecting them …",
            self.proxy_address,
            self.clients.len()
        );
        let clients: Vec<_> = self
            .clients
            .drain()
            .map(|(client_id, client)| (client_id, client.protocol))
            .collect();
        let wb = self.worterbuch.clone();
        spawn(async move {
            for (client_id, protocol) in clients {
                let _ = wb
                    .disconnected(
                        ClientInfo {
                            client_id,
                            protocol,
                            client_name: None,
                        },
                        None,
                    )
                    .await;
            }
        });
    }
}

impl<'a> VirtualProxyServer<'a> {
    #[instrument(level=Level::TRACE, skip_all)]
    pub async fn process_proxy_message(
        &mut self,
        recv: io::Result<Option<String>>,
        follower: SocketAddr,
    ) -> miette::Result<ControlFlow<()>> {
        trace!(enter = "process_proxy_message");
        match recv
            .into_diagnostic()
            .wrap_err_with(|| format!("follower/proxy {follower} closed the connection"))?
        {
            Some(line) => {
                debug!("Received message from proxy: {line}");

                self.process_line(line)
                    .await
                    .wrap_err("could not process proxy message")?;
                trace!(exit = "process_proxy_message");
                Ok(ControlFlow::Continue(()))
            }
            None => {
                info!("Follower/proxy {follower} closed the connection.");
                trace!(exit = "process_proxy_message");
                Ok(ControlFlow::Break(()))
            }
        }
    }

    #[instrument(level=Level::TRACE, skip_all)]
    async fn process_line(&mut self, line: String) -> miette::Result<()> {
        trace!(enter = "process_line", line);
        let msg: ProxyMessage = serde_json::from_str(&line)
            .into_diagnostic()
            .wrap_err("could not parse proxy message")?;

        match msg {
            ProxyMessage::Handshake(_) => {
                bail!("received handshake message from proxy after initial handshake");
            }
            ProxyMessage::InitAck => {
                // the ack is informational only, changes are forwarded during the sync already
                let Some(sent) = self.sync_sent.take() else {
                    bail!("received more than one initial sync ack from follower/proxy");
                };
                info!(
                    "Follower/proxy {} applied the initial sync {:?} after it was sent.",
                    self.proxy_address,
                    sent.elapsed()
                );
            }
            ProxyMessage::Connected(Connected { mut client_info }) => {
                let client_id = client_info.client_id;
                let client_name = client_info.client_name.take();
                self.spawn_virtual_client(
                    client_info.clone(),
                    self.config.clone(),
                    self.worterbuch.named(format!("client/{client_id}")),
                )
                .await?;
                self.restore_client_name(client_info, client_name).await?;
            }
            ProxyMessage::Disconnected(Disconnected {
                client_info,
                grave_goods,
                last_will,
            }) => {
                self.apply_grave_goods_and_last_will(client_info.clone(), grave_goods, last_will)
                    .await?;
                self.stop_virtual_client(client_info).await?;
            }
            ProxyMessage::Request(Request { msg, client_info }) => {
                let processed = self
                    .process_client_request(msg, client_info.clone())
                    .await?;
                if !processed {
                    let _ = self
                        .send_tx
                        .send(VirtualServerMessage::Disconnect(client_info.client_id))
                        .await;
                }
            }
        }

        trace!(exit = "process_line");

        Ok(())
    }

    #[instrument(level=Level::TRACE, skip_all)]
    pub async fn spawn_virtual_client(
        &mut self,
        client_info: ClientInfo,
        config: Config,
        worterbuch: CloneableWbApi,
    ) -> miette::Result<ServerMessageBroadcaster> {
        let client_id = client_info.client_id;
        trace!(enter = "spawn_virtual_client", %client_id);
        let protocol = client_info.protocol.clone();
        let proxied_protocol = Protocol::Proxied(Box::new(protocol.clone()));
        let client_info = ClientInfo {
            client_id,
            protocol: proxied_protocol.clone(),
            client_name: None,
        };

        // register the client before anything else so that the registration is guaranteed to be processed
        // before any request or disconnect of this client; on error (e.g. a client ID collision with a stale
        // connection of the same proxy) nothing has been spawned yet, so the existing registration is left untouched
        worterbuch
            .connected(client_info.clone(), None)
            .await
            .into_diagnostic()
            .wrap_err_with(|| {
                format!(
                    "could not register proxied client {client_id} ({}/{:?})",
                    self.proxy_address, protocol
                )
            })?;

        let auth_required = config.auth_token_key.is_some();
        let (send_client_tx, send_client_rx) = mpsc::channel(config.channel_buffer_size);

        // the forwarder does not notify the core system about the client's disconnect, that is done either by
        // stop_virtual_client or by disconnect_all once the connection to the proxy is closed
        let send_tx = self.send_tx.clone();
        let proxy_addr = self.proxy_address;
        self.subsys.spawn("leader-response-forwarder", move |s| {
            response_forwarder_loop(s, send_client_rx, send_tx, client_id, proxy_addr)
        });

        let proto = Proto::new(
            self.subsys.clone(),
            client_info,
            send_client_tx.clone(),
            auth_required,
            config,
            worterbuch,
        );

        let client = VirtualProxyClientHandler {
            authorized: None,
            proto,
            protocol: proxied_protocol,
        };

        self.clients.insert(client_id, client);

        info!(
            "New proxied client connected: {} ({}/{:?})",
            client_id, self.proxy_address, protocol
        );

        trace!(exit = "spawn_virtual_client");
        Ok(send_client_tx)
    }

    #[instrument(level=Level::TRACE, skip_all)]
    async fn stop_virtual_client(&mut self, client_info: ClientInfo) -> miette::Result<()> {
        let client_id = client_info.client_id;
        let protocol = client_info.protocol.clone();

        trace!(enter = "stop_virtual_client", %client_id);
        debug!("Stopping virtual client {client_id} …");
        let Some(_) = self.clients.remove(&client_id) else {
            warn!(
                "Received disconnect for unknown client {client_id} ({}/{:?})",
                self.proxy_address, protocol
            );
            trace!(exit = "stop_virtual_client");
            return Ok(());
        };

        debug!(
            "Virtual client {client_id} removed from local register, triggering client disconnect callback …"
        );

        self.worterbuch.disconnected(client_info, None).await?;

        info!(
            "Proxied client disconnected: {} ({}/{:?})",
            client_id, self.proxy_address, protocol
        );

        trace!(exit = "stop_virtual_client");
        Ok(())
    }

    /// Notifies the core system about the disconnect of all clients that are still registered via this proxy
    /// connection. Must be called before the connection's task ends, since a new connection of the same proxy
    /// waits for that task to end and relies on all disconnects having been queued by then.
    #[instrument(level=Level::TRACE, skip_all)]
    pub async fn disconnect_all(&mut self) {
        trace!(enter = "disconnect_all");
        for (client_id, client) in self.clients.drain() {
            if let Err(e) = self
                .worterbuch
                .disconnected(client.info(client_id), None)
                .await
            {
                error!("Could not notify core system about disconnect of client {client_id}: {e}");
                continue;
            }
            info!(
                "Proxied client disconnected because connection to proxy {} was closed: {}",
                self.proxy_address, client_id
            );
        }
        trace!(exit = "disconnect_all");
    }

    #[instrument(level=Level::TRACE, skip_all)]
    async fn process_client_request(
        &mut self,
        msg: ClientMessage,
        ClientInfo {
            client_id,
            protocol,
            ..
        }: ClientInfo,
    ) -> miette::Result<bool> {
        trace!(enter = "process_client_request", %client_id, ?msg);
        let Some(client_handler) = self.clients.get_mut(&client_id) else {
            warn!(
                "Received request for unknown client {client_id} ({}/{:?})",
                self.proxy_address, protocol
            );
            return Ok(false);
        };

        let msg_processed = client_handler
            .proto
            .process_client_message(msg, &mut client_handler.authorized, true)
            .await?;

        trace!(exit = "process_client_request", %client_id);
        Ok(msg_processed)
    }

    pub async fn register_clients(
        &mut self,
        connected_clients: &[Connected],
    ) -> miette::Result<HashMap<ClientId, ServerMessageBroadcaster>> {
        trace!(enter = "register_clients");
        let mut client_txs = HashMap::new();

        for Connected { client_info } in connected_clients {
            let mut client_info = client_info.to_owned();
            let client_id = client_info.client_id;
            let client_name = client_info.client_name.take();
            let tx = self
                .spawn_virtual_client(
                    client_info.clone(),
                    self.config.clone(),
                    self.worterbuch.named(format!("client/{client_id}")),
                )
                .await?;
            client_txs.insert(client_id, tx);
            self.restore_client_name(client_info, client_name).await?;
        }

        trace!(exit = "register_clients");
        Ok(client_txs)
    }

    pub async fn restore_locks(&self, locks: Locks) -> miette::Result<common::UpdatedLocks> {
        trace!(enter = "restore_locks");
        let updated_locks = self
            .worterbuch
            .re_grant_locks(locks.clone())
            .await
            .wrap_err("error while trying to re-grant previously held locks")?;

        for (client_id, keys) in &updated_locks.lost {
            if enabled!(Level::DEBUG) {
                let lost_keys: Vec<_> = keys.iter().map(|(_, key)| key).collect();
                debug!(
                    "Client {client_id} lost locks on keys {:?} after reconnecting to leader.",
                    lost_keys
                );
            }
        }

        for (client_id, keys) in &updated_locks.held {
            if enabled!(Level::DEBUG) {
                let held_keys: Vec<_> = keys.iter().map(|(_, key)| key).collect();
                debug!(
                    "Client {client_id} still holds locks on keys {:?} after reconnecting to leader.",
                    held_keys
                );
            }
        }

        for (client_id, pending_locks) in &updated_locks.pending {
            if enabled!(Level::DEBUG) {
                let pending_keys: Vec<_> = pending_locks.iter().map(|(_, key, _, _)| key).collect();
                debug!(
                    "Client {client_id} is still waiting for lock on keys {:?} after reconnecting to leader.",
                    pending_keys
                );
            }
        }

        trace!(exit = "restore_locks");
        Ok(updated_locks)
    }

    /// Re-apply the client name a proxy sent along when (re-)registering a client, e.g. after it
    /// switched over to a new leader that has never seen the client before.
    ///
    /// The name is taken out of the [`ClientInfo`] before it is used anywhere else, so the
    /// virtual client's info (and thus its traces) look the same as for any other client.
    async fn restore_client_name(
        &self,
        client_info: ClientInfo,
        client_name: Option<String>,
    ) -> miette::Result<()> {
        let Some(client_name) = client_name else {
            return Ok(());
        };
        let client_id = client_info.client_id;
        trace!(enter = "restore_client_name", %client_id, ?client_name);

        let req = Set {
            transaction_id: 1,
            key: topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_CLIENT_NAME
            ),
            value: json!(client_name),
        };
        self.worterbuch.set(req, client_info).await?;

        trace!(exit = "restore_client_name", %client_id);
        Ok(())
    }

    async fn apply_grave_goods_and_last_will(
        &self,
        client_info: ClientInfo,
        grave_goods: GraveGoods,
        last_will: LastWill,
    ) -> miette::Result<()> {
        let client_id = client_info.client_id;
        trace!(enter = "apply_grave_goods_and_last_will", %client_id, ?grave_goods, ?last_will);
        let req = Set {
            transaction_id: 1,
            key: topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_GRAVE_GOODS
            ),
            value: json!(grave_goods),
        };
        self.worterbuch.force_set(req, client_info.clone()).await?;

        let req = Set {
            transaction_id: 1,
            key: topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_LAST_WILL
            ),
            value: json!(last_will),
        };
        self.worterbuch.force_set(req, client_info).await?;

        trace!(exit = "apply_grave_goods_and_last_will", %client_id,);
        Ok(())
    }
}

async fn response_forwarder_loop(
    subsys: Subsystem,
    mut send_client_rx: mpsc::Receiver<ServerMessage>,
    send_tx: mpsc::Sender<VirtualServerMessage>,
    client_id: ClientId,
    proxy_addr: SocketAddr,
) {
    trace!(enter = "response_forwarder_loop", %client_id);

    while_select! {
        biased;
        _ = subsys.shutdown_requested() => break,
        recv = send_client_rx.recv() => forward_leader_response(recv, &send_tx, client_id, proxy_addr).await,
    }

    trace!(exit = "response_forwarder_loop");
}

async fn forward_leader_response(
    recv: Option<ServerMessage>,
    send_tx: &mpsc::Sender<VirtualServerMessage>,
    client_id: ClientId,
    remote_addr: SocketAddr,
) -> ControlFlow<()> {
    trace!(enter = "forward_leader_response", %client_id);
    match recv {
        Some(msg) => match send_tx
            .send(VirtualServerMessage::ServerMessage((client_id, msg)))
            .await
            .into_diagnostic()
            .wrap_err("could not forward response to proxy")
        {
            Ok(_) => ControlFlow::Continue(()),
            Err(e) => {
                error!("Failed to forward response to proxy: {:?}", e);
                error!("Closing connection to proxy {}", remote_addr);
                trace!(exit = "forward_leader_response");
                ControlFlow::Break(())
            }
        },
        None => {
            trace!(exit = "forward_leader_response");
            ControlFlow::Break(())
        }
    }
}
