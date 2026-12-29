/*
 *  Worterbuch client library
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

pub mod buffer;
pub mod config;
pub mod error;
pub mod local;
#[cfg(feature = "quic")]
pub mod quic;
#[cfg(feature = "tcp")]
pub mod tcp;
#[cfg(all(target_family = "unix", feature = "unix"))]
pub mod unix;
#[cfg(any(feature = "ws", feature = "wasm"))]
pub mod ws;

use crate::{config::Config, local::LocalClientSocket};
use buffer::SendBuffer;
use error::SubscriptionError;
use futures_util::FutureExt;
#[cfg(any(feature = "ws", feature = "wasm"))]
use futures_util::{SinkExt, StreamExt};
use hashbrown::HashMap;
#[cfg(feature = "quic")]
use quic::QuicClientSocket;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{self as json};
use std::{
    fmt::{Debug, Display},
    future::Future,
    io,
    net::{SocketAddr, ToSocketAddrs},
    ops::{ControlFlow, Deref},
    sync::Arc,
    time::Duration,
};
#[cfg(feature = "tcp")]
use tcp::TcpClientSocket;
#[cfg(feature = "quic")]
use tokio::io::BufWriter;
#[cfg(feature = "tcp")]
#[cfg(all(target_family = "unix", feature = "unix"))]
use tokio::net::UnixStream;
use tokio::sync::watch;
#[cfg(any(feature = "tcp", feature = "unix", feature = "quic"))]
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    time::sleep,
};
#[cfg(feature = "tokio")]
use tokio::{
    select, spawn,
    sync::{mpsc, oneshot},
};
#[cfg(feature = "ws")]
use tokio_tungstenite::{connect_async_with_config, tungstenite::Message};
#[cfg(feature = "wasm")]
use tokio_tungstenite_wasm::{Message, connect as connect_wasm};
#[cfg(any(feature = "tcp", feature = "quic"))]
use tracing::{debug, error, info, instrument, trace, warn};
#[cfg(all(target_family = "unix", feature = "unix"))]
use unix::UnixClientSocket;
#[cfg(any(feature = "ws", feature = "wasm"))]
use worterbuch_common::error::{ConnectionError, ConnectionResult, WorterbuchError};
#[cfg(feature = "tcp")]
use worterbuch_common::socket::{TcpSocketConfig, connect_to_tcp_server_socket};
#[cfg(any(feature = "ws", feature = "wasm"))]
use ws::WsClientSocket;

pub use worterbuch_common::protocol::v1::*;
pub use worterbuch_common::*;

const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion(2, 0);

#[derive(Clone)]
pub(crate) struct CancellationToken {
    cancel_tx: watch::Sender<bool>,
    cancel_rx: watch::Receiver<bool>,
}

impl CancellationToken {
    pub fn new() -> Self {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        Self {
            cancel_tx,
            cancel_rx,
        }
    }

    pub fn cancel(&self) {
        self.cancel_tx.send_modify(|it| *it = true);
    }

    pub async fn cancelled(&mut self) -> () {
        let _ = self.cancel_rx.wait_for(|it| *it).await;
    }

    pub async fn cancelled_owned(mut self) -> () {
        let _ = self.cancel_rx.wait_for(|it| *it).await;
    }
}

#[derive(Debug)]
pub(crate) enum Command {
    Set(Key, Value, AckCallback),
    SetAsync(Key, Value, AsyncTicket),
    CSet(Key, Value, CasVersion, AckCallback),
    CSetAsync(Key, Value, CasVersion, AsyncTicket),
    SPubInit(Key, AckCallback),
    SPubInitAsync(Key, AsyncTicket),
    SPub(TransactionId, Value, AckCallback),
    SPubAsync(TransactionId, Value, AsyncTicket),
    Publish(Key, Value, AckCallback),
    PublishAsync(Key, Value, AsyncTicket),
    Get(Key, StateCallback),
    GetAsync(Key, AsyncTicket),
    CGet(Key, CStateCallback),
    CGetAsync(Key, AsyncTicket),
    PGet(Key, PStateCallback),
    PGetAsync(Key, AsyncTicket),
    Delete(Key, StateCallback),
    DeleteAsync(Key, AsyncTicket),
    PDelete(Key, bool, PStateCallback),
    PDeleteAsync(Key, bool, AsyncTicket),
    Ls(Option<Key>, LsStateCallback),
    LsAsync(Option<Key>, AsyncTicket),
    PLs(Option<RequestPattern>, LsStateCallback),
    PLsAsync(Option<RequestPattern>, AsyncTicket),
    Subscribe(
        Key,
        UniqueFlag,
        AckCallback,
        mpsc::UnboundedSender<Option<Value>>,
        LiveOnlyFlag,
        SendTracesFlag,
    ),
    SubscribeAsync(Key, UniqueFlag, AsyncTicket, LiveOnlyFlag, SendTracesFlag),
    PSubscribe(
        Key,
        UniqueFlag,
        AckCallback,
        mpsc::UnboundedSender<PStateEvent>,
        Option<u64>,
        LiveOnlyFlag,
        SendTracesFlag,
    ),
    PSubscribeAsync(
        Key,
        UniqueFlag,
        AsyncTicket,
        Option<u64>,
        LiveOnlyFlag,
        SendTracesFlag,
    ),
    Unsubscribe(TransactionId, AckCallback),
    UnsubscribeAsync(TransactionId, AsyncTicket),
    SubscribeLs(
        Option<Key>,
        AckCallback,
        SendTracesFlag,
        mpsc::UnboundedSender<Vec<RegularKeySegment>>,
    ),
    SubscribeLsAsync(Option<Key>, AsyncTicket, SendTracesFlag),
    UnsubscribeLs(TransactionId, AckCallback),
    UnsubscribeLsAsync(TransactionId, AsyncTicket),
    Lock(Key, AckCallback, LockLostCallback),
    LockAsync(Key, AsyncTicket, LockLostCallback),
    AcquireLock(Key, AckCallback, LockLostCallback),
    ReleaseLock(Key, AckCallback),
    ReleaseLockAsync(Key, AsyncTicket),
    AllMessages(GenericCallback),
}

enum ClientSocket {
    #[cfg(feature = "tcp")]
    Tcp(Box<TcpClientSocket>),
    #[cfg(any(feature = "ws", feature = "wasm"))]
    Ws(Box<WsClientSocket>),
    #[cfg(all(target_family = "unix", feature = "unix"))]
    Unix(Box<UnixClientSocket>),
    #[cfg(feature = "quic")]
    Quic(Box<QuicClientSocket>),
    Local(Box<LocalClientSocket>),
}

impl ClientSocket {
    #[instrument(skip(self), level = "trace", err)]
    pub async fn send_msg(&mut self, msg: ClientMessage, wait: bool) -> ConnectionResult<()> {
        match self {
            #[cfg(feature = "tcp")]
            ClientSocket::Tcp(sock) => sock.send_msg(msg, wait).await,
            #[cfg(any(feature = "ws", feature = "wasm"))]
            ClientSocket::Ws(sock) => sock.send_msg(&msg).await,
            #[cfg(all(target_family = "unix", feature = "unix"))]
            ClientSocket::Unix(sock) => sock.send_msg(msg).await,
            #[cfg(feature = "quic")]
            ClientSocket::Quic(sock) => sock.send_msg(msg, wait).await,
            ClientSocket::Local(sock) => sock.send_msg(msg).await,
        }
    }

    #[instrument(skip(self), level = "trace", err)]
    pub async fn receive_msg(&mut self) -> ConnectionResult<Option<ServerMessage>> {
        match self {
            #[cfg(feature = "tcp")]
            ClientSocket::Tcp(sock) => sock.receive_msg().await,
            #[cfg(any(feature = "ws", feature = "wasm"))]
            ClientSocket::Ws(sock) => sock.receive_msg().await,
            #[cfg(all(target_family = "unix", feature = "unix"))]
            ClientSocket::Unix(sock) => sock.receive_msg().await,
            #[cfg(feature = "quic")]
            ClientSocket::Quic(sock) => sock.receive_msg().await,
            ClientSocket::Local(sock) => sock.receive_msg().await,
        }
    }

    #[instrument(skip(self), level = "debug", err)]
    pub async fn close(self) -> ConnectionResult<()> {
        match self {
            #[cfg(feature = "tcp")]
            ClientSocket::Tcp(socket) => socket.close().await?,
            #[cfg(any(feature = "ws", feature = "wasm"))]
            ClientSocket::Ws(socket) => socket.close().await?,
            #[cfg(all(target_family = "unix", feature = "unix"))]
            ClientSocket::Unix(socket) => socket.close().await?,
            #[cfg(feature = "quic")]
            ClientSocket::Quic(socket) => socket.close().await?,
            ClientSocket::Local(socket) => socket.close().await?,
        }
        Ok(())
    }

    #[cfg(feature = "tcp")]
    fn tcp(socket: TcpClientSocket) -> ClientSocket {
        ClientSocket::Tcp(Box::new(socket))
    }

    #[cfg(any(feature = "ws", feature = "wasm"))]
    fn ws(socket: WsClientSocket) -> ClientSocket {
        ClientSocket::Ws(Box::new(socket))
    }

    #[cfg(all(target_family = "unix", feature = "unix"))]
    fn unix(socket: UnixClientSocket) -> ClientSocket {
        ClientSocket::Unix(Box::new(socket))
    }

    #[cfg(feature = "quic")]
    fn quic(socket: QuicClientSocket) -> ClientSocket {
        ClientSocket::Quic(Box::new(socket))
    }

    fn is_local(&self) -> bool {
        matches!(self, ClientSocket::Local(_))
    }

    fn local(socket: LocalClientSocket) -> ClientSocket {
        ClientSocket::Local(Box::new(socket))
    }
}

pub struct WorterbuchConnection {
    commands: mpsc::Sender<Command>,
    client_id: ClientId,
    cancellation_token: CancellationToken,
}

impl WorterbuchConnection {
    fn new(
        commands: mpsc::Sender<Command>,
        cancellation_token: CancellationToken,
        client_id: ClientId,
    ) -> Self {
        Self {
            commands,
            cancellation_token,
            client_id,
        }
    }

    #[instrument(skip(self), err)]
    pub async fn set_last_will(&self, last_will: &[KeyValuePair]) -> ConnectionResult<()> {
        self.set(
            topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                &self.client_id,
                SYSTEM_TOPIC_LAST_WILL
            ),
            last_will,
        )
        .await
    }

    #[instrument(skip(self), err)]
    pub async fn set_grave_goods(&self, grave_goods: &[&str]) -> ConnectionResult<()> {
        self.set(
            topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                &self.client_id,
                SYSTEM_TOPIC_GRAVE_GOODS
            ),
            grave_goods,
        )
        .await
    }

    #[instrument(skip(self), err)]
    pub async fn set_client_name<T: Display + Debug>(
        &self,
        client_name: T,
    ) -> ConnectionResult<()> {
        self.set(
            topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                &self.client_id,
                SYSTEM_TOPIC_CLIENT_NAME
            ),
            client_name.to_string(),
        )
        .await
    }

    #[instrument(skip(self), err)]
    pub async fn set_generic(&self, key: Key, value: Value) -> ConnectionResult<()> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::Set(key, value, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        rx.await??;
        Ok(())
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn set<T: Serialize>(&self, key: Key, value: T) -> ConnectionResult<()> {
        let value = json::to_value(value)?;
        self.set_generic(key, value).await
    }

    #[instrument(skip(self), err)]
    pub async fn set_generic_async(
        &self,
        key: Key,
        value: Value,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::SetAsync(key, value, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn set_async<T: Serialize>(
        &self,
        key: Key,
        value: T,
    ) -> ConnectionResult<TransactionId> {
        let value = json::to_value(value)?;
        self.set_generic_async(key, value).await
    }

    #[instrument(skip(self), err)]
    pub async fn cset_generic(
        &self,
        key: Key,
        value: Value,
        version: CasVersion,
    ) -> ConnectionResult<()> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::CSet(key, value, version, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        rx.await??;
        Ok(())
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn cset<T: Serialize>(
        &self,
        key: Key,
        value: T,
        version: CasVersion,
    ) -> ConnectionResult<()> {
        let value = json::to_value(value)?;
        self.cset_generic(key, value, version).await
    }

    #[instrument(skip(self), err)]
    pub async fn cset_generic_async(
        &self,
        key: Key,
        value: Value,
        version: CasVersion,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::CSetAsync(key, value, version, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn cset_async<T: Serialize>(
        &self,
        key: Key,
        value: &T,
        version: CasVersion,
    ) -> ConnectionResult<TransactionId> {
        let value = serde_json::to_value(value)?;
        self.cset_generic_async(key, value, version).await
    }

    #[instrument(skip(self), err)]
    pub async fn spub_init(&self, key: Key) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::SPubInit(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let res = rx.await??;
        Ok(res.transaction_id)
    }

    #[instrument(skip(self), err)]
    pub async fn spub_init_async(&self, key: Key) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::SPubInitAsync(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let transaction_id = rx.await?;
        Ok(transaction_id)
    }

    #[instrument(skip(self), err)]
    pub async fn spub_generic(
        &self,
        transaction_id: TransactionId,
        value: Value,
    ) -> ConnectionResult<()> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::SPub(transaction_id, value, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        rx.await??;
        Ok(())
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn spub<T: Serialize>(
        &self,
        transaction_id: TransactionId,
        value: &T,
    ) -> ConnectionResult<()> {
        let value = serde_json::to_value(value)?;
        self.spub_generic(transaction_id, value).await
    }

    #[instrument(skip(self), err)]
    pub async fn spub_generic_async(
        &self,
        transaction_id: TransactionId,
        value: Value,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::SPubAsync(transaction_id, value, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn spub_async<T: Serialize>(
        &self,
        transaction_id: TransactionId,
        value: &T,
    ) -> ConnectionResult<TransactionId> {
        let value = serde_json::to_value(value)?;
        self.spub_generic_async(transaction_id, value).await
    }

    #[instrument(skip(self), err)]
    pub async fn publish_generic(&self, key: Key, value: Value) -> ConnectionResult<()> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::Publish(key, value, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        rx.await??;
        Ok(())
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn publish<T: Serialize>(&self, key: Key, value: &T) -> ConnectionResult<()> {
        let value = json::to_value(value)?;
        self.publish_generic(key, value).await
    }

    #[instrument(skip(self), err)]
    pub async fn publish_generic_async(
        &self,
        key: Key,
        value: Value,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::PublishAsync(key, value, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self, value), fields(value), err)]
    pub async fn publish_async<T: Serialize>(
        &self,
        key: Key,
        value: &T,
    ) -> ConnectionResult<TransactionId> {
        let value = json::to_value(value)?;
        self.publish_generic_async(key, value).await
    }

    #[instrument(skip(self), err)]
    pub async fn get_async(&self, key: Key) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::GetAsync(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self), ret, err)]
    pub async fn get_generic(&self, key: Key) -> ConnectionResult<Option<Value>> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::Get(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        match rx.await? {
            Ok(state) => {
                if let StateEvent::Value(val) = state.event {
                    Ok(Some(val))
                } else {
                    Ok(None)
                }
            }
            Result::Err(e) => {
                if e.error_code == ErrorCode::NoSuchValue {
                    Ok(None)
                } else {
                    Err(e.into())
                }
            }
        }
    }

    #[instrument(skip(self), err)]
    pub async fn get<T: DeserializeOwned>(&self, key: Key) -> ConnectionResult<Option<T>> {
        if let Some(val) = self.get_generic(key).await? {
            Ok(Some(json::from_value(val)?))
        } else {
            Ok(None)
        }
    }

    #[instrument(skip(self), err)]
    pub async fn cget_async(&self, key: Key) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::CGetAsync(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self), ret, err)]
    pub async fn cget_generic(&self, key: Key) -> ConnectionResult<Option<(Value, CasVersion)>> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::CGet(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        match rx.await? {
            Ok(state) => Ok(Some((state.event.value, state.event.version))),
            Result::Err(e) => {
                if e.error_code == ErrorCode::NoSuchValue {
                    Ok(None)
                } else {
                    Err(e.into())
                }
            }
        }
    }

    #[instrument(skip(self), err)]
    pub async fn cget<T: DeserializeOwned>(
        &self,
        key: Key,
    ) -> ConnectionResult<Option<(T, CasVersion)>> {
        if let Some((val, version)) = self.cget_generic(key).await? {
            Ok(Some((json::from_value(val)?, version)))
        } else {
            Ok(None)
        }
    }

    #[instrument(skip(self), err)]
    pub async fn pget_async(&self, key: Key) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::PGetAsync(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), ret, err)]
    pub async fn pget_generic(&self, key: Key) -> ConnectionResult<KeyValuePairs> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::PGet(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        match rx.await??.event {
            PStateEvent::KeyValuePairs(kvps) => Ok(kvps),
            PStateEvent::Deleted(_) => Ok(vec![]),
        }
    }

    #[instrument(skip(self), err)]
    pub async fn pget<T: DeserializeOwned + Debug>(
        &self,
        key: Key,
    ) -> ConnectionResult<TypedKeyValuePairs<T>> {
        let kvps = self.pget_generic(key).await?;
        let typed_kvps = deserialize_key_value_pairs(kvps)?;
        Ok(typed_kvps)
    }

    #[instrument(skip(self), err)]
    pub async fn delete_async(&self, key: Key) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::DeleteAsync(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), ret, err)]
    pub async fn delete_generic(&self, key: Key) -> ConnectionResult<Option<Value>> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::Delete(key, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        match rx.await? {
            Ok(state) => match state.event {
                StateEvent::Value(_) => Ok(None),
                StateEvent::Deleted(value) => Ok(Some(value)),
            },
            Result::Err(e) => {
                if e.error_code == ErrorCode::NoSuchValue {
                    Ok(None)
                } else {
                    Err(e.into())
                }
            }
        }
    }

    #[instrument(skip(self), err)]
    pub async fn delete<T: DeserializeOwned + Debug>(
        &self,
        key: Key,
    ) -> ConnectionResult<Option<T>> {
        if let Some(val) = self.delete_generic(key).await? {
            Ok(Some(json::from_value(val)?))
        } else {
            Ok(None)
        }
    }

    #[instrument(skip(self), err)]
    pub async fn pdelete_async(&self, key: Key, quiet: bool) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::PDeleteAsync(key, quiet, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), ret, err)]
    pub async fn pdelete_generic(&self, key: Key, quiet: bool) -> ConnectionResult<KeyValuePairs> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::PDelete(key, quiet, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        match rx.await??.event {
            PStateEvent::KeyValuePairs(_) => Ok(vec![]),
            PStateEvent::Deleted(kvps) => Ok(kvps),
        }
    }

    #[instrument(skip(self), err)]
    pub async fn pdelete<T: DeserializeOwned + Debug>(
        &self,
        key: Key,
        quiet: bool,
    ) -> ConnectionResult<TypedKeyValuePairs<T>> {
        let kvps = self.pdelete_generic(key, quiet).await?;
        let typed_kvps = deserialize_key_value_pairs(kvps)?;
        Ok(typed_kvps)
    }

    #[instrument(skip(self), err)]
    pub async fn ls_async(&self, parent: Option<Key>) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::LsAsync(parent, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), ret, err)]
    pub async fn ls(&self, parent: Option<Key>) -> ConnectionResult<Vec<RegularKeySegment>> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::Ls(parent, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let children = rx.await??.children;
        Ok(children)
    }

    #[instrument(skip(self), err)]
    pub async fn pls_async(
        &self,
        parent: Option<RequestPattern>,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::PLsAsync(parent, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), ret, err)]
    pub async fn pls(
        &self,
        parent: Option<RequestPattern>,
    ) -> ConnectionResult<Vec<RegularKeySegment>> {
        let (tx, rx) = oneshot::channel();
        let cmd = Command::PLs(parent, tx);
        debug!("Queuing command {cmd:?}");
        self.commands.send(cmd).await?;
        debug!("Command queued.");
        let children = rx.await??.children;
        Ok(children)
    }

    #[instrument(skip(self), err)]
    pub async fn subscribe_async(
        &self,
        key: Key,
        unique: bool,
        live_only: bool,
        send_traces: bool,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::SubscribeAsync(
                key,
                unique,
                tx,
                live_only,
                send_traces,
            ))
            .await?;
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), err)]
    pub async fn subscribe_generic(
        &self,
        key: Key,
        unique: bool,
        live_only: bool,
        send_traces: bool,
    ) -> ConnectionResult<(mpsc::UnboundedReceiver<Option<Value>>, TransactionId)> {
        let (tid_tx, tid_rx) = oneshot::channel();
        let (val_tx, val_rx) = mpsc::unbounded_channel();
        self.commands
            .send(Command::Subscribe(
                key,
                unique,
                tid_tx,
                val_tx,
                live_only,
                send_traces,
            ))
            .await?;
        let res = tid_rx.await??;
        Ok((val_rx, res.transaction_id))
    }

    #[instrument(skip(self), err)]
    pub async fn subscribe<T: DeserializeOwned + Send + 'static>(
        &self,
        key: Key,
        unique: bool,
        live_only: bool,
        send_traces: bool,
    ) -> ConnectionResult<(mpsc::UnboundedReceiver<Option<T>>, TransactionId)> {
        let (val_rx, transaction_id) = self
            .subscribe_generic(key, unique, live_only, send_traces)
            .await?;
        let (typed_val_tx, typed_val_rx) = mpsc::unbounded_channel();
        spawn(deserialize_values(val_rx, typed_val_tx));
        Ok((typed_val_rx, transaction_id))
    }

    #[instrument(skip(self), err)]
    pub async fn psubscribe_async(
        &self,
        request_pattern: RequestPattern,
        unique: bool,
        live_only: bool,
        send_traces: bool,
        aggregation_duration: Option<Duration>,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::PSubscribeAsync(
                request_pattern,
                unique,
                tx,
                aggregation_duration.map(|d| d.as_millis() as u64),
                live_only,
                send_traces,
            ))
            .await?;
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), err)]
    pub async fn psubscribe_generic(
        &self,
        request_pattern: RequestPattern,
        unique: bool,
        live_only: bool,
        send_traces: bool,
        aggregation_duration: Option<Duration>,
    ) -> ConnectionResult<(mpsc::UnboundedReceiver<PStateEvent>, TransactionId)> {
        let (tid_tx, tid_rx) = oneshot::channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        self.commands
            .send(Command::PSubscribe(
                request_pattern,
                unique,
                tid_tx,
                event_tx,
                aggregation_duration.map(|d| d.as_millis() as u64),
                live_only,
                send_traces,
            ))
            .await?;
        let res = tid_rx.await??;
        Ok((event_rx, res.transaction_id))
    }

    #[instrument(skip(self), err)]
    pub async fn psubscribe<T: DeserializeOwned + Debug + Send + 'static>(
        &self,
        request_pattern: RequestPattern,
        unique: bool,
        live_only: bool,
        send_traces: bool,
        aggregation_duration: Option<Duration>,
    ) -> ConnectionResult<(mpsc::UnboundedReceiver<TypedPStateEvent<T>>, TransactionId)> {
        let (event_rx, transaction_id) = self
            .psubscribe_generic(
                request_pattern,
                unique,
                live_only,
                send_traces,
                aggregation_duration,
            )
            .await?;
        let (typed_event_tx, typed_event_rx) = mpsc::unbounded_channel();
        spawn(deserialize_events(event_rx, typed_event_tx));
        Ok((typed_event_rx, transaction_id))
    }

    #[instrument(skip(self), err)]
    pub async fn unsubscribe(&self, transaction_id: TransactionId) -> ConnectionResult<()> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::Unsubscribe(transaction_id, tx))
            .await?;
        rx.await??;
        Ok(())
    }

    #[instrument(skip(self), err)]
    pub async fn unsubscribe_async(
        &self,
        transaction_id: TransactionId,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::UnsubscribeAsync(transaction_id, tx))
            .await?;
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub async fn subscribe_ls_async(
        &self,
        parent: Option<Key>,
        send_traces: bool,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::SubscribeLsAsync(parent, tx, send_traces))
            .await?;
        let tid = rx.await?;
        Ok(tid)
    }

    #[instrument(skip(self), err)]
    pub async fn subscribe_ls(
        &self,
        parent: Option<Key>,
        send_traces: bool,
    ) -> ConnectionResult<(
        mpsc::UnboundedReceiver<Vec<RegularKeySegment>>,
        TransactionId,
    )> {
        let (tid_tx, tid_rx) = oneshot::channel();
        let (children_tx, children_rx) = mpsc::unbounded_channel();
        self.commands
            .send(Command::SubscribeLs(
                parent,
                tid_tx,
                send_traces,
                children_tx,
            ))
            .await?;
        let res = tid_rx.await??;
        Ok((children_rx, res.transaction_id))
    }

    #[instrument(skip(self), err)]
    pub async fn unsubscribe_ls(&self, transaction_id: TransactionId) -> ConnectionResult<()> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::UnsubscribeLs(transaction_id, tx))
            .await?;
        rx.await??;
        Ok(())
    }

    #[instrument(skip(self), err)]
    pub async fn unsubscribe_ls_async(
        &self,
        transaction_id: TransactionId,
    ) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::UnsubscribeLsAsync(transaction_id, tx))
            .await?;
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub async fn lock(&self, key: Key) -> ConnectionResult<oneshot::Receiver<LockLost>> {
        let (tx, rx) = oneshot::channel();
        let (lost_tx, lost_rx) = oneshot::channel();
        self.commands.send(Command::Lock(key, tx, lost_tx)).await?;
        rx.await??;
        Ok(lost_rx)
    }

    #[instrument(skip(self), err)]
    pub async fn lock_async(
        &self,
        key: Key,
    ) -> ConnectionResult<(TransactionId, oneshot::Receiver<LockLost>)> {
        let (tx, rx) = oneshot::channel();
        let (lost_tx, lost_rx) = oneshot::channel();
        self.commands
            .send(Command::LockAsync(key, tx, lost_tx))
            .await?;
        let res = rx.await?;
        Ok((res, lost_rx))
    }

    #[instrument(skip(self), err)]
    pub async fn acquire_lock(&self, key: Key) -> ConnectionResult<oneshot::Receiver<LockLost>> {
        let (tx, rx) = oneshot::channel();
        let (lost_tx, lost_rx) = oneshot::channel();
        self.commands
            .send(Command::AcquireLock(key, tx, lost_tx))
            .await?;
        match rx.await? {
            Ok(_) => Ok(lost_rx),
            Result::Err(e) => Err(ConnectionError::ServerResponse(Box::new(e))),
        }
    }

    pub async fn locked<T>(
        &self,
        key: Key,
        task: impl AsyncFnOnce() -> T + Send,
    ) -> ConnectionResult<T> {
        let lost_rx = self.acquire_lock(key.clone()).await?;
        let result = select! {
            res = task() => res,
            lost = lost_rx => {
                match lost {
                    Ok(lost) => return Err(ConnectionError::LockLost(Box::new(lost))),
                    Err(_) => panic!("lock has been released before the task has finished, this should never happen"),
                }
            }
        };
        self.release_lock(key).await?;
        Ok(result)
    }

    pub async fn try_locked<T, E>(
        &self,
        key: Key,
        task: impl AsyncFnOnce() -> std::result::Result<T, E> + Send,
    ) -> ConnectionResult<std::result::Result<T, E>> {
        let lost_rx = self.lock(key.clone()).await?;
        let result = select! {
            res = task() => res,
            lost = lost_rx => {
                match lost {
                    Ok(lost) => return Err(ConnectionError::LockLost(Box::new(lost))),
                    Err(_) => panic!("lock has been released before the task has finished, this should never happen"),
                }
            }
        };
        self.release_lock(key).await?;
        Ok(result)
    }

    #[instrument(skip(self), err)]
    pub async fn release_lock(&self, key: Key) -> ConnectionResult<()> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(Command::ReleaseLock(key, tx)).await?;
        rx.await??;
        Ok(())
    }

    #[instrument(skip(self), err)]
    pub async fn release_lock_async(&self, key: Key) -> ConnectionResult<TransactionId> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::ReleaseLockAsync(key, tx))
            .await?;
        let res = rx.await?;
        Ok(res)
    }

    #[instrument(skip(self, seed, update), err)]
    pub async fn update<T: DeserializeOwned + Serialize + Debug, S: Fn() -> T, F: Fn(&mut T)>(
        &self,
        key: Key,
        seed: S,
        update: F,
    ) -> ConnectionResult<()> {
        let f = |mut set: Option<T>| match set.take() {
            Some(mut it) => {
                update(&mut it);
                it
            }
            None => {
                let mut it = seed();
                update(&mut it);
                it
            }
        };

        self.try_update(key, f, 0).await
    }

    #[instrument(skip(self, swap), err)]
    pub async fn swap<T: DeserializeOwned + Debug, V: Serialize, F: Fn(Option<T>) -> V>(
        &self,
        key: Key,
        swap: F,
    ) -> ConnectionResult<()> {
        self.try_update(key, swap, 0).await
    }

    #[instrument(skip(self, transform), level = "debug", err)]
    async fn try_update<T: DeserializeOwned + Debug, V: Serialize, F: Fn(Option<T>) -> V>(
        &self,
        key: Key,
        transform: F,
        counter: usize,
    ) -> ConnectionResult<()> {
        if counter >= 100 {
            return Err(ConnectionError::Timeout(
                "could not update, value keeps being changed by another instance".to_owned(),
            ));
        }

        let (new_val, version) = match self.cget::<T>(key.clone()).await? {
            Some((val, version)) => (transform(Some(val)), version),
            None => (transform(None), 0),
        };

        if let Err(e) = self.cset(key.clone(), new_val, version).await {
            match e {
                ConnectionError::ServerResponse(_) => {
                    tracing::debug!(
                        "value has changed in the mean time, re-fetching and trying again"
                    );
                    Box::pin(self.try_update(key, transform, counter + 1)).await
                }
                e => Err(e),
            }
        } else {
            Ok(())
        }
    }

    #[instrument(skip(self))]
    pub async fn send_buffer(&self, delay: Duration) -> SendBuffer {
        SendBuffer::new(self.commands.clone(), delay).await
    }

    #[instrument(skip(self), err)]
    #[deprecated(
        since = "1.7.0",
        note = "the connection will now be closed automatically once all copies of the `Worterbuch` object are dropped; to close the connection explicitly, use `disconnect`"
    )]
    pub async fn close(&self) -> ConnectionResult<()> {
        self.cancellation_token.cancel();
        Ok(())
    }

    #[instrument(skip(self))]
    pub fn disconnect(&self) {
        self.cancellation_token.cancel();
    }

    #[instrument(skip(self))]
    pub async fn all_messages(&self) -> ConnectionResult<mpsc::UnboundedReceiver<ServerMessage>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.commands.send(Command::AllMessages(tx)).await?;
        Ok(rx)
    }

    pub fn client_id(&self) -> ClientId {
        self.client_id
    }
}

#[derive(Clone)]
pub struct Worterbuch(Arc<WorterbuchConnection>);

impl Deref for Worterbuch {
    type Target = WorterbuchConnection;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for WorterbuchConnection {
    fn drop(&mut self) {
        self.disconnect();
    }
}

#[instrument(level = "trace")]
async fn deserialize_values<T: DeserializeOwned + Send + 'static>(
    mut val_rx: mpsc::UnboundedReceiver<Option<Value>>,
    typed_val_tx: mpsc::UnboundedSender<Option<T>>,
) {
    while let Some(val) = val_rx.recv().await {
        match val {
            Some(val) => match json::from_value(val) {
                Ok(typed_val) => {
                    if typed_val_tx.send(typed_val).is_err() {
                        break;
                    }
                }
                Err(e) => {
                    error!("could not deserialize json value to requested type: {e}");
                    break;
                }
            },
            None => {
                if typed_val_tx.send(None).is_err() {
                    break;
                }
            }
        };
    }
}

#[instrument(level = "trace")]
async fn deserialize_events<T: DeserializeOwned + Debug + Send + 'static>(
    mut event_rx: mpsc::UnboundedReceiver<PStateEvent>,
    typed_event_tx: mpsc::UnboundedSender<TypedPStateEvent<T>>,
) {
    while let Some(evt) = event_rx.recv().await {
        match deserialize_pstate_event(evt) {
            Ok(typed_event) => {
                if typed_event_tx.send(typed_event).is_err() {
                    break;
                }
            }
            Result::Err(e) => {
                error!("could not deserialize json to requested type: {e}");
                break;
            }
        }
    }
}

type GenericCallback = mpsc::UnboundedSender<ServerMessage>;
type AsyncTicket = oneshot::Sender<TransactionId>;
type AckCallback = oneshot::Sender<Result<Ack, Err>>;
type StateCallback = oneshot::Sender<Result<State, Err>>;
type CStateCallback = oneshot::Sender<Result<CState, Err>>;
type PStateCallback = oneshot::Sender<Result<PState, Err>>;
type LsStateCallback = oneshot::Sender<Result<LsState, Err>>;
type LockLostCallback = oneshot::Sender<LockLost>;
type SubscriptionCallbackk = mpsc::UnboundedSender<Option<Value>>;
type PSubscriptionCallbackk = mpsc::UnboundedSender<PStateEvent>;
type LsSubscriptionCallbackk = mpsc::UnboundedSender<Vec<RegularKeySegment>>;

type GenericCallbacks = Vec<GenericCallback>;
type AckCallbacks = HashMap<TransactionId, AckCallback>;
type StateCallbacks = HashMap<TransactionId, StateCallback>;
type CStateCallbacks = HashMap<TransactionId, CStateCallback>;
type PStateCallbacks = HashMap<TransactionId, PStateCallback>;
type LsStateCallbacks = HashMap<TransactionId, LsStateCallback>;
type SubCallbacks = HashMap<TransactionId, SubscriptionCallbackk>;
type PSubCallbacks = HashMap<TransactionId, PSubscriptionCallbackk>;
type SubLsCallbacks = HashMap<TransactionId, LsSubscriptionCallbackk>;
type LockLostCallbacks = HashMap<TransactionId, LockLostCallback>;

#[derive(Default)]
struct Callbacks {
    generic: GenericCallbacks,
    ack: AckCallbacks,
    state: StateCallbacks,
    cstate: CStateCallbacks,
    pstate: PStateCallbacks,
    lsstate: LsStateCallbacks,
    sub: SubCallbacks,
    psub: PSubCallbacks,
    subls: SubLsCallbacks,
    lock_lost: LockLostCallbacks,
}

struct TransactionIds {
    next_transaction_id: TransactionId,
}

impl Default for TransactionIds {
    fn default() -> Self {
        TransactionIds {
            next_transaction_id: 1,
        }
    }
}

impl TransactionIds {
    pub fn next(&mut self) -> TransactionId {
        let tid = self.next_transaction_id;
        self.next_transaction_id += 1;
        tid
    }
}

pub struct OnDisconnect {
    rx: oneshot::Receiver<()>,
}

impl Future for OnDisconnect {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.rx.poll_unpin(cx).map(|_| ())
    }
}

#[instrument(, err)]
pub async fn connect_with_default_config() -> ConnectionResult<(Worterbuch, OnDisconnect, Config)> {
    let config = Config::new();
    let (conn, disconnected) = connect(config.clone()).await?;
    Ok((conn, disconnected, config))
}

#[instrument(, err(level = "debug"))]
pub async fn connect(config: Config) -> ConnectionResult<(Worterbuch, OnDisconnect)> {
    if config.servers.is_empty() {
        return Err(ConnectionError::NoServerAddressesConfigured);
    }

    let cancellation_token = CancellationToken::new();
    let mut err = None;
    if config.proto == "unix" {
        let con = try_connect(cancellation_token.clone(), config.clone(), None).await?;
        info!("Successfully connected to unix socket");
        return Ok(con);
    } else {
        let addrs = to_socket_addrs(&config.servers);
        for addr in addrs {
            info!("Trying to connect to server {addr} …");
            match try_connect(cancellation_token.clone(), config.clone(), Some(addr)).await {
                Ok(con) => {
                    info!("Successfully connected to server {addr}");
                    return Ok(con);
                }
                Err(e) => {
                    warn!("Could not connect to server {addr}: {e}");
                    err = Some(e);
                }
            }
        }
    }
    if let Some(e) = err {
        Err(e)
    } else {
        Err(ConnectionError::NoValidServerAddressesConfigured)
    }
}

fn to_socket_addrs(addrs: &[String]) -> Box<[SocketAddr]> {
    debug!("server addresses: {:?}", addrs);
    let parsed = addrs
        .iter()
        .filter_map(|s| s.to_socket_addrs().ok())
        .flatten()
        .collect();
    debug!("parsed server socket addresses: {:?}", parsed);
    parsed
}

pub fn local_client_wrapper(api: impl WbApi + Send + Sync + 'static) -> Worterbuch {
    let cancellation_token = CancellationToken::new();
    let (commands_tx, cmd_rx) = mpsc::channel(1);
    let (closed_tx, closed_rx) = oneshot::channel();

    let (ctx, crx) = mpsc::unbounded_channel();
    let (stx, srx) = mpsc::unbounded_channel();

    LocalClientSocket::spawn_api_forward_loop(api, crx, stx, closed_tx);

    let local_socket = LocalClientSocket::new(ctx, srx, closed_rx);
    let client_socket = ClientSocket::local(local_socket);
    let config = Config::new();

    let ct = cancellation_token.clone();
    spawn(async move {
        if let Err(e) = run(cmd_rx, client_socket, ct, config).await {
            error!("Connection closed with error: {e}");
        } else {
            debug!("Connection closed.");
        }
    });

    Worterbuch(Arc::new(WorterbuchConnection {
        client_id: INTERNAL_CLIENT_ID,
        commands: commands_tx,
        cancellation_token,
    }))
}

#[instrument(skip(cancellation_token, config), err(level = "debug"))]
async fn try_connect(
    cancellation_token: CancellationToken,
    config: Config,
    host_addr: Option<SocketAddr>,
) -> ConnectionResult<(Worterbuch, OnDisconnect)> {
    let proto = &config.proto;
    let tcp = proto == "tcp";
    let unix = proto == "unix";
    let quic = proto == "quic";
    let path = if tcp || quic { "" } else { "/ws" };
    #[cfg(target_family = "unix")]
    let url = if unix {
        config
            .socket_path
            .clone()
            .unwrap_or_else(|| "/tmp/worterbuch.socket".into())
            .to_string_lossy()
            .to_string()
    } else {
        format_url(proto, host_addr, path)
    };
    #[cfg(not(target_family = "unix"))]
    let url = format_url(proto, host_addr, path);

    debug!("Got server url from config: {url}");

    let (disco_tx, disco_rx) = oneshot::channel();

    let wb = if tcp {
        #[cfg(not(feature = "tcp"))]
        panic!("tcp not supported, binary was compiled without the tcp feature flag");
        #[cfg(feature = "tcp")]
        connect_tcp(
            cancellation_token,
            host_addr.expect("no host address"),
            disco_tx,
            config,
        )
        .await?
    } else if unix {
        #[cfg(not(all(target_family = "unix", feature = "unix")))]
        panic!(
            "not supported, binary was compile without the unix feature flag or for non-unix operating systems"
        );
        #[cfg(all(target_family = "unix", feature = "unix"))]
        connect_unix(cancellation_token, url, disco_tx, config).await?
    } else if quic {
        #[cfg(not(feature = "quic"))]
        panic!("quic not supported, binary was compiled without the quic feature flag");
        #[cfg(feature = "quic")]
        connect_quic(
            cancellation_token,
            host_addr.expect("no host address"),
            disco_tx,
            config,
        )
        .await?
    } else {
        #[cfg(not(any(feature = "ws", feature = "wasm")))]
        panic!("websocket not supported, binary was compiled without the ws feature flag");
        #[cfg(any(feature = "ws", feature = "wasm"))]
        connect_ws(url, host_addr.expect("no host address"), disco_tx, config).await?
    };

    let disconnected = OnDisconnect { rx: disco_rx };

    Ok((wb, disconnected))
}

fn format_url(proto: &str, host_addr: Option<SocketAddr>, path: &str) -> String {
    format!(
        "{}://{}{}",
        proto,
        host_addr.expect("no host address"),
        path
    )
}

#[cfg(any(feature = "ws", feature = "wasm"))]
#[instrument(skip(config, on_disconnect), level = "info")]
async fn connect_ws(
    url: String,
    host: SocketAddr,
    on_disconnect: oneshot::Sender<()>,
    config: Config,
) -> Result<Worterbuch, ConnectionError> {
    debug!("Connecting to server {url} over websocket …");

    #[cfg(feature = "ws")]
    let mut websocket = {
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue};

        let auth_token = config.auth_token.clone();
        let mut request = url.into_client_request()?;

        if let Some(auth_token) = auth_token {
            let header_value = HeaderValue::from_str(&format!("Bearer {auth_token}"))?;
            request.headers_mut().insert("Authorization", header_value);
        }

        #[cfg(feature = "ws")]
        let (websocket, _) = connect_async_with_config(request, None, true).await?;

        websocket
    };

    #[cfg(feature = "wasm")]
    let mut websocket = connect_wasm(url).await?;

    debug!("Connected to server.");

    let Welcome { client_id, info } = match websocket.next().await {
        Some(Ok(msg)) => match msg.to_text() {
            Ok(data) => match json::from_str::<ServerMessage>(data) {
                Ok(ServerMessage::Welcome(welcome)) => {
                    debug!("Welcome message received: {welcome:?}");
                    welcome
                }
                Ok(msg) => {
                    return Err(ConnectionError::IoError(Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("server sent invalid welcome message: {msg:?}"),
                    ))));
                }
                Err(e) => {
                    return Err(ConnectionError::IoError(Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("error parsing welcome message '{data}': {e}"),
                    ))));
                }
            },
            Err(e) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid welcome message '{msg:?}': {e}"),
                ))));
            }
        },
        Some(Err(e)) => return Err(e.into()),
        None => {
            return Err(ConnectionError::IoError(Box::new(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "connection closed before welcome message",
            ))));
        }
    };

    let proto_version = if let Some(v) = info
        .supported_protocol_versions
        .iter()
        .find(|v| PROTOCOL_VERSION.is_compatible_with_server(v))
    {
        v
    } else {
        return Err(ConnectionError::WorterbuchError(Box::new(
            WorterbuchError::ProtocolNegotiationFailed(PROTOCOL_VERSION.major()),
        )));
    };

    debug!("Found compatible protocol version {proto_version}.");

    let proto_switch = ProtocolSwitchRequest {
        version: proto_version.major(),
    };
    let msg = json::to_string(&ClientMessage::ProtocolSwitchRequest(proto_switch))?;
    debug!("Sending protocol switch message: {msg}");
    websocket.send(Message::Text(msg.into())).await?;

    match websocket.next().await {
        Some(msg) => match msg? {
            Message::Text(msg) => match serde_json::from_str(&msg) {
                Ok(ServerMessage::Ack(_)) => {
                    debug!("Protocol switched to v{}.", proto_version.major());
                }
                Ok(ServerMessage::Err(e)) => {
                    error!("Protocol switch failed: {e}");
                    return Err(ConnectionError::WorterbuchError(Box::new(
                        WorterbuchError::ServerResponse(e),
                    )));
                }
                Ok(msg) => {
                    return Err(ConnectionError::IoError(Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("server sent invalid protocol switch response: {msg:?}"),
                    ))));
                }
                Err(e) => {
                    return Err(ConnectionError::IoError(Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("error receiving protocol switch response: {e}"),
                    ))));
                }
            },
            msg => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("received unexpected message from server: {msg:?}"),
                ))));
            }
        },
        None => {
            warn!("Server closed the connection");
            return Err(ConnectionError::IoError(Box::new(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "connection closed before welcome message",
            ))));
        }
    }

    if info.authorization_required {
        if let Some(auth_token) = config.auth_token.clone() {
            let handshake = AuthorizationRequest { auth_token };
            let msg = json::to_string(&ClientMessage::AuthorizationRequest(handshake))?;
            debug!("Sending authorization message: {msg}");
            websocket.send(Message::Text(msg.into())).await?;

            match websocket.next().await {
                Some(Err(e)) => Err(e.into()),
                Some(Ok(Message::Text(msg))) => match serde_json::from_str(&msg) {
                    Ok(ServerMessage::Authorized(_)) => {
                        debug!("Authorization accepted.");
                        connected(
                            ClientSocket::ws(WsClientSocket::new(websocket)),
                            on_disconnect,
                            config,
                            client_id,
                        )
                    }
                    Ok(ServerMessage::Err(e)) => {
                        error!("Authorization failed: {e}");
                        Err(ConnectionError::WorterbuchError(Box::new(
                            WorterbuchError::ServerResponse(e),
                        )))
                    }
                    Ok(msg) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("server sent invalid authentication response: {msg:?}"),
                    )))),
                    Err(e) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("error receiving authorization response: {e}"),
                    )))),
                },
                Some(Ok(msg)) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("received unexpected message from server: {msg:?}"),
                )))),
                None => Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "connection closed before welcome message",
                )))),
            }
        } else {
            Err(ConnectionError::AuthorizationError(
                "Server requires authorization but no auth token was provided.".to_owned(),
            ))
        }
    } else {
        connected(
            ClientSocket::ws(WsClientSocket::new(websocket)),
            on_disconnect,
            config,
            client_id,
        )
    }
}

#[cfg(feature = "tcp")]
// #[instrument(skip(cancellation_token, config, on_disconnect))]
async fn connect_tcp(
    cancellation_token: CancellationToken,
    host_addr: SocketAddr,
    on_disconnect: oneshot::Sender<()>,
    config: Config,
) -> ConnectionResult<Worterbuch> {
    let timeout = config.connection_timeout;
    debug!(
        "Connecting to server tcp://{host_addr} (timeout: {} ms) …",
        timeout.as_millis()
    );

    let tcp_config = TcpSocketConfig::from(&config);
    let (tcp_rx, mut tcp_tx, host_addr) =
        connect_to_tcp_server_socket(&host_addr, timeout, tcp_config).await?;
    let ct = cancellation_token.clone();
    let mut tcp_rx = receive_lines(
        move || ct.clone().cancelled_owned(),
        tcp_rx,
        config.channel_buffer_size,
    );

    debug!("Connected to tcp://{host_addr}.");

    let Welcome { client_id, info } = select! {
        line = tcp_rx.recv() => match line {
            None | Some(Ok(None)) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "connection closed before welcome message",
                ))))
            }
            Some(Ok(Some(line))) => {
                let msg = json::from_str::<ServerMessage>(&line);
                match msg {
                    Ok(ServerMessage::Welcome(welcome)) => {
                        debug!("Welcome message received: {welcome:?}");
                        welcome
                    }
                    Ok(msg) => {
                        return Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("server sent invalid welcome message: {msg:?}"),
                        ))))
                    }
                    Err(e) => {
                        return Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("error parsing welcome message '{line}': {e}"),
                        ))))
                    }
                }
            }
            Some(Err(e)) => return Err(ConnectionError::IoError(Box::new(e))),
        },
        _ = sleep(timeout) => {
            return Err(ConnectionError::Timeout("Timeout while waiting for welcome message.".to_owned()));
        },
    };

    let proto_version = if let Some(v) = info
        .supported_protocol_versions
        .iter()
        .find(|v| PROTOCOL_VERSION.is_compatible_with_server(v))
    {
        v
    } else {
        return Err(ConnectionError::WorterbuchError(Box::new(
            WorterbuchError::ProtocolNegotiationFailed(PROTOCOL_VERSION.major()),
        )));
    };

    debug!("Found compatible protocol version {proto_version}.");

    let proto_switch = ProtocolSwitchRequest {
        version: proto_version.major(),
    };
    let msg = ClientMessage::ProtocolSwitchRequest(proto_switch);
    debug!("Sending protocol switch message: {msg:#?}");
    write_line_and_flush(
        || cancellation_token.clone().cancelled_owned(),
        msg,
        &mut tcp_tx,
        config.send_timeout,
    )
    .await?;

    match tcp_rx.recv().await {
        None | Some(Ok(None)) => {
            return Err(ConnectionError::IoError(Box::new(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "connection closed before handshake",
            ))));
        }
        Some(Ok(Some(line))) => match serde_json::from_str(&line) {
            Ok(ServerMessage::Ack(_)) => {
                debug!("Protocol switched to v{}.", proto_version.major());
            }
            Ok(ServerMessage::Err(e)) => {
                error!("Protocol switch failed: {e}");
                return Err(ConnectionError::WorterbuchError(Box::new(
                    WorterbuchError::ServerResponse(e),
                )));
            }
            Ok(msg) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("server sent invalid protocol switch response: {msg:?}"),
                ))));
            }
            Err(e) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("error receiving protocol switch response: {e}"),
                ))));
            }
        },
        Some(Err(e)) => {
            warn!("Server closed the connection");
            return Err(ConnectionError::IoError(Box::new(e)));
        }
    }

    if info.authorization_required {
        if let Some(auth_token) = config.auth_token.clone() {
            let handshake = AuthorizationRequest { auth_token };
            let msg = ClientMessage::AuthorizationRequest(handshake);
            debug!("Sending authorization message: {msg:#?}");
            write_line_and_flush(
                || cancellation_token.clone().cancelled_owned(),
                msg,
                &mut tcp_tx,
                config.send_timeout,
            )
            .await?;

            match tcp_rx.recv().await {
                None | Some(Ok(None)) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "connection closed before handshake",
                )))),
                Some(Ok(Some(line))) => {
                    let msg = json::from_str::<ServerMessage>(&line);
                    match msg {
                        Ok(ServerMessage::Authorized(_)) => {
                            debug!("Authorization accepted.");
                            connected(
                                ClientSocket::tcp(
                                    TcpClientSocket::new(
                                        cancellation_token,
                                        tcp_tx,
                                        tcp_rx,
                                        config.send_timeout,
                                        config.channel_buffer_size,
                                    )
                                    .await,
                                ),
                                on_disconnect,
                                config,
                                client_id,
                            )
                        }
                        Ok(ServerMessage::Err(e)) => {
                            error!("Authorization failed: {e}");
                            Err(ConnectionError::WorterbuchError(Box::new(
                                WorterbuchError::ServerResponse(e),
                            )))
                        }
                        Ok(msg) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("server sent invalid authentication response: {msg:?}"),
                        )))),
                        Err(e) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("error receiving authorization response: {e}"),
                        )))),
                    }
                }
                Some(Err(e)) => Err(ConnectionError::IoError(Box::new(e))),
            }
        } else {
            Err(ConnectionError::AuthorizationError(
                "Server requires authorization but no auth token was provided.".to_owned(),
            ))
        }
    } else {
        connected(
            ClientSocket::tcp(
                TcpClientSocket::new(
                    cancellation_token,
                    tcp_tx,
                    tcp_rx,
                    config.send_timeout,
                    config.channel_buffer_size,
                )
                .await,
            ),
            on_disconnect,
            config,
            client_id,
        )
    }
}

#[cfg(all(target_family = "unix", feature = "unix"))]
#[instrument(skip(cancellation_token, config, on_disconnect), err(level = "debug"))]
async fn connect_unix(
    cancellation_token: CancellationToken,
    path: String,
    on_disconnect: oneshot::Sender<()>,
    config: Config,
) -> Result<Worterbuch, ConnectionError> {
    let timeout = config.connection_timeout;
    debug!(
        "Connecting to server socket {path} (timeout: {} ms) …",
        timeout.as_millis()
    );

    let stream = select! {
        conn = UnixStream::connect(&path) => conn,
        _ = sleep(timeout) => {
            return Err(ConnectionError::Timeout("Timeout while waiting for UNIX connection.".to_owned()));
        },
    }?;
    debug!("Connected to {path}.");
    let (unix_rx, unix_tx) = stream.into_split();
    let mut unix_tx = BufWriter::new(unix_tx);
    let mut unix_rx = BufReader::new(unix_rx).lines();

    debug!("Connected to server.");

    let Welcome { client_id, info } = select! {
        line = unix_rx.next_line() => match line {
            Ok(None) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "connection closed before welcome message",
                ))))
            }
            Ok(Some(line)) => {
                let msg = json::from_str::<ServerMessage>(&line);
                match msg {
                    Ok(ServerMessage::Welcome(welcome)) => {
                        debug!("Welcome message received: {welcome:?}");
                        welcome
                    }
                    Ok(msg) => {
                        return Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("server sent invalid welcome message: {msg:?}"),
                        ))))
                    }
                    Err(e) => {
                        return Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("error parsing welcome message '{line}': {e}"),
                        ))))
                    }
                }
            }
            Err(e) => return Err(ConnectionError::IoError(Box::new(e))),
        },
        _ = sleep(timeout) => {
            return Err(ConnectionError::Timeout("Timeout while waiting for welcome message.".to_owned()));
        },
    };

    let proto_version = if let Some(v) = info
        .supported_protocol_versions
        .iter()
        .find(|v| PROTOCOL_VERSION.is_compatible_with_server(v))
    {
        v
    } else {
        return Err(ConnectionError::WorterbuchError(Box::new(
            WorterbuchError::ProtocolNegotiationFailed(PROTOCOL_VERSION.major()),
        )));
    };

    debug!("Found compatible protocol version {proto_version}.");

    let proto_switch = ProtocolSwitchRequest {
        version: proto_version.major(),
    };
    let msg = ClientMessage::ProtocolSwitchRequest(proto_switch);
    debug!("Sending protocol switch message: {msg:#?}");
    write_line_and_flush(
        || cancellation_token.clone().cancelled_owned(),
        msg,
        &mut unix_tx,
        config.send_timeout,
    )
    .await?;

    match unix_rx.next_line().await {
        Ok(None) => {
            return Err(ConnectionError::IoError(Box::new(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "connection closed before handshake",
            ))));
        }
        Ok(Some(line)) => match serde_json::from_str(&line) {
            Ok(ServerMessage::Ack(_)) => {
                debug!("Protocol switched to v{}.", proto_version.major());
            }
            Ok(ServerMessage::Err(e)) => {
                error!("Protocol switch failed: {e}");
                return Err(ConnectionError::WorterbuchError(Box::new(
                    WorterbuchError::ServerResponse(e),
                )));
            }
            Ok(msg) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("server sent invalid protocol switch response: {msg:?}"),
                ))));
            }
            Err(e) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("error receiving protocol switch response: {e}"),
                ))));
            }
        },
        Err(e) => {
            warn!("Server closed the connection");
            return Err(ConnectionError::IoError(Box::new(e)));
        }
    }

    if info.authorization_required {
        if let Some(auth_token) = config.auth_token.clone() {
            let handshake = AuthorizationRequest { auth_token };
            let msg = ClientMessage::AuthorizationRequest(handshake);
            debug!("Sending authorization message: {msg:#?}");
            write_line_and_flush(
                || cancellation_token.clone().cancelled_owned(),
                msg,
                &mut unix_tx,
                config.send_timeout,
            )
            .await?;

            match unix_rx.next_line().await {
                Ok(None) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "connection closed before handshake",
                )))),
                Ok(Some(line)) => {
                    let msg = json::from_str::<ServerMessage>(&line);
                    match msg {
                        Ok(ServerMessage::Authorized(_)) => {
                            debug!("Authorization accepted.");
                            connected(
                                ClientSocket::unix(
                                    UnixClientSocket::new(
                                        cancellation_token,
                                        unix_tx,
                                        unix_rx,
                                        config.channel_buffer_size,
                                    )
                                    .await,
                                ),
                                on_disconnect,
                                config,
                                client_id,
                            )
                        }
                        Ok(ServerMessage::Err(e)) => {
                            error!("Authorization failed: {e}");
                            Err(ConnectionError::WorterbuchError(Box::new(
                                WorterbuchError::ServerResponse(e),
                            )))
                        }
                        Ok(msg) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("server sent invalid authentication response: {msg:?}"),
                        )))),
                        Err(e) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("error receiving authorization response: {e}"),
                        )))),
                    }
                }
                Err(e) => Err(ConnectionError::IoError(Box::new(e))),
            }
        } else {
            Err(ConnectionError::AuthorizationError(
                "Server requires authorization but no auth token was provided.".to_owned(),
            ))
        }
    } else {
        let client_socket = ClientSocket::unix(
            UnixClientSocket::new(
                cancellation_token,
                unix_tx,
                unix_rx,
                config.channel_buffer_size,
            )
            .await,
        );
        connected(client_socket, on_disconnect, config, client_id)
    }
}

#[cfg(feature = "quic")]
#[instrument(skip(cancellation_token, config, on_disconnect), err(level = "debug"))]
async fn connect_quic(
    cancellation_token: CancellationToken,
    host_addr: SocketAddr,
    on_disconnect: oneshot::Sender<()>,
    config: Config,
) -> Result<Worterbuch, ConnectionError> {
    let timeout = config.connection_timeout;
    debug!(
        "Connecting to server quic://{host_addr} (timeout: {} ms) …",
        timeout.as_millis()
    );

    let client_config = quic::build_client_config(&config)?;

    let local_addr: SocketAddr = if host_addr.is_ipv4() {
        (std::net::Ipv4Addr::UNSPECIFIED, 0).into()
    } else {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    };
    let endpoint = quinn::Endpoint::client(local_addr)?;
    let server_name = host_addr.ip().to_string();

    let connection = select! {
        conn = async {
            let connecting = endpoint
                .connect_with(client_config, host_addr, &server_name)
                .map_err(|e| ConnectionError::IoError(Box::new(io::Error::other(e))))?;
            connecting
                .await
                .map_err(|e| ConnectionError::IoError(Box::new(io::Error::other(e))))
        } => conn?,
        _ = sleep(timeout) => {
            return Err(ConnectionError::Timeout("Timeout while waiting for QUIC connection.".to_owned()));
        },
    };
    debug!("Connected to quic://{host_addr}.");

    // worterbuch speaks first over QUIC (it sends a Welcome message
    // unprompted), and QUIC requires whoever calls open_bi() to write to it
    // before the peer's accept_bi() can succeed - so it is the *server* that
    // opens the single bidirectional stream used for the connection, and the
    // client has to accept it here rather than opening it itself.
    let (quic_tx, quic_rx) = select! {
        streams = connection.accept_bi() => streams.map_err(|e| ConnectionError::IoError(Box::new(io::Error::other(e))))?,
        _ = sleep(timeout) => {
            return Err(ConnectionError::Timeout("Timeout while waiting for QUIC stream.".to_owned()));
        },
    };

    let mut quic_tx = BufWriter::new(quic_tx);
    let quic_rx = BufReader::new(quic_rx).lines();
    let ct = cancellation_token.clone();
    let mut quic_rx = receive_lines(
        move || ct.clone().cancelled_owned(),
        quic_rx,
        config.channel_buffer_size,
    );

    debug!("Connected to server.");

    let Welcome { client_id, info } = select! {
        line = quic_rx.recv() => match line {
            None | Some(Ok(None)) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "connection closed before welcome message",
                ))))
            }
            Some(Ok(Some(line))) => {
                let msg = json::from_str::<ServerMessage>(&line);
                match msg {
                    Ok(ServerMessage::Welcome(welcome)) => {
                        debug!("Welcome message received: {welcome:?}");
                        welcome
                    }
                    Ok(msg) => {
                        return Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("server sent invalid welcome message: {msg:?}"),
                        ))))
                    }
                    Err(e) => {
                        return Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("error parsing welcome message '{line}': {e}"),
                        ))))
                    }
                }
            }
            Some(Err(e)) => return Err(ConnectionError::IoError(Box::new(e))),
        },
        _ = sleep(timeout) => {
            return Err(ConnectionError::Timeout("Timeout while waiting for welcome message.".to_owned()));
        },
    };

    let proto_version = if let Some(v) = info
        .supported_protocol_versions
        .iter()
        .find(|v| PROTOCOL_VERSION.is_compatible_with_server(v))
    {
        v
    } else {
        return Err(ConnectionError::WorterbuchError(Box::new(
            WorterbuchError::ProtocolNegotiationFailed(PROTOCOL_VERSION.major()),
        )));
    };

    debug!("Found compatible protocol version {proto_version}.");

    let proto_switch = ProtocolSwitchRequest {
        version: proto_version.major(),
    };
    let msg = ClientMessage::ProtocolSwitchRequest(proto_switch);
    debug!("Sending protocol switch message: {msg:#?}");
    write_line_and_flush(
        || cancellation_token.clone().cancelled_owned(),
        msg,
        &mut quic_tx,
        config.send_timeout,
    )
    .await?;

    match quic_rx.recv().await {
        None | Some(Ok(None)) => {
            return Err(ConnectionError::IoError(Box::new(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "connection closed before handshake",
            ))));
        }
        Some(Ok(Some(line))) => match serde_json::from_str(&line) {
            Ok(ServerMessage::Ack(_)) => {
                debug!("Protocol switched to v{}.", proto_version.major());
            }
            Ok(ServerMessage::Err(e)) => {
                error!("Protocol switch failed: {e}");
                return Err(ConnectionError::WorterbuchError(Box::new(
                    WorterbuchError::ServerResponse(e),
                )));
            }
            Ok(msg) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("server sent invalid protocol switch response: {msg:?}"),
                ))));
            }
            Err(e) => {
                return Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("error receiving protocol switch response: {e}"),
                ))));
            }
        },
        Some(Err(e)) => {
            warn!("Server closed the connection");
            return Err(ConnectionError::IoError(Box::new(e)));
        }
    }

    if info.authorization_required {
        if let Some(auth_token) = config.auth_token.clone() {
            let handshake = AuthorizationRequest { auth_token };
            let msg = ClientMessage::AuthorizationRequest(handshake);
            debug!("Sending authorization message: {msg:#?}");
            write_line_and_flush(
                || cancellation_token.clone().cancelled_owned(),
                msg,
                &mut quic_tx,
                config.send_timeout,
            )
            .await?;

            match quic_rx.recv().await {
                None | Some(Ok(None)) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "connection closed before handshake",
                )))),
                Some(Ok(Some(line))) => {
                    let msg = json::from_str::<ServerMessage>(&line);
                    match msg {
                        Ok(ServerMessage::Authorized(_)) => {
                            debug!("Authorization accepted.");
                            connected(
                                ClientSocket::quic(
                                    QuicClientSocket::new(
                                        cancellation_token,
                                        connection,
                                        quic_tx,
                                        quic_rx,
                                        config.send_timeout,
                                        config.channel_buffer_size,
                                    )
                                    .await,
                                ),
                                on_disconnect,
                                config,
                                client_id,
                            )
                        }
                        Ok(ServerMessage::Err(e)) => {
                            error!("Authorization failed: {e}");
                            Err(ConnectionError::WorterbuchError(Box::new(
                                WorterbuchError::ServerResponse(e),
                            )))
                        }
                        Ok(msg) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("server sent invalid authentication response: {msg:?}"),
                        )))),
                        Err(e) => Err(ConnectionError::IoError(Box::new(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("error receiving authorization response: {e}"),
                        )))),
                    }
                }
                Some(Err(e)) => Err(ConnectionError::IoError(Box::new(e))),
            }
        } else {
            Err(ConnectionError::AuthorizationError(
                "Server requires authorization but no auth token was provided.".to_owned(),
            ))
        }
    } else {
        connected(
            ClientSocket::quic(
                QuicClientSocket::new(
                    cancellation_token,
                    connection,
                    quic_tx,
                    quic_rx,
                    config.send_timeout,
                    config.channel_buffer_size,
                )
                .await,
            ),
            on_disconnect,
            config,
            client_id,
        )
    }
}

#[instrument(skip(client_socket, on_disconnect, config))]
fn connected(
    client_socket: ClientSocket,
    on_disconnect: oneshot::Sender<()>,
    config: Config,
    client_id: ClientId,
) -> Result<Worterbuch, ConnectionError> {
    let cancellation_token = CancellationToken::new();
    let (cmd_tx, cmd_rx) = mpsc::channel(1);

    let ct = cancellation_token.clone();
    spawn(async move {
        if let Err(e) = run(cmd_rx, client_socket, ct, config).await {
            error!("Connection closed with error: {e}");
        } else {
            debug!("Connection closed.");
        }
        let _ = on_disconnect.send(());
    });

    Ok(Worterbuch(Arc::new(WorterbuchConnection::new(
        cmd_tx,
        cancellation_token,
        client_id,
    ))))
}

#[instrument(skip(cmd_rx, client_socket, cancellation_token, config), err)]
async fn run(
    mut cmd_rx: mpsc::Receiver<Command>,
    mut client_socket: ClientSocket,
    mut cancellation_token: CancellationToken,
    config: Config,
) -> ConnectionResult<()> {
    let mut callbacks = Callbacks::default();
    let mut transaction_ids = TransactionIds::default();

    loop {
        trace!("loop: wait for command / ws message / shutdown request");
        select! {
            _ = cancellation_token.cancelled() => {
                debug!("Shutdown request received.");
                break;
            },
            ws_msg = client_socket.receive_msg() => {
                match process_incoming_server_message(ws_msg, &mut callbacks).await {
                    ControlFlow::Continue(msg) => {
                        trace!("websocket message processing done");
                        // All local clients share one client ID, so their subscription IDs are not
                        // unique and unsubscribing could end the subscription of another one.
                        if let Some(msg) = msg
                            && !client_socket.is_local()
                            && let Err(e) = client_socket.send_msg(msg, config.use_backpressure).await {
                                error!("Error sending message to server: {e}");
                                break;
                            }
                    },
                    ControlFlow::Break(_) => break,
                }
            },
            cmd = cmd_rx.recv() => {
                match process_incoming_command(cmd, &mut callbacks, &mut transaction_ids).await {
                    Ok(ControlFlow::Continue(msg)) => if let Some(msg) = msg
                        && let Err(e) = client_socket.send_msg(msg, config.use_backpressure).await {
                                error!("Error sending message to server: {e}");
                                break;
                            },
                    Ok(ControlFlow::Break(_)) => break,
                    Err(e) => {
                        error!("Error processing command: {e}");
                        break;
                    },
                }
            }
        }
    }

    // Nobody is going to answer pending or queued requests anymore. Drop them before closing the socket,
    // so that their callers get an error right away, no matter how long closing takes.
    drop(callbacks);
    drop(cmd_rx);

    client_socket.close().await?;

    Ok(())
}

#[instrument(skip(callbacks, transaction_ids), level = "trace", err)]
async fn process_incoming_command(
    cmd: Option<Command>,
    callbacks: &mut Callbacks,
    transaction_ids: &mut TransactionIds,
) -> ConnectionResult<ControlFlow<(), Option<ClientMessage>>> {
    if let Some(command) = cmd {
        debug!("Processing command: {command:?}");
        let transaction_id = transaction_ids.next();
        let cm = match command {
            Command::Set(key, value, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                Some(ClientMessage::Set(Set {
                    transaction_id,
                    key,
                    value,
                }))
            }
            Command::SetAsync(key, value, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Set(Set {
                    transaction_id,
                    key,
                    value,
                }))
            }
            Command::CSet(key, value, version, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                Some(ClientMessage::CSet(CSet {
                    transaction_id,
                    key,
                    value,
                    version,
                }))
            }
            Command::CSetAsync(key, value, version, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::CSet(CSet {
                    transaction_id,
                    key,
                    value,
                    version,
                }))
            }
            Command::SPubInit(key, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                Some(ClientMessage::SPubInit(SPubInit {
                    transaction_id,
                    key,
                }))
            }
            Command::SPubInitAsync(key, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::SPubInit(SPubInit {
                    transaction_id,
                    key,
                }))
            }
            Command::SPub(transaction_id, value, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                Some(ClientMessage::SPub(SPub {
                    transaction_id,
                    value,
                }))
            }
            Command::SPubAsync(transaction_id, value, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::SPub(SPub {
                    transaction_id,
                    value,
                }))
            }
            Command::Publish(key, value, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                Some(ClientMessage::Publish(Publish {
                    transaction_id,
                    key,
                    value,
                }))
            }
            Command::PublishAsync(key, value, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Publish(Publish {
                    transaction_id,
                    key,
                    value,
                }))
            }
            Command::Get(key, callback) => {
                callbacks.state.insert(transaction_id, callback);
                Some(ClientMessage::Get(Get {
                    transaction_id,
                    key,
                }))
            }
            Command::GetAsync(key, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Get(Get {
                    transaction_id,
                    key,
                }))
            }
            Command::CGet(key, callback) => {
                callbacks.cstate.insert(transaction_id, callback);
                Some(ClientMessage::CGet(Get {
                    transaction_id,
                    key,
                }))
            }
            Command::CGetAsync(key, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::CGet(Get {
                    transaction_id,
                    key,
                }))
            }
            Command::PGet(request_pattern, callback) => {
                callbacks.pstate.insert(transaction_id, callback);
                Some(ClientMessage::PGet(PGet {
                    transaction_id,
                    request_pattern,
                }))
            }
            Command::PGetAsync(request_pattern, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::PGet(PGet {
                    transaction_id,
                    request_pattern,
                }))
            }
            Command::Delete(key, callback) => {
                callbacks.state.insert(transaction_id, callback);
                Some(ClientMessage::Delete(Delete {
                    transaction_id,
                    key,
                }))
            }
            Command::DeleteAsync(key, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Delete(Delete {
                    transaction_id,
                    key,
                }))
            }
            Command::PDelete(request_pattern, quiet, callback) => {
                callbacks.pstate.insert(transaction_id, callback);
                Some(ClientMessage::PDelete(PDelete {
                    transaction_id,
                    request_pattern,
                    quiet: Some(quiet),
                }))
            }
            Command::PDeleteAsync(request_pattern, quiet, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::PDelete(PDelete {
                    transaction_id,
                    request_pattern,
                    quiet: Some(quiet),
                }))
            }
            Command::Ls(parent, callback) => {
                callbacks.lsstate.insert(transaction_id, callback);
                Some(ClientMessage::Ls(Ls {
                    transaction_id,
                    parent,
                }))
            }
            Command::LsAsync(parent, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Ls(Ls {
                    transaction_id,
                    parent,
                }))
            }
            Command::PLs(parent_pattern, callback) => {
                callbacks.lsstate.insert(transaction_id, callback);
                Some(ClientMessage::PLs(PLs {
                    transaction_id,
                    parent_pattern,
                }))
            }
            Command::PLsAsync(parent_pattern, callback) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::PLs(PLs {
                    transaction_id,
                    parent_pattern,
                }))
            }
            Command::Subscribe(
                key,
                unique,
                tid_callback,
                value_callback,
                live_only,
                send_traces,
            ) => {
                callbacks.sub.insert(transaction_id, value_callback);
                callbacks.ack.insert(transaction_id, tid_callback);
                Some(ClientMessage::Subscribe(Subscribe {
                    transaction_id,
                    key,
                    unique: Some(unique),
                    live_only: Some(live_only),
                    send_traces: Some(send_traces),
                }))
            }
            Command::SubscribeAsync(key, unique, callback, live_only, send_traces) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Subscribe(Subscribe {
                    transaction_id,
                    key,
                    unique: Some(unique),
                    live_only: Some(live_only),
                    send_traces: Some(send_traces),
                }))
            }
            Command::PSubscribe(
                request_pattern,
                unique,
                tid_callback,
                event_callback,
                aggregate_events,
                live_only,
                send_traces,
            ) => {
                callbacks.psub.insert(transaction_id, event_callback);
                callbacks.ack.insert(transaction_id, tid_callback);
                Some(ClientMessage::PSubscribe(PSubscribe {
                    transaction_id,
                    request_pattern,
                    unique: Some(unique),
                    aggregate_events,
                    live_only: Some(live_only),
                    send_traces: Some(send_traces),
                }))
            }
            Command::PSubscribeAsync(
                request_pattern,
                unique,
                callback,
                aggregate_events,
                live_only,
                send_traces,
            ) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::PSubscribe(PSubscribe {
                    transaction_id,
                    request_pattern,
                    unique: Some(unique),
                    aggregate_events,
                    live_only: Some(live_only),
                    send_traces: Some(send_traces),
                }))
            }
            Command::Unsubscribe(transaction_id, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                callbacks.sub.remove(&transaction_id);
                callbacks.psub.remove(&transaction_id);
                Some(ClientMessage::Unsubscribe(Unsubscribe { transaction_id }))
            }
            Command::UnsubscribeAsync(transaction_id, callback) => {
                callbacks.sub.remove(&transaction_id);
                callbacks.psub.remove(&transaction_id);
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Unsubscribe(Unsubscribe { transaction_id }))
            }
            Command::SubscribeLs(parent, tid_callback, send_traces, children_callback) => {
                callbacks.subls.insert(transaction_id, children_callback);
                callbacks.ack.insert(transaction_id, tid_callback);
                Some(ClientMessage::SubscribeLs(SubscribeLs {
                    transaction_id,
                    parent,
                    send_traces: Some(send_traces),
                }))
            }
            Command::SubscribeLsAsync(parent, callback, send_traces) => {
                let _ = callback.send(transaction_id);
                Some(ClientMessage::SubscribeLs(SubscribeLs {
                    transaction_id,
                    parent,
                    send_traces: Some(send_traces),
                }))
            }
            Command::UnsubscribeLs(transaction_id, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                callbacks.subls.remove(&transaction_id);
                Some(ClientMessage::UnsubscribeLs(UnsubscribeLs {
                    transaction_id,
                }))
            }
            Command::UnsubscribeLsAsync(transaction_id, callback) => {
                callbacks.subls.remove(&transaction_id);
                let _ = callback.send(transaction_id);
                Some(ClientMessage::Unsubscribe(Unsubscribe { transaction_id }))
            }
            Command::Lock(key, callback, lost_callback) => {
                callbacks.ack.insert(transaction_id, callback);
                callbacks.lock_lost.insert(transaction_id, lost_callback);
                Some(ClientMessage::Lock(Lock {
                    transaction_id,
                    key,
                }))
            }
            Command::LockAsync(key, callback, lost_callback) => {
                let _ = callback.send(transaction_id);
                callbacks.lock_lost.insert(transaction_id, lost_callback);
                Some(ClientMessage::Lock(Lock {
                    transaction_id,
                    key,
                }))
            }
            Command::AcquireLock(key, callback, lost_callback) => {
                callbacks.ack.insert(transaction_id, callback);
                callbacks.lock_lost.insert(transaction_id, lost_callback);
                Some(ClientMessage::AcquireLock(Lock {
                    transaction_id,
                    key,
                }))
            }
            Command::ReleaseLock(key, callback) => {
                callbacks.ack.insert(transaction_id, callback);
                callbacks.lock_lost.remove(&transaction_id);
                Some(ClientMessage::ReleaseLock(Lock {
                    transaction_id,
                    key,
                }))
            }
            Command::ReleaseLockAsync(key, callback) => {
                let _ = callback.send(transaction_id);
                callbacks.lock_lost.remove(&transaction_id);
                Some(ClientMessage::ReleaseLock(Lock {
                    transaction_id,
                    key,
                }))
            }
            Command::AllMessages(tx) => {
                callbacks.generic.push(tx);
                None
            }
        };
        Ok(ControlFlow::Continue(cm))
    } else {
        debug!("No more commands");
        Ok(ControlFlow::Break(()))
    }
}

/// Returns the message to send to the server in response, if any.
#[instrument(skip(callbacks), level = "trace")]
async fn process_incoming_server_message(
    msg: ConnectionResult<Option<ServerMessage>>,
    callbacks: &mut Callbacks,
) -> ControlFlow<(), Option<ClientMessage>> {
    match msg {
        Ok(Some(msg)) => {
            deliver_generic(&msg, callbacks);
            let mut response = None;
            match msg {
                ServerMessage::State(state) => response = deliver_state(state, callbacks).await,
                ServerMessage::CState(state) => deliver_cstate(state, callbacks).await,
                ServerMessage::PState(pstate) => response = deliver_pstate(pstate, callbacks).await,
                ServerMessage::LsState(ls) => response = deliver_ls(ls, callbacks).await,
                ServerMessage::Err(err) => deliver_err(err, callbacks).await,
                ServerMessage::Ack(ack) => deliver_ack(ack, callbacks).await,
                ServerMessage::LockLost(lock_lost) => deliver_lock_lost(lock_lost, callbacks).await,
                ServerMessage::Welcome(_) | ServerMessage::Authorized(_) => (),
            }
            ControlFlow::Continue(response)
        }
        Ok(None) => {
            warn!("Connection closed.");
            ControlFlow::Break(())
        }
        Err(e) => {
            error!("Error receiving message: {e}");
            ControlFlow::Break(())
        }
    }
}

#[instrument(skip(callbacks), level = "trace", ret)]
fn deliver_generic(msg: &ServerMessage, callbacks: &mut Callbacks) {
    callbacks.generic.retain(|tx| match tx.send(msg.clone()) {
        Ok(_) => true,
        Err(e) => {
            error!("Removing callback due to failure to deliver message to receiver: {e}");
            false
        }
    });
}

/// If the receiver of a subscription was dropped, the subscription is removed and the message that
/// unsubscribes it from the server is returned. The same goes for [`deliver_pstate`] and [`deliver_ls`].
#[instrument(skip(callbacks), level = "trace")]
async fn deliver_state(state: State, callbacks: &mut Callbacks) -> Option<ClientMessage> {
    if let Some(cb) = callbacks.state.remove(&state.transaction_id) {
        let _ = cb.send(Ok(state.clone()));
    }

    if let Some(cb) = callbacks.sub.get(&state.transaction_id) {
        let value = match state.event {
            StateEvent::Value(v) => Some(v),
            StateEvent::Deleted(_) => None,
        };
        if cb.send(value).is_err() {
            let transaction_id = state.transaction_id;
            debug!("Receiver of subscription {transaction_id} was dropped, unsubscribing.");
            callbacks.sub.remove(&transaction_id);
            return Some(ClientMessage::Unsubscribe(Unsubscribe { transaction_id }));
        }
    }
    None
}

#[instrument(skip(callbacks), level = "trace")]
async fn deliver_cstate(state: CState, callbacks: &mut Callbacks) {
    if let Some(cb) = callbacks.cstate.remove(&state.transaction_id) {
        let _ = cb.send(Ok(state));
    }
}

#[instrument(skip(callbacks), level = "trace")]
async fn deliver_pstate(pstate: PState, callbacks: &mut Callbacks) -> Option<ClientMessage> {
    if let Some(cb) = callbacks.pstate.remove(&pstate.transaction_id) {
        let _ = cb.send(Ok(pstate.clone()));
    }

    if let Some(cb) = callbacks.psub.get(&pstate.transaction_id)
        && cb.send(pstate.event).is_err()
    {
        let transaction_id = pstate.transaction_id;
        debug!("Receiver of subscription {transaction_id} was dropped, unsubscribing.");
        callbacks.psub.remove(&transaction_id);
        return Some(ClientMessage::Unsubscribe(Unsubscribe { transaction_id }));
    }
    None
}

#[instrument(skip(callbacks), level = "trace")]
async fn deliver_ls(ls: LsState, callbacks: &mut Callbacks) -> Option<ClientMessage> {
    if let Some(cb) = callbacks.lsstate.remove(&ls.transaction_id) {
        let _ = cb.send(Ok(ls.clone()));
    }

    if let Some(cb) = callbacks.subls.get(&ls.transaction_id)
        && cb.send(ls.children).is_err()
    {
        let transaction_id = ls.transaction_id;
        debug!("Receiver of ls subscription {transaction_id} was dropped, unsubscribing.");
        callbacks.subls.remove(&transaction_id);
        return Some(ClientMessage::UnsubscribeLs(UnsubscribeLs {
            transaction_id,
        }));
    }

    None
}

#[instrument(skip(callbacks), level = "trace", ret)]
async fn deliver_ack(ack: Ack, callbacks: &mut Callbacks) {
    if let Some(cb) = callbacks.ack.remove(&ack.transaction_id) {
        let _ = cb.send(Ok(ack));
    }
}

#[instrument(skip(callbacks), level = "trace", ret)]
async fn deliver_lock_lost(lock_lost: LockLost, callbacks: &mut Callbacks) {
    if let Some(cb) = callbacks.lock_lost.remove(&lock_lost.transaction_id) {
        let _ = cb.send(lock_lost);
    }
}

#[instrument(skip(callbacks), level = "trace", ret)]
async fn deliver_err(err: Err, callbacks: &mut Callbacks) {
    if let Some(cb) = callbacks.ack.remove(&err.transaction_id) {
        let _ = cb.send(Err(err.clone()));
    }
    if let Some(cb) = callbacks.state.remove(&err.transaction_id) {
        let _ = cb.send(Err(err.clone()));
    }
    if let Some(cb) = callbacks.cstate.remove(&err.transaction_id) {
        let _ = cb.send(Err(err.clone()));
    }
    if let Some(cb) = callbacks.pstate.remove(&err.transaction_id) {
        let _ = cb.send(Err(err.clone()));
    }
    if let Some(cb) = callbacks.lsstate.remove(&err.transaction_id) {
        let _ = cb.send(Err(err.clone()));
    }
    callbacks.lock_lost.remove(&err.transaction_id);
}

#[instrument(level = "trace", err)]
fn deserialize_key_value_pairs<T: DeserializeOwned + Debug>(
    kvps: KeyValuePairs,
) -> Result<TypedKeyValuePairs<T>, ConnectionError> {
    let mut typed = TypedKeyValuePairs::new();
    for kvp in kvps {
        typed.push(kvp.try_into()?);
    }
    Ok(typed)
}

#[instrument(level = "trace", err)]
fn deserialize_pstate_event<T: DeserializeOwned + Debug>(
    pstate: PStateEvent,
) -> Result<TypedPStateEvent<T>, SubscriptionError> {
    Ok(pstate.try_into()?)
}
