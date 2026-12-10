/*
 *  Cluster sync protocol definitions for leader messages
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

use crate::store::{Graft, PersistedStore, StoreNode};
use hashbrown::HashMap;
use serde::{Deserialize, Serialize};
use worterbuch_common::{
    ClientId, ValueEntry, WorterbuchVersion, is_grave_goods_topic, is_last_will_topic,
    protocol::v1::{
        CasVersion, GraveGoods, Key, LastWill, Method, RequestPattern, SYSTEM_TOPIC_CLIENTS_PREFIX,
        SYSTEM_TOPIC_LOCKS_PREFIX, SYSTEM_TOPIC_ROOT_PREFIX, ServerMessage, Trace, Value,
    },
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LeaderMessage {
    Welcome(LeaderWelcome),
    /// Starts the initial sync. Followed by any number of [`LeaderMessage::InitChunk`]s and a
    /// final [`LeaderMessage::InitEnd`].
    InitStart(InitStart),
    InitChunk(Vec<Graft<ValueEntry>>),
    InitEnd,
    Mut(ClusterStateChange),
    ClientResponse(ClientId, ServerMessage),
    EjectClient(ClientId),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitStart {
    #[serde(skip_serializing_if = "HashMap::is_empty", default)]
    pub grave_goods: HashMap<ClientId, GraveGoods>,
    #[serde(skip_serializing_if = "HashMap::is_empty", default)]
    pub last_wills: HashMap<ClientId, LastWill>,
}

impl StateSync {
    /// Splits the state into the messages of the initial sync protocol. Each chunk contains at
    /// most `chunk_size` values.
    pub fn into_messages(self, chunk_size: usize) -> Vec<LeaderMessage> {
        let (start, store) = self.split();
        let mut messages = vec![LeaderMessage::InitStart(start)];
        store.chunk_into(chunk_size, |chunk| {
            messages.push(LeaderMessage::InitChunk(chunk));
            true
        });
        messages.push(LeaderMessage::InitEnd);
        messages
    }

    /// Splits the state into the payload of the [`LeaderMessage::InitStart`] message and the
    /// store, which is sent in chunks.
    pub fn split(self) -> (InitStart, StoreNode) {
        (
            InitStart {
                grave_goods: self.grave_goods,
                last_wills: self.last_wills,
            },
            self.store,
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaderWelcome {
    pub version: WorterbuchVersion,
    pub authentication_required: bool,
}

/// The complete state transferred from the leader to a follower/proxy during the initial sync. It
/// is never sent as a single message, see [`StateSync::into_messages`] and
/// [`crate::cluster::sync::IncrementalSync`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateSync {
    pub store: StoreNode,
    #[serde(skip_serializing_if = "HashMap::is_empty", default)]
    pub grave_goods: HashMap<ClientId, GraveGoods>,
    #[serde(skip_serializing_if = "HashMap::is_empty", default)]
    pub last_wills: HashMap<ClientId, LastWill>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterStateChange {
    pub command: ClientWriteCommand,
    pub client_id: ClientId,
    pub trace: Trace,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ClientWriteCommand {
    Set(Key, Value),
    CSet(Key, Value, CasVersion),
    Publish(Key, Value),
    Delete(Key),
    PDelete(RequestPattern),
    Import(PersistedStore),
}

impl ClientWriteCommand {
    pub fn is_grave_goods_or_last_will(&self) -> bool {
        match self {
            ClientWriteCommand::Set(key, _) | ClientWriteCommand::CSet(key, _, _) => {
                is_grave_goods_topic(key) || is_last_will_topic(key)
            }
            _ => false,
        }
    }

    pub fn is_system_key(&self) -> bool {
        match self.key() {
            Some(key) => key.starts_with(SYSTEM_TOPIC_ROOT_PREFIX),
            None => false,
        }
    }

    pub fn is_clients_key(&self) -> bool {
        match self.key() {
            Some(key) => key.starts_with(SYSTEM_TOPIC_CLIENTS_PREFIX),
            None => false,
        }
    }

    pub fn is_locks_key(&self) -> bool {
        match self.key() {
            Some(key) => key.starts_with(SYSTEM_TOPIC_LOCKS_PREFIX),
            None => false,
        }
    }

    fn key(&self) -> Option<&Key> {
        match self {
            ClientWriteCommand::Set(key, _) => Some(key),
            ClientWriteCommand::CSet(key, _, _) => Some(key),
            ClientWriteCommand::Publish(key, _) => Some(key),
            ClientWriteCommand::Delete(key) => Some(key),
            ClientWriteCommand::PDelete(pattern) => Some(pattern),
            ClientWriteCommand::Import(_) => None,
        }
    }
}

impl From<&ClientWriteCommand> for Method {
    fn from(command: &ClientWriteCommand) -> Self {
        match command {
            ClientWriteCommand::Set(_, _) => Method::Set,
            ClientWriteCommand::CSet(_, _, _) => Method::CSet,
            ClientWriteCommand::Publish(_, _) => Method::Publish,
            ClientWriteCommand::Delete(_) => Method::Delete,
            ClientWriteCommand::PDelete(_) => Method::PDelete,
            ClientWriteCommand::Import(_) => Method::Import,
        }
    }
}
