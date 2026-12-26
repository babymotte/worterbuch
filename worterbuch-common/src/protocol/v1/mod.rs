/*
 *  Worterbuch client protocol v1 module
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

mod client;
mod server;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fmt;

pub use client::*;
pub use server::*;

use crate::{ClientId, Protocol};

pub const SYSTEM_TOPIC_ROOT: &str = "$SYS";
pub const SYSTEM_TOPIC_ROOT_PREFIX: &str = "$SYS/";
pub const SYSTEM_TOPIC_CONFIG: &str = "config";
pub const SYSTEM_TOPIC_NAME: &str = "name";
pub const SYSTEM_TOPIC_CLIENTS: &str = "clients";
pub const SYSTEM_TOPIC_CLIENTS_PREFIX: &str = "$SYS/clients";
pub const SYSTEM_TOPIC_VERSION: &str = "version";
pub const SYSTEM_TOPIC_LICENSE: &str = "license";
pub const SYSTEM_TOPIC_SOURCES: &str = "source-code";
pub const SYSTEM_TOPIC_SUBSCRIPTIONS: &str = "subscriptions";
pub const SYSTEM_TOPIC_LOCKS: &str = "locks";
pub const SYSTEM_TOPIC_LOCKS_PREFIX: &str = "$SYS/locks";
pub const SYSTEM_TOPIC_CLIENTS_PROTOCOL: &str = "protocol";
pub const SYSTEM_TOPIC_CLIENTS_PROTOCOL_VERSION: &str = "protocolVersion";
pub const SYSTEM_TOPIC_CLIENTS_ADDRESS: &str = "address";
pub const SYSTEM_TOPIC_CLIENTS_TIMESTAMP: &str = "connectedSince";
pub const SYSTEM_TOPIC_LAST_WILL: &str = "lastWill";
pub const SYSTEM_TOPIC_GRAVE_GOODS: &str = "graveGoods";
pub const SYSTEM_TOPIC_CLIENT_NAME: &str = "clientName";
pub const SYSTEM_TOPIC_SUPPORTED_PROTOCOL_VERSION: &str = "protocolVersion";
pub const SYSTEM_TOPIC_MODE: &str = "mode";
pub const SYSTEM_TOPIC_UPTIME: &str = "uptime";
pub const SYSTEM_TOPIC_STORE: &str = "store";
pub const SYSTEM_TOPIC_VALUES: &str = "values";
pub const SYSTEM_TOPIC_COUNT: &str = "count";
pub const SYSTEM_TOPIC_JEMALLOC: &str = "jemalloc";
pub const SYSTEM_TOPIC_RAW: &str = "raw";
pub const SYSTEM_TOPIC_FORMATTED: &str = "formatted";
pub const SYSTEM_TOPIC_CLUSTER: &str = "cluster";
pub const SYSTEM_TOPIC_LEADER: &str = "leader";

pub type TransactionId = u64;
pub type RequestPattern = String;
pub type RequestPatterns = Vec<RequestPattern>;
pub type Key = String;
pub type Value = serde_json::Value;
pub type KeyValuePairs = Vec<KeyValuePair>;
pub type ProtocolVersionSegment = u32;
pub type ProtocolMajorVersion = ProtocolVersionSegment;
pub type ProtocolVersions = Vec<ProtocolVersion>;
pub type UniqueFlag = bool;
pub type LiveOnlyFlag = bool;
pub type SendTracesFlag = bool;
pub type QuietFlag = bool;
pub type AggregationDuration = u64;
pub type AuthToken = String;
pub type AuthTokenKey = String;
pub type CasVersion = u64;
pub type MetaData = String;
pub type Version = String;
pub type LastWill = KeyValuePairs;
pub type GraveGoods = RequestPatterns;
pub type BorrowedLastWill = dyn AsRef<[KeyValuePair]>;
pub type BorrowedGraveGoods = dyn AsRef<[RequestPattern]>;
pub type ForceSet = bool;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KeyValuePair {
    pub key: Key,
    pub value: Value,
}

impl fmt::Display for KeyValuePair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.key, self.value)
    }
}

impl From<KeyValuePair> for Option<Value> {
    fn from(kvp: KeyValuePair) -> Self {
        Some(kvp.value)
    }
}

impl From<KeyValuePair> for Value {
    fn from(kvp: KeyValuePair) -> Self {
        kvp.value
    }
}

impl<S: Serialize> From<(String, S)> for KeyValuePair {
    fn from((key, value): (String, S)) -> Self {
        let value = json!(value);
        KeyValuePair { key, value }
    }
}

impl<S: Serialize> From<(&str, S)> for KeyValuePair {
    fn from((key, value): (&str, S)) -> Self {
        let value = json!(value);
        KeyValuePair {
            key: key.to_owned(),
            value,
        }
    }
}

impl TryFrom<&str> for KeyValuePair {
    type Error = &'static str;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        let mut parts = s.splitn(2, '=');
        let key = parts.next().ok_or("Missing key")?;
        let value = parts.next().ok_or("Missing value")?;
        Ok(KeyValuePair {
            key: key.to_owned(),
            value: json!(value),
        })
    }
}

impl core::str::FromStr for KeyValuePair {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut parts = s.splitn(2, '=');
        let key = parts.next().ok_or("Missing key")?;
        let value = parts.next().ok_or("Missing value")?;
        Ok(KeyValuePair {
            key: key.to_owned(),
            value: json!(value),
        })
    }
}

impl KeyValuePair {
    pub fn new(key: String, value: Value) -> Self {
        KeyValuePair { key, value }
    }

    pub fn of<S: Serialize>(key: impl Into<String>, value: S) -> Self {
        KeyValuePair::new(key.into(), json!(value))
    }
}

#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash, JsonSchema,
)]
pub struct ProtocolVersion(pub ProtocolVersionSegment, pub ProtocolVersionSegment);

impl ProtocolVersion {
    #[deprecated(note = "Use the tuple struct constructor ProtocolVersion(major, minor) instead")]
    pub const fn new(major: ProtocolVersionSegment, minor: ProtocolVersionSegment) -> Self {
        Self(major, minor)
    }

    pub const fn major(&self) -> ProtocolVersionSegment {
        self.0
    }

    pub const fn minor(&self) -> ProtocolVersionSegment {
        self.1
    }

    pub fn is_compatible_with_server(&self, server_version: &ProtocolVersion) -> bool {
        self.major() == server_version.major() && self.minor() <= server_version.minor()
    }

    pub fn is_compatible_with_client_version(&self, client_version: &ProtocolVersion) -> bool {
        self.major() == client_version.major() && self.minor() >= client_version.minor()
    }
}

impl fmt::Display for ProtocolVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.0, self.1)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TraceData {
    pub transaction_id: TransactionId,
    pub client_info: ClientInfo,
}

impl TraceData {
    pub fn new(transaction_id: TransactionId, client_info: ClientInfo) -> Self {
        TraceData {
            transaction_id,
            client_info,
        }
    }

    pub fn client_id(&self) -> ClientId {
        self.client_info.client_id
    }

    pub fn protocol(&self) -> Protocol {
        self.client_info.protocol.clone()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClientInfo {
    pub client_id: ClientId,
    pub protocol: Protocol,
    /// The client's name (see `$SYS/clients/<client_id>/clientName`). Only set where it needs to be
    /// transferred explicitly, e.g. when a proxy re-registers its clients with a new leader.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub client_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum Trace {
    #[serde(rename_all = "camelCase")]
    ClientRequest {
        client_info: ClientInfo,
        transaction_id: TransactionId,
        method: Method,
    },
    #[serde(rename_all = "camelCase")]
    ProtocolSwitch {
        client_info: ClientInfo,
        protocol_version: ProtocolMajorVersion,
    },
    #[serde(rename_all = "camelCase")]
    InternalAction(InternalAction),
}

impl Trace {
    pub fn client_request(method: Method, trace_data: &TraceData) -> Self {
        Trace::ClientRequest {
            transaction_id: trace_data.transaction_id,
            client_info: trace_data.client_info.clone(),
            method,
        }
    }

    pub fn client_id(&self) -> Option<ClientId> {
        match self {
            Trace::ClientRequest { client_info, .. } => Some(client_info.client_id),
            Trace::ProtocolSwitch { client_info, .. } => Some(client_info.client_id),
            Trace::InternalAction(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum Method {
    Set,
    CSet,
    Publish,
    Delete,
    PDelete,
    Import,
    Subscribe,
    PSubscribe,
    LsSubscribe,
    Unsubscribe,
    Lock,
    AcquireLock,
    ReleaseLock,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum InternalAction {
    #[serde(rename_all = "camelCase")]
    ClientConnected(ClientInfo),
    #[serde(rename_all = "camelCase")]
    ClientDisconnected(ClientInfo),
    #[serde(rename_all = "camelCase")]
    SubscriptionsChanged {
        cause: Box<Trace>,
    },
    #[serde(rename_all = "camelCase")]
    LocksChanged {
        cause: Box<Trace>,
    },
    #[serde(rename_all = "camelCase")]
    ApplyingGraveGoods {
        cause: Box<Trace>,
    },
    #[serde(rename_all = "camelCase")]
    ApplyingLastWill {
        cause: Box<Trace>,
    },
    Startup,
    LeaderSync,
    Shutdown,
}

#[cfg(test)]
mod test {

    #![allow(clippy::as_conversions)]
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn protocol_versions_are_sorted_correctly() {
        assert!(ProtocolVersion(1, 2) < ProtocolVersion(3, 2));
        assert!(ProtocolVersion(1, 2) == ProtocolVersion(1, 2));
        assert!(ProtocolVersion(2, 1) > ProtocolVersion(1, 9));

        let mut versions = vec![
            ProtocolVersion(1, 2),
            ProtocolVersion(0, 456),
            ProtocolVersion(9, 0),
            ProtocolVersion(3, 15),
        ];
        versions.sort();
        assert_eq!(
            vec![
                ProtocolVersion(0, 456),
                ProtocolVersion(1, 2),
                ProtocolVersion(3, 15),
                ProtocolVersion(9, 0)
            ],
            versions
        );
    }

    #[test]
    fn error_codes_are_serialized_as_numbers() {
        assert_eq!(
            "1",
            serde_json::to_string(&ErrorCode::IllegalMultiWildcard).unwrap()
        )
    }

    #[test]
    fn error_codes_are_deserialized_from_numbers() {
        assert_eq!(
            ErrorCode::ProtocolNegotiationFailed,
            serde_json::from_str("7").unwrap()
        )
    }

    #[test]
    fn protocol_version_get_serialized_correctly() {
        assert_eq!(&json!(ProtocolVersion(2, 1)).to_string(), "[2,1]")
    }

    #[test]
    fn protocol_version_get_formatted_correctly() {
        assert_eq!(&ProtocolVersion(2, 1).to_string(), "2.1")
    }

    #[test]
    fn compatible_version_is_selected_correctly() {
        let client_version = ProtocolVersion(1, 2);
        let server_versions = [
            ProtocolVersion(0, 11),
            ProtocolVersion(1, 6),
            ProtocolVersion(2, 0),
        ];
        let compatible_version = server_versions
            .iter()
            .find(|v| client_version.is_compatible_with_server(v));
        assert_eq!(compatible_version, Some(&server_versions[1]))
    }
}
