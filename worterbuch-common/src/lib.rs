/*
 *  Worterbuch common modules library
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

#[cfg(feature = "benchmark")]
pub mod benchmark;

pub mod error;
pub mod logging;
pub mod mdns;
pub mod protocol;
pub mod socket;

use crate::{
    error::{ConnectionError, ConnectionResult},
    protocol::v1::{
        CSet, CasVersion, ClientInfo, Delete, Get, GraveGoods, Key, KeyValuePair, KeyValuePairs,
        LastWill, Lock, Ls, PDelete, PGet, PLs, PStateEvent, PSubscribe, ProtocolVersion, Publish,
        SPub, SPubInit, SYSTEM_TOPIC_CLIENTS, SYSTEM_TOPIC_GRAVE_GOODS, SYSTEM_TOPIC_LAST_WILL,
        SYSTEM_TOPIC_ROOT, Set, StateEvent, Subscribe, SubscribeLs, Trace, TransactionId,
        Unsubscribe, UnsubscribeLs, Value,
    },
};
use error::WorterbuchResult;
use hashbrown::HashMap;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fmt::{self, Display},
    io,
    net::{SocketAddr, ToSocketAddrs},
    ops::Deref,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, BufWriter, Lines},
    select,
    sync::{mpsc, oneshot},
    time::timeout,
};
use totils::while_select;
use tracing::{Span, debug, error, trace, warn};
use uuid::Uuid;

#[cfg(feature = "jemalloc")]
mod jemalloc;
#[cfg(feature = "jemalloc")]
pub mod profiling;
#[cfg(feature = "redb")]
pub mod redb;

pub const INTERNAL_CLIENT_ID: ClientId = ClientId::nil();

pub type ClientId = Uuid;

pub type TypedKeyValuePairs<T> = Vec<TypedKeyValuePair<T>>;
pub type Path = String;
pub type WorterbuchVersionSegment = u32;
pub type WorterbuchMajorVersion = WorterbuchVersionSegment;
pub type WorterbuchMinorVersion = WorterbuchVersionSegment;
pub type WorterbuchPatchVersion = WorterbuchVersionSegment;

pub type SubscriptionReceiver = mpsc::Receiver<(StateEvent, Option<Trace>)>;
pub type PSubscriptionReceiver = mpsc::Receiver<(PStateEvent, Option<Trace>)>;
pub type LsSubscriptionReceiver = mpsc::Receiver<(Vec<RegularKeySegment>, Option<Trace>)>;
pub type SubscriptionSender = mpsc::Sender<(StateEvent, Option<Trace>)>;
pub type PSubscriptionSender = mpsc::Sender<(PStateEvent, Option<Trace>)>;
pub type LsSubscriptionSender = mpsc::Sender<(Vec<RegularKeySegment>, Option<Trace>)>;
pub type LockAcquiredSender = oneshot::Sender<()>;
pub type LockAcquiredReceiver = oneshot::Receiver<()>;
pub type LockLostSender = oneshot::Sender<()>;
pub type LockLostSenders = Vec<oneshot::Sender<()>>;
pub type LockLostReceiver = oneshot::Receiver<()>;

pub type Subscription = (SubscriptionReceiver, SubscriptionId);
pub type PSubscription = (PSubscriptionReceiver, SubscriptionId);
pub type LsSubscription = (LsSubscriptionReceiver, SubscriptionId);

pub type Export = (
    Value,
    HashMap<ClientId, GraveGoods>,
    HashMap<ClientId, LastWill>,
);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorterbuchVersion(
    pub WorterbuchMajorVersion,
    pub WorterbuchMinorVersion,
    pub WorterbuchPatchVersion,
);

impl WorterbuchVersion {
    #[cfg(feature = "commercial")]
    pub fn check_covered_by_license(
        &self,
        license_min: (WorterbuchVersionSegment, WorterbuchVersionSegment),
        license_max: (WorterbuchVersionSegment, WorterbuchVersionSegment),
    ) -> error::ConfigResult<()> {
        if license_min.0 == self.0 && license_min.1 > self.1 {
            return Err(error::ConfigError::InsufficientLicense(format!(
                "License is only valid for Wörterbuch versions {}.{} and later, but this is version {}.{}",
                license_min.0, license_min.1, self.0, self.1,
            )));
        }
        if license_max.0 == self.0 && license_max.1 <= self.1 {
            return Err(error::ConfigError::InsufficientLicense(format!(
                "License is only valid for Wörterbuch versions earlier than {}.{}, but this is version {}.{}",
                license_max.0, license_max.1, self.0, self.1,
            )));
        }
        if license_min.0 > self.0 {
            return Err(error::ConfigError::InsufficientLicense(format!(
                "License is only valid for Wörterbuch versions {}.{} and later, but this is version {}.{}",
                license_min.0, license_min.1, self.0, self.1,
            )));
        }
        if license_max.0 < self.0 {
            return Err(error::ConfigError::InsufficientLicense(format!(
                "License is only valid for Wörterbuch versions earlier than {}.{}, but this is version {}.{}",
                license_max.0, license_max.1, self.0, self.1,
            )));
        }

        Ok(())
    }
}

impl fmt::Display for WorterbuchVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

/// `Deserialize` is implemented manually (see below). The `#[serde(untagged)]` attribute is still
/// relevant for the derived `Serialize` and `JsonSchema` impls.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
pub enum ValueEntry {
    Cas(Value, u64),
    #[serde(untagged)]
    Plain(Value),
}

/// Equivalent to what `#[derive(Deserialize)]` would generate for [`ValueEntry`], but roughly twice
/// as fast: serde's derived impl for enums with an untagged variant first buffers every value into
/// an intermediate representation and then deserializes it a second time from that buffer.
/// Instead, this parses straight into a [`Value`] and then checks whether it has the shape
/// `{"Cas":[<value>,<u64>]}`.
impl<'de> Deserialize<'de> for ValueEntry {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        Ok(ValueEntry::from_json(value))
    }
}

impl ValueEntry {
    fn from_json(value: Value) -> Self {
        let is_cas = matches!(
            &value,
            Value::Object(map) if map.len() == 1
                && matches!(
                    map.get("Cas"),
                    Some(Value::Array(cas)) if matches!(
                        cas.as_slice(),
                        [_, Value::Number(version)] if version.as_u64().is_some()
                    )
                )
        );
        if !is_cas {
            return ValueEntry::Plain(value);
        }
        // shape was validated above, so these destructurings cannot fail
        if let Value::Object(mut map) = value
            && let Some(Value::Array(mut cas)) = map.remove("Cas")
            && let Some(Value::Number(version)) = cas.pop()
            && let Some(version) = version.as_u64()
            && let Some(value) = cas.pop()
        {
            return ValueEntry::Cas(value, version);
        }
        unreachable!("CAS value shape was validated before")
    }
}

impl AsRef<Value> for ValueEntry {
    fn as_ref(&self) -> &Value {
        match self {
            ValueEntry::Plain(value) => value,
            ValueEntry::Cas(value, _) => value,
        }
    }
}

impl From<ValueEntry> for Value {
    fn from(value: ValueEntry) -> Self {
        match value {
            ValueEntry::Plain(value) => value,
            ValueEntry::Cas(value, _) => value,
        }
    }
}

impl From<Value> for ValueEntry {
    fn from(value: Value) -> Self {
        ValueEntry::Plain(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Privilege {
    Read,
    Write,
    Delete,
    Profile,
    WebLogin,
}

impl fmt::Display for Privilege {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Privilege::Read => "read".fmt(f),
            Privilege::Write => "write".fmt(f),
            Privilege::Delete => "delete".fmt(f),
            Privilege::Profile => "profile".fmt(f),
            Privilege::WebLogin => "web-login".fmt(f),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AuthCheck<'a> {
    Pattern(&'a str),
    Flag,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AuthCheckOwned {
    Pattern(String),
    Flag,
}

impl<'a> From<AuthCheck<'a>> for AuthCheckOwned {
    fn from(value: AuthCheck<'a>) -> Self {
        match value {
            AuthCheck::Pattern(p) => AuthCheckOwned::Pattern(p.to_owned()),
            AuthCheck::Flag => AuthCheckOwned::Flag,
        }
    }
}

impl fmt::Display for AuthCheckOwned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AuthCheckOwned::Pattern(p) => p.fmt(f),
            AuthCheckOwned::Flag => true.fmt(f),
        }
    }
}

#[macro_export]
macro_rules! topic {
    ($first:expr $(, $rest:expr)*) => {{
        use std::fmt::Write;
        let mut s = String::new();
        write!(s, "{}", $first).expect("writing to a String never fails");
        $(
            s.push('/');
            write!(s, "{}", $rest).expect("writing to a String never fails");
        )*
        s
    }};
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Hash, Deserialize, JsonSchema)]
pub enum Protocol {
    #[serde(rename = "TCP")]
    Tcp,
    #[serde(rename = "WS")]
    Ws,
    #[serde(rename = "HTTP")]
    Http,
    #[serde(rename = "UNIX")]
    Unix,
    #[serde(rename = "QUIC")]
    Quic,
    #[serde(rename = "LOCAL")]
    Local,
    Proxied(Box<Protocol>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedKeyValuePair<T: DeserializeOwned> {
    pub key: Key,
    pub value: T,
}

impl<T: DeserializeOwned> TryFrom<KeyValuePair> for TypedKeyValuePair<T> {
    type Error = serde_json::Error;

    fn try_from(kvp: KeyValuePair) -> Result<Self, Self::Error> {
        let deserialized = serde_json::from_value(kvp.value)?;
        Ok(TypedKeyValuePair {
            key: kvp.key,
            value: deserialized,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedPStateEvent<T: DeserializeOwned> {
    KeyValuePairs(TypedKeyValuePairs<T>),
    Deleted(TypedKeyValuePairs<T>),
}

impl<T: DeserializeOwned> TryFrom<PStateEvent> for TypedPStateEvent<T> {
    type Error = serde_json::Error;

    fn try_from(value: PStateEvent) -> Result<Self, Self::Error> {
        match value {
            PStateEvent::KeyValuePairs(kvps) => Ok(TypedPStateEvent::KeyValuePairs(
                try_to_typed_key_value_pairs(kvps)?,
            )),
            PStateEvent::Deleted(kvps) => Ok(TypedPStateEvent::Deleted(
                try_to_typed_key_value_pairs(kvps)?,
            )),
        }
    }
}

fn try_to_typed_key_value_pairs<T: DeserializeOwned>(
    kvps: KeyValuePairs,
) -> Result<TypedKeyValuePairs<T>, serde_json::Error> {
    let mut out = vec![];

    for kvp in kvps {
        out.push(kvp.try_into()?);
    }

    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedStateEvent<T: DeserializeOwned> {
    Value(T),
    Deleted(T),
}

impl<T: DeserializeOwned> From<TypedStateEvent<T>> for Option<T> {
    fn from(e: TypedStateEvent<T>) -> Self {
        match e {
            TypedStateEvent::Value(v) => Some(v),
            TypedStateEvent::Deleted(_) => None,
        }
    }
}

impl<T: DeserializeOwned> From<TypedKeyValuePair<T>> for TypedStateEvent<T> {
    fn from(kvp: TypedKeyValuePair<T>) -> Self {
        TypedStateEvent::Value(kvp.value)
    }
}

impl<T: DeserializeOwned + TryFrom<Value, Error = serde_json::Error>> TryFrom<StateEvent>
    for TypedStateEvent<T>
{
    type Error = serde_json::Error;

    fn try_from(e: StateEvent) -> Result<Self, Self::Error> {
        match e {
            StateEvent::Value(v) => Ok(TypedStateEvent::Value(v.try_into()?)),
            StateEvent::Deleted(v) => Ok(TypedStateEvent::Deleted(v.try_into()?)),
        }
    }
}

pub type TypedStateEvents<T> = Vec<TypedStateEvent<T>>;

pub type TypedPStateEvents<T> = Vec<TypedPStateEvent<T>>;

// #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, PartialOrd, Ord, Tags)]
pub type RegularKeySegment = String;

pub fn parse_segments(pattern: &str) -> WorterbuchResult<Vec<RegularKeySegment>> {
    let mut segments = Vec::new();
    for segment in pattern.split('/') {
        let ks: KeySegment = segment.into();
        match ks {
            KeySegment::Regular(reg) => segments.push(reg),
            KeySegment::Wildcard => {
                return Err(error::WorterbuchError::IllegalWildcard(pattern.to_owned()));
            }
            KeySegment::MultiWildcard => {
                return Err(error::WorterbuchError::IllegalMultiWildcard(
                    pattern.to_owned(),
                ));
            }
        }
    }
    Ok(segments)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum KeySegment {
    Regular(RegularKeySegment),
    Wildcard,
    MultiWildcard,
    // RegexWildcard(String),
}

impl AsRef<str> for KeySegment {
    fn as_ref(&self) -> &str {
        match self {
            KeySegment::Regular(segment) => segment.as_str(),
            KeySegment::Wildcard => "?",
            KeySegment::MultiWildcard => "#",
        }
    }
}

pub fn format_path(path: &[impl AsRef<str>]) -> String {
    let mut path = path.iter().fold(String::new(), |mut a, b| {
        let b = b.as_ref();
        a.reserve(b.len() + 1);
        a.push_str(b);
        a.push('/');
        a
    });
    path.pop();
    path
}

impl From<RegularKeySegment> for KeySegment {
    fn from(reg: RegularKeySegment) -> Self {
        Self::Regular(reg)
    }
}

impl Deref for KeySegment {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        match self {
            KeySegment::Regular(reg) => reg,
            KeySegment::Wildcard => "?",
            KeySegment::MultiWildcard => "#",
        }
    }
}

impl fmt::Display for KeySegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeySegment::Regular(segment) => segment.fmt(f),
            KeySegment::Wildcard => write!(f, "?"),
            KeySegment::MultiWildcard => write!(f, "#"),
            // PathSegment::RegexWildcard(regex) => write!(f, "?{regex}?"),
        }
    }
}

impl From<&str> for KeySegment {
    fn from(str: &str) -> Self {
        match str {
            "?" => KeySegment::Wildcard,
            "#" => KeySegment::MultiWildcard,
            other => KeySegment::Regular(other.to_owned()),
        }
    }
}

impl KeySegment {
    pub fn parse(pattern: impl AsRef<str>) -> Vec<KeySegment> {
        let segments = pattern.as_ref().split('/');
        segments.map(KeySegment::from).collect()
    }
}

pub fn quote(str: impl AsRef<str>) -> String {
    let str_ref = str.as_ref();
    if str_ref.starts_with('\"') && str_ref.ends_with('\"') {
        str_ref.to_owned()
    } else {
        format!("\"{str_ref}\"")
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct SubscriptionId {
    pub client_id: ClientId,
    pub transaction_id: TransactionId,
}

impl SubscriptionId {
    pub fn new(client_id: ClientId, transaction_id: TransactionId) -> Self {
        SubscriptionId {
            client_id,
            transaction_id,
        }
    }
}

impl Display for SubscriptionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.transaction_id, self.client_id)
    }
}

pub trait WbApi {
    fn supported_protocol_versions(&self) -> Box<[ProtocolVersion]>;

    fn version(&self) -> &str;

    fn get(
        &self,
        req: Get,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<Value>> + Send;

    fn cget(
        &self,
        req: Get,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<(Value, CasVersion)>> + Send;

    fn pget(
        &self,
        req: PGet,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<KeyValuePairs>> + Send;

    fn set(
        &self,
        req: Set,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn cset(
        &self,
        req: CSet,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn lock(
        &self,
        req: Lock,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<LockLostReceiver>> + Send;

    fn acquire_lock(
        &self,
        req: Lock,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<(LockAcquiredReceiver, LockLostReceiver)>> + Send;

    fn release_lock(
        &self,
        req: Lock,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn spub_init(
        &self,
        req: SPubInit,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn spub(
        &self,
        req: SPub,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn publish(
        &self,
        req: Publish,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn ls(
        &self,
        req: Ls,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<Vec<RegularKeySegment>>> + Send;

    fn pls(
        &self,
        req: PLs,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<Vec<RegularKeySegment>>> + Send;

    fn subscribe(
        &self,
        req: Subscribe,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<Subscription>> + Send;

    fn psubscribe(
        &self,
        req: PSubscribe,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<PSubscription>> + Send;

    fn subscribe_ls(
        &self,
        req: SubscribeLs,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<LsSubscription>> + Send;

    fn unsubscribe(
        &self,
        req: Unsubscribe,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn unsubscribe_ls(
        &self,
        req: UnsubscribeLs,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<()>> + Send;

    fn delete(
        &self,
        req: Delete,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<Value>> + Send;

    fn pdelete(
        &self,
        req: PDelete,
        client_info: ClientInfo,
    ) -> impl Future<Output = WorterbuchResult<KeyValuePairs>> + Send;

    fn export(&self, span: Span) -> impl Future<Output = WorterbuchResult<Export>> + Send;

    fn import(
        &self,
        client_id: ClientId,
        transaction_id: TransactionId,
        json: String,
    ) -> impl Future<Output = WorterbuchResult<Vec<(String, (ValueEntry, bool))>>> + Send;

    fn entries(&self) -> impl Future<Output = WorterbuchResult<usize>> + Send;
}

pub fn receive_lines<F, Fut, V: Send + 'static, R: AsyncRead + Unpin + Send + 'static>(
    shutdown_request: F,
    lines: Lines<BufReader<R>>,
    channel_buffer_size: usize,
) -> mpsc::Receiver<io::Result<Option<String>>>
where
    F: (FnMut() -> Fut) + Send + 'static,
    Fut: IntoFuture<Output = V> + Send + 'static,
    <Fut as IntoFuture>::IntoFuture: Send,
{
    let (line_tx, line_rx) = mpsc::channel(channel_buffer_size);
    tokio::spawn(do_recevie_lines(shutdown_request, lines, line_tx));
    line_rx
}

async fn do_recevie_lines<F, Fut, V, R: AsyncRead + Unpin>(
    mut shutdown_request: F,
    mut lines: Lines<BufReader<R>>,
    line_tx: mpsc::Sender<io::Result<Option<String>>>,
) where
    F: FnMut() -> Fut,
    Fut: IntoFuture<Output = V>,
{
    while_select! {
        biased;
        _ = shutdown_request() => break,
        recv = lines.next_line() => {
            match recv {
                Ok(Some(line)) => {
                    if line_tx.send(Ok(Some(line))).await.is_err() {
                        break;
                    }
                }
                Ok(None) => {
                    let _ = line_tx.send(Ok(None)).await;
                    break;
                }
                Err(e) => {
                    let _ = line_tx.send(Err(e)).await;
                    break;
                }
            }
        }
    }
}

pub async fn receive_msg<T: DeserializeOwned>(
    rx: &mut mpsc::Receiver<io::Result<Option<String>>>,
    timeout: Option<Duration>,
) -> ConnectionResult<Option<T>> {
    match receive_line(rx, timeout).await? {
        Some(json) => Ok(Some(parse_msg(&json)?)),
        None => Ok(None),
    }
}

/// Like [`receive_msg`], but deserializes the message on tokio's blocking thread pool instead of
/// on an async worker thread. Use this for messages that may be very large (e.g. the initial state
/// sync between leader and followers/proxies), since parsing them can take seconds.
///
/// Note that this is *not* cancel safe: if the returned future is dropped while the message is
/// being parsed, the message is lost. If you need to race receiving against other events (e.g. in
/// a `select!`), race [`receive_line`] (which is cancel safe) and call [`parse_msg_blocking`] on
/// the result.
pub async fn receive_msg_blocking<T: DeserializeOwned + Send + 'static>(
    rx: &mut mpsc::Receiver<io::Result<Option<String>>>,
    timeout: Option<Duration>,
) -> ConnectionResult<Option<T>> {
    match receive_line(rx, timeout).await? {
        Some(json) => Ok(Some(parse_msg_blocking(json).await?)),
        None => Ok(None),
    }
}

/// Receives the next raw line from `rx` without parsing it. Returns `Ok(None)` if the connection
/// was closed. This is cancel safe.
pub async fn receive_line(
    rx: &mut mpsc::Receiver<io::Result<Option<String>>>,
    timeout: Option<Duration>,
) -> ConnectionResult<Option<String>> {
    let read = if let Some(timeout) = timeout {
        tokio::time::timeout(timeout, rx.recv()).await
    } else {
        Ok(rx.recv().await)
    };
    match read {
        Ok(Some(Ok(None))) | Ok(None) => {
            warn!("No data received, connection closed by remote peer");
            Ok(None)
        }
        Ok(Some(Ok(Some(json)))) => {
            debug!("Received message");
            Ok(Some(json))
        }
        Ok(Some(Err(e))) => Err(e.into()),
        Err(_) => Err(ConnectionError::Timeout(format!(
            "timeout ({:?}) while receiving message",
            timeout.expect("must be present")
        ))),
    }
}

pub fn parse_msg<T: DeserializeOwned>(json: &str) -> ConnectionResult<T> {
    trace!(json);
    let sm = serde_json::from_str(json);
    if let Err(e) = &sm {
        error!("Error deserializing message: {e}");
        trace!(err=?e, json);
    }
    Ok(sm?)
}

/// Messages shorter than this are parsed right away, since handing them to the blocking thread
/// pool would take longer than parsing them.
const BLOCKING_PARSE_THRESHOLD: usize = 64 * 1024;

/// Runs [`parse_msg`] on tokio's blocking thread pool. The JSON string is also dropped there, so
/// freeing a large message does not block the async runtime either. Small messages are parsed
/// right away.
pub async fn parse_msg_blocking<T: DeserializeOwned + Send + 'static>(
    json: String,
) -> ConnectionResult<T> {
    if json.len() < BLOCKING_PARSE_THRESHOLD {
        return parse_msg(&json);
    }
    let span = Span::current();
    tokio::task::spawn_blocking(move || span.in_scope(|| parse_msg(&json)))
        .await
        .map_err(|e| ConnectionError::IoError(Box::new(io::Error::other(e))))?
}

pub async fn write_line_and_flush<F, Fut, T, WR: AsyncWrite + Unpin>(
    mut shutdown_request: F,
    msg: impl Serialize,
    tx: &mut BufWriter<WR>,
    send_timeout: Duration,
) -> ConnectionResult<()>
where
    F: FnMut() -> Fut,
    Fut: IntoFuture<Output = T>,
{
    let mut json = serde_json::to_string(&msg)?;
    if json.contains('\n') {
        return Err(ConnectionError::IoError(Box::new(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid JSON: '{json}' contains line break"),
        ))));
    }
    if json.trim().is_empty() {
        return Err(ConnectionError::IoError(Box::new(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid JSON: '{json}' is empty"),
        ))));
    }

    json.push('\n');
    let bytes = json.as_bytes();

    trace!(?send_timeout, "Sending message with timeout");
    trace!("Writing line …");
    for chunk in bytes.chunks(1024) {
        let mut written = 0;
        while written < chunk.len() {
            let do_write = tx.write(&chunk[written..]);
            let additionally_written = do_with_timeout(
                &mut shutdown_request,
                "writing data to I/O channel",
                do_write,
                send_timeout,
            )
            .await??;
            written += additionally_written;
        }
    }
    trace!("Writing line done.");
    trace!("Flushing channel …");

    let do_flush = tx.flush();

    do_with_timeout(
        &mut shutdown_request,
        "flushing I/O channel",
        do_flush,
        send_timeout,
    )
    .await??;
    trace!("Flushing channel done.");

    Ok(())
}

async fn do_with_timeout<F, Fut, T, FutT>(
    shutdown_request: &mut F,
    msg: impl Display,
    task: impl Future<Output = io::Result<T>>,
    send_timeout: Duration,
) -> ConnectionResult<io::Result<T>>
where
    F: FnMut() -> Fut,
    Fut: IntoFuture<Output = FutT>,
{
    let res = select! {
        biased;
        _ = shutdown_request() => {
            return Err(ConnectionError::ShutdownRequested);
        },
        res = timeout(send_timeout, task) => res,
    };

    res.map_err(|_| ConnectionError::Timeout(format!("timeout while {msg}")))
}

pub fn is_grave_goods_topic(key: &str) -> bool {
    let mut split = key.split('/');
    (
        Some(SYSTEM_TOPIC_ROOT),
        Some(SYSTEM_TOPIC_CLIENTS),
        Some(SYSTEM_TOPIC_GRAVE_GOODS),
        None,
    ) == (split.next(), split.next(), split.nth(1), split.next())
}

pub fn is_last_will_topic(key: &str) -> bool {
    let mut split = key.split('/');
    (
        Some(SYSTEM_TOPIC_ROOT),
        Some(SYSTEM_TOPIC_CLIENTS),
        Some(SYSTEM_TOPIC_LAST_WILL),
        None,
    ) == (split.next(), split.next(), split.nth(1), split.next())
}

pub fn is_client_sys_wildcard_topic(pattern: &str) -> Option<Uuid> {
    let mut split = pattern.split('/');

    let root = split.next();
    let clients = split.next();
    let client_id = split.next();
    let wildcard = split.next();
    let end = split.next();

    if (
        Some(SYSTEM_TOPIC_ROOT),
        Some(SYSTEM_TOPIC_CLIENTS),
        Some(KeySegment::MultiWildcard.as_ref()),
        None,
    ) == (root, clients, wildcard, end)
    {
        // Extract the UUID from the client_id segment if possible
        client_id.and_then(|id| Uuid::parse_str(id).ok())
    } else {
        None
    }
}

pub fn parse_addresses<S: AsRef<str> + ToString>(addresses: &[S]) -> io::Result<Box<[SocketAddr]>> {
    let mut addrs = Vec::new();

    for addr in addresses
        .iter()
        .map(|s| s.as_ref())
        .flat_map(|s| s.split(","))
        .map(str::trim)
        .map(ToSocketAddrs::to_socket_addrs)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Invalid address '{}': {}",
                    addresses
                        .iter()
                        .map(|s| s.to_string())
                        .collect::<Vec<_>>()
                        .join(", "),
                    e
                ),
            )
        })?
        .into_iter()
        .flatten()
    {
        if !addrs.contains(&addr) {
            addrs.push(addr);
        }
    }

    Ok(addrs.into())
}

#[cfg(test)]
mod test {

    #![allow(clippy::as_conversions)]
    #![allow(clippy::unwrap_used)]

    use super::*;

    /// What `#[derive(Deserialize)]` generates for [`ValueEntry`]; the manual impl must match it.
    #[derive(Debug, Deserialize)]
    enum DerivedValueEntry {
        Cas(Value, u64),
        #[serde(untagged)]
        Plain(Value),
    }

    impl From<DerivedValueEntry> for ValueEntry {
        fn from(value: DerivedValueEntry) -> Self {
            match value {
                DerivedValueEntry::Cas(value, version) => ValueEntry::Cas(value, version),
                DerivedValueEntry::Plain(value) => ValueEntry::Plain(value),
            }
        }
    }

    #[test]
    fn value_entry_deserialization_matches_derived_impl() {
        for json in [
            r#"1"#,
            r#""text""#,
            r#"null"#,
            r#"true"#,
            r#"[1,2]"#,
            r#"{}"#,
            r#"{"value":"x"}"#,
            r#"{"Cas":[{"a":1},7]}"#,
            r#"{"Cas":[null,0]}"#,
            r#"{"Cas":[[1,2],18446744073709551615]}"#,
            r#"{"Cas":[1,-7]}"#,
            r#"{"Cas":[1,7.5]}"#,
            r#"{"Cas":[1,"7"]}"#,
            r#"{"Cas":[1]}"#,
            r#"{"Cas":[]}"#,
            r#"{"Cas":[1,2,3]}"#,
            r#"{"Cas":[1,2],"other":true}"#,
            r#"{"Cas":"no array"}"#,
            r#"{"Cas":null}"#,
            r#"{"cas":[1,2]}"#,
        ] {
            let expected: ValueEntry = serde_json::from_str::<DerivedValueEntry>(json)
                .unwrap()
                .into();
            let actual: ValueEntry = serde_json::from_str(json).unwrap();
            assert_eq!(actual, expected, "{json}");
            // also make sure nothing changes when nested in other structures
            let nested = format!(r#"{{"v":{json}}}"#);
            let actual: std::collections::HashMap<String, ValueEntry> =
                serde_json::from_str(&nested).unwrap();
            assert_eq!(actual["v"], expected, "{nested}");
        }
    }

    #[test]
    fn value_entry_roundtrips() {
        for entry in [
            ValueEntry::Plain(serde_json::json!({"a": [1, 2, {"b": null}]})),
            ValueEntry::Plain(Value::Null),
            ValueEntry::Cas(serde_json::json!({"a": 1}), 42),
            ValueEntry::Cas(Value::Null, 0),
        ] {
            let json = serde_json::to_string(&entry).unwrap();
            let restored: ValueEntry = serde_json::from_str(&json).unwrap();
            assert_eq!(restored, entry, "{json}");
        }
    }

    #[test]
    fn topic_macro_generates_topic_correctly() {
        assert_eq!(
            "hello/world/foo/bar",
            topic!("hello", "world", "foo", "bar")
        );
    }

    #[test]
    fn parsing_addresses_retains_order() {
        let addresses = [
            "127.0.0.1:8080",
            "127.0.0.1:9090",
            "::1:9090",
            "127.0.0.1:8080",
            "127.0.0.1:8080",
            "127.0.0.1:8080",
            "127.0.0.1:8080",
            "127.0.0.1:8080",
            "127.0.0.1:8080",
        ];
        let parsed_addresses = parse_addresses(&addresses).unwrap();

        let addresses = vec![
            ([127, 0, 0, 1], 8080).into(),
            ([127, 0, 0, 1], 9090).into(),
            ([0, 0, 0, 0, 0, 0, 0, 1], 9090).into(),
        ]
        .into_boxed_slice();

        assert_eq!(addresses, parsed_addresses);
    }

    #[cfg(feature = "commercial")]
    mod commercial {

        use crate::WorterbuchVersion;

        #[test]
        fn major_version_too_old_for_license_is_rejected() {
            let license_min = (2, 0);
            let license_max = (3, 0);
            assert!(
                WorterbuchVersion(0, 0, 1)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );

            assert!(
                WorterbuchVersion(1, 5, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
        }

        #[test]
        fn minor_version_too_old_for_license_is_rejected() {
            let license_min = (2, 6);
            let license_max = (3, 0);
            assert!(
                WorterbuchVersion(2, 0, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
            assert!(
                WorterbuchVersion(2, 5, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
            assert!(
                WorterbuchVersion(2, 5, 9999)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
        }

        #[test]
        fn major_version_too_new_for_license_is_rejected() {
            let license_min = (2, 0);
            let license_max = (3, 0);
            assert!(
                WorterbuchVersion(4, 5, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
            assert!(
                WorterbuchVersion(9999, 9999, 9999)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
        }

        #[test]
        fn minor_version_too_new_for_license_is_rejected() {
            let license_min = (2, 0);
            let license_max = (2, 6);
            assert!(
                WorterbuchVersion(2, 7, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
        }

        #[test]
        fn major_version_in_range_is_accepted() {
            let license_min = (1, 0);
            let license_max = (3, 0);
            assert!(
                WorterbuchVersion(1, 1, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_ok()
            );
            assert!(
                WorterbuchVersion(2, 0, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_ok()
            );
            assert!(
                WorterbuchVersion(2, 5, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_ok()
            );
            assert!(
                WorterbuchVersion(2, 99999, 99999)
                    .check_covered_by_license(license_min, license_max)
                    .is_ok()
            );
        }

        #[test]
        fn minor_version_in_range_is_accepted() {
            let license_min = (2, 1);
            let license_max = (2, 6);
            assert!(
                WorterbuchVersion(2, 5, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_ok()
            );
        }

        #[test]
        fn version_equal_to_min_version_is_accepted() {
            let license_min = (2, 1);
            let license_max = (2, 6);
            assert!(
                WorterbuchVersion(2, 1, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_ok()
            );
            assert!(
                WorterbuchVersion(2, 1, 5)
                    .check_covered_by_license(license_min, license_max)
                    .is_ok()
            );
        }

        #[test]
        fn version_equal_to_max_version_is_rejected() {
            let license_min = (1, 0);
            let license_max = (2, 6);
            assert!(
                WorterbuchVersion(2, 6, 0)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
            assert!(
                WorterbuchVersion(2, 6, 1)
                    .check_covered_by_license(license_min, license_max)
                    .is_err()
            );
        }
    }
}
