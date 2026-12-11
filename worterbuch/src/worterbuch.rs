/*
 *  Worterbuch core module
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

#[cfg(not(feature = "jemalloc"))]
use crate::mem_tools;
use crate::{
    ClusterRole, INTERNAL_CLIENT_ID,
    cluster::protocol::{ClientWriteCommand, ClusterStateChange, locks::Locks},
    config::Config,
    error::WorterbuchAppResult,
    persistence::{PersistentStorageImpl, error::PersistenceResult, is_persistence_locked},
    server::common::{UpdatedLocks, protocol::ServerMessageBroadcaster},
    store::{Graft, PersistedStore, Store, StoreDiff, StoreNode},
    subscribers::{EventSender, LsSubscriber, Subscriber, Subscribers},
};
use chrono::prelude::{DateTime, Utc};
use hashbrown::{HashMap, HashSet, hash_map::Entry};
use hashlink::LinkedHashMap;
use serde_json::{Value, from_str, json};
use std::{
    io, mem,
    net::SocketAddr,
    ops::{ControlFlow, Deref},
    time::{Duration, SystemTime},
};
use tokio::{
    spawn,
    sync::mpsc::{self, Receiver, channel},
    time::sleep,
};
use totils::while_select;
use tracing::{Level, debug, error, info, instrument, trace, warn};
use worterbuch_common::{
    ClientId, Export, KeySegment, LockAcquiredReceiver, LockLostReceiver, LsSubscription,
    PSubscription, Protocol, RegularKeySegment, Subscription, SubscriptionId, ValueEntry,
    error::{WorterbuchError, WorterbuchResult, WrappedResult},
    is_client_sys_wildcard_topic, parse_segments,
    protocol::{
        self,
        v1::{
            CasVersion, GraveGoods, InternalAction, Key, KeyValuePair, KeyValuePairs, LastWill,
            Method, PState, PStateEvent, PSubscribe, ProtocolMajorVersion, RequestPattern,
            SYSTEM_TOPIC_CLIENT_NAME, SYSTEM_TOPIC_CLIENTS, SYSTEM_TOPIC_CLIENTS_ADDRESS,
            SYSTEM_TOPIC_CLIENTS_PROTOCOL, SYSTEM_TOPIC_CLIENTS_PROTOCOL_VERSION,
            SYSTEM_TOPIC_CLIENTS_TIMESTAMP, SYSTEM_TOPIC_CONFIG, SYSTEM_TOPIC_GRAVE_GOODS,
            SYSTEM_TOPIC_LAST_WILL, SYSTEM_TOPIC_LOCKS, SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_ROOT_PREFIX, SYSTEM_TOPIC_SUBSCRIPTIONS, ServerMessage, StateEvent,
            Subscribe, SubscribeLs, Trace, TraceData, TransactionId,
        },
    },
    topic,
};

pub type Subscriptions = HashMap<SubscriptionId, Vec<KeySegment>>;
pub type LsSubscriptions = HashMap<SubscriptionId, Vec<RegularKeySegment>>;

type Map<K, V> = LinkedHashMap<K, V>;
type ClientSubscriptionIndex = HashMap<ClientId, HashSet<TransactionId>>;

pub struct SubscriptionFlags {
    unique: bool,
    live_only: bool,
    send_traces: bool,
}

impl SubscriptionFlags {
    pub fn new(unique: bool, live_only: bool, send_traces: bool) -> Self {
        Self {
            unique,
            live_only,
            send_traces,
        }
    }
}

impl From<&Subscribe> for SubscriptionFlags {
    fn from(subscribe: &Subscribe) -> Self {
        Self {
            unique: subscribe.unique.unwrap_or(false),
            live_only: subscribe.live_only.unwrap_or(false),
            send_traces: subscribe.send_traces.unwrap_or(false),
        }
    }
}

impl From<&PSubscribe> for SubscriptionFlags {
    fn from(subscribe: &PSubscribe) -> Self {
        Self {
            unique: subscribe.unique.unwrap_or(false),
            live_only: subscribe.live_only.unwrap_or(false),
            send_traces: subscribe.send_traces.unwrap_or(false),
        }
    }
}

impl From<&SubscribeLs> for SubscriptionFlags {
    fn from(subscribe: &SubscribeLs) -> Self {
        Self {
            unique: false,
            live_only: false,
            send_traces: subscribe.send_traces.unwrap_or(false),
        }
    }
}

#[derive(Debug)]
pub struct ClientInfo {
    pub subscriptions: usize,
    pub protocol: Protocol,
    pub eject: Option<mpsc::Sender<()>>,
}

impl ClientInfo {
    fn new(protocol: Protocol, eject: mpsc::Sender<()>) -> Self {
        Self {
            subscriptions: 0,
            protocol,
            eject: Some(eject),
        }
    }

    async fn eject(&mut self) -> bool {
        if let Some(eject) = self.eject.take() {
            eject.send(()).await.is_ok()
        } else {
            false
        }
    }
}

struct PStateAggregatorState {
    aggregate_duration: Duration,
    transaction_id: TransactionId,
    request_pattern: RequestPattern,
    set_buffer: Map<Key, Value>,
    deleted_buffer: Map<Key, Value>,
    client_sub: ServerMessageBroadcaster,
    send_is_scheduled: bool,
}

impl PStateAggregatorState {
    async fn aggregate_loop(
        mut self,
        mut aggregate_rx: Receiver<PStateEvent>,
        client_id: ClientId,
    ) {
        let (send_trigger_tx, mut send_trigger_rx) = mpsc::channel::<()>(1);

        while_select! {
            biased;
            tick = send_trigger_rx.recv() => self.try_send_current_state(tick, client_id).await,
            event = aggregate_rx.recv() => self.try_aggregate(event, &send_trigger_tx, client_id).await,
        }
    }

    async fn try_aggregate(
        &mut self,
        event: Option<PStateEvent>,
        send_trigger_tx: &mpsc::Sender<()>,
        client_id: ClientId,
    ) -> ControlFlow<()> {
        if let Some(event) = event {
            if let Err(e) = self.do_aggregate(event, send_trigger_tx, client_id).await {
                error!("Error aggregating PState event for client {client_id}: {e}");
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        } else {
            ControlFlow::Break(())
        }
    }

    async fn do_aggregate(
        &mut self,
        event: PStateEvent,
        send_trigger_tx: &mpsc::Sender<()>,
        client_id: ClientId,
    ) -> WorterbuchResult<()> {
        if !self.send_is_scheduled {
            self.schedule_send(send_trigger_tx.clone(), self.aggregate_duration, client_id);
        }

        match event {
            PStateEvent::KeyValuePairs(kvps) => {
                if !self.deleted_buffer.is_empty() || self.key_already_buffered(&kvps) {
                    self.send_current_state().await?;
                }

                for kvp in kvps {
                    self.set_buffer.insert(kvp.key, kvp.value);
                }
            }
            PStateEvent::Deleted(kvps) => {
                if !self.set_buffer.is_empty() || self.key_already_buffered(&kvps) {
                    self.send_current_state().await?;
                }

                for kvp in kvps {
                    self.deleted_buffer.insert(kvp.key, kvp.value);
                }
            }
        }

        Ok(())
    }

    async fn try_send_current_state(
        &mut self,
        tick: Option<()>,
        client_id: ClientId,
    ) -> ControlFlow<()> {
        if tick.is_some() {
            if let Err(e) = self.send_current_state().await {
                error!("Error sending PState event to client {client_id}: {e}");
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        } else {
            ControlFlow::Break(())
        }
    }

    async fn send_current_state(&mut self) -> WorterbuchResult<()> {
        self.send_is_scheduled = false;

        if !self.set_buffer.is_empty() {
            self.send_set_event().await?;
        }

        if !self.deleted_buffer.is_empty() {
            self.send_deleted_event().await?;
        }

        Ok(())
    }

    async fn send_set_event(&mut self) -> WorterbuchResult<()> {
        let kvps: KeyValuePairs = self.set_buffer.drain().map(Into::into).collect();
        let event = PStateEvent::KeyValuePairs(kvps);
        self.send_aggregated_pstate(event).await?;
        Ok(())
    }

    async fn send_deleted_event(&mut self) -> WorterbuchResult<()> {
        let kvps: KeyValuePairs = self.deleted_buffer.drain().map(Into::into).collect();
        let event = PStateEvent::Deleted(kvps);
        self.send_aggregated_pstate(event).await?;
        Ok(())
    }

    async fn send_aggregated_pstate(&mut self, event: PStateEvent) -> Result<(), WorterbuchError> {
        let pstate = PState {
            transaction_id: self.transaction_id,
            request_pattern: self.request_pattern.clone(),
            event,
            trace: None,
        };
        self.client_sub.send(ServerMessage::PState(pstate)).await?;
        Ok(())
    }

    fn key_already_buffered(&self, kvps: &KeyValuePairs) -> bool {
        kvps.iter()
            .any(|kvp| self.set_buffer.contains_key(&kvp.key))
            || kvps
                .iter()
                .any(|kvp| self.deleted_buffer.contains_key(&kvp.key))
    }

    fn schedule_send(
        &mut self,
        send_trigger: mpsc::Sender<()>,
        aggregate_duration: Duration,
        client_id: ClientId,
    ) {
        self.send_is_scheduled = true;
        spawn(async move {
            sleep(aggregate_duration).await;
            if let Err(e) = send_trigger.send(()).await {
                debug!("Error triggering send of aggregated PState to client {client_id}: {e}");
            }
        });
    }
}

pub struct PStateAggregator {
    aggregate: mpsc::Sender<PStateEvent>,
}

impl PStateAggregator {
    pub fn new(
        client_sub: ServerMessageBroadcaster,
        request_pattern: RequestPattern,
        aggregate_duration: Duration,
        transaction_id: TransactionId,
        channel_buffer_size: usize,
        client_id: ClientId,
    ) -> Self {
        let aggregator_state = PStateAggregatorState {
            aggregate_duration,
            request_pattern,
            client_sub,
            set_buffer: Map::new(),
            deleted_buffer: Map::new(),
            send_is_scheduled: false,
            transaction_id,
        };

        let (aggregate_tx, aggregate_rx) = mpsc::channel(channel_buffer_size);

        spawn(aggregator_state.aggregate_loop(aggregate_rx, client_id));

        PStateAggregator {
            aggregate: aggregate_tx,
        }
    }

    pub async fn aggregate(&self, event: PStateEvent) -> WorterbuchResult<()> {
        self.aggregate.send(event).await?;
        Ok(())
    }
}

struct Follower {
    pub addr: SocketAddr,
    pub tx: mpsc::Sender<ClusterStateChange>,
    pub is_proxy: bool,
}

impl Follower {
    fn is_interested(&self, msg: &ClusterStateChange, ignore_sys_checks: bool) -> bool {
        let system_key = msg.command.is_system_key() && !ignore_sys_checks;
        let clients_key = msg.command.is_clients_key();
        let locks_key = msg.command.is_locks_key();
        let grave_goods_or_last_will = msg.command.is_grave_goods_or_last_will();
        let read_only = system_key && !grave_goods_or_last_will;
        if read_only && (!self.is_proxy || (self.is_proxy && !clients_key && !locks_key)) {
            return false;
        }

        match &msg.command {
            ClientWriteCommand::Set(_, _)
            | ClientWriteCommand::CSet(_, _, _)
            | ClientWriteCommand::Delete(_)
            | ClientWriteCommand::PDelete(_)
            | ClientWriteCommand::Import(_) => true,
            ClientWriteCommand::Publish(_, _) => self.is_proxy,
        }
    }
}

pub struct Worterbuch {
    config: Config,
    store: Store,
    subscriptions: Subscriptions,
    /// index of [`Self::subscriptions`] by client, so a client's subscriptions can be found
    /// without scanning all subscriptions
    client_subscriptions: ClientSubscriptionIndex,
    ls_subscriptions: LsSubscriptions,
    /// index of [`Self::ls_subscriptions`] by client, see [`Self::client_subscriptions`]
    client_ls_subscriptions: ClientSubscriptionIndex,
    /// cause of the most recent change to the number of subscriptions that has not yet been
    /// published to `$SYS/subscriptions`, see [`Self::tick`]
    pending_subscription_count_change: Option<Trace>,
    subscribers: Subscribers,
    clients: HashMap<ClientId, ClientInfo>,
    spub_keys: HashMap<ClientId, HashMap<TransactionId, Key>>,
    persistent_storage: PersistentStorageImpl,
    followers: Vec<Follower>,
}

impl Worterbuch {
    fn new(config: Config, store: Store) -> Self {
        Worterbuch {
            config,
            store,
            clients: Default::default(),
            ls_subscriptions: Default::default(),
            subscribers: Default::default(),
            subscriptions: Default::default(),
            client_subscriptions: Default::default(),
            client_ls_subscriptions: Default::default(),
            pending_subscription_count_change: None,
            spub_keys: Default::default(),
            persistent_storage: Default::default(),
            followers: Default::default(),
        }
    }

    pub(crate) fn with_config(config: Config) -> Worterbuch {
        Worterbuch::new(config, Store::default())
    }

    #[instrument(level = Level::DEBUG, skip(store, config))]
    pub(crate) fn with_store(store: Store, config: Config) -> Worterbuch {
        debug!("Loaded persisted store with {} entries.", store.len());
        Worterbuch::new(config, store)
    }

    #[cfg(feature = "sqlite")]
    pub(crate) fn into_store(self) -> Store {
        self.store
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn clients(&self) -> &HashMap<ClientId, ClientInfo> {
        &self.clients
    }

    pub fn len(&self) -> usize {
        self.store.len()
    }

    #[instrument(level = Level::TRACE, skip(self))]
    pub fn get(&self, key: &Key) -> WorterbuchResult<Value> {
        trace!(enter = "get");
        let path: Vec<RegularKeySegment> = parse_segments(key)?;

        match self.store.get(&path) {
            Some(value) => {
                trace!(exit = "get");
                Ok(value.to_owned())
            }
            None => {
                trace!(exit = "get");
                Err(WorterbuchError::NoSuchValue(key.to_owned()))
            }
        }
    }

    #[instrument(level = Level::TRACE, skip(self,))]
    pub fn cget(&self, key: &Key) -> WorterbuchResult<(Value, CasVersion)> {
        let path: Vec<RegularKeySegment> = parse_segments(key)?;

        match self.store.cget(&path) {
            Some((value, version)) => Ok((value.to_owned(), version)),
            None => Err(WorterbuchError::NoSuchValue(key.to_owned())),
        }
    }

    #[instrument(level = Level::TRACE, skip(self, value))]
    pub async fn set(
        &mut self,
        key: Key,
        value: Value,
        force: bool,
        trace_data: TraceData,
    ) -> WorterbuchResult<()> {
        let cause = Trace::client_request(Method::Set, &trace_data);
        self.internal_set(key, value, trace_data.client_id(), cause, force)
            .await
    }

    #[instrument(level = Level::TRACE, skip(self, value))]
    pub(crate) async fn internal_set(
        &mut self,
        key: Key,
        value: Value,
        client_id: ClientId,
        cause: Trace,
        force: bool,
    ) -> WorterbuchResult<()> {
        trace!(enter = "internal_set");
        check_for_read_only_key(&key, client_id)?;

        let path: Vec<RegularKeySegment> = parse_segments(&key)?;

        let (changed, ls_subscribers) = self.store.insert_plain(&path, value.clone(), force)?;

        self.persistent_storage
            .update_value(&key, &ValueEntry::Plain(value.clone()), Some(client_id))
            .await
            .map_err(|e| {
                WorterbuchError::IoError(
                    io::Error::other(e),
                    "Failed to insert value into persistent storage".to_owned(),
                )
            })?;

        self.notify_followers(
            client_id,
            ClientWriteCommand::Set(key.clone(), value.clone()),
            cause.clone(),
            false,
        )
        .await;
        if let Some(ls_subscribers) = ls_subscribers {
            trace!("Notifying ls subscribers …");
            self.notify_ls_subscribers(ls_subscribers, cause.clone())
                .await;
            trace!("Notifying ls subscribers done.");
        }
        self.notify_subscribers(&path, &key, &value, changed, false, cause)
            .await;

        trace!(exit = "internal_set");
        Ok(())
    }

    pub async fn cset(
        &mut self,
        key: Key,
        value: Value,
        version: CasVersion,
        force: bool,
        trace_data: TraceData,
    ) -> WorterbuchResult<()> {
        let trace = Trace::client_request(Method::CSet, &trace_data);
        self.internal_cset(key, value, version, trace_data.client_id(), trace, force)
            .await
    }

    pub(crate) async fn internal_cset(
        &mut self,
        key: Key,
        value: Value,
        version: CasVersion,
        client_id: ClientId,
        cause: Trace,
        force: bool,
    ) -> WorterbuchResult<()> {
        check_for_read_only_key(&key, client_id)?;

        let path: Vec<RegularKeySegment> = parse_segments(&key)?;

        let (changed, ls_subscribers) =
            self.store
                .insert_cas(&path, value.clone(), version, force)?;

        self.persistent_storage
            .update_value(
                &key,
                &ValueEntry::Cas(value.clone(), version),
                Some(client_id),
            )
            .await
            .map_err(|e| {
                WorterbuchError::IoError(
                    io::Error::other(e),
                    "Failed to insert value into persistent storage".to_owned(),
                )
            })?;

        self.notify_followers(
            client_id,
            ClientWriteCommand::CSet(key.clone(), value.clone(), version),
            cause.clone(),
            false,
        )
        .await;
        if let Some(ls_subscribers) = ls_subscribers {
            trace!("Notifying ls subscribers …");
            self.notify_ls_subscribers(ls_subscribers, cause.clone())
                .await;
            trace!("Notifying ls subscribers done.");
        }
        self.notify_subscribers(&path, &key, &value, changed, false, cause)
            .await;

        Ok(())
    }

    pub async fn spub_init(&mut self, key: Key, trace_data: TraceData) -> WorterbuchResult<()> {
        check_for_read_only_key(&key, trace_data.client_id())?;
        self.store_key(trace_data.client_id(), trace_data.transaction_id, key);

        Ok(())
    }

    pub async fn spub(
        &mut self,
        value: Value,
        client_id: ClientId,
        trace_data: TraceData,
    ) -> WorterbuchResult<()> {
        if let Some(key) = self.lookup_key(trace_data.client_id(), trace_data.transaction_id) {
            self.publish(key, value, client_id, trace_data).await
        } else {
            Err(WorterbuchError::NoPubStream(trace_data.transaction_id))
        }
    }

    pub async fn publish(
        &mut self,
        key: Key,
        value: Value,
        client_id: ClientId,
        trace_data: TraceData,
    ) -> WorterbuchResult<()> {
        let cause = Trace::client_request(Method::Publish, &trace_data);
        self.internal_publish(key, value, client_id, cause).await
    }

    pub(crate) async fn internal_publish(
        &mut self,
        key: String,
        value: Value,
        client_id: ClientId,
        cause: Trace,
    ) -> Result<(), WorterbuchError> {
        trace!(enter = "internal_publish");
        let path: Vec<RegularKeySegment> = parse_segments(&key)?;
        self.notify_followers(
            client_id,
            ClientWriteCommand::Publish(key.clone(), value.clone()),
            cause.clone(),
            false,
        )
        .await;
        self.notify_subscribers(&path, &key, &value, true, false, cause)
            .await;

        trace!(exit = "internal_publish");
        Ok(())
    }

    pub fn pget(&self, pattern: &str) -> WorterbuchResult<KeyValuePairs> {
        let path: Vec<KeySegment> = KeySegment::parse(pattern);
        Ok(self.store.get_matches(&path)?)
    }

    pub async fn subscribe(
        &mut self,
        key: Key,
        flags: SubscriptionFlags,
        trace_data: TraceData,
    ) -> WorterbuchResult<Subscription> {
        let trace = Trace::client_request(Method::Subscribe, &trace_data);
        self.internal_subscribe(
            trace_data.client_id(),
            trace_data.transaction_id,
            trace,
            key,
            flags,
        )
        .await
    }

    pub(crate) async fn internal_subscribe(
        &mut self,
        client_id: ClientId,
        transaction_id: TransactionId,
        cause: Trace,
        key: Key,
        flags: SubscriptionFlags,
    ) -> WorterbuchResult<Subscription> {
        let path: Vec<KeySegment> = KeySegment::parse(&key);
        let (tx, rx) = channel(self.config.channel_buffer_size);
        let subscription = SubscriptionId::new(client_id, transaction_id);
        let subscriber = Subscriber::new(
            subscription.clone(),
            path.clone(),
            EventSender::State(tx.clone()),
            flags.unique,
            flags.send_traces,
        );
        self.subscribers.add_subscriber(&path, subscriber);

        if !flags.live_only {
            let matches = match self.get(&key) {
                Ok(value) => Some(value),
                Err(WorterbuchError::NoSuchValue(_)) => None,
                Err(e) => return Err(e),
            };

            let cause = if flags.send_traces {
                Some(cause.clone())
            } else {
                None
            };
            if let Some(value) = matches {
                tx.send((StateEvent::Value(value), cause))
                    .await
                    .expect("rx is neither closed nor dropped");
            }
        }
        let subscription_id = SubscriptionId::new(client_id, transaction_id);
        self.add_subscription(subscription_id, path);
        self.subscription_count_changed(&cause);

        let mut client_subs = 0;
        if let Some(client) = self.clients.get_mut(&client_id) {
            client_subs = client.subscriptions.saturating_add(1);
            client.subscriptions = client_subs;
        }

        debug!("Total subscriptions: {}", self.subscriptions.len());

        if self.config.extended_monitoring
            && key != SYSTEM_TOPIC_ROOT
            && !key.starts_with(SYSTEM_TOPIC_ROOT_PREFIX)
            && client_id != INTERNAL_CLIENT_ID
        {
            let subs_key = topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_SUBSCRIPTIONS
            );
            if let Err(e) = self
                .internal_set(
                    topic!(subs_key, key),
                    json!(transaction_id),
                    INTERNAL_CLIENT_ID,
                    Trace::InternalAction(InternalAction::SubscriptionsChanged {
                        cause: Box::new(cause.clone()),
                    }),
                    true,
                )
                .await
            {
                debug!("Error in subscription monitoring: {e}");
            }
            self.update_subscription_count(subs_key, client_subs, cause)
                .await;
        }

        Ok((rx, subscription))
    }

    pub async fn psubscribe(
        &mut self,
        pattern: RequestPattern,
        flags: SubscriptionFlags,
        trace_data: TraceData,
    ) -> WorterbuchResult<PSubscription> {
        let trace = Trace::client_request(Method::PSubscribe, &trace_data);
        self.internal_psubscribe(
            trace_data.client_id(),
            trace_data.transaction_id,
            trace,
            pattern,
            flags,
        )
        .await
    }

    pub(crate) async fn internal_psubscribe(
        &mut self,
        client_id: ClientId,
        transaction_id: TransactionId,
        cause: Trace,
        pattern: RequestPattern,
        flags: SubscriptionFlags,
    ) -> WorterbuchResult<PSubscription> {
        let path: Vec<KeySegment> = KeySegment::parse(&pattern);
        let (tx, rx) = channel(self.config.channel_buffer_size);
        let subscription = SubscriptionId::new(client_id, transaction_id);
        let subscriber = Subscriber::new(
            subscription.clone(),
            path.clone().into_iter().map(|s| s.to_owned()).collect(),
            EventSender::PState(tx.clone()),
            flags.unique,
            flags.send_traces,
        );
        self.subscribers.add_subscriber(&path, subscriber);
        if !flags.live_only {
            let matches = self.pget(&pattern)?;
            let cause = if flags.send_traces {
                Some(cause.clone())
            } else {
                None
            };
            tx.send((PStateEvent::KeyValuePairs(matches), cause))
                .await
                .expect("rx is neither closed nor dropped");
        }
        let subscription_id = SubscriptionId::new(client_id, transaction_id);
        self.add_subscription(subscription_id, path);
        self.subscription_count_changed(&cause);
        let mut client_subs = 0;
        if let Some(client) = self.clients.get_mut(&client_id) {
            client_subs = client.subscriptions.saturating_add(1);
            client.subscriptions = client_subs;
        }

        debug!("Total subscriptions: {}", self.subscriptions.len());

        if self.config.extended_monitoring
            && pattern != "#"
            && pattern != SYSTEM_TOPIC_ROOT
            && !pattern.starts_with(SYSTEM_TOPIC_ROOT_PREFIX)
            && client_id != INTERNAL_CLIENT_ID
        {
            let subs_key = topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_SUBSCRIPTIONS
            );
            if let Err(e) = self
                .internal_set(
                    topic!(subs_key, escape_wildcards(&pattern)),
                    json!(transaction_id),
                    INTERNAL_CLIENT_ID,
                    Trace::InternalAction(InternalAction::SubscriptionsChanged {
                        cause: Box::new(cause.clone()),
                    }),
                    true,
                )
                .await
            {
                debug!("Error in subscription monitoring: {e}");
            }
            self.update_subscription_count(subs_key, client_subs, cause)
                .await;
        }

        Ok((rx, subscription))
    }

    fn subscription_count_changed(&mut self, cause: &Trace) {
        if self.config.extended_monitoring {
            self.pending_subscription_count_change = Some(cause.clone());
        }
    }

    /// Called periodically to publish monitoring data that would be too expensive to update
    /// on every change.
    pub(crate) async fn tick(&mut self) {
        if let Some(cause) = self.pending_subscription_count_change.take()
            && let Err(e) = self
                .internal_set(
                    topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_SUBSCRIPTIONS),
                    json!(self.subscriptions.len()),
                    INTERNAL_CLIENT_ID,
                    Trace::InternalAction(InternalAction::SubscriptionsChanged {
                        cause: Box::new(cause),
                    }),
                    true,
                )
                .await
        {
            debug!("Error in subscription monitoring: {e}");
        }
    }

    fn add_subscription(&mut self, subscription_id: SubscriptionId, path: Vec<KeySegment>) {
        index_subscription(&mut self.client_subscriptions, &subscription_id);
        self.subscriptions.insert(subscription_id, path);
    }

    fn remove_subscription(&mut self, subscription_id: &SubscriptionId) -> Option<Vec<KeySegment>> {
        unindex_subscription(&mut self.client_subscriptions, subscription_id);
        self.subscriptions.remove(subscription_id)
    }

    fn add_ls_subscription(
        &mut self,
        subscription_id: SubscriptionId,
        path: Vec<RegularKeySegment>,
    ) {
        index_subscription(&mut self.client_ls_subscriptions, &subscription_id);
        self.ls_subscriptions.insert(subscription_id, path);
    }

    fn remove_ls_subscription(
        &mut self,
        subscription_id: &SubscriptionId,
    ) -> Option<Vec<RegularKeySegment>> {
        unindex_subscription(&mut self.client_ls_subscriptions, subscription_id);
        self.ls_subscriptions.remove(subscription_id)
    }

    async fn update_subscription_count(
        &mut self,
        subs_key: String,
        client_subs: usize,
        cause: Trace,
    ) {
        if client_subs > 0 {
            if let Err(e) = self
                .internal_set(
                    topic!(subs_key),
                    json!(client_subs),
                    INTERNAL_CLIENT_ID,
                    Trace::InternalAction(InternalAction::SubscriptionsChanged {
                        cause: Box::new(cause.clone()),
                    }),
                    true,
                )
                .await
            {
                debug!("Error in subscription monitoring: {e}");
            }
        } else if let Err(e) = self
            .internal_delete(
                topic!(subs_key),
                INTERNAL_CLIENT_ID,
                Trace::InternalAction(InternalAction::SubscriptionsChanged {
                    cause: Box::new(cause),
                }),
            )
            .await
        {
            debug!("Error in subscription monitoring: {e}");
        }
    }

    pub async fn subscribe_ls(
        &mut self,
        parent: Option<Key>,
        send_traces: bool,
        trace_data: TraceData,
    ) -> WorterbuchResult<LsSubscription> {
        let trace = Trace::client_request(Method::LsSubscribe, &trace_data);
        let children = self.ls(&parent).unwrap_or_else(|_| Vec::new());
        let path: Vec<RegularKeySegment> = parent
            .map(|p| p.split('/').map(ToOwned::to_owned).collect())
            .unwrap_or_default();
        let (tx, rx) = channel(self.config.channel_buffer_size);
        let subscription = SubscriptionId::new(trace_data.client_id(), trace_data.transaction_id);
        let subscriber =
            LsSubscriber::new(subscription.clone(), path.clone(), tx.clone(), send_traces);
        self.store.add_ls_subscriber(&path, subscriber);
        tx.send((children, Some(trace.clone())))
            .await
            .expect("rx is neither closed nor dropped");
        let subscription_id =
            SubscriptionId::new(trace_data.client_id(), trace_data.transaction_id);
        self.add_ls_subscription(subscription_id, path);
        debug!("Total ls subscriptions: {}", self.ls_subscriptions.len());
        Ok((rx, subscription))
    }

    #[instrument(level=Level::TRACE, skip(self))]
    pub fn export(
        &mut self,
    ) -> (
        StoreNode,
        HashMap<ClientId, GraveGoods>,
        HashMap<ClientId, LastWill>,
    ) {
        let store = self.store.export();
        let grave_goods = self.grave_goods();
        let last_will = self.last_wills();

        (store, grave_goods, last_will)
    }

    /// Like [`Self::export`], but the exported store additionally contains the leader-owned parts
    /// of `$SYS` that proxies mirror (see [`crate::store::LEADER_OWNED_SYS_TOPICS`]).
    pub fn export_for_proxy(
        &mut self,
    ) -> (
        StoreNode,
        HashMap<ClientId, GraveGoods>,
        HashMap<ClientId, LastWill>,
    ) {
        let store = self.store.export_for_proxy();
        let grave_goods = self.grave_goods();
        let last_will = self.last_wills();

        (store, grave_goods, last_will)
    }

    #[instrument(level=Level::TRACE, skip(self))]
    pub fn export_for_persistence(&mut self) -> Export {
        let store = self.store.export_for_persistence();
        let grave_goods = self.grave_goods();
        let last_will = self.last_wills();
        (json!(store), grave_goods, last_will)
    }

    pub async fn import(
        &mut self,
        json: &str,
        transaction_id: TransactionId,
        client_info: protocol::v1::ClientInfo,
    ) -> WorterbuchResult<Vec<(String, (ValueEntry, bool))>> {
        debug!("Parsing store data …");
        let store: PersistedStore = from_str(json).map_err(|e| {
            WorterbuchError::SerDeError(e, "Error parsing JSON during import".to_owned())
        })?;
        debug!("Done. Merging nodes …");

        let client_id = client_info.client_id;
        let trace_data = TraceData::new(transaction_id, client_info);
        let cause = Trace::client_request(Method::Import, &trace_data);

        self.internal_import(store, client_id, cause).await
    }

    pub(crate) async fn internal_import(
        &mut self,
        store: PersistedStore,
        client_id: ClientId,
        cause: Trace,
    ) -> Result<Vec<(String, (ValueEntry, bool))>, WorterbuchError> {
        let imported_values = self.store.merge(store.data.clone());

        self.notify_followers(
            client_id,
            ClientWriteCommand::Import(store),
            cause.clone(),
            false,
        )
        .await;

        for (key, (val, changed)) in &imported_values {
            if *changed {
                self.persistent_storage
                    .update_value(key, val, None)
                    .await
                    .map_err(|e| {
                        WorterbuchError::IoError(
                            io::Error::other(e),
                            "Failed to insert value into persistent storage".to_owned(),
                        )
                    })?;
            }

            let path: Vec<RegularKeySegment> = parse_segments(key)?;

            self.notify_subscribers(&path, key, val.as_ref(), *changed, false, cause.clone())
                .await;
        }

        Ok(imported_values)
    }

    pub async fn unsubscribe(&mut self, trace_data: TraceData) -> WorterbuchResult<()> {
        let trace = Trace::client_request(Method::Unsubscribe, &trace_data);
        let subscription = SubscriptionId::new(trace_data.client_id(), trace_data.transaction_id);
        self.do_unsubscribe(&subscription, trace_data.client_id(), trace, true)
            .await
    }

    /// `update_client_entries` controls whether the client's subscription entries under `$SYS`
    /// are updated. It can be set to false when those entries are going to be removed anyway.
    async fn do_unsubscribe(
        &mut self,
        subscription: &SubscriptionId,
        client_id: ClientId,
        cause: Trace,
        update_client_entries: bool,
    ) -> WorterbuchResult<()> {
        if let Some(path) = self.remove_subscription(subscription) {
            let mut client_subs = 0;
            if let Some(client) = self.clients.get_mut(&client_id) {
                client_subs = client.subscriptions.saturating_sub(1);
                client.subscriptions = client_subs;
            }
            self.subscription_count_changed(&cause);
            if update_client_entries
                && self.config.extended_monitoring
                && path[0] != KeySegment::MultiWildcard
                && path[0].deref() != SYSTEM_TOPIC_ROOT
                && client_id != INTERNAL_CLIENT_ID
            {
                let subs_key = topic!(
                    SYSTEM_TOPIC_ROOT,
                    SYSTEM_TOPIC_CLIENTS,
                    client_id,
                    SYSTEM_TOPIC_SUBSCRIPTIONS
                );
                if let Err(e) = self
                    .internal_delete(
                        topic!(
                            subs_key,
                            escape_wildcards(
                                &path
                                    .iter()
                                    .map(ToString::to_string)
                                    .collect::<Vec<String>>()
                                    .join("/")
                            )
                        ),
                        INTERNAL_CLIENT_ID,
                        Trace::InternalAction(InternalAction::SubscriptionsChanged {
                            cause: Box::new(cause.clone()),
                        }),
                    )
                    .await
                {
                    match e {
                        WorterbuchError::NoSuchValue(_) => (/* will happen on disconnect */),
                        _ => debug!("Error in subscription monitoring: {e}"),
                    }
                }
                self.update_subscription_count(subs_key, client_subs, cause.clone())
                    .await;
            }
            debug!("Remaining subscriptions: {}", self.subscriptions.len());

            if self.subscribers.unsubscribe(&path, subscription) {
                Ok(())
            } else {
                Err(WorterbuchError::NotSubscribed)
            }
        } else {
            Err(WorterbuchError::NotSubscribed)
        }
    }

    pub fn unsubscribe_ls(
        &mut self,
        client_id: ClientId,
        transaction_id: TransactionId,
    ) -> WorterbuchResult<()> {
        let subscription = SubscriptionId::new(client_id, transaction_id);
        self.do_unsubscribe_ls(&subscription)
    }

    fn do_unsubscribe_ls(&mut self, subscription: &SubscriptionId) -> WorterbuchResult<()> {
        if let Some(path) = self.remove_ls_subscription(subscription) {
            debug!(
                "Remaining ls subscriptions: {}",
                self.ls_subscriptions.len()
            );
            if self.store.unsubscribe_ls(&path, subscription) {
                Ok(())
            } else {
                Err(WorterbuchError::NotSubscribed)
            }
        } else {
            Err(WorterbuchError::NotSubscribed)
        }
    }

    async fn notify_subscribers(
        &mut self,
        path: &[RegularKeySegment],
        key: &Key,
        value: &Value,
        value_changed: bool,
        deleted: bool,
        trace: Trace,
    ) {
        trace!("Notifying subscribers …");

        let subscribers = self.subscribers.get_subscribers(path);

        let filtered_subscribers: Vec<&Subscriber> = subscribers
            .into_iter()
            .filter(|s| value_changed || !s.is_unique())
            .collect();

        let len = filtered_subscribers.len();
        trace!(key, "Calling {} subscribers …", len);
        // subscribers are only borrowed while sending, the ones that could not be reached are
        // removed afterwards
        let mut failed = Vec::new();
        for subscriber in filtered_subscribers {
            if subscriber.is_pstate_subscriber() {
                let kvps = vec![KeyValuePair::of(key, value)];
                if let Err(e) = if deleted {
                    subscriber
                        .send_pstate(PStateEvent::Deleted(kvps), trace.clone())
                        .await
                } else {
                    subscriber
                        .send_pstate(PStateEvent::KeyValuePairs(kvps), trace.clone())
                        .await
                } {
                    debug!("Error calling subscriber: {e}");
                    failed.push(subscriber.clone());
                }
            } else {
                let value = value.to_owned();
                if let Err(e) = if deleted {
                    subscriber
                        .send_state(StateEvent::Deleted(value), trace.clone())
                        .await
                } else {
                    subscriber
                        .send_state(StateEvent::Value(value), trace.clone())
                        .await
                } {
                    debug!("Error calling subscriber: {e}");
                    failed.push(subscriber.clone());
                }
            }
        }

        for subscriber in &failed {
            self.subscribers.remove_subscriber(subscriber);
        }

        trace!("Calling {} subscribers done.", len);
        trace!("Notifying subscribers done.");
    }

    async fn notify_ls_subscribers(
        &mut self,
        ls_subscribers: Vec<(Vec<LsSubscriber>, Vec<String>)>,
        trace: Trace,
    ) {
        let len = ls_subscribers.len();
        trace!("Calling {} ls subscribers …", len);
        for (subscribers, new_children) in ls_subscribers {
            for subscriber in subscribers {
                if let Err(e) = subscriber.send(new_children.clone(), trace.clone()).await {
                    debug!("Error calling subscriber: {e}");
                    self.store.remove_ls_subscriber(subscriber);
                }
            }
        }
        trace!("Calling {} ls subscribers done.", len);
    }

    #[instrument(level = Level::TRACE, skip_all)]
    async fn notify_followers(
        &mut self,
        client_id: ClientId,
        command: ClientWriteCommand,
        trace: Trace,
        ignore_sys_checks: bool,
    ) {
        if !self.is_leader() {
            return;
        }

        debug!("Notifying followers of state change");

        let len = self.followers.len();
        if len == 0 {
            trace!("No followers to notify.");
            return;
        }

        let msg = ClusterStateChange {
            client_id,
            trace,
            command,
        };
        trace!("Forwarding state change to {} followers/proxies", len);
        let mut dead: Option<Vec<SocketAddr>> = None;
        for follower in &self.followers {
            if !follower.is_interested(&msg, ignore_sys_checks) {
                trace!(
                    "Follower/proxy {} is not interested in the state change.",
                    follower.addr
                );
                continue;
            }

            if follower.tx.send(msg.clone()).await.is_err() {
                error!("Error forwarding state change to follower/proxy");
                match dead.take() {
                    Some(mut the_dead) => {
                        the_dead.push(follower.addr);
                        dead = Some(the_dead);
                    }
                    None => {
                        let new_dead = vec![follower.addr];
                        dead = Some(new_dead);
                    }
                }
            }
        }
        if let Some(dead) = dead {
            self.followers.retain(|f| {
                let remove = dead.contains(&f.addr);
                if remove {
                    warn!("Removing dead follower/proxy {}", f.addr);
                }
                !remove
            });
        }
        trace!("Forwarding state change to {} followers/proxies done.", len);
    }

    pub async fn delete(
        &mut self,
        key: Key,
        transaction_id: TransactionId,
        client_info: protocol::v1::ClientInfo,
    ) -> WorterbuchResult<Value> {
        let client_id = client_info.client_id;
        let cause = Trace::ClientRequest {
            transaction_id,
            method: Method::Delete,
            client_info,
        };
        self.internal_delete(key, client_id, cause).await
    }

    pub(crate) async fn internal_delete(
        &mut self,
        key: Key,
        client_id: ClientId,
        cause: Trace,
    ) -> WorterbuchResult<Value> {
        check_for_read_only_key(&key, client_id)?;

        let path: Vec<RegularKeySegment> = parse_segments(&key)?;

        match self.store.delete(&path)? {
            Some((value, ls_subscribers)) => {
                self.persistent_storage
                    .delete_value(&key, Some(client_id))
                    .await
                    .map_err(|e| {
                        WorterbuchError::IoError(
                            io::Error::other(e),
                            "Failed to remove value from persistent storage".to_owned(),
                        )
                    })?;

                self.notify_followers(
                    client_id,
                    ClientWriteCommand::Delete(key.clone()),
                    cause.clone(),
                    false,
                )
                .await;
                if let Some(ls_subscribers) = ls_subscribers {
                    self.notify_ls_subscribers(ls_subscribers, cause.clone())
                        .await;
                }
                self.notify_subscribers(&path, &key, &value, true, true, cause)
                    .await;
                Ok(value)
            }
            None => Err(WorterbuchError::NoSuchValue(key)),
        }
    }

    pub async fn pdelete(
        &mut self,
        pattern: RequestPattern,
        transaction_id: TransactionId,
        client_info: protocol::v1::ClientInfo,
    ) -> WorterbuchResult<KeyValuePairs> {
        let client_id = client_info.client_id;
        let cause = Trace::ClientRequest {
            transaction_id,
            method: Method::PDelete,
            client_info,
        };
        self.internal_pdelete(pattern, client_id, cause).await
    }

    pub(crate) async fn internal_pdelete(
        &mut self,
        pattern: RequestPattern,
        client_id: ClientId,
        cause: Trace,
    ) -> Result<Vec<KeyValuePair>, WorterbuchError> {
        check_for_read_only_key(&pattern, client_id)?;

        let path: Vec<KeySegment> = KeySegment::parse(&pattern);

        let (deleted, ls_subscribers) = self.store.delete_matches(&path)?;

        if let Some(client_id) = is_client_sys_wildcard_topic(&pattern) {
            debug!(
                "Removing grave goods and last will for client {client_id} from persistent storage …"
            );
            self.persistent_storage
                .remove_grave_goods_and_last_will(client_id)
                .await
                .map_err(|e| {
                    WorterbuchError::IoError(
                        io::Error::other(e),
                        "Failed to remove grave goods and last will".to_owned(),
                    )
                })?;
        }

        self.notify_followers(
            client_id,
            ClientWriteCommand::PDelete(pattern.clone()),
            cause.clone(),
            false,
        )
        .await;
        for kvp in &deleted {
            self.persistent_storage
                .delete_value(&kvp.key, Some(client_id))
                .await
                .map_err(|e| {
                    WorterbuchError::IoError(
                        io::Error::other(e),
                        "Failed to remove value from persistent storage".to_owned(),
                    )
                })?;

            let path = parse_segments(&kvp.key)?;
            self.notify_subscribers(&path, &kvp.key, &kvp.value, true, true, cause.clone())
                .await;
        }
        if let Some(ls_subscribers) = ls_subscribers {
            self.notify_ls_subscribers(ls_subscribers, cause).await;
        }

        #[cfg(not(feature = "jemalloc"))]
        mem_tools::schedule_trim();

        Ok(deleted)
    }

    #[instrument(level = Level::TRACE, skip(self))]
    pub async fn lock(
        &mut self,
        key: Key,
        transaction_id: TransactionId,
        client_info: protocol::v1::ClientInfo,
    ) -> WorterbuchResult<LockLostReceiver> {
        let client_id = client_info.client_id;

        let trace = Trace::ClientRequest {
            transaction_id,
            method: Method::Lock,
            client_info,
        };

        self.internal_lock(key, client_id, trace).await
    }

    #[instrument(level = Level::TRACE, skip(self))]
    async fn internal_lock(
        &mut self,
        key: Key,
        client_id: ClientId,
        trace: Trace,
    ) -> WorterbuchResult<LockLostReceiver> {
        trace!(enter = "internal_lock");
        let path: Box<[RegularKeySegment]> = parse_segments(&key)?.into();

        let rx = self.store.lock(client_id, path)?;

        self.locked(Some(client_id), &key, trace).await;

        trace!(exit = "internal_lock");
        Ok(rx)
    }

    #[instrument(level = Level::TRACE, skip(self))]
    pub async fn acquire_lock(
        &mut self,
        key: Key,
        transaction_id: TransactionId,
        client_info: protocol::v1::ClientInfo,
    ) -> WorterbuchResult<(LockAcquiredReceiver, LockLostReceiver)> {
        let client_id = client_info.client_id;

        let trace = Trace::ClientRequest {
            transaction_id,
            method: Method::AcquireLock,
            client_info,
        };

        self.internal_acquire_lock(key, client_id, trace).await
    }

    #[instrument(level = Level::TRACE, skip(self))]
    async fn internal_acquire_lock(
        &mut self,
        key: Key,
        client_id: ClientId,
        trace: Trace,
    ) -> WorterbuchResult<(LockAcquiredReceiver, LockLostReceiver)> {
        trace!(enter = "internal_acquire_lock");
        let path: Box<[RegularKeySegment]> = parse_segments(&key)?.into();

        let (acquired_rx, lost_rx, client_id) = self.store.acquire_lock(client_id, path);

        self.locked(client_id, &key, trace).await;

        trace!(exit = "internal_acquire_lock");
        Ok((acquired_rx, lost_rx))
    }

    async fn locked(&mut self, client_id: Option<ClientId>, key: &str, cause: Trace) {
        if self.config.extended_monitoring {
            if let Some(client_id) = client_id {
                if let Err(e) = self
                    .internal_set(
                        topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_LOCKS, escape_wildcards(key)),
                        json!(client_id),
                        INTERNAL_CLIENT_ID,
                        Trace::InternalAction(InternalAction::LocksChanged {
                            cause: Box::new(cause.clone()),
                        }),
                        true,
                    )
                    .await
                {
                    error!("Error updating client locks: {e}");
                };
            } else if let Err(e) = self
                .internal_delete(
                    topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_LOCKS, escape_wildcards(key)),
                    INTERNAL_CLIENT_ID,
                    Trace::InternalAction(InternalAction::LocksChanged {
                        cause: Box::new(cause.clone()),
                    }),
                )
                .await
            {
                error!("Error updating client locks: {e}");
            }
        }
    }

    pub async fn release_lock(
        &mut self,
        key: Key,
        transaction_id: TransactionId,
        client_info: protocol::v1::ClientInfo,
    ) -> WorterbuchResult<()> {
        let client_id = client_info.client_id;
        let path: Box<[RegularKeySegment]> = parse_segments(&key)?.into();

        let trace = Trace::ClientRequest {
            transaction_id,
            method: Method::ReleaseLock,
            client_info,
        };

        let (client_id, _) = self.store.unlock(client_id, &path)?;

        self.locked(client_id, &key, trace).await;

        Ok(())
    }

    pub fn ls(&self, parent: &Option<Key>) -> WorterbuchResult<Vec<RegularKeySegment>> {
        let path = parent
            .as_deref()
            .map_or_else(Vec::new, |p| p.split('/').collect());
        self.ls_path(&path)
    }

    fn ls_path(&self, path: &[&str]) -> WorterbuchResult<Vec<RegularKeySegment>> {
        let children = if path.is_empty() {
            Some(self.store.ls_root())
        } else {
            self.store.ls(path)
        };

        children.map_or_else(
            || Err(WorterbuchError::NoSuchValue(path.join("/"))),
            Result::Ok,
        )
    }

    pub fn pls(
        &self,
        parent_pattern: &Option<RequestPattern>,
    ) -> WorterbuchResult<Vec<RegularKeySegment>> {
        if let Some(parent_pattern) = parent_pattern {
            let path: Vec<KeySegment> = KeySegment::parse(parent_pattern);
            self.pls_path(&path)
        } else {
            self.ls(&None)
        }
    }

    fn pls_path(&self, path: &[KeySegment]) -> WorterbuchResult<Vec<RegularKeySegment>> {
        let children = if path.is_empty() {
            Ok(self.store.ls_root())
        } else {
            self.store.pls(path)
        };

        children.map_or_else(
            |_| {
                Err(WorterbuchError::IllegalMultiWildcard(
                    path.iter()
                        .map(ToString::to_string)
                        .collect::<Vec<String>>()
                        .join("/"),
                ))
            },
            Result::Ok,
        )
    }

    pub async fn connected(
        &mut self,
        client_info: protocol::v1::ClientInfo,
        remote_addr: Option<SocketAddr>,
        eject: mpsc::Sender<()>,
    ) -> WorterbuchResult<()> {
        let client_id = client_info.client_id;
        debug_assert!(client_id != INTERNAL_CLIENT_ID);

        if self.clients.contains_key(&client_id) {
            return Err(WorterbuchError::ClientIdCollision(client_id));
        }

        let now = SystemTime::now().into();

        self.clients.insert(
            client_id,
            ClientInfo::new(client_info.protocol.clone(), eject),
        );

        let trace = Trace::InternalAction(InternalAction::ClientConnected(client_info.clone()));

        if self.is_leader() {
            self.add_client_system_entries(client_info, remote_addr, now, trace)
                .await;
        }

        Ok(())
    }

    async fn add_client_system_entries(
        &mut self,
        client_info: protocol::v1::ClientInfo,
        remote_addr: Option<SocketAddr>,
        now: DateTime<Utc>,
        trace: Trace,
    ) {
        let client_id = client_info.client_id;

        if let Err(e) = self.set_client_count(trace.clone()).await {
            error!("Error updating client protocol: {e}");
        };

        if let Err(e) = self
            .set_client_protocol(&client_id, &client_info.protocol, trace.clone())
            .await
        {
            error!("Error updating client protocol: {e}");
        };

        if let Err(e) = self
            .set_client_address(&client_id, remote_addr, trace.clone())
            .await
        {
            error!("Error updating client address: {e}");
        }

        if self.config.extended_monitoring
            && client_id != INTERNAL_CLIENT_ID
            && let Err(e) = self.set_client_timestamp(&client_id, now, trace).await
        {
            error!("Error updating client timestamp: {e}");
        }
    }

    async fn remove_client_system_entries(&mut self, client_id: uuid::Uuid, trace: Trace) {
        if let Err(e) = self.set_client_count(trace.clone()).await {
            error!("Error updating client protocol: {e}");
        };

        let client_pattern = topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_CLIENTS, client_id, "#");
        debug!("Deleting {client_pattern}");
        if let Err(e) = self
            .internal_pdelete(client_pattern.clone(), INTERNAL_CLIENT_ID, trace.clone())
            .await
        {
            debug!("Error in subscription monitoring: {e}");
        }
    }

    async fn remove_client_subscription_entries(&mut self, client_id: uuid::Uuid, trace: Trace) {
        if !self.config.extended_monitoring {
            return;
        }
        // `#` also matches the subscription count stored at the parent key itself
        let pattern = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            client_id,
            SYSTEM_TOPIC_SUBSCRIPTIONS,
            "#"
        );
        debug!("Deleting {pattern}");
        if let Err(e) = self
            .internal_pdelete(
                pattern,
                INTERNAL_CLIENT_ID,
                Trace::InternalAction(InternalAction::SubscriptionsChanged {
                    cause: Box::new(trace),
                }),
            )
            .await
        {
            debug!("Error in subscription monitoring: {e}");
        }
    }

    pub async fn protocol_switched(
        &mut self,
        client_info: protocol::v1::ClientInfo,
        protocol: ProtocolMajorVersion,
    ) {
        let client_id = client_info.client_id;
        let trace = Trace::ProtocolSwitch {
            client_info,
            protocol_version: protocol,
        };
        self.internal_protocol_switched(client_id, protocol, trace)
            .await;
    }

    pub(crate) async fn internal_protocol_switched(
        &mut self,
        client_id: ClientId,
        protocol: ProtocolMajorVersion,
        cause: Trace,
    ) {
        if self.clients.contains_key(&client_id)
            && self.config.extended_monitoring
            && client_id != INTERNAL_CLIENT_ID
            && let Err(e) = self
                .set_client_protocol_version(&client_id, protocol, cause)
                .await
        {
            error!("Error updating client protocol version: {e}");
        }
    }

    async fn set_client_count(&mut self, cause: Trace) -> WorterbuchResult<()> {
        let client_count_key = topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_CLIENTS);
        if let Err(e) = self
            .internal_set(
                client_count_key,
                json!(self.clients.len()),
                INTERNAL_CLIENT_ID,
                cause,
                true,
            )
            .await
        {
            error!("Error updating client count: {e}");
        }
        Ok(())
    }

    async fn set_client_protocol(
        &mut self,
        client_id: &ClientId,
        protocol: &Protocol,
        cause: Trace,
    ) -> WorterbuchResult<()> {
        self.internal_set(
            topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_CLIENTS_PROTOCOL
            ),
            json!(protocol),
            INTERNAL_CLIENT_ID,
            cause,
            true,
        )
        .await
    }

    async fn set_client_protocol_version(
        &mut self,
        client_id: &ClientId,
        protocol_version: ProtocolMajorVersion,
        cause: Trace,
    ) -> WorterbuchResult<()> {
        self.internal_set(
            topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_CLIENTS_PROTOCOL_VERSION
            ),
            json!(protocol_version),
            INTERNAL_CLIENT_ID,
            cause,
            true,
        )
        .await
    }

    async fn set_client_address(
        &mut self,
        client_id: &ClientId,
        remote_addr: Option<SocketAddr>,
        cause: Trace,
    ) -> WorterbuchResult<()> {
        let remote_addr = serde_json::to_value(remote_addr).map_err(|e| {
            WorterbuchError::SerDeError(e, "could not convert remote address to value".to_owned())
        })?;
        self.internal_set(
            topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_CLIENTS_ADDRESS
            ),
            remote_addr,
            INTERNAL_CLIENT_ID,
            cause,
            true,
        )
        .await
    }

    async fn set_client_timestamp(
        &mut self,
        client_id: &ClientId,
        timestamp: DateTime<Utc>,
        cause: Trace,
    ) -> WorterbuchResult<()> {
        let timestamp = json!(timestamp.format("%+").to_string());
        self.internal_set(
            topic!(
                SYSTEM_TOPIC_ROOT,
                SYSTEM_TOPIC_CLIENTS,
                client_id,
                SYSTEM_TOPIC_CLIENTS_TIMESTAMP
            ),
            timestamp,
            INTERNAL_CLIENT_ID,
            cause,
            true,
        )
        .await
    }

    pub(crate) fn grave_goods_for_client(&self, client_id: &ClientId) -> Option<GraveGoods> {
        let key = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            client_id,
            SYSTEM_TOPIC_GRAVE_GOODS
        );
        let value = self.get(&key).ok();
        value.and_then(|it| serde_json::from_value(it).ok())
    }

    pub(crate) fn last_will_for_client(&self, client_id: &ClientId) -> Option<LastWill> {
        let key = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            client_id,
            SYSTEM_TOPIC_LAST_WILL
        );
        let value = self.get(&key).ok();
        value.and_then(|it| serde_json::from_value(it).ok())
    }

    pub async fn disconnected(
        &mut self,
        client_info: protocol::v1::ClientInfo,
        remote_addr: Option<SocketAddr>,
    ) {
        let client_id = client_info.client_id;
        debug_assert!(client_id != INTERNAL_CLIENT_ID);

        if let Some(spubs) = self.spub_keys.remove(&client_id) {
            info!(
                "Dropping {} pub stream(s) of client {}.",
                spubs.len(),
                client_id
            );
        }

        let trace = Trace::InternalAction(InternalAction::ClientDisconnected(client_info));

        if let Some(keys) = self.store.unlock_all(client_id)
            && self.config.extended_monitoring
            && !keys.is_empty()
        {
            info!("Dropping locks of client {}.", client_id);
            for (key, (client_id, _)) in keys {
                self.locked(client_id, &key, trace.clone()).await;
            }
        }

        // Grave goods and last wills are only applied by the leader. A proxy hands them to the
        // leader along with the disconnect and receives the resulting changes like any others,
        // so applying them locally as well would apply them twice.
        let (grave_goods, last_wills) = if self.is_leader() {
            (
                self.grave_goods_for_client(&client_id),
                self.last_will_for_client(&client_id),
            )
        } else {
            (None, None)
        };

        self.clients.remove(&client_id);

        let subscription_keys = indexed_subscriptions(&self.client_subscriptions, client_id);
        if !subscription_keys.is_empty() {
            debug!(
                "Removing {} subscription(s) of client {client_id} ({}).",
                subscription_keys.len(),
                remote_addr
                    .map(|it| it.to_string())
                    .unwrap_or_else(|| "<unknown>".to_owned())
            );
        }
        // The client's $SYS subscription entries are removed in one go below, updating them for
        // each individual subscription would be quadratic in the number of subscriptions.
        for subscription in subscription_keys {
            if let Err(e) = self
                .do_unsubscribe(&subscription, client_id, trace.clone(), false)
                .await
            {
                debug!("Inconsistent subscription state: {e}");
            }
        }
        if !self.is_leader() {
            // Subscriptions are handled locally by proxies, so their $SYS entries only exist
            // here. The leader removes all of the client's $SYS entries itself (see below).
            self.remove_client_subscription_entries(client_id, trace.clone())
                .await;
        }

        for subscription in indexed_subscriptions(&self.client_ls_subscriptions, client_id) {
            if let Err(e) = self.do_unsubscribe_ls(&subscription) {
                debug!("Inconsistent ls subscription state: {e}");
            }
        }

        if self.is_leader() {
            self.remove_client_system_entries(client_id, trace.clone())
                .await;
        }

        if let Some(grave_goods) = grave_goods {
            self.apply_grave_goods(grave_goods, trace.clone(), remote_addr)
                .await;
        } else {
            debug!(
                "Client {client_id} ({}) has no grave goods.",
                remote_addr
                    .map(|it| it.to_string())
                    .unwrap_or_else(|| "<unknown>".to_owned())
            );
        }

        if let Some(last_wills) = last_wills {
            self.apply_last_wills(last_wills, trace, remote_addr).await;
        } else {
            debug!(
                "Client {client_id} ({}) has no last will.",
                remote_addr
                    .map(|it| it.to_string())
                    .unwrap_or_else(|| "<unknown>".to_owned())
            );
        }

        #[cfg(not(feature = "jemalloc"))]
        mem_tools::schedule_trim();
    }

    fn store_key(&mut self, client_id: ClientId, transaction_id: TransactionId, key: Key) {
        let keys = match self.spub_keys.entry(client_id) {
            Entry::Occupied(it) => it.into_mut(),
            Entry::Vacant(it) => it.insert(HashMap::new()),
        };
        keys.insert(transaction_id, key);
    }

    fn lookup_key(&self, client_id: ClientId, transaction_id: TransactionId) -> Option<Key> {
        self.spub_keys
            .get(&client_id)
            .and_then(|keys| keys.get(&transaction_id))
            .map(ToOwned::to_owned)
    }

    /// Prepares the initial sync with the leader.
    ///
    /// Followers and proxies do not restore their store from persistence on startup, so on the
    /// first sync after startup (while persistence is still locked) whatever is persisted from a
    /// previous run is outdated and gets cleared. Since the in-memory store is empty at that
    /// point, all synced values are then written to persistence by [`Self::apply_sync_chunk`].
    /// On later syncs (e.g. after re-connecting to a leader) persistence matches the in-memory
    /// store, so only the actual changes need to be written.
    pub(crate) async fn begin_sync(&mut self) -> WorterbuchResult<()> {
        if is_persistence_locked() {
            self.persistent_storage.clear().await.map_err(|e| {
                WorterbuchError::IoError(io::Error::other(e), "Failed to clear storage".to_owned())
            })?;
        }
        Ok(())
    }

    /// Applies one chunk of the initial sync received from the leader (see
    /// [`crate::store::Graft`]). Changes are written to persistent storage and, if `notify` is set,
    /// subscribers are notified about them.
    ///
    /// Grafts for the `$SYS` subtree must not be passed here, they are applied all at once by
    /// [`Self::finish_sync`].
    pub(crate) async fn apply_sync_chunk(
        &mut self,
        grafts: Vec<Graft<ValueEntry>>,
        notify: bool,
    ) -> WorterbuchResult<()> {
        for graft in grafts {
            let diff = self.store.apply_sync_graft(graft);
            self.process_sync_diff(diff, true, notify).await?;
        }
        Ok(())
    }

    /// Completes the initial sync with the leader by replacing the `$SYS` subtree with `sys`.
    ///
    /// Proxies (`retain_local_sys`) keep the parts of their `$SYS` subtree that are not owned by
    /// the leader (see [`crate::store::Store::merge_local_sys_into`]). Followers take the leader's
    /// `$SYS` subtree as it is and drop the persisted grave goods and last wills of all clients
    /// they knew before, since the leader sends them the current ones separately.
    pub(crate) async fn finish_sync(
        &mut self,
        sys: Option<StoreNode>,
        retain_local_sys: bool,
        notify: bool,
    ) -> WorterbuchResult<()> {
        let new_sys = if retain_local_sys {
            let mut data = StoreNode::default();
            if let Some(sys) = sys {
                data.add_or_replace_child(SYSTEM_TOPIC_ROOT.to_owned(), sys);
            }
            let local_clients: Vec<ClientId> = self.clients.keys().copied().collect();
            self.store.merge_local_sys_into(&mut data, &local_clients);
            data.tree.and_then(|mut t| t.remove(SYSTEM_TOPIC_ROOT))
        } else {
            self.drop_persisted_grave_goods_and_last_wills().await?;
            sys
        };

        let diff = self.store.replace_sys_with_diff(new_sys);
        self.store.count_entries();
        // values in $SYS are not persisted (except for grave goods and last wills, which are
        // handled separately)
        self.process_sync_diff(diff, false, notify).await
    }

    async fn drop_persisted_grave_goods_and_last_wills(&mut self) -> WorterbuchResult<()> {
        let mut clients: HashSet<ClientId> = self.grave_goods().into_keys().collect();
        clients.extend(self.last_wills().into_keys());
        for client in clients {
            self.persistent_storage
                .remove_grave_goods_and_last_will(client)
                .await
                .map_err(|e| {
                    WorterbuchError::IoError(
                        io::Error::other(e),
                        "Failed to remove grave goods and last will from persistent storage"
                            .to_owned(),
                    )
                })?;
        }
        Ok(())
    }

    async fn process_sync_diff(
        &mut self,
        diff: StoreDiff<ValueEntry>,
        persist: bool,
        notify: bool,
    ) -> WorterbuchResult<()> {
        for (entry, deleted) in diff
            .removed
            .into_iter()
            .map(|e| (e, true))
            .chain(diff.added.into_iter().map(|e| (e, false)))
        {
            let key = entry.path.join("/");
            if persist {
                if deleted {
                    self.persistent_storage.delete_value(&key, None).await
                } else {
                    self.persistent_storage
                        .update_value(&key, &entry.value, None)
                        .await
                }
                .map_err(|e| {
                    WorterbuchError::IoError(
                        io::Error::other(e),
                        "Failed to update persistent storage".to_owned(),
                    )
                })?;
            }
            if notify {
                self.notify_subscribers(
                    &entry.path,
                    &key,
                    entry.value.as_ref(),
                    true,
                    deleted,
                    Trace::InternalAction(InternalAction::LeaderSync),
                )
                .await;
                if let Some(ls_subscribers) = entry.ls_subscribers {
                    self.notify_ls_subscribers(
                        ls_subscribers,
                        Trace::InternalAction(InternalAction::LeaderSync),
                    )
                    .await;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn apply_all_grave_goods_and_last_wills(&mut self, cause: Trace) {
        self.apply_grave_goods(
            self.grave_goods().values().flatten().cloned().collect(),
            cause.clone(),
            None,
        )
        .await;
        self.apply_last_wills(
            self.last_wills().values().flatten().cloned().collect(),
            cause,
            None,
        )
        .await;
    }

    #[instrument(level=Level::TRACE, skip(self))]
    pub(crate) fn grave_goods(&self) -> HashMap<ClientId, GraveGoods> {
        let pattern = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            KeySegment::Wildcard,
            SYSTEM_TOPIC_GRAVE_GOODS
        );

        let mut ggs = HashMap::new();

        if let Ok(grave_goods) = self.pget(&pattern) {
            for KeyValuePair { key, value } in grave_goods {
                let client_id = key
                    .split('/')
                    .nth(2)
                    .expect(
                        "we know the key is valid because it has to match the requested pattern",
                    )
                    .parse::<ClientId>()
                    .expect("invalid client ID");
                if let Ok(keys) = serde_json::from_value::<Vec<String>>(value) {
                    ggs.insert(client_id, keys);
                }
            }
        }

        ggs
    }

    #[instrument(level=Level::TRACE, skip(self))]
    fn last_wills(&self) -> HashMap<ClientId, LastWill> {
        let pattern = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            KeySegment::Wildcard,
            SYSTEM_TOPIC_LAST_WILL
        );

        let mut lws = HashMap::new();

        if let Ok(last_will) = self.pget(&pattern) {
            for KeyValuePair { key, value } in last_will {
                let client_id = key
                    .split('/')
                    .nth(2)
                    .expect(
                        "we know the key is valid because it has to match the requested pattern",
                    )
                    .parse::<ClientId>()
                    .expect("invalid client ID");
                if let Ok(kvps) = serde_json::from_value::<Vec<KeyValuePair>>(value) {
                    lws.insert(client_id, kvps);
                }
            }
        }

        lws
    }

    #[instrument(level=Level::TRACE, skip(self))]
    pub(crate) async fn apply_grave_goods(
        &mut self,
        grave_goods: GraveGoods,
        cause: Trace,
        remote_addr: Option<SocketAddr>,
    ) {
        debug!(
            "Burying grave goods of client {} ({}).",
            cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
            remote_addr
                .map(|it| it.to_string())
                .unwrap_or_else(|| "<unknown>".to_owned())
        );

        for grave_good in grave_goods {
            debug!(
                "Deleting grave good key of client {} ({}): {} ",
                cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                remote_addr
                    .map(|it| it.to_string())
                    .unwrap_or_else(|| "<unknown>".to_owned()),
                grave_good
            );
            if let Err(e) = self
                .internal_pdelete(
                    grave_good,
                    cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                    Trace::InternalAction(InternalAction::ApplyingGraveGoods {
                        cause: Box::new(cause.clone()),
                    }),
                )
                .await
            {
                error!(
                    "Error burying grave goods for client {}: {}",
                    cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                    e
                );
            }
        }
    }

    #[instrument(level=Level::TRACE,skip(self))]
    pub(crate) async fn apply_last_wills(
        &mut self,
        last_wills: LastWill,
        cause: Trace,
        remote_addr: Option<SocketAddr>,
    ) {
        debug!(
            "Publishing last will of client {} ({}).",
            cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
            remote_addr
                .map(|it| it.to_string())
                .unwrap_or_else(|| "<unknown>".to_owned())
        );

        for last_will in last_wills {
            debug!(
                "Setting last will of client {} ({}): {}",
                cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                remote_addr
                    .map(|it| it.to_string())
                    .unwrap_or_else(|| "<unknown>".to_owned()),
                last_will.key
            );
            if let Err(e) = self
                .internal_set(
                    last_will.key,
                    last_will.value,
                    cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                    Trace::InternalAction(InternalAction::ApplyingLastWill {
                        cause: Box::new(cause.clone()),
                    }),
                    true,
                )
                .await
            {
                error!(
                    "Error setting last will of client {}: {}",
                    cause.client_id().unwrap_or(INTERNAL_CLIENT_ID),
                    e
                );
            }
        }
    }

    pub(crate) fn set_persistent_storage(&mut self, persistent_storage: PersistentStorageImpl) {
        self.persistent_storage = persistent_storage;
    }

    /// Like [`Self::flush`], but does nothing if the persistent storage writes changes in the
    /// background on its own anyway (see [`PersistentStorageImpl::writes_continuously`]). Use this
    /// wherever there is no need to wait until everything is on disk (unlike e.g. on shutdown),
    /// since with a large backlog of changes (e.g. after an initial sync with a leader) waiting
    /// can take a long time.
    pub(crate) async fn flush_unless_continuous(&mut self) -> PersistenceResult<()> {
        if self.persistent_storage.writes_continuously() {
            return Ok(());
        }
        self.flush().await
    }

    pub(crate) async fn flush(&mut self) -> PersistenceResult<()> {
        let mut storage = mem::replace(&mut self.persistent_storage, PersistentStorageImpl::Noop);
        let res = storage.flush(self).await;
        _ = mem::replace(&mut self.persistent_storage, storage);
        res
    }

    pub(crate) fn follower_connected(
        &mut self,
        remote_addr: SocketAddr,
        client_write_tx: mpsc::Sender<ClusterStateChange>,
        is_proxy: bool,
    ) {
        let follower = Follower {
            addr: remote_addr,
            tx: client_write_tx,
            is_proxy,
        };
        self.followers.push(follower);
        info!("Follower/proxy {remote_addr} added.");
    }

    pub(crate) fn follower_disconnected(&mut self, remote_addr: SocketAddr) {
        self.followers.retain(|f| {
            if f.addr == remote_addr {
                info!("Follower/proxy {remote_addr} removed.");
                false
            } else {
                true
            }
        });
    }

    pub(crate) async fn re_grant_locks(&mut self, locks: Locks) -> WorterbuchResult<UpdatedLocks> {
        let mut lost: HashMap<ClientId, Vec<(TransactionId, Key)>> = HashMap::new();
        let mut held: HashMap<ClientId, Vec<(TransactionId, Key)>> = HashMap::new();
        let mut pending: HashMap<
            ClientId,
            Vec<(TransactionId, Key, LockAcquiredReceiver, LockLostReceiver)>,
        > = HashMap::new();

        for (client_id, held_locks) in locks.held {
            for transaction_id in held_locks {
                let Some(key) = locks
                    .keys
                    .get(&client_id)
                    .and_then(|keys| keys.get(&transaction_id))
                else {
                    error!("No lock held for client {client_id} and transaction {transaction_id}");
                    continue;
                };
                match self
                    .internal_lock(
                        key.to_owned(),
                        client_id,
                        Trace::InternalAction(InternalAction::LeaderSync),
                    )
                    .await
                {
                    Ok(_) => {
                        held.entry(client_id)
                            .or_default()
                            .push((transaction_id, key.to_owned()));
                    }
                    Err(WorterbuchError::KeyIsLocked(key)) => {
                        lost.entry(client_id)
                            .or_default()
                            .push((transaction_id, key.to_owned()));
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        for (client_id, requested_locks) in locks.requested {
            for transaction_id in requested_locks {
                let Some(key) = locks
                    .keys
                    .get(&client_id)
                    .and_then(|keys| keys.get(&transaction_id))
                else {
                    error!(
                        "No lock requested for client {client_id} and transaction {transaction_id}"
                    );
                    continue;
                };
                match self
                    .internal_acquire_lock(
                        key.to_owned(),
                        client_id,
                        Trace::InternalAction(InternalAction::LeaderSync),
                    )
                    .await
                {
                    Ok((acquired_rx, lost_rx)) => pending.entry(client_id).or_default().push((
                        transaction_id,
                        key.to_owned(),
                        acquired_rx,
                        lost_rx,
                    )),
                    Err(e) => return Err(e),
                }
            }
        }

        Ok(UpdatedLocks {
            lost,
            held,
            pending,
        })
    }

    pub async fn eject_client(&mut self, client_id: ClientId) -> bool {
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.eject().await
        } else {
            false
        }
    }

    pub(crate) fn client_name(&self, client_id: ClientId) -> Option<String> {
        let key = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            client_id,
            SYSTEM_TOPIC_CLIENT_NAME
        );
        let res = self.get(&key).ok()?;
        if let Value::String(name) = res {
            Some(name)
        } else {
            Some(res.to_string())
        }
    }

    fn is_leader(&self) -> bool {
        match self.config.role {
            ClusterRole::Standalone | ClusterRole::Leader { .. } => true,
            ClusterRole::Follower { .. } | ClusterRole::Proxy { .. } => false,
        }
    }

    pub(crate) async fn update_config_entries(&mut self) -> WorterbuchAppResult<()> {
        if self.config.extended_monitoring
            && let Value::Object(config) = json!(&self.config)
        {
            for (k, v) in config {
                self.internal_set(
                    topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_CONFIG, k),
                    v,
                    INTERNAL_CLIENT_ID,
                    Trace::InternalAction(InternalAction::Startup),
                    true,
                )
                .await
                .wrap("failed to set config system entries")?;
            }
        }
        Ok(())
    }
}

fn check_for_read_only_key(key: &str, client_id: ClientId) -> WorterbuchResult<()> {
    trace!("Checking if key is read-only: {key} for client {client_id}");

    if key.is_empty() {
        trace!("Empty keys are always considered read-only.");
        return Err(WorterbuchError::EmptyKey);
    }

    if client_id == INTERNAL_CLIENT_ID {
        trace!("Modification is made internally by the server, so everything is allowed.");
        return Ok(());
    }

    let path: Vec<&str> = key.split('/').collect();

    if path.is_empty() || path[0] != SYSTEM_TOPIC_ROOT {
        trace!("Path is outside the protected $SYS prefix.");
        return Ok(());
    }

    if path.len() <= 3 || path[1] != SYSTEM_TOPIC_CLIENTS || path[2] != client_id.to_string() {
        trace!("The only writable values are under '$SYS/clients/[client_id]/#'.");
        return Err(WorterbuchError::ReadOnlyKey(key.to_owned()));
    }

    if path[3] == SYSTEM_TOPIC_GRAVE_GOODS
        || path[3] == SYSTEM_TOPIC_LAST_WILL
        || path[3] == SYSTEM_TOPIC_CLIENT_NAME
    {
        trace!("Clients may modify their last will, grave goods or client name at any time.");
        return Ok(());
    }

    // TODO potentially whitelist more fields clients may change

    trace!("Unexpected key pattern.");

    Err(WorterbuchError::ReadOnlyKey(key.to_owned()))
}

fn index_subscription(index: &mut ClientSubscriptionIndex, subscription_id: &SubscriptionId) {
    index
        .entry(subscription_id.client_id)
        .or_default()
        .insert(subscription_id.transaction_id);
}

fn unindex_subscription(index: &mut ClientSubscriptionIndex, subscription_id: &SubscriptionId) {
    if let Entry::Occupied(mut e) = index.entry(subscription_id.client_id) {
        e.get_mut().remove(&subscription_id.transaction_id);
        if e.get().is_empty() {
            e.remove();
        }
    }
}

fn indexed_subscriptions(
    index: &ClientSubscriptionIndex,
    client_id: ClientId,
) -> Vec<SubscriptionId> {
    index
        .get(&client_id)
        .map(|tids| {
            tids.iter()
                .map(|tid| SubscriptionId::new(client_id, *tid))
                .collect()
        })
        .unwrap_or_default()
}

fn escape_wildcards(pattern: &str) -> String {
    pattern.replace('#', "%23").replace('?', "%3F")
}

#[cfg(test)]
mod disconnect_bench;

#[cfg(test)]
mod test {

    #![allow(clippy::as_conversions)]
    #![allow(clippy::unwrap_used)]

    use worterbuch_common::protocol::v1::ClientInfo;

    use super::*;
    use crate::cluster::{
        protocol::{InitStart, LeaderMessage, StateSync},
        sync::{IncrementalSync, SyncError},
    };

    fn tree_from(entries: &[(&str, Value)]) -> StoreNode {
        let data: HashMap<String, Value> = entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        crate::store::dummy_state_store(&data).store
    }

    async fn run_incremental_sync(proxy: bool, chunk_size: usize) -> Worterbuch {
        let mut config = Config::new(None).await.unwrap();
        config.use_persistence = false;
        let mut wb = Worterbuch::with_config(config);
        wb.store.reset(tree_from(&[
            ("a/old", json!(1)),
            ("a/same", json!(2)),
            ("$SYS/other", json!("local")),
            ("$SYS/locks/stale", json!("local")),
        ]));

        let leader = tree_from(&[
            ("a/same", json!(2)),
            ("a/new", json!(3)),
            ("b/c", json!(4)),
            ("$SYS/locks/current", json!("leader")),
        ]);
        let state = StateSync {
            store: leader,
            grave_goods: HashMap::new(),
            last_wills: HashMap::new(),
        };

        let mut sync = IncrementalSync::new(proxy);
        let mut done = false;
        for msg in state.into_messages(chunk_size) {
            assert!(!done, "sync finished before last message");
            done = sync.process(msg, &mut wb).await.unwrap().is_some();
        }
        assert!(done, "sync did not finish");
        wb
    }

    #[tokio::test]
    async fn incremental_sync_keeps_local_sys_on_proxies() {
        for chunk_size in [1, 2, 100] {
            let wb = run_incremental_sync(true, chunk_size).await;
            assert_eq!(
                wb.store.data(),
                &tree_from(&[
                    ("a/same", json!(2)),
                    ("a/new", json!(3)),
                    ("b/c", json!(4)),
                    ("$SYS/other", json!("local")),
                    ("$SYS/locks/current", json!("leader")),
                ]),
                "chunk_size={chunk_size}"
            );
            assert_eq!(wb.store.len(), 5);
        }
    }

    #[tokio::test]
    async fn incremental_sync_replaces_sys_on_followers() {
        for chunk_size in [1, 2, 100] {
            let wb = run_incremental_sync(false, chunk_size).await;
            assert_eq!(
                wb.store.data(),
                &tree_from(&[
                    ("a/same", json!(2)),
                    ("a/new", json!(3)),
                    ("b/c", json!(4)),
                    ("$SYS/locks/current", json!("leader")),
                ]),
                "chunk_size={chunk_size}"
            );
        }
    }

    fn change(command: ClientWriteCommand) -> LeaderMessage {
        LeaderMessage::Mut(ClusterStateChange {
            command,
            client_id: INTERNAL_CLIENT_ID,
            trace: Trace::InternalAction(InternalAction::LeaderSync),
        })
    }

    #[tokio::test]
    async fn changes_received_during_sync_are_applied_after_the_snapshot() {
        for proxy in [true, false] {
            for chunk_size in [1, 2, 100] {
                let mut config = Config::new(None).await.unwrap();
                config.use_persistence = false;
                let mut wb = Worterbuch::with_config(config);
                wb.store.reset(tree_from(&[("a/old", json!(1))]));

                let state = StateSync {
                    store: tree_from(&[
                        ("a/new", json!(3)),
                        ("b/c", json!(4)),
                        ("x/1", json!(5)),
                        ("x/2", json!(6)),
                        ("z/last", json!(7)),
                    ]),
                    grave_goods: HashMap::new(),
                    last_wills: HashMap::new(),
                };
                let mut messages = state.into_messages(chunk_size).into_iter();

                let mut sync = IncrementalSync::new(proxy);
                // start the sync, then receive all changes before any chunk, so every chunk
                // arrives after the changes that were made after its snapshot was taken
                let start = messages.next().unwrap();
                assert!(sync.process(start, &mut wb).await.unwrap().is_none());
                for command in [
                    // a key that is only sent in a later chunk
                    ClientWriteCommand::Set("b/c".to_owned(), json!(40)),
                    ClientWriteCommand::Delete("a/new".to_owned()),
                    ClientWriteCommand::PDelete("x/#".to_owned()),
                    // a key the snapshot doesn't contain; a full graft of the root must not
                    // remove it
                    ClientWriteCommand::Set("m/created".to_owned(), json!(8)),
                    ClientWriteCommand::Set("b/c".to_owned(), json!(41)),
                ] {
                    assert!(
                        sync.process(change(command), &mut wb)
                            .await
                            .unwrap()
                            .is_none()
                    );
                }
                // nothing is applied until the snapshot is complete
                assert!(wb.get(&"m/created".to_owned()).is_err());

                let mut complete = None;
                for msg in messages {
                    assert!(complete.is_none(), "sync finished before last message");
                    complete = sync.process(msg, &mut wb).await.unwrap();
                }
                let complete = complete.expect("sync did not finish");

                // the snapshot is exactly the leader's state when the sync started
                assert_eq!(
                    wb.store.data(),
                    &tree_from(&[
                        ("a/new", json!(3)),
                        ("b/c", json!(4)),
                        ("x/1", json!(5)),
                        ("x/2", json!(6)),
                        ("z/last", json!(7)),
                    ]),
                    "proxy={proxy}, chunk_size={chunk_size}"
                );

                // changes come out in the order they were made
                let commands: Vec<_> = complete
                    .pending_changes
                    .iter()
                    .map(|c| format!("{:?}", c.command))
                    .collect();
                assert_eq!(commands.len(), 5);
                assert!(commands[0].contains("40") && commands[4].contains("41"));

                for change in complete.pending_changes {
                    let ClusterStateChange {
                        command,
                        client_id,
                        trace,
                    } = change;
                    match command {
                        ClientWriteCommand::Set(key, value) => {
                            wb.internal_set(key, value, client_id, trace, true).await
                        }
                        ClientWriteCommand::Delete(key) => {
                            wb.internal_delete(key, client_id, trace).await.map(|_| ())
                        }
                        ClientWriteCommand::PDelete(pattern) => wb
                            .internal_pdelete(pattern, client_id, trace)
                            .await
                            .map(|_| ()),
                        _ => unreachable!(),
                    }
                    .unwrap();
                }

                assert_eq!(
                    wb.store.data(),
                    &tree_from(&[
                        ("b/c", json!(41)),
                        ("m/created", json!(8)),
                        ("z/last", json!(7)),
                    ]),
                    "proxy={proxy}, chunk_size={chunk_size}"
                );
            }
        }
    }

    #[tokio::test]
    async fn changes_before_sync_start_are_rejected() {
        let mut config = Config::new(None).await.unwrap();
        config.use_persistence = false;
        let mut wb = Worterbuch::with_config(config);

        let mut sync = IncrementalSync::new(true);
        assert!(matches!(
            sync.process(
                change(ClientWriteCommand::Set("a".to_owned(), json!(1))),
                &mut wb
            )
            .await,
            Err(SyncError::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn incremental_sync_rejects_unexpected_messages() {
        let mut config = Config::new(None).await.unwrap();
        config.use_persistence = false;
        let mut wb = Worterbuch::with_config(config);

        let mut sync = IncrementalSync::new(true);
        assert!(matches!(
            sync.process(LeaderMessage::InitEnd, &mut wb).await,
            Err(SyncError::Protocol(_))
        ));
        assert!(matches!(
            sync.process(LeaderMessage::InitChunk(Vec::new()), &mut wb)
                .await,
            Err(SyncError::Protocol(_))
        ));

        let start = || {
            LeaderMessage::InitStart(InitStart {
                grave_goods: HashMap::new(),
                last_wills: HashMap::new(),
            })
        };
        let mut sync = IncrementalSync::new(true);
        assert!(sync.process(start(), &mut wb).await.unwrap().is_none());
        assert!(matches!(
            sync.process(start(), &mut wb).await,
            Err(SyncError::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn export_removes_system_keys() {
        let _ = dotenvy::dotenv();
        let mut wb = Worterbuch::with_config(Config::new(None).await.unwrap());
        wb.set(
            "hello/world".to_owned(),
            json!("test"),
            false,
            TraceData::new(
                123,
                ClientInfo {
                    client_id: INTERNAL_CLIENT_ID,
                    protocol: Protocol::Local,
                    client_name: None,
                },
            ),
        )
        .await
        .unwrap();
        wb.set(
            "$SYS/something".to_owned(),
            json!("this should not be exported"),
            false,
            TraceData::new(
                321,
                ClientInfo {
                    client_id: INTERNAL_CLIENT_ID,
                    protocol: Protocol::Http,
                    client_name: None,
                },
            ),
        )
        .await
        .unwrap();
        wb.set(
            "$SYS/clients/17e679d9-a1d5-48ed-a8ec-aee155b90557/graveGoods".to_owned(),
            json!(["this/should/be/exported"]),
            false,
            TraceData::new(
                321,
                ClientInfo {
                    client_id: INTERNAL_CLIENT_ID,
                    protocol: Protocol::Http,
                    client_name: None,
                },
            ),
        )
        .await
        .unwrap();

        let export = wb.export();
        assert_eq!(
            r#"[{"t":{"hello":{"t":{"world":{"v":"test"}}}}},{"17e679d9-a1d5-48ed-a8ec-aee155b90557":["this/should/be/exported"]},{}]"#,
            &serde_json::to_string(&export).unwrap()
        );
    }

    #[tokio::test]
    async fn proxy_removes_client_subscription_entries_on_disconnect() {
        let mut config = Config::new(None).await.unwrap();
        config.use_persistence = false;
        config.extended_monitoring = true;
        config.role = ClusterRole::Proxy {
            leader_addresses: Box::new(["localhost:1234".to_owned()]),
        };
        let mut wb = Worterbuch::with_config(config);

        let client = ClientInfo {
            client_id: ClientId::new_v4(),
            protocol: Protocol::Tcp,
            client_name: None,
        };
        let other = ClientInfo {
            client_id: ClientId::new_v4(),
            protocol: Protocol::Tcp,
            client_name: None,
        };
        let (eject, _eject_rx) = mpsc::channel(1);
        wb.connected(client.clone(), None, eject.clone())
            .await
            .unwrap();
        wb.connected(other.clone(), None, eject).await.unwrap();

        let flags = || SubscriptionFlags::new(false, true, false);
        let mut keep = Vec::new();
        for (tid, key) in ["a/1", "a/2", "b/c/d"].into_iter().enumerate() {
            keep.push(
                wb.subscribe(
                    key.to_owned(),
                    flags(),
                    TraceData::new(tid as TransactionId, client.clone()),
                )
                .await
                .unwrap(),
            );
        }
        let _p = wb
            .psubscribe(
                "a/?".to_owned(),
                flags(),
                TraceData::new(10, client.clone()),
            )
            .await
            .unwrap();
        let _o = wb
            .subscribe("a/1".to_owned(), flags(), TraceData::new(1, other.clone()))
            .await
            .unwrap();

        let subs = |id: ClientId| format!("$SYS/clients/{id}/subscriptions");
        assert_eq!(wb.get(&subs(client.client_id)).unwrap(), json!(4));
        assert_eq!(
            wb.pget(&format!("{}/#", subs(client.client_id)))
                .unwrap()
                .len(),
            5
        );

        wb.disconnected(client.clone(), None).await;

        assert!(
            wb.pget(&format!("{}/#", subs(client.client_id)))
                .unwrap()
                .is_empty()
        );
        assert!(
            wb.subscriptions
                .keys()
                .all(|s| s.client_id != client.client_id)
        );
        // other clients' entries are untouched
        assert_eq!(wb.get(&subs(other.client_id)).unwrap(), json!(1));
        assert_eq!(
            wb.get(&format!("{}/a/1", subs(other.client_id))).unwrap(),
            json!(1)
        );
    }

    #[tokio::test]
    async fn client_subscription_index_stays_consistent() {
        let _ = dotenvy::dotenv();
        let mut wb = Worterbuch::with_config(Config::new(None).await.unwrap());

        let client_a = ClientInfo {
            client_id: ClientId::new_v4(),
            protocol: Protocol::Tcp,
            client_name: None,
        };
        let client_b = ClientInfo {
            client_id: ClientId::new_v4(),
            protocol: Protocol::Tcp,
            client_name: None,
        };
        let (eject_a, _eject_rx_a) = mpsc::channel(1);
        let (eject_b, _eject_rx_b) = mpsc::channel(1);
        wb.connected(client_a.clone(), None, eject_a).await.unwrap();
        wb.connected(client_b.clone(), None, eject_b).await.unwrap();

        let flags = || SubscriptionFlags::new(false, true, false);
        let _a1 = wb
            .subscribe(
                "a/1".to_owned(),
                flags(),
                TraceData::new(1, client_a.clone()),
            )
            .await
            .unwrap();
        let _a2 = wb
            .psubscribe(
                "a/#".to_owned(),
                flags(),
                TraceData::new(2, client_a.clone()),
            )
            .await
            .unwrap();
        let _b1 = wb
            .subscribe(
                "b/1".to_owned(),
                flags(),
                TraceData::new(1, client_b.clone()),
            )
            .await
            .unwrap();

        let (mut ls_a, _) = wb
            .subscribe_ls(
                Some("a".to_owned()),
                false,
                TraceData::new(3, client_a.clone()),
            )
            .await
            .unwrap();
        // initial state
        assert!(ls_a.recv().await.is_some());

        assert_eq!(wb.subscriptions.len(), 3);
        assert_eq!(wb.client_subscriptions[&client_a.client_id].len(), 2);
        assert_eq!(wb.ls_subscriptions.len(), 1);
        assert_eq!(wb.client_ls_subscriptions[&client_a.client_id].len(), 1);
        assert_eq!(wb.client_subscriptions[&client_b.client_id].len(), 1);

        wb.unsubscribe(TraceData::new(1, client_a.clone()))
            .await
            .unwrap();
        assert_eq!(wb.subscriptions.len(), 2);
        assert_eq!(wb.client_subscriptions[&client_a.client_id].len(), 1);

        wb.disconnected(client_a.clone(), None).await;
        assert_eq!(wb.subscriptions.len(), 1);
        assert!(!wb.client_subscriptions.contains_key(&client_a.client_id));
        assert!(wb.ls_subscriptions.is_empty());
        assert!(wb.client_ls_subscriptions.is_empty());
        // ls subscriber was removed from the store, so its channel is closed
        assert_eq!(
            ls_a.try_recv().unwrap_err(),
            mpsc::error::TryRecvError::Disconnected
        );
        assert!(
            wb.subscriptions
                .contains_key(&SubscriptionId::new(client_b.client_id, 1))
        );

        wb.disconnected(client_b.clone(), None).await;
        assert!(wb.subscriptions.is_empty());
        assert!(wb.client_subscriptions.is_empty());
    }

    #[tokio::test]
    async fn subscription_monitoring() {
        let _ = dotenvy::dotenv();
        let mut config = Config::new(None).await.unwrap();
        config.extended_monitoring = true;
        let mut wb = Worterbuch::with_config(config);

        let client = ClientInfo {
            client_id: ClientId::new_v4(),
            protocol: Protocol::Tcp,
            client_name: None,
        };
        let (eject, _eject_rx) = mpsc::channel(1);
        wb.connected(client.clone(), None, eject).await.unwrap();

        let total_key = topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_SUBSCRIPTIONS);
        let client_count_key = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            client.client_id,
            SYSTEM_TOPIC_SUBSCRIPTIONS
        );
        // matches the client's subscription count as well as one entry per subscription
        let client_pattern = topic!(client_count_key, "#");

        let flags = || SubscriptionFlags::new(false, true, false);
        let _s1 = wb
            .subscribe("a/1".to_owned(), flags(), TraceData::new(1, client.clone()))
            .await
            .unwrap();
        let _s2 = wb
            .psubscribe("a/#".to_owned(), flags(), TraceData::new(2, client.clone()))
            .await
            .unwrap();

        // per-client entries are updated immediately ...
        assert_eq!(wb.get(&client_count_key).unwrap(), json!(2));
        assert_eq!(wb.pget(&client_pattern).unwrap().len(), 3);
        // ... the total count only on the next tick
        assert!(wb.get(&total_key).is_err());
        wb.tick().await;
        assert_eq!(wb.get(&total_key).unwrap(), json!(2));

        wb.unsubscribe(TraceData::new(1, client.clone()))
            .await
            .unwrap();
        assert_eq!(wb.get(&client_count_key).unwrap(), json!(1));
        assert_eq!(wb.pget(&client_pattern).unwrap().len(), 2);
        assert_eq!(wb.get(&total_key).unwrap(), json!(2));
        wb.tick().await;
        assert_eq!(wb.get(&total_key).unwrap(), json!(1));

        wb.disconnected(client.clone(), None).await;
        let client_entries = topic!(
            SYSTEM_TOPIC_ROOT,
            SYSTEM_TOPIC_CLIENTS,
            client.client_id,
            "#"
        );
        assert!(wb.pget(&client_entries).unwrap().is_empty());
        wb.tick().await;
        assert_eq!(wb.get(&total_key).unwrap(), json!(0));
    }
}
