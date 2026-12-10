/*
 *  Worterbuch in-memory store module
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

use crate::{cluster::protocol::StateSync, subscribers::LsSubscriber};
use hashbrown::{
    HashMap, HashSet,
    hash_map::{Entry, Keys},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    mem::{self},
};
use thiserror::Error;
use tokio::sync::oneshot;
use tracing::{Level, debug, instrument, trace, warn};
use worterbuch_common::{
    ClientId, KeySegment, LockAcquiredReceiver, LockAcquiredSender, LockLostReceiver,
    LockLostSender, LockLostSenders, RegularKeySegment, SubscriptionId, ValueEntry,
    error::{WorterbuchError, WorterbuchResult},
    format_path,
    protocol::v1::{
        CasVersion, KeyValuePair, KeyValuePairs, SYSTEM_TOPIC_CLIENTS, SYSTEM_TOPIC_GRAVE_GOODS,
        SYSTEM_TOPIC_LAST_WILL, SYSTEM_TOPIC_LOCKS, SYSTEM_TOPIC_ROOT, Value,
    },
};

type Tree<V> = HashMap<RegularKeySegment, Node<V>>;

/// Children of `$SYS` that are exclusively written by the leader and mirrored to proxies. When a
/// proxy (re-)syncs with a leader, its local copies of these subtrees are stale and must be
/// replaced with the leader's version instead of being retained.
pub(crate) const LEADER_OWNED_SYS_TOPICS: [&str; 2] = [SYSTEM_TOPIC_LOCKS, SYSTEM_TOPIC_CLIENTS];

fn is_leader_owned_sys_topic(key: &str) -> bool {
    LEADER_OWNED_SYS_TOPICS.contains(&key)
}
type SubscribersTree = HashMap<RegularKeySegment, SubscribersNode>;

pub type AffectedLsSubscribers = (Vec<LsSubscriber>, Vec<RegularKeySegment>);

pub type StoreNode = Node<ValueEntry>;
type LockNode = Node<Lock>;

pub type UnlockResult = (Option<ClientId>, Option<LockLostSenders>);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedStore {
    pub data: StoreNode,
}

impl From<PersistedStore> for Store {
    fn from(value: PersistedStore) -> Self {
        let mut store = Store {
            data: value.data,
            ..Default::default()
        };
        store.count_entries();
        store
    }
}

#[derive(Debug)]
struct LockHolder {
    client_id: ClientId,
    on_lost: Vec<LockLostSender>,
}

impl PartialEq for LockHolder {
    fn eq(&self, other: &Self) -> bool {
        self.client_id == other.client_id
    }
}

#[derive(Debug)]
struct LockHolderCandidate {
    holder: LockHolder,
    on_acquired: Vec<LockAcquiredSender>,
}

impl LockHolderCandidate {
    fn new(client_id: ClientId, on_acquired: LockAcquiredSender, on_lost: LockLostSender) -> Self {
        LockHolderCandidate {
            holder: LockHolder {
                client_id,
                on_lost: vec![on_lost],
            },
            on_acquired: vec![on_acquired],
        }
    }
}

#[derive(Debug)]
struct Lock {
    holder: LockHolder,
    candidates: VecDeque<LockHolderCandidate>,
}

impl Lock {
    fn new(client_id: ClientId, on_lost: LockLostSender) -> Self {
        Lock {
            holder: LockHolder {
                client_id,
                on_lost: vec![on_lost],
            },
            candidates: VecDeque::new(),
        }
    }

    fn release(
        &mut self,
        client_id: ClientId,
    ) -> (bool, Option<ClientId>, Option<Vec<LockLostSender>>) {
        if client_id == self.holder.client_id {
            let on_lost = Some(std::mem::take(&mut self.holder.on_lost));
            if let Some(candidate) = self.candidates.pop_front() {
                self.holder = candidate.holder;
                for tx in candidate.on_acquired {
                    let _ = tx.send(());
                }
                (true, Some(self.holder.client_id), on_lost)
            } else {
                (true, None, on_lost)
            }
        } else {
            self.candidates.retain(|c| c.holder.client_id != client_id);
            (false, Some(self.holder.client_id), None)
        }
    }

    fn queue(
        &mut self,
        client_id: ClientId,
        on_acquired: LockAcquiredSender,
        on_lost: LockLostSender,
    ) {
        if let Some(candidate) = self
            .candidates
            .iter_mut()
            .find(|candidate| candidate.holder.client_id == client_id)
        {
            candidate.on_acquired.push(on_acquired);
            candidate.holder.on_lost.push(on_lost);
        } else {
            self.candidates
                .push_back(LockHolderCandidate::new(client_id, on_acquired, on_lost));
        }
    }
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("Illegal multi-level wildcard in key: {0}")]
    IllegalMultiWildcard(String),
    #[error("Could not serialize/deserialize JSON: {0}")]
    SerdeJsonError(#[from] serde_json::Error),
    #[error("CAS version mismatch")]
    CasVersionMismatch,
    #[error("Value is CAS protected")]
    Cas,
}

impl From<StoreError> for WorterbuchError {
    fn from(value: StoreError) -> Self {
        match value {
            StoreError::IllegalMultiWildcard(pattern) => {
                WorterbuchError::IllegalMultiWildcard(pattern)
            }
            StoreError::CasVersionMismatch => WorterbuchError::CasVersionMismatch,
            StoreError::Cas => WorterbuchError::Cas,
            StoreError::SerdeJsonError(e) => WorterbuchError::SerDeError(
                e,
                "Could not serialize/deserialize JSON from/to persistence".to_owned(),
            ),
        }
    }
}

pub type StoreResult<T> = Result<T, StoreError>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node<V> {
    #[serde(rename = "v")]
    #[serde(
        skip_serializing_if = "Option::is_none",
        default = "Option::default",
        deserialize_with = "deserialize_present_value"
    )]
    pub value: Option<V>,
    #[serde(rename = "t")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tree: Option<Tree<V>>,
}

/// Deserializes a present `"v"` field as `Some`, even if it is `null`. A missing field still
/// yields `None` via `#[serde(default)]`. Without this, a key whose value is JSON `null`
/// (serialized as `"v": null`) would come back as a node without a value.
fn deserialize_present_value<'de, V, D>(deserializer: D) -> Result<Option<V>, D::Error>
where
    V: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    V::deserialize(deserializer).map(Some)
}

impl<V> Node<V> {
    fn into_sub_tree(self) -> Option<Tree<V>> {
        self.tree
    }

    fn sub_tree(&self) -> Option<&Tree<V>> {
        self.tree.as_ref()
    }

    fn strip(&mut self) {
        if let Some(t) = &mut self.tree {
            t.remove(SYSTEM_TOPIC_ROOT);
        }
    }

    /// Like [`Self::strip`], but keeps the leader-owned subtrees of `$SYS` (see
    /// [`LEADER_OWNED_SYS_TOPICS`]), since proxies mirror those from the leader.
    fn strip_for_proxy(&mut self) {
        let Some(sys) = self.get_child_mut(SYSTEM_TOPIC_ROOT) else {
            return;
        };
        sys.value = None;
        if let Some(t) = &mut sys.tree {
            t.retain(|key, _| is_leader_owned_sys_topic(key));
        }
        if sys.tree.as_ref().is_none_or(|t| t.is_empty()) {
            self.strip();
        }
    }

    fn get_child(&self, key: impl AsRef<str>) -> Option<&Node<V>> {
        self.tree.as_ref()?.get(key.as_ref())
    }

    fn get_child_mut(&mut self, key: impl AsRef<str>) -> Option<&mut Node<V>> {
        self.tree.as_mut()?.get_mut(key.as_ref())
    }

    fn get_or_create_child(&mut self, key: RegularKeySegment) -> (&mut Node<V>, bool) {
        if self.tree.is_none() {
            self.tree = Some(Tree::new());
        }

        match self.tree.as_mut().expect("connot be None").entry(key) {
            Entry::Occupied(e) => (e.into_mut(), false),
            Entry::Vacant(e) => (e.insert(Node::default()), true),
        }
    }

    fn ls<'a>(&'a self) -> Option<Keys<'a, RegularKeySegment, Node<V>>> {
        self.tree.as_ref().map(|t| t.keys())
    }

    fn ls_owned(&self) -> Vec<RegularKeySegment> {
        if let Some(keys) = self.ls() {
            keys.map(ToOwned::to_owned).collect()
        } else {
            vec![]
        }
    }

    /// Removes the child `key` if it is obsolete. This is all that is needed after modifying a
    /// single child and, unlike [`Self::trim`], does not have to look at all other children,
    /// which is expensive for nodes with many children.
    fn trim_child(&mut self, key: &str) -> bool {
        let Some(t) = self.tree.as_mut() else {
            return false;
        };
        if !t.get(key).is_some_and(Node::is_obsolete) {
            return false;
        }
        t.remove(key);
        if t.is_empty() {
            self.tree = None;
        }
        true
    }

    /// Test if a node is obsolete. A leaf node is obsolete, if it has no value, an internal node is obsolete if it has no value and no children.
    /// Note that this does not recursively check children for obsolescence, for a recursive check use `is_clean()`
    fn is_obsolete(&self) -> bool {
        self.value.is_none() && self.is_empty()
    }

    fn is_empty(&self) -> bool {
        self.tree.as_ref().map(Tree::is_empty).unwrap_or(true)
    }

    /// Recursively check if this node's subtree contains any obsolete children
    fn is_clean(&self) -> bool {
        match self.tree.as_ref() {
            None => self.value.is_some(),
            Some(t) => {
                if self.value.is_none() && t.is_empty() {
                    false
                } else {
                    t.iter().all(|(_, v)| v.is_clean())
                }
            }
        }
    }

    pub fn value(&self) -> Option<&V> {
        self.value.as_ref()
    }

    pub fn value_mut(&mut self) -> Option<&mut V> {
        self.value.as_mut()
    }

    pub fn take_value(&mut self) -> Option<V> {
        self.value.take()
    }

    pub fn set_value(&mut self, value: V) {
        self.value = Some(value)
    }

    pub fn drop_children(&mut self) {
        self.tree = None;
        self.value = None;
    }

    pub(crate) fn add_or_replace_child(&mut self, key: String, sys_data: Node<V>) {
        match &mut self.tree {
            Some(tree) => {
                tree.insert(key, sys_data);
            }
            None => {
                let mut tree = Tree::new();
                tree.insert(key, sys_data);
                self.tree = Some(tree);
            }
        }
    }
}

/// A part of a store, used to transfer a store in several chunks (see [`Node::into_chunks`]).
///
/// There are two kinds of grafts:
/// - If `children` is `None`, the subtree at `path` is exactly `node`, i.e. it replaces whatever
///   was there before.
/// - If `children` is `Some`, the subtree at `path` was too large to be sent in one piece. `node`
///   then only carries the value of the node at `path` (no value means the node has none) and
///   `children` lists the keys of all of its children. Their contents are sent in later grafts.
///
/// A graft for a path is always sent before any grafts for paths below it, so the grafts of all
/// chunks can be applied to an existing store one after the other.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Graft<V> {
    #[serde(rename = "p")]
    pub path: Vec<RegularKeySegment>,
    #[serde(rename = "n")]
    pub node: Node<V>,
    #[serde(rename = "c", skip_serializing_if = "Option::is_none", default)]
    pub children: Option<Vec<RegularKeySegment>>,
}

impl<V> Node<V> {
    /// Splits this tree into chunks of grafts. Each chunk contains at most `max_values` values,
    /// unless `max_values` is 0, which is treated as 1. Subtrees are only split up if they do not
    /// fit into a single chunk. There is always at least one chunk, even if the tree is empty.
    #[cfg(test)]
    pub(crate) fn into_chunks(self, max_values: usize) -> Vec<Vec<Graft<V>>> {
        let mut chunks = Vec::new();
        self.chunk_into(max_values, |chunk| {
            chunks.push(chunk);
            true
        });
        chunks
    }

    /// Like [`Node::into_chunks`], but passes each chunk to `emit` as soon as it is complete, so
    /// the chunks can be sent while the rest of the tree is still being split up. Stops as soon
    /// as `emit` returns `false`.
    pub(crate) fn chunk_into(self, max_values: usize, emit: impl FnMut(Vec<Graft<V>>) -> bool) {
        let mut chunker = Chunker {
            max_values: max_values.max(1),
            emit,
            aborted: false,
            current: Vec::new(),
            current_values: 0,
        };
        if self.count_values_up_to(0) == 0 {
            // an empty tree still has to be transferred, so the receiver drops its old data
            chunker.push(
                Graft {
                    path: Vec::new(),
                    node: Node::default(),
                    children: None,
                },
                0,
            );
        } else {
            chunker.add(Vec::new(), self);
        }
        chunker.flush();
    }

    /// Places the graft's node at the graft's path, creating intermediate nodes as needed. If
    /// there already is a node at that path, the graft's value (if any) replaces its value and the
    /// graft's children are grafted onto its children recursively. Unlike
    /// [`Store::apply_sync_graft`], this never removes anything, so it can be used to assemble a
    /// tree from grafts in any order.
    pub(crate) fn graft(&mut self, graft: Graft<V>) {
        let mut target = self;
        for segment in graft.path {
            target = target.get_or_create_child(segment).0;
        }
        target.merge(graft.node);
    }

    fn merge(&mut self, other: Node<V>) {
        if let Some(value) = other.value {
            self.value = Some(value);
        }
        let Some(children) = other.tree else {
            return;
        };
        if self.is_empty() {
            // fast path: just move the whole subtree into place
            self.tree = Some(children);
            return;
        }
        for (key, child) in children {
            self.get_or_create_child(key).0.merge(child);
        }
    }

    /// Counts the values in this subtree, but stops counting as soon as `limit` is exceeded, so
    /// the result is at most `limit + 1`.
    fn count_values_up_to(&self, limit: usize) -> usize {
        let mut count = usize::from(self.value.is_some());
        if let Some(tree) = &self.tree {
            for child in tree.values() {
                if count > limit {
                    break;
                }
                count += child.count_values_up_to(limit - count);
            }
        }
        count
    }
}

struct Chunker<V, F> {
    max_values: usize,
    emit: F,
    aborted: bool,
    current: Vec<Graft<V>>,
    current_values: usize,
}

impl<V, F: FnMut(Vec<Graft<V>>) -> bool> Chunker<V, F> {
    fn add(&mut self, path: Vec<RegularKeySegment>, mut node: Node<V>) {
        if self.aborted {
            return;
        }
        let values = node.count_values_up_to(self.max_values);
        if values == 0 {
            return;
        }

        if values <= self.max_values {
            // the subtree fits into a single chunk, start a new one if the current one is too full
            if self.current_values + values > self.max_values {
                self.flush();
            }
            self.push(
                Graft {
                    path,
                    node,
                    children: None,
                },
                values,
            );
            return;
        }

        // the subtree is too large for a single chunk, so split it up
        let children: Vec<(RegularKeySegment, Node<V>)> = node
            .tree
            .take()
            .into_iter()
            .flatten()
            .filter(|(_, child)| child.count_values_up_to(0) > 0)
            .collect();
        if self.current_values + 1 > self.max_values {
            self.flush();
        }
        let value_count = usize::from(node.value.is_some());
        self.push(
            Graft {
                path: path.clone(),
                node,
                children: Some(children.iter().map(|(key, _)| key.clone()).collect()),
            },
            value_count.max(1),
        );
        for (key, child) in children {
            let mut child_path = path.clone();
            child_path.push(key);
            self.add(child_path, child);
        }
    }

    fn push(&mut self, graft: Graft<V>, values: usize) {
        self.current.push(graft);
        self.current_values += values;
    }

    fn flush(&mut self) {
        if !self.aborted && !self.current.is_empty() {
            self.current_values = 0;
            if !(self.emit)(mem::take(&mut self.current)) {
                self.aborted = true;
            }
        }
    }
}

impl<V: Clone + PartialEq> Node<V> {
    #[cfg(test)]
    fn diff(&self, data: &Node<V>) -> StoreDiff<V> {
        let mut diff = StoreDiff::<V>::default();
        let mut path = Vec::new();
        compute_node_diff(self, data, &mut path, &mut diff);
        diff
    }
}

fn compute_node_diff<V: Clone + PartialEq>(
    old: &Node<V>,
    new: &Node<V>,
    path: &mut Vec<RegularKeySegment>,
    diff: &mut StoreDiff<V>,
) {
    match (old.value(), new.value()) {
        (Some(old_value), None) => diff.removed.push(DiffEntry {
            path: path.clone(),
            value: old_value.clone(),
            ls_subscribers: None,
        }),
        (old_value, Some(new_value)) if old_value != Some(new_value) => {
            diff.added.push(DiffEntry {
                path: path.clone(),
                value: new_value.clone(),
                ls_subscribers: None,
            });
        }
        _ => {}
    }

    let default = Node::default();
    let mut keys: HashSet<&RegularKeySegment> = HashSet::new();
    if let Some(tree) = old.sub_tree() {
        keys.extend(tree.keys());
    }
    if let Some(tree) = new.sub_tree() {
        keys.extend(tree.keys());
    }

    for key in keys {
        let old_child = old.get_child(key).unwrap_or(&default);
        let new_child = new.get_child(key).unwrap_or(&default);
        path.push(key.clone());
        compute_node_diff(old_child, new_child, path, diff);
        path.pop();
    }
}

impl<V> Default for Node<V> {
    fn default() -> Self {
        Self {
            value: None,
            tree: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SubscribersNode {
    ls_subscribers: Vec<LsSubscriber>,
    pub tree: SubscribersTree,
}

impl SubscribersNode {
    fn is_empty(&self) -> bool {
        self.ls_subscribers.is_empty() && self.tree.is_empty()
    }

    /// Removes the ls subscription registered for `parent` (relative to this node) and prunes
    /// all nodes along the way that end up empty. Returns whether the subscription was found.
    fn remove_ls(&mut self, parent: &[RegularKeySegment], subscription: &SubscriptionId) -> bool {
        let Some((head, tail)) = parent.split_first() else {
            let before = self.ls_subscribers.len();
            self.ls_subscribers.retain(|s| &s.id != subscription);
            return self.ls_subscribers.len() != before;
        };

        let Some(child) = self.tree.get_mut(head) else {
            return false;
        };
        let removed = child.remove_ls(tail, subscription);
        if child.is_empty() {
            self.tree.remove(head);
        }
        removed
    }
}

#[derive(Debug)]
pub struct StoreDiff<V> {
    pub removed: Vec<DiffEntry<V>>,
    pub added: Vec<DiffEntry<V>>,
}

impl<V> Default for StoreDiff<V> {
    fn default() -> Self {
        Self {
            removed: Default::default(),
            added: Default::default(),
        }
    }
}

#[derive(Debug, Default)]
pub struct DiffEntry<V> {
    pub path: Vec<RegularKeySegment>,
    pub value: V,
    pub ls_subscribers: Option<Vec<AffectedLsSubscribers>>,
}

#[derive(Debug, Default)]
pub struct Store {
    data: StoreNode,
    len: usize,
    subscribers: SubscribersNode,
    locked_keys: HashMap<ClientId, Vec<Box<[RegularKeySegment]>>>,
    locks: LockNode,
}

impl Store {
    #[instrument(level=Level::DEBUG, skip(self))]
    pub fn export(&mut self) -> StoreNode {
        self.export_internal(false)
    }

    /// Export a copy of the store for the initial sync of a proxy. Unlike [`Self::export`] this
    /// includes the leader-owned subtrees of `$SYS` (see [`LEADER_OWNED_SYS_TOPICS`]).
    #[instrument(level=Level::DEBUG, skip(self))]
    pub fn export_for_proxy(&mut self) -> StoreNode {
        self.export_internal(true)
    }

    fn export_internal(&mut self, for_proxy: bool) -> StoreNode {
        debug!("Exporting slim copy of store with {} entries …", self.len);
        let data_copy = self.data.clone();
        let mut original_data = mem::replace(&mut self.data, data_copy);
        if for_proxy {
            original_data.strip_for_proxy();
        } else {
            original_data.strip();
        }
        debug!(
            "Exported slim copy with {} entries.",
            Store::ncount_values(&original_data)
        );
        original_data
    }

    #[instrument(level=Level::DEBUG, skip(self))]
    pub fn export_for_persistence(&mut self) -> PersistedStore {
        let data = self.export();
        PersistedStore { data }
    }

    /// Consume the store and return its data, excluding system topics.
    #[cfg(feature = "sqlite")]
    pub(crate) fn into_data(mut self) -> StoreNode {
        self.data.strip();
        self.data
    }

    pub fn len(&self) -> usize {
        self.len
    }

    /// retrieve a value for a non-wildcard key
    pub fn get(&self, path: &[RegularKeySegment]) -> Option<&Value> {
        self.get_node(path)?.value().map(AsRef::as_ref)
    }

    /// retrieve a value and its version for a non-wildcard key
    pub fn cget(&self, path: &[RegularKeySegment]) -> Option<(&Value, CasVersion)> {
        match self.get_node(path)?.value()? {
            ValueEntry::Cas(value, version) => Some((value, *version)),
            ValueEntry::Plain(value) => Some((value, 0)),
        }
    }

    fn get_node(&self, path: &[RegularKeySegment]) -> Option<&StoreNode> {
        let mut current = &self.data;

        for elem in path {
            current = current.get_child(elem)?;
        }

        Some(current)
    }

    fn get_or_create_lock_node(&mut self, path: Box<[RegularKeySegment]>) -> &mut LockNode {
        let mut current = &mut self.locks;

        for elem in path {
            current = current.get_or_create_child(elem).0;
        }

        current
    }

    pub fn delete(
        &mut self,
        path: &[RegularKeySegment],
    ) -> StoreResult<Option<(Value, Option<Vec<AffectedLsSubscribers>>)>> {
        let mut ls_subscribers = None;
        let removed = Store::ndelete(
            &mut self.data,
            path,
            Some(&self.subscribers),
            &mut ls_subscribers,
        )?;
        if removed.is_some() {
            self.len -= 1;
        }
        debug_assert!(self.data.is_empty() || self.data.is_clean());
        Ok(removed.map(|it| (it, ls_subscribers)))
    }

    pub fn delete_lock_node(&mut self, path: &[RegularKeySegment]) {
        Store::ndelete_lock_nodes(&mut self.locks, path);
        debug_assert!(self.locks.is_empty() || self.locks.is_clean());
    }

    fn ndelete_lock_nodes(node: &mut LockNode, relative_path: &[RegularKeySegment]) {
        if relative_path.is_empty() {
            node.take_value();
            return;
        }

        let head = &relative_path[0];
        let tail = &relative_path[1..];

        if let Some(next) = node.get_child_mut(head) {
            Store::ndelete_lock_nodes(next, tail);
            node.trim_child(head);
        }
    }

    /// retrieve values for a key containing at least one single-level wildcard and possibly a multi-level wildcard
    pub fn get_matches(&self, path: &[KeySegment]) -> StoreResult<KeyValuePairs> {
        let mut matches = Vec::new();
        let traversed = vec![];
        Store::ncollect_matches(&self.data, traversed, path, &mut matches, None, &mut None)?;
        Ok(matches)
    }

    pub fn delete_matches(
        &mut self,
        path: &[KeySegment],
    ) -> StoreResult<(Vec<KeyValuePair>, Option<Vec<AffectedLsSubscribers>>)> {
        let mut ls_subscribers = None;
        let mut matches = Vec::new();
        let traversed_path = vec![];
        Store::ndelete_matches(
            &mut self.data,
            traversed_path,
            &mut matches,
            path,
            Some(&self.subscribers),
            &mut ls_subscribers,
        )?;
        self.len = self.len.saturating_sub(matches.len());
        debug_assert!(self.data.is_empty() || self.data.is_clean());
        Ok((matches, ls_subscribers))
    }

    fn ndelete(
        node: &mut StoreNode,
        relative_path: &[RegularKeySegment],
        subscribers: Option<&SubscribersNode>,
        ls_subscribers: &mut Option<Vec<(Vec<LsSubscriber>, Vec<String>)>>,
    ) -> StoreResult<Option<Value>> {
        if relative_path.is_empty() {
            return Ok(node.take_value().map(Value::from));
        }

        let head = &relative_path[0];
        let tail = &relative_path[1..];

        if let Some(next) = node.get_child_mut(head) {
            let val = Store::ndelete(
                next,
                tail,
                subscribers.and_then(|s| s.tree.get(head)),
                ls_subscribers,
            )?;
            if node.trim_child(head)
                && let Some(subscribers) = subscribers.as_ref()
                && !subscribers.ls_subscribers.is_empty()
            {
                let new_children = node.ls_owned();
                let subscribers = subscribers.ls_subscribers.clone();
                ls_subscribers
                    .get_or_insert_default()
                    .push((subscribers, new_children));
            }
            Ok(val)
        } else {
            Ok(None)
        }
    }

    fn ndelete_matches(
        node: &mut StoreNode,
        traversed_path: Vec<&str>,
        matches: &mut KeyValuePairs,
        relative_path: &[KeySegment],
        subscribers: Option<&SubscribersNode>,
        ls_subscribers: &mut Option<Vec<(Vec<LsSubscriber>, Vec<String>)>>,
    ) -> StoreResult<()> {
        if relative_path.is_empty() {
            if let Some(value) = node.take_value() {
                let key = traversed_path.join("/");
                matches.push(KeyValuePair::new(key, value.into()));
            }
            return Ok(());
        }

        let head = &relative_path[0];
        let tail = &relative_path[1..];

        match &head {
            KeySegment::MultiWildcard => {
                if !tail.is_empty() {
                    return Err(StoreError::IllegalMultiWildcard(format!(
                        "{}/{}/{}",
                        format_path(&traversed_path),
                        head.as_ref(),
                        format_path(tail),
                    )));
                }
                Store::ncollect_matches(
                    node,
                    traversed_path.clone(),
                    &[KeySegment::MultiWildcard],
                    matches,
                    subscribers,
                    ls_subscribers,
                )?;
                node.drop_children();
            }
            KeySegment::Wildcard => {
                for id in node.ls_owned() {
                    let traversed_path = traversed_path.clone();
                    Store::ndelete_child_matches(
                        node,
                        &id,
                        traversed_path,
                        matches,
                        tail,
                        subscribers,
                        ls_subscribers,
                    )?;
                }
            }
            KeySegment::Regular(head) => {
                Store::ndelete_child_matches(
                    node,
                    head,
                    traversed_path,
                    matches,
                    tail,
                    subscribers,
                    ls_subscribers,
                )?;
            }
        }
        // no need to trim here, ndelete_child_matches already removed every child it emptied
        // and the multi wildcard case dropped all children anyway

        Ok(())
    }

    fn ndelete_child_matches<'a>(
        node: &mut StoreNode,
        id: &'a RegularKeySegment,
        mut traversed_path: Vec<&'a str>,
        matches: &mut KeyValuePairs,
        relative_path: &[KeySegment],
        subscribers: Option<&SubscribersNode>,
        ls_subscribers: &mut Option<Vec<(Vec<LsSubscriber>, Vec<String>)>>,
    ) -> StoreResult<()> {
        traversed_path.push(id);

        if let Some(child) = node.get_child_mut(id) {
            Store::ndelete_matches(
                child,
                traversed_path,
                matches,
                relative_path,
                subscribers.and_then(|s| s.tree.get(id)),
                ls_subscribers,
            )?;
            if node.trim_child(id)
                && let Some(subscribers) = subscribers.as_ref()
                && !subscribers.ls_subscribers.is_empty()
            {
                let new_children = node.ls_owned();
                let subscribers = subscribers.ls_subscribers.clone();
                ls_subscribers
                    .get_or_insert_default()
                    .push((subscribers, new_children));
            }
        }

        Ok(())
    }

    fn ncollect_matches<'p>(
        node: &StoreNode,
        mut traversed_path: Vec<&'p str>,
        remaining_path: &'p [KeySegment],
        matches: &mut Vec<KeyValuePair>,
        subscribers: Option<&SubscribersNode>,
        ls_subscribers: &mut Option<Vec<(Vec<LsSubscriber>, Vec<String>)>>,
    ) -> StoreResult<()> {
        if remaining_path.is_empty() {
            if let Some(value) = node.value().map(AsRef::as_ref) {
                let key = traversed_path.join("/");
                matches.push(KeyValuePair::new(key, value.to_owned()));
            }

            return Ok(());
        }

        let next = &remaining_path[0];
        let tail = &remaining_path[1..];

        match next {
            KeySegment::MultiWildcard => {
                if !tail.is_empty() {
                    return Err(StoreError::IllegalMultiWildcard(format!(
                        "{}/{}/{}",
                        format_path(&traversed_path),
                        next.as_ref(),
                        format_path(tail),
                    )));
                }

                if let Some(value) = node.value().map(AsRef::as_ref) {
                    let key = traversed_path.join("/");
                    matches.push(KeyValuePair::new(key, value.to_owned()));
                }

                if let Some(tree) = node.sub_tree() {
                    for (key, node) in tree {
                        let new_children = vec![];
                        if let Some(subscribers) = subscribers.as_ref()
                            && !subscribers.ls_subscribers.is_empty()
                        {
                            let subscribers = subscribers.ls_subscribers.clone();
                            ls_subscribers
                                .get_or_insert_default()
                                .push((subscribers, new_children));
                        }
                        let mut traversed_path = traversed_path.clone();
                        traversed_path.push(key);
                        Store::ncollect_matches(
                            node,
                            traversed_path,
                            &[KeySegment::MultiWildcard],
                            matches,
                            subscribers.and_then(|s| s.tree.get(key)),
                            ls_subscribers,
                        )?;
                    }
                }
            }
            KeySegment::Wildcard => {
                if let Some(tree) = node.sub_tree() {
                    for (key, node) in tree {
                        let new_children = vec![];
                        if let Some(subscribers) = subscribers.as_ref()
                            && !subscribers.ls_subscribers.is_empty()
                        {
                            let subscribers = subscribers.ls_subscribers.clone();
                            ls_subscribers
                                .get_or_insert_default()
                                .push((subscribers, new_children));
                        }
                        let mut traversed_path = traversed_path.clone();
                        traversed_path.push(key);
                        Store::ncollect_matches(
                            node,
                            traversed_path,
                            tail,
                            matches,
                            subscribers.and_then(|s| s.tree.get(key)),
                            ls_subscribers,
                        )?;
                    }
                }
            }
            KeySegment::Regular(elem) => {
                traversed_path.push(elem);
                if let Some(child) = node.get_child(elem) {
                    Store::ncollect_matches(
                        child,
                        traversed_path,
                        tail,
                        matches,
                        subscribers.and_then(|s| s.tree.get(elem)),
                        ls_subscribers,
                    )?;
                }
            }
        }

        Ok(())
    }

    fn ncollect_matching_children<'p>(
        node: &StoreNode,
        mut traversed_path: Vec<&'p str>,
        remaining_path: &'p [KeySegment],
        children: &mut HashSet<RegularKeySegment>,
        subscribers: Option<&SubscribersNode>,
        ls_subscribers: &mut Vec<(Vec<LsSubscriber>, Vec<String>)>,
    ) -> StoreResult<()> {
        if remaining_path.is_empty() {
            children.extend(node.ls_owned());
            return Ok(());
        }

        let next = &remaining_path[0];
        let tail = &remaining_path[1..];

        match next {
            KeySegment::MultiWildcard => {
                return Err(StoreError::IllegalMultiWildcard(format!(
                    "{}/{}/{}",
                    format_path(&traversed_path),
                    next.as_ref(),
                    format_path(tail),
                )));
            }
            KeySegment::Wildcard => {
                if let Some(tree) = node.sub_tree() {
                    for (key, node) in tree {
                        let new_children = vec![];
                        if let Some(subscribers) = subscribers.as_ref()
                            && !subscribers.ls_subscribers.is_empty()
                        {
                            let subscribers = subscribers.ls_subscribers.clone();
                            ls_subscribers.push((subscribers, new_children));
                        }
                        let mut traversed_path = traversed_path.clone();
                        traversed_path.push(key);
                        Store::ncollect_matching_children(
                            node,
                            traversed_path,
                            tail,
                            children,
                            subscribers.and_then(|s| s.tree.get(key)),
                            ls_subscribers,
                        )?;
                    }
                }
            }
            KeySegment::Regular(elem) => {
                traversed_path.push(elem);
                if let Some(child) = node.get_child(elem) {
                    Store::ncollect_matching_children(
                        child,
                        traversed_path,
                        tail,
                        children,
                        subscribers.and_then(|s| s.tree.get(elem)),
                        ls_subscribers,
                    )?;
                }
            }
        }

        Ok(())
    }

    pub fn insert_plain(
        &mut self,
        path: &[RegularKeySegment],
        value: Value,
        force: bool,
    ) -> StoreResult<(bool, Option<Vec<AffectedLsSubscribers>>)> {
        self.insert(path, ValueEntry::Plain(value), force)
    }

    pub fn insert_cas(
        &mut self,
        path: &[RegularKeySegment],
        value: Value,
        version: u64,
        force: bool,
    ) -> StoreResult<(bool, Option<Vec<AffectedLsSubscribers>>)> {
        self.insert(path, ValueEntry::Cas(value, version), force)
    }

    pub fn insert(
        &mut self,
        path: &[RegularKeySegment],
        value: ValueEntry,
        force: bool,
    ) -> StoreResult<(bool, Option<Vec<AffectedLsSubscribers>>)> {
        trace!(?path, force, "inserting value");
        let mut ls_subscribers: Option<Vec<(Vec<LsSubscriber>, &[String])>> = None;
        let mut current_node = &mut self.data;
        let mut current_subscribers = Some(&self.subscribers);

        for (i, elem) in path.iter().enumerate() {
            let (child, created) = current_node.get_or_create_child(elem.to_owned());
            current_node = child;
            if created
                && let Some(subscribers) = current_subscribers
                && !subscribers.ls_subscribers.is_empty()
            {
                let subscribers = subscribers.ls_subscribers.clone();
                ls_subscribers
                    .get_or_insert_default()
                    .push((subscribers, &path[0..i]));
            }

            current_subscribers = current_subscribers.and_then(|node| node.tree.get(elem));
        }

        let current_value = current_node.value();
        let (value_existed, value_changed, value) = match (current_value, value, force) {
            (None, ValueEntry::Plain(v), _) => {
                trace!("no value present, we can always insert plain value");
                (false, true, ValueEntry::Plain(v))
            }
            (None, ValueEntry::Cas(value, 0), _) | (None, ValueEntry::Cas(value, _), true) => {
                trace!(
                    "no value present, we can insert cas value if version is 0 or insertion is forced"
                );
                (false, true, ValueEntry::Cas(value, 1))
            }
            (None, ValueEntry::Cas(_, _), false) => {
                trace!(
                    "no value present, we cannot insert cas value if version != 0 and insertion is not forced"
                );
                return Err(StoreError::CasVersionMismatch);
            }
            (Some(ValueEntry::Plain(current)), ValueEntry::Plain(val), _) => {
                trace!("plain value present, we can always insert plain value");
                (true, current != &val, ValueEntry::Plain(val))
            }
            (Some(ValueEntry::Plain(current)), ValueEntry::Cas(val, 0), _)
            | (Some(ValueEntry::Plain(current)), ValueEntry::Cas(val, _), true) => {
                trace!(
                    "plain value present, we can insert cas value if version is 0 or insertion is forced"
                );
                (true, current != &val, ValueEntry::Cas(val, 1))
            }
            (Some(ValueEntry::Plain(_)), ValueEntry::Cas(_, _), false) => {
                trace!(
                    "plain value present, we cannot insert cas value if version != 0 and insertion is not forced"
                );
                return Err(StoreError::CasVersionMismatch);
            }
            (Some(ValueEntry::Cas(current, _)), ValueEntry::Plain(val), true) => {
                trace!("cas value present, we can insert plain value if insertion is forced");
                (true, current != &val, ValueEntry::Plain(val))
            }
            (Some(ValueEntry::Cas(_, _)), ValueEntry::Plain(_), false) => {
                trace!("cas value present, we cannot insert plain value");
                return Err(StoreError::Cas);
            }
            (Some(ValueEntry::Cas(current, _)), ValueEntry::Cas(val, v), true) => {
                trace!("cas value present, we can insert new cas value if insertion is forced");
                (true, current != &val, ValueEntry::Cas(val, v + 1))
            }
            (Some(ValueEntry::Cas(current, v_curr)), ValueEntry::Cas(val, v), false)
                if v_curr == &v =>
            {
                trace!("cas value present, we can insert new cas value if the version matches");
                (true, current != &val, ValueEntry::Cas(val, v + 1))
            }
            (Some(ValueEntry::Cas(_, _)), ValueEntry::Cas(_, _), false) => {
                trace!(
                    "cas value present, we cannot insert cas value if versions do not match and insertion is not forced"
                );
                return Err(StoreError::CasVersionMismatch);
            }
        };

        current_node.set_value(value);

        if !value_existed {
            self.len += 1;
        }

        let ls_subscribers = ls_subscribers.map(|it| {
            it.into_iter()
                .filter_map(|(subscribers, path)| {
                    {
                        if path.is_empty() {
                            Some(self.ls_root())
                        } else {
                            self.ls(path)
                        }
                    }
                    .map(|it| (subscribers, it))
                })
                .collect()
        });

        Ok((value_changed, ls_subscribers))
    }

    pub fn ls(&self, path: &[impl AsRef<str>]) -> Option<Vec<RegularKeySegment>> {
        if path.is_empty() {
            panic!("path must not be empty!");
        }
        let mut current = &self.data;

        for elem in path {
            current = current.get_child(elem.as_ref())?;
        }

        Some(current.ls_owned())
    }

    pub fn ls_root(&self) -> Vec<RegularKeySegment> {
        self.data.ls_owned()
    }

    pub fn pls(&self, path: &[KeySegment]) -> StoreResult<Vec<RegularKeySegment>> {
        let mut children = HashSet::new();
        let traversed = vec![];
        Store::ncollect_matching_children(
            &self.data,
            traversed,
            path,
            &mut children,
            None,
            &mut Vec::new(),
        )?;
        Ok(children.into_iter().collect())
    }

    pub fn merge(&mut self, other: StoreNode) -> Vec<(String, (ValueEntry, bool))> {
        let mut insertions = Vec::new();
        let path = Vec::new();
        Store::nmerge(&mut self.data, other, None, &mut insertions, &path);
        self.len = Store::ncount_values(&self.data);
        insertions
    }

    pub fn count_entries(&mut self) {
        self.len = Store::ncount_values(&self.data);
    }

    fn nmerge(
        node: &mut StoreNode,
        mut other: StoreNode,
        key: Option<&str>,
        insertions: &mut Vec<(String, (ValueEntry, bool))>,
        path: &[&str],
    ) {
        if let Some(v) = other.take_value() {
            let changed = node.value() != Some(&v);
            node.set_value(v.clone());
            let key = concat_key(path, key);
            debug!("Imported {} = {:?}", key, v);
            insertions.push((key, (v, changed)));
        }

        let mut path = path.to_owned();
        if let Some(key) = key {
            path.push(key);
        }

        if let Some(tree) = other.into_sub_tree() {
            for (key, other_node) in tree {
                let own_node = node.get_or_create_child(key.to_owned()).0;
                Store::nmerge(own_node, other_node, Some(&key), insertions, &path);
            }
        }
    }

    fn ncount_values(node: &StoreNode) -> usize {
        let mut count = if node.value().is_some() { 1 } else { 0 };
        if let Some(tree) = node.sub_tree() {
            for child in tree.values() {
                count += Store::ncount_values(child);
            }
        }
        count
    }

    pub fn add_ls_subscriber(&mut self, parent: &[RegularKeySegment], subscriber: LsSubscriber) {
        debug!("Adding ls subscriber for parent {:?}", parent);
        let mut current = &mut self.subscribers;

        for elem in parent {
            current = match current.tree.entry(elem.to_owned()) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => e.insert(SubscribersNode::default()),
            };
        }

        current.ls_subscribers.push(subscriber);
    }

    pub fn remove_ls_subscriber(&mut self, subscriber: LsSubscriber) {
        self.unsubscribe_ls(&subscriber.parent, &subscriber.id);
    }

    pub fn unsubscribe_ls(
        &mut self,
        parent: &[RegularKeySegment],
        subscription: &SubscriptionId,
    ) -> bool {
        let removed = self.subscribers.remove_ls(parent, subscription);
        if removed {
            debug!("Removed ls subscription {subscription:?} to parent {parent:?}");
        } else {
            debug!("No ls subscription {subscription:?} found for parent {parent:?}");
        }
        removed
    }

    pub fn lock(
        &mut self,
        client_id: ClientId,
        path: Box<[RegularKeySegment]>,
    ) -> WorterbuchResult<LockLostReceiver> {
        let (lock_lost_tx, lock_lost_rx) = oneshot::channel();
        let node = self.get_or_create_lock_node(path.clone());
        match &mut node.value() {
            Some(lock) => {
                if client_id == lock.holder.client_id {
                    debug!("Client {client_id} already holds the lock on {path:?}");
                } else {
                    return Err(WorterbuchError::KeyIsLocked(path.join("/")));
                }
            }
            None => {
                node.set_value(Lock::new(client_id, lock_lost_tx));
                let paths = self.locked_keys.entry(client_id).or_default();
                paths.push(path);
            }
        }

        Ok(lock_lost_rx)
    }

    pub fn acquire_lock(
        &mut self,
        client_id: ClientId,
        path: Box<[RegularKeySegment]>,
    ) -> (LockAcquiredReceiver, LockLostReceiver, Option<ClientId>) {
        let (lock_acquired_tx, lock_acquired_rx) = oneshot::channel();
        let (lock_lost_tx, lock_lost_rx) = oneshot::channel();
        let node = self.get_or_create_lock_node(path.clone());
        let holder = match &mut node.value_mut() {
            Some(lock) => {
                if client_id == lock.holder.client_id {
                    debug!("Client {client_id} already holds the lock on {path:?}");
                    let _ = lock_acquired_tx.send(());
                    Some(client_id)
                } else {
                    lock.queue(client_id, lock_acquired_tx, lock_lost_tx);
                    Some(lock.holder.client_id)
                }
            }
            None => {
                node.set_value(Lock::new(client_id, lock_lost_tx));
                let _ = lock_acquired_tx.send(());
                Some(client_id)
            }
        };

        let paths = self.locked_keys.entry(client_id).or_default();
        paths.push(path);

        (lock_acquired_rx, lock_lost_rx, holder)
    }

    pub fn unlock_all(&mut self, client_id: ClientId) -> Option<Vec<(String, UnlockResult)>> {
        if let Some(paths) = self.locked_keys.remove(&client_id) {
            let mut out = vec![];
            for path in paths {
                if let Ok(result) = self.unlock(client_id, &path) {
                    out.push((path.join("/"), result));
                }
            }
            Some(out)
        } else {
            None
        }
    }

    pub fn unlock(
        &mut self,
        client_id: ClientId,
        path: &[RegularKeySegment],
    ) -> WorterbuchResult<UnlockResult> {
        let node = self.get_or_create_lock_node(path.into());

        if let Some(lock) = node.value_mut() {
            let (was_holder, new_holder, lost_txs) = lock.release(client_id);
            if !was_holder {
                return Err(WorterbuchError::KeyIsLocked(path.join("/")));
            } else if new_holder.is_none() {
                self.delete_lock_node(path);
            }
            Ok((new_holder, lost_txs))
        } else {
            debug!("Node {path:?} is not locked.");
            Err(WorterbuchError::KeyIsNotLocked(path.join("/")))
        }
    }

    #[cfg(test)]
    pub(crate) fn data(&self) -> &StoreNode {
        &self.data
    }

    #[cfg(test)]
    pub(crate) fn reset(&mut self, data: StoreNode) {
        trace!("Resetting store to {data:?} …");
        self.data = data;
        self.count_entries();
    }

    #[cfg(test)]
    pub(crate) fn reset_with_diff(&mut self, data: StoreNode) -> StoreDiff<ValueEntry> {
        let diff = self.data.diff(&data);
        self.reset(data);
        diff
    }

    /// Applies a single graft received during the initial sync with a leader (see [`Graft`]) and
    /// returns which values were removed/added/changed by it.
    ///
    /// The `$SYS` subtree is never touched by this, since it needs special treatment (see
    /// [`Self::replace_sys_with_diff`]): grafts for paths inside `$SYS` must not be passed here
    /// and a graft for the root must not contain a `$SYS` child.
    ///
    /// The number of entries is not updated, call [`Self::count_entries`] once the sync is done.
    pub(crate) fn apply_sync_graft(&mut self, graft: Graft<ValueEntry>) -> StoreDiff<ValueEntry> {
        let Graft {
            path,
            node,
            children,
        } = graft;
        let mut diff = StoreDiff::default();
        let at_root = path.is_empty();
        let mut diff_path = path.clone();

        let mut target = &mut self.data;
        for segment in path {
            target = target.get_or_create_child(segment).0;
        }

        match children {
            None => {
                // the graft replaces the whole subtree
                let mut old = mem::replace(target, node);
                let local_sys = if at_root {
                    old.tree.as_mut().and_then(|t| t.remove(SYSTEM_TOPIC_ROOT))
                } else {
                    None
                };
                compute_node_diff(&old, target, &mut diff_path, &mut diff);
                if let Some(local_sys) = local_sys {
                    target.add_or_replace_child(SYSTEM_TOPIC_ROOT.to_owned(), local_sys);
                }
            }
            Some(children) => {
                // the graft only sets the node's value and its set of children, the contents of
                // the children follow in later grafts
                match (target.value.take(), node.value) {
                    (Some(old_value), None) => diff.removed.push(DiffEntry {
                        path: diff_path.clone(),
                        value: old_value,
                        ls_subscribers: None,
                    }),
                    (old_value, Some(new_value)) => {
                        if old_value.as_ref() != Some(&new_value) {
                            diff.added.push(DiffEntry {
                                path: diff_path.clone(),
                                value: new_value.clone(),
                                ls_subscribers: None,
                            });
                        }
                        target.value = Some(new_value);
                    }
                    (None, None) => {}
                }

                if let Some(tree) = &mut target.tree {
                    let keep: HashSet<&str> = children.iter().map(String::as_str).collect();
                    let obsolete: Vec<RegularKeySegment> = tree
                        .keys()
                        .filter(|key| {
                            !keep.contains(key.as_str())
                                && !(at_root && key.as_str() == SYSTEM_TOPIC_ROOT)
                        })
                        .cloned()
                        .collect();
                    let empty = Node::default();
                    for key in obsolete {
                        if let Some(child) = tree.remove(&key) {
                            diff_path.push(key);
                            compute_node_diff(&child, &empty, &mut diff_path, &mut diff);
                            diff_path.pop();
                        }
                    }
                    if tree.is_empty() {
                        target.tree = None;
                    }
                }
            }
        }

        diff
    }

    /// Replaces the `$SYS` subtree and returns which values were removed/added/changed by it.
    pub(crate) fn replace_sys_with_diff(
        &mut self,
        sys: Option<StoreNode>,
    ) -> StoreDiff<ValueEntry> {
        let old_sys = self
            .data
            .tree
            .as_mut()
            .and_then(|t| t.remove(SYSTEM_TOPIC_ROOT))
            .unwrap_or_default();
        let new_sys = sys.unwrap_or_default();

        let mut diff = StoreDiff::default();
        let mut path = vec![SYSTEM_TOPIC_ROOT.to_owned()];
        compute_node_diff(&old_sys, &new_sys, &mut path, &mut diff);

        if new_sys.value.is_some() || !new_sys.is_empty() {
            self.data
                .add_or_replace_child(SYSTEM_TOPIC_ROOT.to_owned(), new_sys);
        } else if self.data.is_empty() {
            self.data.tree = None;
        }

        diff
    }

    /// Graft this store's local `$SYS` subtree onto `data` received from a leader.
    ///
    /// Leader-owned subtrees (see [`LEADER_OWNED_SYS_TOPICS`]) are not taken from the local store
    /// but from `data`, since local copies may be stale (e.g. locks held by clients of a previous
    /// leader instance). If `data` does not contain them, they are dropped.
    ///
    /// The exception are the grave goods and last wills of `local_clients`: a proxy keeps those
    /// to itself and only hands them to the leader when the client disconnects, so the leader
    /// does not know them and the local entries must be retained.
    pub(crate) fn merge_local_sys_into(&self, data: &mut StoreNode, local_clients: &[ClientId]) {
        let leader_owned = data
            .get_child_mut(SYSTEM_TOPIC_ROOT)
            .and_then(|sys| sys.tree.take())
            .unwrap_or_default()
            .into_iter()
            .filter(|(key, _)| is_leader_owned_sys_topic(key));

        let mut sys = match self.data.get_child(SYSTEM_TOPIC_ROOT) {
            Some(local) => Node {
                value: local.value.clone(),
                tree: local.tree.as_ref().map(|t| {
                    t.iter()
                        .filter(|(key, _)| !is_leader_owned_sys_topic(key))
                        .map(|(key, node)| (key.to_owned(), node.to_owned()))
                        .collect()
                }),
            },
            None => Node::default(),
        };

        for (key, node) in leader_owned {
            sys.add_or_replace_child(key, node);
        }

        self.retain_proxy_local_client_entries(&mut sys, local_clients);

        if sys.value.is_some() || sys.tree.as_ref().is_some_and(|t| !t.is_empty()) {
            data.add_or_replace_child(SYSTEM_TOPIC_ROOT.to_owned(), sys);
        } else {
            data.strip();
        }
    }
}

impl Store {
    fn retain_proxy_local_client_entries(&self, sys: &mut StoreNode, local_clients: &[ClientId]) {
        let Some(local_clients_node) = self
            .data
            .get_child(SYSTEM_TOPIC_ROOT)
            .and_then(|sys| sys.get_child(SYSTEM_TOPIC_CLIENTS))
        else {
            return;
        };

        for client_id in local_clients {
            let client_id = client_id.to_string();
            let Some(local_client) = local_clients_node.get_child(&client_id) else {
                continue;
            };
            for field in [SYSTEM_TOPIC_GRAVE_GOODS, SYSTEM_TOPIC_LAST_WILL] {
                if let Some(entry) = local_client.get_child(field) {
                    let (clients, _) = sys.get_or_create_child(SYSTEM_TOPIC_CLIENTS.to_owned());
                    let (client, _) = clients.get_or_create_child(client_id.clone());
                    client.add_or_replace_child(field.to_owned(), entry.to_owned());
                }
            }
        }
    }
}

fn concat_key(path: &[&str], key: Option<&str>) -> String {
    let mut string = String::new();
    for elem in path {
        string.push_str(elem);
        string.push('/');
    }
    if let Some(key) = key {
        string.push_str(key);
    }
    string
}

pub fn dummy_state_store(data: &HashMap<String, Value>) -> StateSync {
    let mut store = Store::default();
    for (key, value) in data {
        let path = key.split('/').map(ToOwned::to_owned).collect::<Vec<_>>();
        store
            .insert(&path, value.clone().into(), false)
            .expect("could not insert into store");
    }
    StateSync {
        store: store.data,
        grave_goods: HashMap::new(),
        last_wills: HashMap::new(),
    }
}

#[cfg(test)]
mod test {

    #![allow(clippy::as_conversions)]
    #![allow(clippy::unwrap_used)]

    use super::*;
    use serde_json::json;
    use tokio::sync::mpsc;
    use worterbuch_common::parse_segments;

    fn reg_key_segs(key: &str) -> Box<[RegularKeySegment]> {
        parse_segments(key).unwrap().into()
    }

    fn chunking_test_tree() -> StoreNode {
        let mut data = HashMap::new();
        for i in 0..20 {
            data.insert(format!("a/{i}"), json!(i));
            data.insert(format!("a/{i}/x"), json!({"nested": [i, null]}));
            data.insert(format!("b/{i}/c/d"), Value::Null);
        }
        data.insert("a".to_owned(), json!("value on inner node"));
        data.insert("$SYS/clients/1234/address".to_owned(), json!("127.0.0.1"));
        data.insert("$SYS/locks/x".to_owned(), json!("1234"));
        data.insert("single".to_owned(), json!(true));
        let mut tree = dummy_state_store(&data).store;
        // also cover CAS values
        tree.graft(Graft {
            path: vec!["cas".to_owned(), "key".to_owned()],
            node: Node {
                value: Some(ValueEntry::Cas(json!("protected"), 7)),
                tree: None,
            },
            children: None,
        });
        tree
    }

    fn reassemble(chunks: Vec<Vec<Graft<ValueEntry>>>, reverse: bool) -> StoreNode {
        let mut grafts: Vec<_> = chunks.into_iter().flatten().collect();
        if reverse {
            grafts.reverse();
        }
        let mut tree = StoreNode::default();
        for graft in grafts {
            tree.graft(graft);
        }
        tree
    }

    #[test]
    fn chunked_tree_can_be_reassembled() {
        let tree = chunking_test_tree();
        let total = Store::ncount_values(&tree);
        assert_eq!(total, 65);

        for max_values in [0, 1, 2, 3, 7, 20, 64, 65, 66, 1000] {
            let chunks = tree.clone().into_chunks(max_values);

            for chunk in &chunks {
                assert!(!chunk.is_empty(), "max_values={max_values}");
                let values: usize = chunk.iter().map(|g| Store::ncount_values(&g.node)).sum();
                assert!(values <= max_values.max(1), "max_values={max_values}");
            }
            if max_values >= total {
                assert_eq!(chunks.len(), 1, "max_values={max_values}");
            }

            // also make sure chunks survive serialization
            let json = serde_json::to_string(&chunks).unwrap();
            let chunks: Vec<Vec<Graft<ValueEntry>>> = serde_json::from_str(&json).unwrap();

            assert_eq!(
                reassemble(chunks.clone(), false),
                tree,
                "max_values={max_values}"
            );
            assert_eq!(reassemble(chunks, true), tree, "max_values={max_values}");
        }
    }

    #[test]
    fn chunking_stops_when_receiver_is_gone() {
        let total = chunking_test_tree().into_chunks(3).len();
        assert!(total > 3);

        let mut emitted = 0;
        chunking_test_tree().chunk_into(3, |_| {
            emitted += 1;
            emitted < 2
        });
        assert_eq!(emitted, 2);
    }

    #[test]
    fn chunking_empty_tree_yields_single_empty_graft() {
        let chunks = StoreNode::default().into_chunks(10);
        assert_eq!(
            chunks,
            vec![vec![Graft {
                path: Vec::new(),
                node: StoreNode::default(),
                children: None,
            }]]
        );
    }

    #[test]
    fn split_nodes_are_sent_before_their_children() {
        let chunks = chunking_test_tree().into_chunks(3);
        let grafts: Vec<_> = chunks.into_iter().flatten().collect();
        for (i, graft) in grafts.iter().enumerate() {
            for earlier in &grafts[..i] {
                assert!(
                    !graft.path.starts_with(&earlier.path) || earlier.children.is_some(),
                    "{:?} is inside {:?}, which was not split",
                    graft.path,
                    earlier.path
                );
            }
            if !graft.path.is_empty() {
                let parent = &graft.path[..graft.path.len() - 1];
                let key = &graft.path[graft.path.len() - 1];
                assert!(
                    grafts[..i].iter().any(|g| g.path == parent
                        && g.children.as_ref().is_some_and(|c| c.contains(key))),
                    "parent of {:?} was not sent before it",
                    graft.path
                );
            }
        }
    }

    fn tree_from(entries: &[(&str, Value)]) -> StoreNode {
        let data: HashMap<String, Value> = entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        dummy_state_store(&data).store
    }

    fn sorted_entries(entries: Vec<DiffEntry<ValueEntry>>) -> Vec<(String, ValueEntry)> {
        let mut entries: Vec<_> = entries
            .into_iter()
            .map(|e| (e.path.join("/"), e.value))
            .collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries
    }

    #[test]
    fn applying_sync_grafts_produces_leader_state_and_diff() {
        let mut local_entries = vec![
            ("b", json!("inner value, removed on leader")),
            ("c/1", json!(1)),
            ("$SYS/local", json!("stays")),
        ];
        let mut leader_entries = vec![("c/1", json!(2)), ("new/x/y", json!("added"))];
        let keys: Vec<String> = (0..20).map(|i| format!("a/{i}")).collect();
        for (i, key) in keys.iter().enumerate() {
            local_entries.push((key, json!(i)));
            // one changed value
            leader_entries.push((key, json!(if i == 3 { 33 } else { i })));
        }
        let gone: Vec<String> = (0..10).map(|i| format!("gone/{i}/z")).collect();
        for key in &gone {
            local_entries.push((key, json!("removed on leader")));
        }
        let b_children: Vec<String> = (0..10).map(|i| format!("b/{i}")).collect();
        for key in &b_children {
            local_entries.push((key, json!("unchanged")));
            leader_entries.push((key, json!("unchanged")));
        }
        local_entries.push(("a/5/x", json!("removed on leader")));

        let local = tree_from(&local_entries);
        let leader = tree_from(&leader_entries);

        let mut local_without_sys = local.clone();
        local_without_sys.strip();
        let expected_diff = local_without_sys.diff(&leader);
        let expected_removed = sorted_entries(expected_diff.removed);
        let expected_added = sorted_entries(expected_diff.added);
        let mut expected_data = leader.clone();
        expected_data.add_or_replace_child(
            SYSTEM_TOPIC_ROOT.to_owned(),
            local.get_child(SYSTEM_TOPIC_ROOT).unwrap().clone(),
        );

        for max_values in [1, 2, 3, 7, 20, 64, 1000] {
            let mut store = Store::default();
            store.reset(local.clone());
            let mut diff = StoreDiff::default();
            for graft in leader.clone().into_chunks(max_values).into_iter().flatten() {
                let d = store.apply_sync_graft(graft);
                diff.removed.extend(d.removed);
                diff.added.extend(d.added);
            }
            store.count_entries();

            assert_eq!(store.data, expected_data, "max_values={max_values}");
            assert_eq!(store.len, Store::ncount_values(&expected_data));
            assert_eq!(
                sorted_entries(diff.removed),
                expected_removed,
                "max_values={max_values}"
            );
            assert_eq!(
                sorted_entries(diff.added),
                expected_added,
                "max_values={max_values}"
            );
        }
    }

    #[test]
    fn applying_empty_sync_clears_everything_but_sys() {
        let local = tree_from(&[("a/b", json!(1)), ("c", json!(2)), ("$SYS/x", json!(3))]);
        let mut store = Store::default();
        store.reset(local);
        let mut removed = Vec::new();
        for graft in StoreNode::default().into_chunks(10).into_iter().flatten() {
            removed.extend(store.apply_sync_graft(graft).removed);
        }
        assert_eq!(store.data, tree_from(&[("$SYS/x", json!(3))]));
        assert_eq!(
            sorted_entries(removed),
            vec![
                ("a/b".to_owned(), ValueEntry::Plain(json!(1))),
                ("c".to_owned(), ValueEntry::Plain(json!(2)))
            ]
        );
    }

    #[test]
    fn replacing_sys_reports_diff() {
        let mut store = Store::default();
        store.reset(tree_from(&[
            ("a", json!(1)),
            ("$SYS/x", json!(1)),
            ("$SYS/y", json!(2)),
        ]));
        let new_sys = tree_from(&[("y", json!(3)), ("z", json!(4))]);
        let diff = store.replace_sys_with_diff(Some(new_sys));
        assert_eq!(
            store.data,
            tree_from(&[("a", json!(1)), ("$SYS/y", json!(3)), ("$SYS/z", json!(4))])
        );
        assert_eq!(
            sorted_entries(diff.removed),
            vec![("$SYS/x".to_owned(), ValueEntry::Plain(json!(1)))]
        );
        assert_eq!(
            sorted_entries(diff.added),
            vec![
                ("$SYS/y".to_owned(), ValueEntry::Plain(json!(3))),
                ("$SYS/z".to_owned(), ValueEntry::Plain(json!(4)))
            ]
        );

        let diff = store.replace_sys_with_diff(None);
        assert_eq!(store.data, tree_from(&[("a", json!(1))]));
        assert_eq!(diff.removed.len(), 2);
    }

    #[test]
    fn count_values_up_to_stops_early() {
        let tree = chunking_test_tree();
        assert_eq!(tree.count_values_up_to(1000), 65);
        assert!(tree.count_values_up_to(10) <= 11);
        assert!(tree.count_values_up_to(10) > 10);
    }

    fn key_segs(key: &str) -> Vec<KeySegment> {
        KeySegment::parse(key)
    }

    #[test]
    fn test_insert_get() {
        let path = reg_key_segs("test/a/b");

        let mut store = Store::default();
        store
            .insert(&path, json!("Hello, World!").into(), false)
            .unwrap();

        assert_eq!(store.get(&path), Some(&json!("Hello, World!")));
        assert_eq!(store.get(&reg_key_segs("test/a")), None);
        assert_eq!(store.get(&reg_key_segs("test/a/b/c")), None);
    }

    #[test]
    fn test_insert_delete() {
        let path = reg_key_segs("test/a/b");

        let mut store = Store::default();
        store
            .insert(&path, json!("Hello, World!").into(), false)
            .unwrap();

        // assert_eq!(store.len)

        assert_eq!(store.get(&path), Some(&json!("Hello, World!")));
        assert_eq!(store.get(&reg_key_segs("test/a")), None);
        assert_eq!(store.get(&reg_key_segs("test/a/b/c")), None);

        store.delete(&reg_key_segs("test/a/b")).unwrap();
        assert_eq!(store.get(&reg_key_segs("test/a/b")), None);
    }

    #[test]
    fn test_wildcard() {
        let path0 = reg_key_segs("trolo/a");
        let path1 = reg_key_segs("test/a/b");
        let path2 = reg_key_segs("test/a/c");
        let path3 = reg_key_segs("trolo/a/b");
        let path4 = reg_key_segs("trolo/c/b");
        let path5 = reg_key_segs("trolo/c/b/d");

        let mut store = Store::default();
        store.insert(&path0, json!("0").into(), false).unwrap();
        store.insert(&path1, json!("1").into(), false).unwrap();
        store.insert(&path2, json!("2").into(), false).unwrap();
        store.insert(&path3, json!("3").into(), false).unwrap();
        store.insert(&path4, json!("4").into(), false).unwrap();
        store.insert(&path5, json!("5").into(), false).unwrap();

        let res = store.get_matches(&key_segs("test/a/?")).unwrap();
        assert_eq!(res.len(), 2);
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/b".to_owned(), json!("1")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/c".to_owned(), json!("2")))
        );

        let res = store.get_matches(&key_segs("trolo/?/b")).unwrap();
        assert_eq!(res.len(), 2);
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/a/b".to_owned(), json!("3")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/c/b".to_owned(), json!("4")))
        );

        let res = store.get_matches(&key_segs("?/a/b")).unwrap();
        assert_eq!(res.len(), 2);
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/b".to_owned(), json!("1")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/a/b".to_owned(), json!("3")))
        );

        let res = store.get_matches(&key_segs("?/?/b")).unwrap();
        assert_eq!(res.len(), 3);
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/b".to_owned(), json!("1")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/a/b".to_owned(), json!("3")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/c/b".to_owned(), json!("4")))
        );
    }

    #[test]
    fn test_multi_wildcard() {
        let path0 = reg_key_segs("trolo/a");
        let path1 = reg_key_segs("test/a/b");
        let path2 = reg_key_segs("test/a/c");
        let path3 = reg_key_segs("trolo/a/b");
        let path4 = reg_key_segs("trolo/c/b");
        let path5 = reg_key_segs("trolo/c/b/d");

        let mut store = Store::default();
        store.insert(&path0, json!("0").into(), false).unwrap();
        store.insert(&path1, json!("1").into(), false).unwrap();
        store.insert(&path2, json!("2").into(), false).unwrap();
        store.insert(&path3, json!("3").into(), false).unwrap();
        store.insert(&path4, json!("4").into(), false).unwrap();
        store.insert(&path5, json!("5").into(), false).unwrap();

        let res = store.get_matches(&key_segs("test/a/#")).unwrap();
        assert_eq!(res.len(), 2);
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/b".to_owned(), json!("1")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/c".to_owned(), json!("2")))
        );

        let res = store.get_matches(&key_segs("trolo/#")).unwrap();
        assert_eq!(res.len(), 4);
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/a".to_owned(), json!("0")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/a/b".to_owned(), json!("3")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/c/b".to_owned(), json!("4")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/c/b/d".to_owned(), json!("5")))
        );

        let res = store.get_matches(&key_segs("#")).unwrap();
        assert_eq!(res.len(), 6);
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/a".to_owned(), json!("0")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/b".to_owned(), json!("1")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("test/a/c".to_owned(), json!("2")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/a/b".to_owned(), json!("3")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/c/b".to_owned(), json!("4")))
        );
        assert!(
            res.iter()
                .any(|e| e == &KeyValuePair::of("trolo/c/b/d".to_owned(), json!("5")))
        );
    }

    #[test]
    fn empty_ls_subscriber_nodes_are_pruned() {
        let mut store = Store::default();
        let (tx, _) = mpsc::channel(1);
        let add = |store: &mut Store, parent: &[&str], tid| {
            let parent: Vec<String> = parent.iter().map(|s| (*s).to_owned()).collect();
            let subscriber = LsSubscriber::new(
                SubscriptionId::new(ClientId::nil(), tid),
                parent.clone(),
                tx.clone(),
                false,
            );
            store.add_ls_subscriber(&parent, subscriber.clone());
            subscriber
        };
        let s1 = add(&mut store, &["a", "b"], 1);
        let s2 = add(&mut store, &["a", "c"], 2);
        let s3 = add(&mut store, &["a"], 3);

        assert!(store.unsubscribe_ls(&s1.parent, &s1.id));
        assert!(!store.unsubscribe_ls(&s1.parent, &s1.id));
        let a = &store.subscribers.tree["a"];
        assert!(!a.tree.contains_key("b"));
        assert!(a.tree.contains_key("c"));

        store.remove_ls_subscriber(s2);
        // "a" still has a subscriber of its own
        assert!(store.subscribers.tree["a"].tree.is_empty());

        assert!(store.unsubscribe_ls(&s3.parent, &s3.id));
        assert!(store.subscribers.is_empty());
    }

    #[test]
    fn insert_detects_ls_subscribers_empty() {
        let mut store = Store::default();
        let parent = ["hello".to_owned(), "there".to_owned()];
        let path = ["hello".to_owned(), "there".to_owned(), "world".to_owned()];

        let (_, subscribers) = store.insert(&path, json!("Hello!").into(), false).unwrap();
        assert!(subscribers.is_none());

        let (tx, _) = mpsc::channel(1);
        let subscriber = LsSubscriber::new(
            SubscriptionId::new(ClientId::new_v4(), 123),
            parent.clone().into(),
            tx,
            true,
        );
        store.add_ls_subscriber(&parent, subscriber);
        let (_, subscribers) = store
            .insert(&path, json!("Hello There!").into(), false)
            .unwrap();
        assert!(subscribers.is_none());
    }

    #[test]
    fn delete_detects_ls_subscribers_not_empty() {
        let mut store = Store::default();
        let parent = ["hello".to_owned(), "there".to_owned()];
        let path = ["hello".to_owned(), "there".to_owned(), "world".to_owned()];
        let path2 = ["hello".to_owned(), "there".to_owned(), "you".to_owned()];

        let (_, subscribers) = store.insert(&path, json!("Hello!").into(), false).unwrap();
        assert!(subscribers.is_none());

        let (tx, _) = mpsc::channel(1);
        let subscriber = LsSubscriber::new(
            SubscriptionId::new(ClientId::new_v4(), 123),
            parent.clone().into(),
            tx,
            false,
        );
        store.add_ls_subscriber(&parent, subscriber);
        store
            .insert(&path, json!("Hello There!").into(), false)
            .unwrap();
        let subscribers = store.delete(&path).unwrap().unwrap().1.unwrap();
        assert_eq!(subscribers.len(), 1);

        store
            .insert(&path, json!("Hello There!").into(), false)
            .unwrap();
        store
            .insert(&path2, json!("Hello There!").into(), false)
            .unwrap();
        let subscribers = store.delete(&path).unwrap().unwrap().1.unwrap();
        assert_eq!(subscribers.len(), 1);
    }

    #[test]
    fn pdelete_detects_ls_subscribers_not_empty() {
        let mut store = Store::default();
        let parent = ["hello".to_owned(), "there".to_owned()];
        let path = ["hello".to_owned(), "there".to_owned(), "world".to_owned()];
        let del_path = ["hello".into(), "there".into(), KeySegment::Wildcard];

        let (_, subscribers) = store.insert(&path, json!("Hello!").into(), false).unwrap();
        assert!(subscribers.is_none());

        let (tx, _) = mpsc::channel(1);
        let subscriber = LsSubscriber::new(
            SubscriptionId::new(ClientId::new_v4(), 123),
            parent.clone().into(),
            tx,
            true,
        );
        store.add_ls_subscriber(&parent, subscriber);
        store
            .insert(&path, json!("Hello There!").into(), false)
            .unwrap();
        let subscribers = store.delete_matches(&del_path).unwrap().1.unwrap();
        assert_eq!(subscribers.len(), 1);
    }

    #[test]
    fn insert_detects_ls_subscribers_not_empty() {
        let mut store = Store::default();
        let parent = ["hello".to_owned(), "there".to_owned()];
        let path = ["hello".to_owned(), "there".to_owned(), "world".to_owned()];

        let (tx, _) = mpsc::channel(1);
        let subscriber = LsSubscriber::new(
            SubscriptionId::new(ClientId::new_v4(), 123),
            parent.clone().into(),
            tx,
            false,
        );
        store.add_ls_subscriber(&parent, subscriber);
        let (_, subscribers) = store
            .insert(&path, json!("Hello There!").into(), false)
            .unwrap();
        let subscribers = subscribers.unwrap();
        assert_eq!(subscribers.len(), 1);
        assert_eq!(subscribers[0].1, vec!["world".to_owned()]);
    }

    #[test]
    fn initial_cas_insert_with_version_0_succeeds() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!("hello"), 0, false).is_ok());
    }

    #[test]
    fn plain_to_cas_upgrade_with_version_0_succeeds() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_plain(&path, json!(1), false).is_ok());
        assert!(store.insert_cas(&path, json!(2), 0, false).is_ok());
    }

    #[test]
    fn initial_cas_insert_with_version_1_fails() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!("hello"), 1, false).is_err())
    }

    #[test]
    fn plain_to_cas_upgrade_with_version_1_fails() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_plain(&path, json!(1), false).is_ok());
        assert!(store.insert_cas(&path, json!(2), 1, false).is_err());
    }

    #[test]
    fn cas_set_with_previous_version_number_fails() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert!(store.insert_cas(&path, json!(1), 1, false).is_ok());
        assert!(store.insert_cas(&path, json!(2), 2, false).is_ok());
        assert!(store.insert_cas(&path, json!(3), 1, false).is_err());
    }

    #[test]
    fn cas_set_with_same_version_number_fails() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert!(store.insert_cas(&path, json!(1), 1, false).is_ok());
        assert!(store.insert_cas(&path, json!(2), 2, false).is_ok());
        assert!(store.insert_cas(&path, json!(3), 2, false).is_err());
    }

    #[test]
    fn cas_set_with_next_version_number_succeeds() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert!(store.insert_cas(&path, json!(1), 1, false).is_ok());
        assert!(store.insert_cas(&path, json!(2), 2, false).is_ok());
        assert!(store.insert_cas(&path, json!(3), 3, false).is_ok());
    }

    #[test]
    fn cas_set_with_future_version_number_fails() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert!(store.insert_cas(&path, json!(1), 1, false).is_ok());
        assert!(store.insert_cas(&path, json!(2), 2, false).is_ok());
        assert!(store.insert_cas(&path, json!(3), 4, false).is_err());
    }

    #[test]
    fn cas_value_can_be_deleted() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert_eq!(store.get(&path), Some(&json!(0)));
        assert!(store.delete(&path,).is_ok());
        assert_eq!(store.get(&path), None);
    }

    #[test]
    fn cas_value_can_be_pdeleted() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let pattern = key_segs("hello/#");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert_eq!(store.get(&path), Some(&json!(0)));
        assert!(store.delete_matches(&pattern).is_ok());
        assert_eq!(store.get(&path), None);
    }

    #[test]
    fn cas_set_increments_version() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert_eq!(store.cget(&path), Some((&json!(0), 1)));
        assert!(store.insert_cas(&path, json!(1), 1, false).is_ok());
        assert_eq!(store.cget(&path), Some((&json!(1), 2)));
    }

    #[test]
    fn regular_set_cannot_overwrite_cas_value() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        assert!(store.insert_cas(&path, json!(0), 0, false).is_ok());
        assert_eq!(store.cget(&path), Some((&json!(0), 1)));
        assert!(store.insert_plain(&path, json!(1), false).is_err());
    }

    #[test]
    fn lock_can_be_acquired() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let client = ClientId::new_v4();
        assert!(store.lock(client, path).is_ok());
    }

    #[test]
    fn lock_can_be_acquired_by_only_one_client() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let client_1 = ClientId::new_v4();
        let client_2 = ClientId::new_v4();
        assert!(store.lock(client_1, path.clone()).is_ok());
        assert!(store.lock(client_2, path).is_err());
    }

    #[test]
    fn lock_can_be_re_acquired_after_unlock() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let client_1 = ClientId::new_v4();
        let client_2 = ClientId::new_v4();
        assert!(store.lock(client_1, path.clone()).is_ok());
        assert!(store.lock(client_2, path.clone()).is_err());
        store.unlock(client_1, &path).unwrap();
        assert!(store.lock(client_2, path).is_ok());
    }

    #[test]
    fn locked_value_can_be_written() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let client_1 = ClientId::new_v4();
        assert!(store.lock(client_1, path.clone()).is_ok());
        assert!(store.insert_plain(&path, json!("hello"), false).is_ok());
        assert_eq!(store.get(&path), Some(&json!("hello")));
    }

    #[test]
    fn locked_value_can_be_deleted() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let client_1 = ClientId::new_v4();
        assert!(store.lock(client_1, path.clone()).is_ok());
        assert!(store.insert_plain(&path, json!("hello"), false).is_ok());
        assert_eq!(store.get(&path), Some(&json!("hello")));
        assert!(store.delete(&path,).is_ok());
        assert_eq!(store.get(&path), None);
    }

    #[test]
    fn unlocking_a_key_does_not_delete_its_value() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let client_1 = ClientId::new_v4();
        assert!(store.lock(client_1, path.clone()).is_ok());
        assert!(store.insert_plain(&path, json!("hello"), false).is_ok());
        store.unlock(client_1, &path).unwrap();
        assert_eq!(store.get(&path), Some(&json!("hello")));
    }

    #[test]
    fn unlocking_a_key_does_not_delete_its_sub_tree() {
        let mut store = Store::default();
        let path = reg_key_segs("hello/cas");
        let path2 = reg_key_segs("hello/cas/test");
        let client_1 = ClientId::new_v4();
        assert!(store.lock(client_1, path.clone()).is_ok());
        assert!(store.insert_plain(&path2, json!("hello"), false).is_ok());
        store.unlock(client_1, &path).unwrap();
        assert_eq!(store.get(&path2), Some(&json!("hello")));
    }

    #[test]
    fn locked_key_is_deleted_by_pdelete() {
        let mut store = Store::default();

        let del = key_segs("hello/#");
        let path = reg_key_segs("hello/cas");
        let path2 = reg_key_segs("hello/cas/test");
        let path3 = reg_key_segs("hello/cas/test2");
        let client_1 = ClientId::new_v4();
        store.insert_plain(&path, json!("hello1"), false).unwrap();
        store.insert_plain(&path2, json!("hello2"), false).unwrap();
        store.insert_plain(&path3, json!("hello3"), false).unwrap();
        store.lock(client_1, path2.clone()).unwrap();
        assert!(store.delete_matches(&del).is_ok());
        assert_eq!(store.get(&path), None);
        assert_eq!(store.get(&path2), None);
        assert_eq!(store.get(&path3), None);
    }

    #[test]
    fn diff_detects_added_value() {
        let old = Node::<i32>::default();
        let mut new = Node::<i32>::default();
        new.set_value(42);

        let diff = old.diff(&new);

        assert!(diff.removed.is_empty());
        assert_eq!(diff.added.len(), 1);
        assert_eq!(diff.added[0].path, Vec::<RegularKeySegment>::new());
        assert_eq!(diff.added[0].value, 42);
    }

    #[test]
    fn diff_detects_removed_value() {
        let mut old = Node::<i32>::default();
        old.set_value(42);
        let new = Node::<i32>::default();

        let diff = old.diff(&new);

        assert!(diff.added.is_empty());
        assert_eq!(diff.removed.len(), 1);
        assert_eq!(diff.removed[0].path, Vec::<RegularKeySegment>::new());
        assert_eq!(diff.removed[0].value, 42);
    }

    #[test]
    fn diff_detects_changed_value() {
        let mut old = Node::<i32>::default();
        old.set_value(1);
        let mut new = Node::<i32>::default();
        new.set_value(2);

        let diff = old.diff(&new);

        assert!(diff.removed.is_empty());
        assert_eq!(diff.added.len(), 1);
        assert_eq!(diff.added[0].value, 2);
    }

    #[test]
    fn diff_ignores_unchanged_value() {
        let mut old = Node::<i32>::default();
        old.set_value(1);
        let mut new = Node::<i32>::default();
        new.set_value(1);

        let diff = old.diff(&new);

        assert!(diff.added.is_empty());
        assert!(diff.removed.is_empty());
    }

    #[test]
    fn diff_ignores_identical_empty_trees() {
        let old = Node::<i32>::default();
        let new = Node::<i32>::default();

        let diff = old.diff(&new);

        assert!(diff.added.is_empty());
        assert!(diff.removed.is_empty());
    }

    #[test]
    fn diff_detects_nested_changes() {
        let mut old_store = Store::default();
        old_store
            .insert_plain(&reg_key_segs("a/b"), json!(1), false)
            .unwrap();
        old_store
            .insert_plain(&reg_key_segs("a/c"), json!(2), false)
            .unwrap();
        old_store
            .insert_plain(&reg_key_segs("x/y"), json!(3), false)
            .unwrap();

        let mut new_store = Store::default();
        // a/b is unchanged
        new_store
            .insert_plain(&reg_key_segs("a/b"), json!(1), false)
            .unwrap();
        // a/c is changed
        new_store
            .insert_plain(&reg_key_segs("a/c"), json!(99), false)
            .unwrap();
        // a/d is added
        new_store
            .insert_plain(&reg_key_segs("a/d"), json!(4), false)
            .unwrap();
        // x/y is removed (not present in new_store)

        let diff = old_store.data.diff(&new_store.data);

        assert_eq!(diff.removed.len(), 1);
        assert_eq!(diff.removed[0].path, reg_key_segs("x/y").to_vec());
        assert_eq!(diff.removed[0].value, ValueEntry::Plain(json!(3)));

        assert_eq!(diff.added.len(), 2);
        assert!(
            diff.added
                .iter()
                .any(|e| e.path == reg_key_segs("a/c").to_vec()
                    && e.value == ValueEntry::Plain(json!(99)))
        );
        assert!(
            diff.added
                .iter()
                .any(|e| e.path == reg_key_segs("a/d").to_vec()
                    && e.value == ValueEntry::Plain(json!(4)))
        );
    }

    #[test]
    fn cas_values_are_serde_roundtrippable() {
        let val = ValueEntry::Cas(json!(123), 1);

        // Value
        let json = json!(val);
        let deserialized = serde_json::from_value(json).unwrap();
        assert_eq!(val, deserialized);

        // String
        let json = json!(val).to_string();
        let deserialized = serde_json::from_str(&json).unwrap();
        assert_eq!(val, deserialized);
    }

    fn store_with(entries: &[(&str, Value)]) -> Store {
        let mut store = Store::default();
        for (key, value) in entries {
            store
                .insert(&reg_key_segs(key), value.clone().into(), false)
                .unwrap();
        }
        store
    }

    fn sync_proxy(leader: &mut Store, proxy: &mut Store) -> Vec<String> {
        sync_proxy_with_clients(leader, proxy, &[])
    }

    fn sync_proxy_with_clients(
        leader: &mut Store,
        proxy: &mut Store,
        local_clients: &[ClientId],
    ) -> Vec<String> {
        let mut data = leader.export_for_proxy();
        proxy.merge_local_sys_into(&mut data, local_clients);
        let diff = proxy.reset_with_diff(data);
        let mut removed: Vec<String> = diff.removed.iter().map(|e| e.path.join("/")).collect();
        removed.sort();
        removed
    }

    #[test]
    fn export_for_proxy_only_keeps_leader_owned_sys_topics() {
        let mut leader = store_with(&[
            ("$SYS/locks/a", json!("client-1")),
            ("$SYS/clients/client-1/address", json!("127.0.0.1")),
            ("$SYS/version", json!("1.7.0")),
            ("data/a", json!(1)),
        ]);

        let mut export = Store::default();
        export.reset(leader.export_for_proxy());

        assert_eq!(
            export.get(&reg_key_segs("$SYS/locks/a")),
            Some(&json!("client-1"))
        );
        assert_eq!(
            export.get(&reg_key_segs("$SYS/clients/client-1/address")),
            Some(&json!("127.0.0.1"))
        );
        assert_eq!(export.get(&reg_key_segs("$SYS/version")), None);
        assert_eq!(export.get(&reg_key_segs("data/a")), Some(&json!(1)));

        let plain = leader.export();
        assert!(plain.get_child(SYSTEM_TOPIC_ROOT).is_none());
    }

    #[test]
    fn proxy_sync_replaces_stale_leader_owned_sys_topics() {
        // proxy state mirrored from a previous leader instance
        let mut proxy = store_with(&[
            ("$SYS/locks/a", json!("leader-client")),
            ("$SYS/locks/b", json!("proxy-client")),
            ("$SYS/clients/leader-client/address", json!("10.0.0.1")),
            ("$SYS/clients/proxy-client/address", json!("10.0.0.2")),
            ("$SYS/mode", json!("proxy")),
            ("data/a", json!(1)),
        ]);
        // new leader instance only knows about the proxy's client and its lock
        let mut leader = store_with(&[
            ("$SYS/locks/b", json!("proxy-client")),
            ("$SYS/clients/proxy-client/address", json!("10.0.0.2")),
            ("$SYS/mode", json!("leader")),
            ("data/a", json!(1)),
        ]);

        let removed = sync_proxy(&mut leader, &mut proxy);

        assert_eq!(proxy.get(&reg_key_segs("$SYS/locks/a")), None);
        assert_eq!(
            proxy.get(&reg_key_segs("$SYS/clients/leader-client/address")),
            None
        );
        assert_eq!(
            proxy.get(&reg_key_segs("$SYS/locks/b")),
            Some(&json!("proxy-client"))
        );
        assert_eq!(
            proxy.get(&reg_key_segs("$SYS/clients/proxy-client/address")),
            Some(&json!("10.0.0.2"))
        );
        // proxy-local $SYS topics are retained
        assert_eq!(proxy.get(&reg_key_segs("$SYS/mode")), Some(&json!("proxy")));
        assert_eq!(proxy.get(&reg_key_segs("data/a")), Some(&json!(1)));

        // subscribers get notified about the stale entries being removed
        assert!(removed.contains(&"$SYS/locks/a".to_owned()), "{removed:?}");
        assert!(
            removed.contains(&"$SYS/clients/leader-client/address".to_owned()),
            "{removed:?}"
        );
    }

    #[test]
    fn proxy_sync_drops_stale_locks_when_leader_has_none() {
        let mut proxy = store_with(&[
            ("$SYS/locks/a", json!("leader-client")),
            ("$SYS/mode", json!("proxy")),
        ]);
        let mut leader = store_with(&[("data/a", json!(1))]);

        let removed = sync_proxy(&mut leader, &mut proxy);

        assert_eq!(proxy.get(&reg_key_segs("$SYS/locks/a")), None);
        assert_eq!(proxy.get(&reg_key_segs("$SYS/mode")), Some(&json!("proxy")));
        assert_eq!(proxy.get(&reg_key_segs("data/a")), Some(&json!(1)));
        assert!(removed.contains(&"$SYS/locks/a".to_owned()), "{removed:?}");
    }

    #[test]
    fn null_values_survive_serde_roundtrip() {
        let mut store = store_with(&[
            ("a/null", json!(null)),
            ("a/one", json!(1)),
            ("b", json!(null)),
        ]);
        let json = serde_json::to_string(&store.export()).unwrap();
        let mut restored = Store::default();
        restored.reset(serde_json::from_str(&json).unwrap());

        assert_eq!(restored.get(&reg_key_segs("a/null")), Some(&json!(null)));
        assert_eq!(restored.get(&reg_key_segs("a/one")), Some(&json!(1)));
        assert_eq!(restored.get(&reg_key_segs("b")), Some(&json!(null)));
        assert!(restored.data.is_clean());
        assert_eq!(restored.len(), 3);
    }

    #[test]
    fn proxy_sync_retains_grave_goods_and_last_will_of_local_clients() {
        let local = ClientId::from_u128(1);
        let remote = ClientId::from_u128(2);
        let mut proxy = store_with(&[
            (&format!("$SYS/clients/{local}/clientName"), json!("local")),
            (&format!("$SYS/clients/{local}/graveGoods"), json!(["gg/#"])),
            (
                &format!("$SYS/clients/{local}/lastWill"),
                json!([{"key": "lw", "value": 1}]),
            ),
            (&format!("$SYS/clients/{remote}/graveGoods"), json!(["x/#"])),
            (&format!("$SYS/clients/{remote}/lastWill"), json!([])),
        ]);
        // new leader re-registered the local client (incl. its name), never heard of `remote`
        let mut leader = store_with(&[
            (&format!("$SYS/clients/{local}/clientName"), json!("local")),
            (&format!("$SYS/clients/{local}/protocol"), json!("TCP")),
        ]);

        let removed = sync_proxy_with_clients(&mut leader, &mut proxy, &[local]);

        let get = |store: &Store, field: &str, client: ClientId| {
            store
                .get(&reg_key_segs(&format!("$SYS/clients/{client}/{field}")))
                .cloned()
        };
        assert_eq!(get(&proxy, "graveGoods", local), Some(json!(["gg/#"])));
        assert_eq!(
            get(&proxy, "lastWill", local),
            Some(json!([{"key": "lw", "value": 1}]))
        );
        assert_eq!(get(&proxy, "clientName", local), Some(json!("local")));
        assert_eq!(get(&proxy, "protocol", local), Some(json!("TCP")));
        assert_eq!(get(&proxy, "graveGoods", remote), None);
        assert_eq!(get(&proxy, "lastWill", remote), None);
        assert!(proxy.data.is_clean());

        // retained entries are not reported as removed, so subscribers see no flicker
        assert!(
            !removed.iter().any(|k| k.contains(&local.to_string())),
            "{removed:?}"
        );
        assert!(
            removed.contains(&format!("$SYS/clients/{remote}/graveGoods")),
            "{removed:?}"
        );
    }
}
