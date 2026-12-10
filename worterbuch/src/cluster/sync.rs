/*
 *  Incremental initial sync of followers and proxies with the leader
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
    Worterbuch,
    cluster::protocol::{ClusterStateChange, InitStart, LeaderMessage},
    store::{Graft, StoreNode},
};
use std::fmt;
use worterbuch_common::{ValueEntry, error::WorterbuchError, protocol::v1::SYSTEM_TOPIC_ROOT};

#[derive(Debug)]
pub(crate) enum SyncError {
    /// The leader sent something that is not allowed at this point of the initial sync
    Protocol(String),
    /// Applying the received state to the local store failed
    Worterbuch(WorterbuchError),
}

impl fmt::Display for SyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SyncError::Protocol(e) => write!(f, "initial sync protocol violation: {e}"),
            SyncError::Worterbuch(e) => write!(f, "could not apply initial sync: {e}"),
        }
    }
}

impl From<WorterbuchError> for SyncError {
    fn from(value: WorterbuchError) -> Self {
        SyncError::Worterbuch(value)
    }
}

/// The result of a completed initial sync.
#[derive(Debug)]
pub(crate) struct SyncComplete {
    /// grave goods and last wills received from the leader
    pub start: InitStart,
    /// changes the leader made after taking the snapshot that was transferred, in the order the
    /// leader made them; they must be applied (in order) before any later leader message
    pub pending_changes: Vec<ClusterStateChange>,
}

/// Applies the initial sync messages received from the leader to the local store as they arrive.
///
/// All chunks except the `$SYS` subtree are applied to the store immediately, so there is no
/// long-running step at the end that would keep the follower/proxy from reading from the leader's
/// socket. The `$SYS` subtree is collected and applied once the sync is complete, since it needs
/// to be merged with the local one (see [`Worterbuch::finish_sync`]).
///
/// The leader forwards changes it makes during the sync interleaved with the chunks. These are
/// queued and handed out once the snapshot is complete, since applying them earlier could let a
/// later chunk overwrite them with older data.
pub(crate) struct IncrementalSync {
    /// proxies keep the local parts of their `$SYS` subtree and notify subscribers of changes
    proxy: bool,
    start: Option<InitStart>,
    sys: Option<StoreNode>,
    chunks: usize,
    pending_changes: Vec<ClusterStateChange>,
}

impl IncrementalSync {
    pub(crate) fn new(proxy: bool) -> Self {
        Self {
            proxy,
            start: None,
            sys: None,
            chunks: 0,
            pending_changes: Vec::new(),
        }
    }

    /// Processes the next message received from the leader. Returns the grave goods and last
    /// wills received from the leader and the changes that need to be applied once the sync is
    /// complete, `None` if more messages are expected.
    pub(crate) async fn process(
        &mut self,
        msg: LeaderMessage,
        worterbuch: &mut Worterbuch,
    ) -> Result<Option<SyncComplete>, SyncError> {
        match (msg, &self.start) {
            (LeaderMessage::InitStart(start), None) => {
                worterbuch.begin_sync().await?;
                self.start = Some(start);
                Ok(None)
            }
            (LeaderMessage::InitChunk(grafts), Some(_)) => {
                self.chunks += 1;
                let grafts = grafts
                    .into_iter()
                    .filter_map(|graft| self.divert_sys(graft))
                    .collect();
                worterbuch.apply_sync_chunk(grafts, self.proxy).await?;
                Ok(None)
            }
            (LeaderMessage::Mut(change), Some(_)) => {
                self.pending_changes.push(change);
                Ok(None)
            }
            (LeaderMessage::InitEnd, Some(_)) => {
                worterbuch
                    .finish_sync(self.sys.take(), self.proxy, self.proxy)
                    .await?;
                Ok(self.start.take().map(|start| SyncComplete {
                    start,
                    pending_changes: std::mem::take(&mut self.pending_changes),
                }))
            }
            (msg, None) => Err(SyncError::Protocol(format!(
                "expected start of initial sync, but got something different: {msg:?}"
            ))),
            (msg, Some(_)) => Err(SyncError::Protocol(format!(
                "expected initial sync chunk, but got something different: {msg:?}"
            ))),
        }
    }

    /// The number of chunks received so far.
    pub(crate) fn chunks(&self) -> usize {
        self.chunks
    }

    /// Collects everything in `graft` that belongs to the `$SYS` subtree and returns the rest.
    fn divert_sys(&mut self, mut graft: Graft<ValueEntry>) -> Option<Graft<ValueEntry>> {
        match graft.path.first() {
            Some(first) if first == SYSTEM_TOPIC_ROOT => {
                // the sys subtree is assembled from scratch, so we can ignore the list of
                // children, there is nothing to remove
                self.sys.get_or_insert_default().graft(Graft {
                    path: graft.path.split_off(1),
                    node: graft.node,
                    children: None,
                });
                None
            }
            None if graft.children.is_none() => {
                // a graft containing the whole store
                if let Some(sys) = graft
                    .node
                    .tree
                    .as_mut()
                    .and_then(|t| t.remove(SYSTEM_TOPIC_ROOT))
                {
                    self.sys.get_or_insert_default().graft(Graft {
                        path: Vec::new(),
                        node: sys,
                        children: None,
                    });
                }
                if graft.node.tree.as_ref().is_some_and(|t| t.is_empty()) {
                    graft.node.tree = None;
                }
                Some(graft)
            }
            _ => Some(graft),
        }
    }
}
