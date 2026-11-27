/*
 *  Turso-based persistence implementation for the Worterbuch server.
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

mod trie;

use crate::{
    Config, Worterbuch,
    persistence::{
        PersistentStorage, TIMESTAMP_FILE_NAME, error::PersistenceResult, turso::trie::TursoTrie,
    },
    store::Store,
};
use std::{fmt, path::PathBuf, time::Duration};
use tokio::{
    fs, select, spawn,
    sync::{mpsc, oneshot},
};
use tosub::Subsystem;
use tracing::{debug, error, info, trace};
use worterbuch_common::{
    ClientId, GraveGoods, Key, KeySegment, KeyValuePair, LastWill, ValueEntry, parse_segments,
};

enum StoreAction {
    Update(Key, ValueEntry),
    UpdateLastWill(ClientId, Option<LastWill>, oneshot::Sender<()>),
    UpdateGraveGoods(ClientId, Option<GraveGoods>, oneshot::Sender<()>),
    Delete(Key),
    Clear,
    Load(oneshot::Sender<Worterbuch>),
    UpdateTimestamp,
}

impl fmt::Debug for StoreAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreAction::Update(key, _) => f.debug_tuple("Update").field(key).finish(),
            StoreAction::UpdateLastWill(client_id, ..) => {
                f.debug_tuple("UpdateLastWill").field(client_id).finish()
            }
            StoreAction::UpdateGraveGoods(client_id, ..) => {
                f.debug_tuple("UpdateGraveGoods").field(client_id).finish()
            }
            StoreAction::Delete(key) => f.debug_tuple("Delete").field(key).finish(),
            StoreAction::Clear => f.debug_tuple("Clear").finish(),
            StoreAction::Load(_) => f.debug_tuple("Load").finish(),
            StoreAction::UpdateTimestamp => f.debug_tuple("UpdateTimestamp").finish(),
        }
    }
}

pub struct PersistentTursoStore {
    tx: mpsc::Sender<StoreAction>,
}

impl PersistentTursoStore {
    pub async fn new(subsys: &Subsystem, config: Config) -> PersistenceResult<Self> {
        let path = PathBuf::from(&config.data_dir).join("worterbuch.turso.db");
        let timestamp_file_path = PathBuf::from(&config.data_dir).join(TIMESTAMP_FILE_NAME);

        info!(
            "Using turso persistence with persistence file {}",
            path.display()
        );

        fs::create_dir_all(&config.data_dir).await?;

        let db = TursoTrie::open(path).await?;

        let (tx, rx) = mpsc::channel(config.channel_buffer_size);

        let txc = tx.clone();
        subsys.spawn("timestamp-update", move |s| async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                select! {
                    biased;
                    _ = s.shutdown_requested() => break,
                    _ = interval.tick() => {
                        if txc.send(StoreAction::UpdateTimestamp).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        spawn(run(db, rx, config, timestamp_file_path));

        Ok(Self { tx })
    }
}

impl PersistentStorage for PersistentTursoStore {
    async fn update_value(&self, key: &Key, value: &ValueEntry) -> PersistenceResult<()> {
        let _ = self
            .tx
            .send(StoreAction::Update(key.clone(), value.clone()))
            .await;
        Ok(())
    }

    async fn update_grave_goods(
        &self,
        client_id: ClientId,
        grave_goods: Option<GraveGoods>,
    ) -> PersistenceResult<()> {
        let (tx, rx) = oneshot::channel();
        let _ = self
            .tx
            .send(StoreAction::UpdateGraveGoods(client_id, grave_goods, tx))
            .await;
        let _ = rx.await;
        Ok(())
    }

    async fn update_last_will(
        &self,
        client_id: ClientId,
        last_will: Option<LastWill>,
    ) -> PersistenceResult<()> {
        let (tx, rx) = oneshot::channel();
        let _ = self
            .tx
            .send(StoreAction::UpdateLastWill(client_id, last_will, tx))
            .await;
        let _ = rx.await;
        Ok(())
    }

    async fn delete_value(&self, key: &Key) -> PersistenceResult<()> {
        let _ = self.tx.send(StoreAction::Delete(key.clone())).await;
        Ok(())
    }

    async fn flush(&mut self, _: &mut Worterbuch) -> PersistenceResult<()> {
        Ok(())
    }

    async fn load(&self, _: &Config) -> PersistenceResult<Worterbuch> {
        let (tx, rx) = oneshot::channel();
        let _ = self.tx.send(StoreAction::Load(tx)).await;
        Ok(rx.await?)
    }

    async fn clear(&self) -> PersistenceResult<()> {
        let _ = self.tx.send(StoreAction::Clear).await;
        Ok(())
    }
}

async fn run(
    mut db: TursoTrie,
    mut rx: mpsc::Receiver<StoreAction>,
    config: Config,
    timestamp_file_path: PathBuf,
) {
    let mut next_action = None;

    let mut update_timestamp = false;

    loop {
        let action = if let Some(action) = next_action.take() {
            trace!("Next action already scheduled, running it …");
            action
        } else {
            trace!("No action scheduled yet, waiting to receive one …");
            match rx.recv().await {
                Some(action) => {
                    trace!("Received store action {action:?}");
                    action
                }
                None => {
                    debug!("Store action channel closed.");
                    break;
                }
            }
        };

        trace!("Processing store action {action:?} …");

        let result = match action {
            StoreAction::Update(key, value) => {
                update_timestamp = true;
                update_value(&mut db, key, value, &mut rx, &mut next_action).await
            }
            StoreAction::UpdateLastWill(client_id, last_will, tx) => {
                update_timestamp = true;
                update_last_will(&mut db, client_id, last_will, tx).await
            }
            StoreAction::UpdateGraveGoods(client_id, grave_goods, tx) => {
                update_timestamp = true;
                update_grave_goods(&mut db, client_id, grave_goods, tx).await
            }
            StoreAction::Delete(key) => {
                update_timestamp = true;
                delete_value(&mut db, key, &mut rx, &mut next_action).await
            }
            StoreAction::Clear => {
                update_timestamp = true;
                clear(&mut db).await
            }
            StoreAction::Load(tx) => load(&mut db, config.clone(), tx).await,
            StoreAction::UpdateTimestamp => {
                if !update_timestamp {
                    continue;
                }
                update_timestamp = false;
                update_timestamp_file(&timestamp_file_path).await
            }
        };

        if let Err(e) = result {
            error!("Error in Turso persistence: {e}");
        }

        trace!("Store action processed.");
    }

    let _ = update_timestamp_file(&timestamp_file_path).await;

    info!("Turso closed.");
}

async fn update_timestamp_file(
    timestamp_file_path: &PathBuf,
) -> Result<(), super::error::PersistenceError> {
    debug!(
        "Updating timestamp file {} …",
        timestamp_file_path.display()
    );
    if let Err(e) = fs::File::create(timestamp_file_path).await {
        error!("Failed to update timestamp file: {e}");
    }
    Ok(())
}

async fn update_value(
    db: &mut TursoTrie,
    key: Key,
    value: ValueEntry,
    rx: &mut mpsc::Receiver<StoreAction>,
    next_action: &mut Option<StoreAction>,
) -> PersistenceResult<()> {
    trace!(key, "Updating value …");

    db.begin_transaction().await?;
    let result = async {
        db.insert(&key, value).await?;
        batch_process(rx, next_action, db).await?;
        Ok::<(), crate::persistence::error::PersistenceError>(())
    }
    .await;

    match result {
        Ok(()) => db.commit_transaction().await?,
        Err(e) => {
            db.rollback_transaction().await?;
            return Err(e);
        }
    }

    trace!("Updating values done.");
    Ok(())
}

async fn batch_process(
    rx: &mut mpsc::Receiver<StoreAction>,
    next_action: &mut Option<StoreAction>,
    db: &mut TursoTrie,
) -> PersistenceResult<()> {
    while let Ok(action) = rx.try_recv() {
        match action {
            StoreAction::Update(key, value) => {
                db.insert(&key, value).await?;
            }
            StoreAction::Delete(key) => {
                let _ = db.delete(&key).await?;
            }
            action => {
                *next_action = Some(action);
                break;
            }
        }
    }
    Ok(())
}

async fn update_last_will(
    db: &mut TursoTrie,
    client_id: ClientId,
    last_will: Option<LastWill>,
    tx: oneshot::Sender<()>,
) -> PersistenceResult<()> {
    trace!("Updating last will of client {client_id}={last_will:?}");
    db.insert_last_will(client_id, last_will, tx).await?;
    Ok(())
}

async fn update_grave_goods(
    db: &mut TursoTrie,
    client_id: ClientId,
    grave_goods: Option<GraveGoods>,
    tx: oneshot::Sender<()>,
) -> PersistenceResult<()> {
    trace!("Updating grave goods of client {client_id}={grave_goods:?}");
    db.insert_grave_goods(client_id, grave_goods, tx).await?;
    Ok(())
}

async fn delete_value(
    db: &mut TursoTrie,
    key: Key,
    rx: &mut mpsc::Receiver<StoreAction>,
    next_action: &mut Option<StoreAction>,
) -> PersistenceResult<()> {
    db.delete(&key).await?;
    batch_process(rx, next_action, db).await?;
    Ok(())
}

async fn load(
    db: &mut TursoTrie,
    config: Config,
    tx: oneshot::Sender<Worterbuch>,
) -> PersistenceResult<()> {
    info!("Loading data from Turso …");

    let mut store = Store::default();

    restore_entries(db, &mut store).await?;
    apply_pending_grave_goods(db, &mut store).await?;
    apply_pending_last_wills(db, &mut store).await?;

    store.count_entries();
    info!("Data load complete.");
    let _ = tx.send(Worterbuch::with_store(store, config.to_owned()));
    Ok(())
}

async fn restore_entries(db: &mut TursoTrie, store: &mut Store) -> PersistenceResult<()> {
    for (key, value) in db.load().await? {
        trace!(key, ?value, "read entry");
        let path = parse_segments(&key)?;
        store.insert(&path, value, true)?;
    }
    Ok(())
}

async fn apply_pending_grave_goods(db: &mut TursoTrie, store: &mut Store) -> PersistenceResult<()> {
    let grave_goods = db.drain_grave_goods().await?;
    for (client_id, grave_goods) in grave_goods {
        trace!("Found pending grave goods for client {client_id}: {grave_goods:?}");
        apply_grave_good(store, grave_goods)?;
    }
    Ok(())
}

async fn apply_pending_last_wills(db: &mut TursoTrie, store: &mut Store) -> PersistenceResult<()> {
    let last_wills = db.drain_last_wills().await?;
    for (client_id, last_will) in last_wills {
        trace!("Found pending last will for client {client_id}: {last_will:?}");
        apply_last_will(store, last_will)?;
    }
    Ok(())
}

async fn clear(db: &mut TursoTrie) -> PersistenceResult<()> {
    db.clear().await?;
    Ok(())
}

fn apply_grave_good(store: &mut Store, grave_goods: GraveGoods) -> PersistenceResult<()> {
    for pattern in grave_goods {
        let path = KeySegment::parse(&pattern);
        let (removed, _) = store.delete_matches(&path)?;
        trace!("Found grave goods for pattern {pattern}: {removed:?}");
    }
    Ok(())
}

fn apply_last_will(store: &mut Store, last_will: LastWill) -> PersistenceResult<()> {
    for KeyValuePair { key, value } in last_will {
        let path = parse_segments(&key)?;
        store.insert_plain(&path, value.clone(), true)?;
    }
    Ok(())
}
