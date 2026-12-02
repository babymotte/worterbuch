/*
 *  Persistence module for the Worterbuch server.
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

pub mod error;
mod json;
#[cfg(feature = "redb")]
mod redb;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "turso")]
mod turso;

#[cfg(feature = "redb")]
use crate::persistence::redb::PersistentRedbStore;
#[cfg(feature = "sqlite")]
use crate::persistence::sqlite::PersistentSQLiteStore;
#[cfg(all(test, feature = "sqlite"))]
pub(crate) use crate::persistence::sqlite::load_store_with_keys;
#[cfg(feature = "turso")]
use crate::persistence::turso::PersistentTursoStore;
use crate::{
    Config, PersistenceMode, Worterbuch,
    persistence::{
        error::{PersistenceResult, RestoreOutcome},
        json::PersistentJsonStorage,
    },
    server::common::CloneableWbApi,
};
use lazy_static::lazy_static;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use tosub::Subsystem;
use tracing::{debug, trace};
use worterbuch_common::{
    ClientId, INTERNAL_CLIENT_ID, ValueEntry, is_grave_goods_topic, is_last_will_topic,
    protocol::v1::{
        GraveGoods, InternalAction, Key, LastWill, SYSTEM_TOPIC_MODE, SYSTEM_TOPIC_ROOT,
        SYSTEM_TOPIC_ROOT_PREFIX, SYSTEM_TOPIC_STORE, Trace,
    },
    topic,
};

pub const TIMESTAMP_FILE_NAME: &str = "last-persisted";

lazy_static! {
    static ref PERSISTENCE_LOCKED: AtomicBool = AtomicBool::new(true);
}

pub fn is_persistence_locked() -> bool {
    PERSISTENCE_LOCKED.load(Ordering::Acquire)
}

pub fn unlock_persistence() {
    debug!("Unlocking persistence");
    PERSISTENCE_LOCKED.store(false, Ordering::Release);
}

pub trait PersistentStorage {
    async fn update_value(&self, key: &Key, value: &ValueEntry) -> PersistenceResult<()>;

    async fn delete_value(&self, key: &Key) -> PersistenceResult<()>;

    async fn update_grave_goods(
        &self,
        client_id: ClientId,
        grave_goods: Option<GraveGoods>,
    ) -> PersistenceResult<()>;

    async fn update_last_will(
        &self,
        client_id: ClientId,
        last_will: Option<LastWill>,
    ) -> PersistenceResult<()>;

    async fn flush(&mut self, worterbuch: &mut Worterbuch) -> PersistenceResult<()>;

    async fn load(&self, config: &Config) -> PersistenceResult<Worterbuch>;

    async fn clear(&self) -> PersistenceResult<()>;
}

#[derive(Default)]
pub enum PersistentStorageImpl {
    Json(Box<PersistentJsonStorage>),
    #[cfg(feature = "redb")]
    ReDB(Box<PersistentRedbStore>),
    #[cfg(feature = "sqlite")]
    SQLite(Box<PersistentSQLiteStore>),
    #[cfg(feature = "turso")]
    Turso(Box<PersistentTursoStore>),
    #[default]
    Noop,
}

impl PersistentStorageImpl {
    pub async fn update_value(
        &self,
        key: &Key,
        value: &ValueEntry,
        client_id: Option<ClientId>,
    ) -> PersistenceResult<()> {
        if key.starts_with(SYSTEM_TOPIC_ROOT_PREFIX) {
            if let Some(client_id) = client_id {
                if is_grave_goods_topic(key) {
                    let grave_goods = match value {
                        ValueEntry::Cas(value, _) => serde_json::from_value(value.to_owned())?,
                        ValueEntry::Plain(value) => serde_json::from_value(value.to_owned())?,
                    };
                    trace!("Updating grave goods for client {client_id} to {grave_goods:?}");
                    match self {
                        PersistentStorageImpl::Json(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        #[cfg(feature = "redb")]
                        PersistentStorageImpl::ReDB(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        #[cfg(feature = "sqlite")]
                        PersistentStorageImpl::SQLite(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        #[cfg(feature = "turso")]
                        PersistentStorageImpl::Turso(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        PersistentStorageImpl::Noop => Ok(()),
                    }
                } else if is_last_will_topic(key) {
                    let last_will = match value {
                        ValueEntry::Cas(value, _) => serde_json::from_value(value.to_owned())?,
                        ValueEntry::Plain(value) => serde_json::from_value(value.to_owned())?,
                    };
                    trace!("Updating last will for client {client_id} to {last_will:?}");
                    match self {
                        PersistentStorageImpl::Json(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        #[cfg(feature = "redb")]
                        PersistentStorageImpl::ReDB(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        #[cfg(feature = "sqlite")]
                        PersistentStorageImpl::SQLite(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        #[cfg(feature = "turso")]
                        PersistentStorageImpl::Turso(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        PersistentStorageImpl::Noop => Ok(()),
                    }
                } else {
                    Ok(())
                }
            } else {
                Ok(())
            }
        } else {
            match self {
                PersistentStorageImpl::Json(s) => s.update_value(key, value).await,
                #[cfg(feature = "redb")]
                PersistentStorageImpl::ReDB(s) => s.update_value(key, value).await,
                #[cfg(feature = "sqlite")]
                PersistentStorageImpl::SQLite(s) => s.update_value(key, value).await,
                #[cfg(feature = "turso")]
                PersistentStorageImpl::Turso(s) => s.update_value(key, value).await,
                PersistentStorageImpl::Noop => Ok(()),
            }
        }
    }

    pub async fn delete_value(
        &self,
        key: &Key,
        client_id: Option<ClientId>,
    ) -> PersistenceResult<()> {
        if key.starts_with(SYSTEM_TOPIC_ROOT_PREFIX) {
            if let Some(client_id) = client_id {
                if is_grave_goods_topic(key) {
                    let grave_goods = None;
                    trace!("Updating grave goods for client {client_id} to {grave_goods:?}");
                    match self {
                        PersistentStorageImpl::Json(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        #[cfg(feature = "redb")]
                        PersistentStorageImpl::ReDB(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        #[cfg(feature = "sqlite")]
                        PersistentStorageImpl::SQLite(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        #[cfg(feature = "turso")]
                        PersistentStorageImpl::Turso(s) => {
                            s.update_grave_goods(client_id, grave_goods).await
                        }
                        PersistentStorageImpl::Noop => Ok(()),
                    }
                } else if is_last_will_topic(key) {
                    let last_will = None;
                    trace!("Updating last will for client {client_id} to {last_will:?}");
                    match self {
                        PersistentStorageImpl::Json(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        #[cfg(feature = "redb")]
                        PersistentStorageImpl::ReDB(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        #[cfg(feature = "sqlite")]
                        PersistentStorageImpl::SQLite(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        #[cfg(feature = "turso")]
                        PersistentStorageImpl::Turso(s) => {
                            s.update_last_will(client_id, last_will).await
                        }
                        PersistentStorageImpl::Noop => Ok(()),
                    }
                } else {
                    Ok(())
                }
            } else {
                Ok(())
            }
        } else {
            match self {
                PersistentStorageImpl::Json(s) => s.delete_value(key).await,
                #[cfg(feature = "redb")]
                PersistentStorageImpl::ReDB(s) => s.delete_value(key).await,
                #[cfg(feature = "sqlite")]
                PersistentStorageImpl::SQLite(s) => s.delete_value(key).await,
                #[cfg(feature = "turso")]
                PersistentStorageImpl::Turso(s) => s.delete_value(key).await,
                PersistentStorageImpl::Noop => Ok(()),
            }
        }
    }

    pub async fn flush(&mut self, worterbuch: &mut Worterbuch) -> PersistenceResult<()> {
        match self {
            PersistentStorageImpl::Json(s) => s.flush(worterbuch).await,
            #[cfg(feature = "redb")]
            PersistentStorageImpl::ReDB(s) => s.flush(worterbuch).await,
            #[cfg(feature = "sqlite")]
            PersistentStorageImpl::SQLite(s) => s.flush(worterbuch).await,
            #[cfg(feature = "turso")]
            PersistentStorageImpl::Turso(s) => s.flush(worterbuch).await,
            PersistentStorageImpl::Noop => Ok(()),
        }
    }

    pub async fn load(&self, config: Config) -> RestoreOutcome {
        let res = match self {
            PersistentStorageImpl::Json(s) => s.load(&config).await,
            #[cfg(feature = "redb")]
            PersistentStorageImpl::ReDB(s) => s.load(&config).await,
            #[cfg(feature = "sqlite")]
            PersistentStorageImpl::SQLite(s) => s.load(&config).await,
            #[cfg(feature = "turso")]
            PersistentStorageImpl::Turso(s) => s.load(&config).await,
            PersistentStorageImpl::Noop => {
                return RestoreOutcome::Disabled(Worterbuch::with_config(config));
            }
        };

        match res {
            Ok(it) => RestoreOutcome::Restored(it),
            Err(e) => RestoreOutcome::Fallback(Worterbuch::with_config(config), e),
        }
    }

    /// Whether this storage writes changes to disk in the background on its own, so waiting for
    /// [`Self::flush`] only delays the caller until it has caught up, but does not cause anything
    /// to be written that would not have been written anyway.
    pub fn writes_continuously(&self) -> bool {
        match self {
            // the JSON storage only writes on flush
            PersistentStorageImpl::Json(_) => false,
            // ReDB writes continuously, but compacts the database on flush
            #[cfg(feature = "redb")]
            PersistentStorageImpl::ReDB(_) => false,
            #[cfg(feature = "sqlite")]
            PersistentStorageImpl::SQLite(_) => true,
            #[cfg(feature = "turso")]
            PersistentStorageImpl::Turso(_) => true,
            PersistentStorageImpl::Noop => true,
        }
    }

    pub async fn clear(&self) -> PersistenceResult<()> {
        match self {
            PersistentStorageImpl::Json(s) => s.clear().await,
            #[cfg(feature = "redb")]
            PersistentStorageImpl::ReDB(s) => s.clear().await,
            #[cfg(feature = "sqlite")]
            PersistentStorageImpl::SQLite(s) => s.clear().await,
            #[cfg(feature = "turso")]
            PersistentStorageImpl::Turso(s) => s.clear().await,
            PersistentStorageImpl::Noop => Ok(()),
        }
    }

    pub async fn remove_grave_goods_and_last_will(
        &self,
        client_id: ClientId,
    ) -> PersistenceResult<()> {
        match self {
            PersistentStorageImpl::Json(s) => {
                s.update_grave_goods(client_id, None).await?;
                s.update_last_will(client_id, None).await?;
                Ok(())
            }
            #[cfg(feature = "redb")]
            PersistentStorageImpl::ReDB(s) => {
                s.update_grave_goods(client_id, None).await?;
                s.update_last_will(client_id, None).await?;
                Ok(())
            }
            #[cfg(feature = "sqlite")]
            PersistentStorageImpl::SQLite(s) => {
                s.update_grave_goods(client_id, None).await?;
                s.update_last_will(client_id, None).await?;
                Ok(())
            }
            #[cfg(feature = "turso")]
            PersistentStorageImpl::Turso(s) => {
                s.update_grave_goods(client_id, None).await?;
                s.update_last_will(client_id, None).await?;
                Ok(())
            }
            PersistentStorageImpl::Noop => Ok(()),
        }
    }
}

pub(crate) async fn restore(
    subsys: &Subsystem,
    config: Config,
    api: CloneableWbApi,
) -> PersistenceResult<RestoreOutcome> {
    let persistent_storage = get_storage_instance(subsys, config.clone(), api).await?;

    let restore = config.role.restore_from_persistence();

    let mut outcome = if restore {
        debug!("Restoring worterbuch from persistence …");
        persistent_storage.load(config.clone()).await
    } else {
        debug!("Persistence is disabled, starting empty worterbuch instance.");
        RestoreOutcome::Disabled(Worterbuch::with_config(config.clone()))
    };

    outcome.wb_mut().set_persistent_storage(persistent_storage);
    outcome
        .wb_mut()
        .internal_set(
            topic!(SYSTEM_TOPIC_ROOT, SYSTEM_TOPIC_STORE, SYSTEM_TOPIC_MODE),
            json!(config.persistence_mode),
            INTERNAL_CLIENT_ID,
            Trace::InternalAction(InternalAction::Startup),
            true,
        )
        .await?;

    if restore {
        unlock_persistence();
    }

    Ok(outcome)
}

async fn get_storage_instance(
    subsys: &Subsystem,
    config: Config,
    api: CloneableWbApi,
) -> PersistenceResult<PersistentStorageImpl> {
    if !config.use_persistence {
        return Ok(PersistentStorageImpl::Noop);
    }

    let storage = match config.persistence_mode {
        PersistenceMode::Json => {
            if !config
                .license
                .features
                .persistence
                .contains(&PersistenceMode::Json)
            {
                return Err(crate::persistence::error::PersistenceError::NoLicense(
                    PersistenceMode::Json,
                ));
            }

            PersistentStorageImpl::Json(Box::new(PersistentJsonStorage::new(subsys, config, api)))
        }
        PersistenceMode::ReDB => {
            #[cfg(not(feature = "redb"))]
            {
                use crate::persistence::error::PersistenceError;
                return Err(PersistenceError::PersistenceModeNotEnabled(
                    PersistenceMode::ReDB,
                ));
            }

            #[cfg(feature = "redb")]
            {
                if !config
                    .license
                    .features
                    .persistence
                    .contains(&PersistenceMode::ReDB)
                {
                    return Err(crate::persistence::error::PersistenceError::NoLicense(
                        PersistenceMode::ReDB,
                    ));
                }
                PersistentStorageImpl::ReDB(Box::new(
                    PersistentRedbStore::new(subsys, config).await?,
                ))
            }
        }
        PersistenceMode::SQLite => {
            #[cfg(not(feature = "sqlite"))]
            {
                use crate::persistence::error::PersistenceError;
                return Err(PersistenceError::PersistenceModeNotEnabled(
                    PersistenceMode::SQLite,
                ));
            }

            #[cfg(feature = "sqlite")]
            {
                if !config
                    .license
                    .features
                    .persistence
                    .contains(&PersistenceMode::SQLite)
                {
                    return Err(crate::persistence::error::PersistenceError::NoLicense(
                        PersistenceMode::SQLite,
                    ));
                }
                PersistentStorageImpl::SQLite(Box::new(
                    PersistentSQLiteStore::new(subsys, config).await?,
                ))
            }
        }
        PersistenceMode::Turso => {
            #[cfg(not(feature = "turso"))]
            {
                use crate::persistence::error::PersistenceError;
                return Err(PersistenceError::PersistenceModeNotEnabled(
                    PersistenceMode::Turso,
                ));
            }

            #[cfg(feature = "turso")]
            {
                if !config
                    .license
                    .features
                    .persistence
                    .contains(&PersistenceMode::Turso)
                {
                    return Err(crate::persistence::error::PersistenceError::NoLicense(
                        PersistenceMode::Turso,
                    ));
                }
                PersistentStorageImpl::Turso(Box::new(
                    PersistentTursoStore::new(subsys, config).await?,
                ))
            }
        }
    };

    Ok(storage)
}
