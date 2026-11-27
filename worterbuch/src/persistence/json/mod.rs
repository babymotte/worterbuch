/*
 *  Worterbuch persistence module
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

mod v1;
mod v2;
mod v3;

use crate::{
    config::Config,
    persistence::{
        PersistentStorage,
        error::{PersistenceError, PersistenceResult},
    },
    server::common::CloneableWbApi,
    worterbuch::Worterbuch,
};
use hashbrown::HashMap;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use tokio::{
    fs::{self, File, remove_file},
    io::{AsyncReadExt, AsyncWriteExt},
};
use tosub::Subsystem;
use tracing::{debug, error, info, instrument, warn};
use worterbuch_common::{
    ClientId, ValueEntry,
    protocol::v1::{GraveGoods, Key, LastWill},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct GraveGoodsLastWill {
    grave_goods: HashMap<ClientId, GraveGoods>,
    last_will: HashMap<ClientId, LastWill>,
}

pub(crate) async fn periodic(
    worterbuch: CloneableWbApi,
    config: Config,
    subsys: Subsystem,
) -> PersistenceResult<()> {
    v3::periodic(worterbuch, config, subsys).await
}

pub(crate) async fn synchronous(
    worterbuch: &mut Worterbuch,
    config: &Config,
) -> PersistenceResult<()> {
    v3::synchronous(worterbuch, config).await
}

#[instrument(skip(config), err)]
pub(crate) async fn load(config: &Config) -> PersistenceResult<Worterbuch> {
    info!("Trying to load v3 persistence file …");
    match v3::load(config.clone()).await {
        Ok(wb) => Ok(wb),
        Err(e) => {
            warn!("Could not load persistence file: {e}");
            info!("Trying to load v2 persistence file …");
            match v2::load(config.clone()).await {
                Ok(wb) => Ok(wb),
                Err(e) => {
                    warn!("Could not load persistence file: {e}");
                    info!("Trying to load v1 persistence file …");
                    match v1::load(config.clone()).await {
                        Ok(wb) => Ok(wb),
                        Err(e) => {
                            if let Err(e) = v3::clear_last_persisted(config).await {
                                error!("Could not remove last-persisted file: {e}");
                            }
                            Err(e)
                        }
                    }
                }
            }
        }
    }
}

#[derive(PartialEq)]
pub struct PersistentJsonStorage {
    config: Config,
}

impl PersistentJsonStorage {
    pub fn new(subsys: &Subsystem, config: Config, api: CloneableWbApi) -> Self {
        info!("Using JSON file persistence.");
        let config_pers = config.clone();
        subsys.spawn("json-persistence", async |subsys| {
            periodic(api, config_pers, subsys).await
        });
        Self { config }
    }
}

impl PersistentStorage for PersistentJsonStorage {
    async fn update_value(&self, _: &Key, _: &ValueEntry) -> PersistenceResult<()> {
        // does nothing
        Ok(())
    }

    async fn update_grave_goods(
        &self,
        _: ClientId,
        _: Option<GraveGoods>,
    ) -> PersistenceResult<()> {
        // does nothing
        Ok(())
    }

    async fn update_last_will(&self, _: ClientId, _: Option<LastWill>) -> PersistenceResult<()> {
        // does nothing
        Ok(())
    }

    async fn delete_value(&self, _: &Key) -> PersistenceResult<()> {
        // does nothing
        Ok(())
    }

    async fn flush(&mut self, worterbuch: &mut Worterbuch) -> PersistenceResult<()> {
        synchronous(worterbuch, &self.config).await
    }

    async fn load(&self, _: &Config) -> PersistenceResult<Worterbuch> {
        load(&self.config).await
    }

    async fn clear(&self) -> PersistenceResult<()> {
        // does nothing
        Ok(())
    }
}
