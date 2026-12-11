/*
 *  Copyright (C) 2026 Michael Bachmann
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

use clap::{Parser, ValueEnum};
use miette::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{fmt, time::Duration};
use tosub::Subsystem;
use worterbuch_orchestrator_common::telemetry::{self, EndpointConfig, TelemetryConfig};

/// The statically configured role of an orchestrator instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    /// The preferred leader. Becomes leader unless the secondary is already leading.
    Primary,
    /// The fallback. Only becomes leader if the primary orchestrator is unreachable.
    Secondary,
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Role::Primary => write!(f, "primary"),
            Role::Secondary => write!(f, "secondary"),
        }
    }
}

#[derive(Debug, Parser)]
#[command(author, version, about = "Wörterbuch redundancy orchestrator (one primary + one secondary instance)", long_about = None)]
struct Args {
    /// The role of this instance
    #[arg(env = "WBREDUNDANCY_ROLE")]
    role: Role,
    /// The name of this instance [default: the role]
    #[arg(long, env = "WBREDUNDANCY_INSTANCE_NAME")]
    instance_name: Option<String>,
    /// Host name or IP address of the other orchestrator instance. It is re-resolved on every connection attempt.
    #[arg(long, env = "WBREDUNDANCY_PEER_ADDRESS")]
    peer_address: String,
    /// TCP port this instance listens on for role negotiation
    #[arg(long, env = "WBREDUNDANCY_NEGOTIATION_PORT", default_value_t = 8181)]
    negotiation_port: u16,
    /// TCP port the other instance listens on for role negotiation [default: same as --negotiation-port]
    #[arg(long, env = "WBREDUNDANCY_PEER_NEGOTIATION_PORT")]
    peer_negotiation_port: Option<u16>,
    /// Port this instance's worterbuch offers to followers when in leader mode
    #[arg(long, env = "WBREDUNDANCY_SYNC_PORT", default_value_t = 8282)]
    sync_port: u16,
    /// Port the other instance's worterbuch offers to followers when in leader mode [default: same as --sync-port]
    #[arg(long, env = "WBREDUNDANCY_PEER_SYNC_PORT")]
    peer_sync_port: Option<u16>,
    /// Timeout for connecting to and getting a response from the other orchestrator instance (in ms)
    #[arg(long, env = "WBREDUNDANCY_CONNECT_TIMEOUT", default_value_t = 1000)]
    connect_timeout: u64,
    /// Maximum time a negotiating secondary waits for a primary that still reports to be following it before taking the lead (in ms)
    #[arg(
        long,
        env = "WBREDUNDANCY_NEGOTIATION_TIMEOUT",
        default_value_t = 10000
    )]
    negotiation_timeout: u64,
    /// Interval at which a secondary instance in leader mode checks whether the primary is also leading (in ms)
    #[arg(
        long,
        env = "WBREDUNDANCY_SPLIT_BRAIN_CHECK_INTERVAL",
        default_value_t = 2000
    )]
    split_brain_check_interval: u64,
    /// Time window after taking the lead during which an instance gives up the lead again if a split
    /// brain is detected and the other instance has been leading for longer than this window, even
    /// if it is the primary (in ms, 0 disables this and the secondary always steps down)
    #[arg(
        long,
        env = "WBREDUNDANCY_LEADER_YIELD_WINDOW",
        default_value_t = 60000
    )]
    leader_yield_window: u64,
    /// Path to the worterbuch executable. If omitted, it will be looked up from the environment's PATH
    #[arg(
        long,
        short,
        env = "WBREDUNDANCY_WB_EXECUTABLE",
        default_value = "worterbuch"
    )]
    worterbuch_executable: String,
    /// Port for stats endpoint
    #[arg(long, env = "WBREDUNDANCY_STATS_PORT", default_value_t = 8383)]
    stats_port: u16,
    /// OpenTelemetry gRPC endpoint to export traces to
    #[arg(
        long,
        env = "WBREDUNDANCY_OTLP_GRPC_ENDPOINT",
        conflicts_with = "otlp_http_endpoint"
    )]
    otlp_grpc_endpoint: Option<String>,
    /// OpenTelemetry HTTP endpoint to export traces to
    #[arg(long, env = "WBREDUNDANCY_OTLP_HTTP_ENDPOINT")]
    otlp_http_endpoint: Option<String>,
    /// Log targets reload interval in seconds
    #[arg(long, env = "WBREDUNDANCY_LOG_RELOAD_INTERVAL", default_value_t = 5)]
    log_reload_interval: u64,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub role: Role,
    pub instance_name: String,
    pub peer_address: String,
    pub negotiation_port: u16,
    pub peer_negotiation_port: u16,
    pub sync_port: u16,
    pub peer_sync_port: u16,
    pub connect_timeout: Duration,
    pub negotiation_timeout: Duration,
    pub split_brain_check_interval: Duration,
    pub leader_yield_window: Duration,
    pub worterbuch_executable: String,
    pub stats_port: u16,
}

pub async fn instrument_and_load_config(subsys: &Subsystem) -> Result<Config> {
    let args = Args::parse();

    let instance_name = args
        .instance_name
        .clone()
        .unwrap_or_else(|| args.role.to_string());

    let endpoint = match (&args.otlp_grpc_endpoint, &args.otlp_http_endpoint) {
        (Some(grpc), _) => Some(EndpointConfig::Grpc(grpc.to_owned())),
        (None, Some(http)) => Some(EndpointConfig::Http(http.to_owned())),
        (None, None) => None,
    };
    let telemetry_config = endpoint.map(|endpoint| TelemetryConfig {
        endpoint,
        app_name: "worterbuch-redundancy-orchestrator".to_owned(),
    });

    let log_reload_handle = telemetry::init(telemetry_config.as_ref(), instance_name.clone())
        .await
        .wrap_err("initializing telemetry failed")?;
    log_reload_handle
        .start_log_targets_reload_loop(subsys, Duration::from_secs(args.log_reload_interval));

    Ok(Config {
        role: args.role,
        instance_name,
        peer_address: args.peer_address,
        negotiation_port: args.negotiation_port,
        peer_negotiation_port: args.peer_negotiation_port.unwrap_or(args.negotiation_port),
        sync_port: args.sync_port,
        peer_sync_port: args.peer_sync_port.unwrap_or(args.sync_port),
        connect_timeout: Duration::from_millis(args.connect_timeout),
        negotiation_timeout: Duration::from_millis(args.negotiation_timeout),
        split_brain_check_interval: Duration::from_millis(args.split_brain_check_interval),
        leader_yield_window: Duration::from_millis(args.leader_yield_window),
        worterbuch_executable: args.worterbuch_executable,
        stats_port: args.stats_port,
    })
}
