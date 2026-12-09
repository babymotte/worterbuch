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

//! Role negotiation protocol between the two orchestrator instances.
//!
//! Messages are JSON objects, one per line. The client sends a [`Request`], the server answers
//! with a [`Response`]. A connection may carry any number of request/response pairs.

use super::{
    ModeState,
    config::{Config, Role},
};
use miette::{Context, IntoDiagnostic, Result, bail, miette};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{fmt, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tosub::Subsystem;
use tracing::{Level, debug, error, info, instrument, warn};

const MAX_MESSAGE_SIZE: u64 = 64 * 1024;
const SERVER_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// The mode an orchestrator instance is currently in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    Negotiating,
    Leader,
    Follower,
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Mode::Negotiating => write!(f, "negotiating"),
            Mode::Leader => write!(f, "leader"),
            Mode::Follower => write!(f, "follower"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Request {
    #[serde(rename_all = "camelCase")]
    QueryMode { instance_name: String, role: Role },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Response {
    #[serde(rename_all = "camelCase")]
    Mode {
        instance_name: String,
        role: Role,
        mode: Mode,
    },
}

async fn read_message<T, R>(reader: &mut R) -> Result<Option<T>>
where
    T: DeserializeOwned,
    R: AsyncBufRead + Unpin,
{
    let mut line = String::new();
    let read = (&mut *reader)
        .take(MAX_MESSAGE_SIZE)
        .read_line(&mut line)
        .await
        .into_diagnostic()
        .wrap_err("error reading message")?;
    if read == 0 {
        return Ok(None);
    }
    if !line.ends_with('\n') {
        bail!("message is truncated or exceeds the maximum size of {MAX_MESSAGE_SIZE} bytes");
    }
    serde_json::from_str(line.trim_end())
        .into_diagnostic()
        .wrap_err_with(|| format!("could not parse message: {}", line.trim_end()))
        .map(Some)
}

async fn write_message<T, W>(writer: &mut W, msg: &T) -> Result<()>
where
    T: Serialize,
    W: AsyncWrite + Unpin,
{
    let mut data = serde_json::to_vec(msg)
        .into_diagnostic()
        .wrap_err("could not serialize message")?;
    data.push(b'\n');
    writer
        .write_all(&data)
        .await
        .into_diagnostic()
        .wrap_err("error writing message")?;
    writer
        .flush()
        .await
        .into_diagnostic()
        .wrap_err("error flushing message")
}

/// Binds the negotiation server socket and starts accepting connections from the peer.
///
/// The socket is bound before this function returns, so the peer can reach us as soon as we start
/// negotiating ourselves.
pub async fn start_server(subsys: &Subsystem, config: &Config, mode: ModeState) -> Result<()> {
    let addr = SocketAddr::from(([0, 0, 0, 0], config.negotiation_port));
    info!("Starting role negotiation server at {addr} …");
    let listener = TcpListener::bind(addr)
        .await
        .into_diagnostic()
        .wrap_err_with(|| format!("could not bind role negotiation server to {addr}"))?;

    let instance_name = config.instance_name.clone();
    let role = config.role;
    subsys.spawn("negotiation-server", async move |s| {
        run_server(s, listener, instance_name, role, mode).await
    });

    Ok(())
}

async fn run_server(
    subsys: Subsystem,
    listener: TcpListener,
    instance_name: String,
    role: Role,
    mode: ModeState,
) -> Result<()> {
    loop {
        let (stream, remote) = tokio::select! {
            _ = subsys.shutdown_requested() => break,
            accepted = listener.accept() => match accepted {
                Ok(it) => it,
                Err(e) => {
                    warn!("Error accepting role negotiation connection: {e}");
                    continue;
                }
            },
        };
        debug!("Role negotiation connection from {remote}.");
        let instance_name = instance_name.clone();
        let mode = mode.clone();
        subsys.spawn(
            format!("negotiation-client-{remote}"),
            async move |s: Subsystem| {
                tokio::select! {
                    _ = s.shutdown_requested() => (),
                    res = serve_client(stream, &instance_name, role, &mode) => if let Err(e) = res {
                        // errors caused by the peer must never take down the orchestrator
                        warn!("Error serving role negotiation client {remote}: {e:?}");
                    },
                }
                Ok::<(), miette::Error>(())
            },
        );
    }

    Ok(())
}

async fn serve_client(
    stream: TcpStream,
    instance_name: &str,
    role: Role,
    mode: &ModeState,
) -> Result<()> {
    let _ = stream.set_nodelay(true);
    let (rx, mut tx) = stream.into_split();
    let mut rx = BufReader::new(rx);

    loop {
        let Ok(msg) = timeout(SERVER_IDLE_TIMEOUT, read_message::<Request, _>(&mut rx)).await
        else {
            debug!("Role negotiation client was idle for too long, closing connection.");
            break;
        };
        let Some(msg) = msg? else {
            break;
        };

        match msg {
            Request::QueryMode {
                instance_name: peer_name,
                role: peer_role,
            } => {
                if peer_role == role {
                    error!(
                        "Instance '{peer_name}' is configured with the same role as we are ({role}). This is a misconfiguration, exactly one instance must be primary and one secondary!"
                    );
                }
                let current_mode = mode.answer_query(role, peer_role);
                debug!("Instance '{peer_name}' ({peer_role}) asked for our mode: {current_mode}");
                let response = Response::Mode {
                    instance_name: instance_name.to_owned(),
                    role,
                    mode: current_mode,
                };
                write_message(&mut tx, &response).await?;
            }
        }
    }

    Ok(())
}

/// Connects to the peer orchestrator and asks it which mode it is in.
///
/// Returns `None` if the peer could not be reached or did not respond in time.
#[instrument(level = Level::DEBUG, skip(config), fields(peer = %config.peer_address), ret)]
pub async fn query_peer_mode(config: &Config) -> Option<Mode> {
    match timeout(config.connect_timeout * 2, try_query_peer_mode(config)).await {
        Ok(Ok(mode)) => Some(mode),
        Ok(Err(e)) => {
            debug!("Could not get mode of peer: {e:?}");
            None
        }
        Err(_) => {
            debug!("Peer did not respond in time.");
            None
        }
    }
}

async fn try_query_peer_mode(config: &Config) -> Result<Mode> {
    let addr = (config.peer_address.as_str(), config.peer_negotiation_port);
    let stream = timeout(config.connect_timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| miette!("connection attempt timed out"))?
        .into_diagnostic()
        .wrap_err_with(|| {
            format!(
                "could not connect to {}:{}",
                config.peer_address, config.peer_negotiation_port
            )
        })?;
    let _ = stream.set_nodelay(true);
    let (rx, mut tx) = stream.into_split();
    let mut rx = BufReader::new(rx);

    write_message(
        &mut tx,
        &Request::QueryMode {
            instance_name: config.instance_name.clone(),
            role: config.role,
        },
    )
    .await?;

    let Some(Response::Mode {
        instance_name,
        role,
        mode,
    }) = read_message::<Response, _>(&mut rx).await?
    else {
        bail!("peer closed the connection without responding");
    };

    if role == config.role {
        error!(
            "Peer instance '{instance_name}' is configured with the same role as we are ({role}). This is a misconfiguration, exactly one instance must be primary and one secondary!"
        );
    }

    debug!("Peer instance '{instance_name}' ({role}) is in mode {mode}.");

    Ok(mode)
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn messages_serialize_as_expected() {
        let req = Request::QueryMode {
            instance_name: "a".to_owned(),
            role: Role::Primary,
        };
        assert_eq!(
            serde_json::to_string(&req).expect("serialization failed"),
            r#"{"queryMode":{"instanceName":"a","role":"primary"}}"#
        );
        let resp = Response::Mode {
            instance_name: "b".to_owned(),
            role: Role::Secondary,
            mode: Mode::Leader,
        };
        assert_eq!(
            serde_json::to_string(&resp).expect("serialization failed"),
            r#"{"mode":{"instanceName":"b","role":"secondary","mode":"leader"}}"#
        );
    }
}
