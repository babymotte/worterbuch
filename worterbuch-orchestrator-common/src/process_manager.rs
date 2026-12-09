/*
 *  Copyright (C) 2025 Michael Bachmann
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

use miette::{Context, IntoDiagnostic, Result, bail};
use std::{fmt, ops::ControlFlow, process::Stdio, time::Duration};
use tokio::{
    process::{Child, ChildStdin, Command},
    select,
    sync::mpsc,
    time::{Interval, interval, sleep},
};
use tokio_process_terminate::TerminateExt;
use tosub::Subsystem;
use totils::{CancelOn, ReceiveOrCancelOn};
use tracing::{info, instrument, trace, warn};

#[derive(Debug, Clone)]
pub struct CommandDefinition {
    cmd: String,
    args: Vec<String>,
}

impl CommandDefinition {
    pub fn new(cmd: String, args: Vec<String>) -> Self {
        Self { cmd, args }
    }
}

impl From<&CommandDefinition> for Command {
    fn from(value: &CommandDefinition) -> Self {
        let mut cmd = Command::new(&value.cmd);
        for arg in &value.args {
            cmd.arg(arg);
        }
        cmd.stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .stdin(Stdio::piped());
        cmd
    }
}

impl fmt::Display for CommandDefinition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.cmd, self.args.join(" "))
    }
}

/// What the child process manager does when the child process exits on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitPolicy {
    /// Restart the child process (with a growing delay); gives up and shuts down the orchestrator after too many crashes.
    Restart,
    /// Shut down the whole orchestrator. If the child process exited on its own (rather than being
    /// stopped), the orchestrator terminates with an error and thus a non-zero exit code, so
    /// whatever manages it (systemd, docker, kubernetes) can restart it.
    Shutdown,
    /// Stop the child process manager without restarting the child or shutting down the orchestrator.
    /// Use [`ChildProcessManager::exited`] to get notified.
    Return,
}

pub struct ChildProcessManagerActor {
    subsys: Subsystem,
    api_rx: mpsc::Receiver<ChildProcessMessage>,
    command: Option<CommandDefinition>,
    process: Option<(Child, String)>,
    stdin: Option<ChildStdin>,
    started: bool,
    stopped: bool,
    exit_policy: ExitPolicy,
    child_exited: bool,
}

pub struct ChildProcessManager {
    api_tx: mpsc::Sender<ChildProcessMessage>,
    subsys: Subsystem,
}

impl Drop for ChildProcessManager {
    fn drop(&mut self) {
        self.subsys
            .request_local_shutdown_because("Child process manager dropped");
    }
}

#[derive(Debug)]
enum ChildProcessMessage {
    Restart(CommandDefinition),
}

impl ChildProcessManagerActor {
    async fn run_process_manager(mut self) -> Result<()> {
        let mut crash_counter = 0;
        let mut interval = interval(Duration::from_secs(10));
        let mut wait = None;

        while !self.stopped {
            if let ControlFlow::Break(()) = self
                .run_child_process(&mut crash_counter, &mut interval, &mut wait)
                .await
                .wrap_err("error running child process")?
            {
                break;
            }
        }

        self.child_process_stopped()
    }

    #[instrument(skip(self), fields())]
    fn child_process_stopped(self) -> Result<()> {
        info!("Child process manager actor stopped.");

        if self.exit_policy == ExitPolicy::Shutdown && self.started && self.child_exited {
            bail!("child process exited unexpectedly and automatic restart is disabled");
        }

        if self.exit_policy == ExitPolicy::Shutdown && self.started {
            info!("Automatic restart disabled, shutting down …");
            self.subsys.request_global_shutdown_because(
                "child process stopped and automatic restart is disabled",
            );
        }

        Ok(())
    }

    async fn run_child_process(
        &mut self,
        crash_counter: &mut usize,
        interval: &mut Interval,
        wait: &mut Option<u64>,
    ) -> Result<ControlFlow<()>> {
        if let Some(command) = self.command.clone() {
            if let Some((proc, cmd)) = self.process.take() {
                return self
                    .monitor_process(proc, cmd, crash_counter, wait, interval)
                    .await;
            } else {
                self.trigger_restart(command)
                    .wrap_err("failed to trigger child process restart")?;
            }
        } else {
            if let Some(msg) = self
                .api_rx
                .recv_or_cancel_on(self.subsys.shutdown_requested())
                .await
            {
                self.process_msg(msg)
                    .await
                    .wrap_err("failed to process child process message")?;
            } else {
                self.stop().await.wrap_err("failed to stop child process")?;
            };
        }

        if let Some(millis) = wait.take()
            && sleep(Duration::from_millis(millis))
                .or_cancel_on(self.subsys.shutdown_requested())
                .await
                .is_none()
        {
            self.stop().await.wrap_err("failed to stop child process")?;
        }

        Ok(ControlFlow::Continue(()))
    }

    #[instrument(
        skip(self),
        fields(%command)
    )]
    fn trigger_restart(&mut self, command: CommandDefinition) -> Result<()> {
        info!("(Re-)starting child daemon process {} …", command.cmd);
        let cmd = command.cmd.to_owned();
        let mut command = Command::from(&command);
        let mut proc = command
            .spawn()
            .into_diagnostic()
            .wrap_err_with(|| format!("could not start child process {cmd}"))?;
        self.stdin = proc.stdin.take();
        self.process = Some((proc, cmd));
        self.started = true;
        Ok(())
    }

    async fn monitor_process(
        &mut self,
        mut proc: Child,
        cmd: String,
        crash_counter: &mut usize,
        wait: &mut Option<u64>,
        interval: &mut Interval,
    ) -> Result<ControlFlow<()>> {
        select! {
            recv = self.api_rx.recv() => if let Some(msg) = recv {
                self.process = Some((proc, cmd));
                self.process_msg(msg).await?;
            } else {
                return Ok(ControlFlow::Break(()));
            },
            exit_code = proc.wait() => {
                self.child_exited = true;
                match exit_code.into_diagnostic().wrap_err_with(||format!("could not get exit code of child process {cmd}"))?.code() {
                    Some(exit_code) => warn!("Child process {} terminated with exit code {exit_code}.", cmd),
                    None => warn!("Child process {} terminated with unknown exit code", cmd)
                }
                if *crash_counter >= 10 && self.exit_policy == ExitPolicy::Restart {
                    self.exit_policy = ExitPolicy::Shutdown;
                }
                if self.exit_policy == ExitPolicy::Restart {
                    *crash_counter += 1;
                    let del = delay(*crash_counter);
                    *wait = Some(del);
                    info!("Restarting (crashed {crash_counter} time(s), restart delay {del}ms) …");
                } else {
                    self.stop().await?;
                }
            },
            _ = interval.tick() => {
                self.process = Some((proc, cmd));
                if *crash_counter > 0 {
                    *crash_counter -= 1;
                }
            },
            _ = self.subsys.shutdown_requested() => {
                self.process = Some((proc, cmd));
                self.stop().await?;
            },
        }

        Ok(ControlFlow::Continue(()))
    }

    #[instrument(skip(self), err)]
    async fn process_msg(&mut self, msg: ChildProcessMessage) -> Result<()> {
        match msg {
            ChildProcessMessage::Restart(command) => self
                .restart(command)
                .await
                .wrap_err("failed to restart child process")?,
        }
        Ok(())
    }

    #[instrument(skip(self), err)]
    async fn restart(&mut self, command: CommandDefinition) -> Result<()> {
        self.command = Some(command);
        if let Some((mut proc, cmd)) = self.process.take() {
            terminate(&mut proc, &cmd)
                .await
                .wrap_err("failed to terminate child process")?;
        }
        Ok(())
    }

    #[instrument(skip(self), err)]
    async fn stop(&mut self) -> Result<()> {
        info!("Stopping child daemon process …");
        self.stopped = true;
        if let Some((mut proc, cmd)) = self.process.take() {
            terminate(&mut proc, &cmd).await?;
            proc.wait()
                .await
                .into_diagnostic()
                .wrap_err_with(|| format!("error waiting for child process {cmd} to stop"))?;
        } else {
            warn!("Process was not running, nothing to stop.");
        }
        Ok(())
    }
}

impl ChildProcessManager {
    pub fn new(subsys: &Subsystem, name: &str, exit_policy: ExitPolicy) -> Option<Self> {
        let (api_tx, api_rx) = mpsc::channel(1);

        let Some(subsys) = subsys.spawn(name, async move |s| {
            let actor = ChildProcessManagerActor {
                subsys: s,
                api_rx,
                process: None,
                stdin: None,
                command: None,
                started: false,
                stopped: false,
                exit_policy,
                child_exited: false,
            };
            actor.run_process_manager().await
        }) else {
            trace!("shutdown requested, not spawning new child process manager");
            return None;
        };

        Some(ChildProcessManager { api_tx, subsys })
    }

    #[instrument(skip(self), fields())]
    pub async fn restart(&mut self, command: CommandDefinition) {
        let _ = self
            .api_tx
            .send(ChildProcessMessage::Restart(command))
            .await;
    }

    /// Resolves once the child process manager has stopped, e.g. because the child process
    /// exited and the exit policy is [`ExitPolicy::Return`].
    pub async fn exited(&self) {
        let _ = self.subsys.join().await;
    }

    #[instrument(skip(self), err)]
    pub async fn stop(&mut self) -> Result<()> {
        self.subsys
            .request_local_shutdown_because("Child process manager stop requested");
        let _ = self.subsys.join().await;
        Ok(())
    }
}

#[instrument(skip(proc), err)]
async fn terminate(proc: &mut Child, cmd: &str) -> Result<()> {
    info!("Terminating child process {cmd} …");
    match proc
        .terminate_wait()
        .await
        .into_diagnostic()
        .wrap_err_with(|| format!("error waiting for child process {cmd} to stop"))?
        .code()
    {
        Some(exit_code) => info!("Child process terminated with exit code {exit_code}."),
        None => warn!("Child process did not terminate cleanly."),
    }
    Ok(())
}

fn delay(crash_counter: usize) -> u64 {
    ((crash_counter as f32).powi(2) * 50.0) as u64
}
