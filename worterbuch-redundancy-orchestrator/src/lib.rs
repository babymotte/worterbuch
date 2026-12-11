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

//! Orchestrator for a redundant pair of worterbuch instances (one primary, one secondary).
//!
//! Unlike the cluster orchestrator this does not run a raft-like election over UDP. Since there are
//! always exactly two instances, the roles can be negotiated over a short-lived TCP connection:
//!
//! - The **primary** asks the secondary for its mode. If the secondary is leading, the primary
//!   follows it; otherwise (including if the secondary is unreachable) the primary leads.
//! - The **secondary** asks the primary for its mode. If the primary is reachable, the secondary
//!   follows it; if it is unreachable, the secondary leads.
//!
//! Both negotiate at the same time, so there is a race: the secondary may find the primary
//! unreachable (because the primary's server is not up yet) and decide to lead, while the
//! primary asks the secondary before that decision is visible and decides to lead as well. To
//! prevent this, a negotiating secondary that is asked by the primary answers "follower" and
//! thereby promises to follow in the current negotiation, regardless of what its own query
//! yields. Answering and deciding happen under the same lock, so either the primary sees the
//! secondary leading, or the secondary keeps its promise.
//!
//! Once the mode is decided, a worterbuch process is started in that mode and monitored. When a
//! follower process exits (usually because it lost its leader), the negotiation starts over. When
//! a leader process exits unexpectedly, the orchestrator exits with an error: the cause (e.g. a
//! full disk) is likely to persist, so this instance should not take the lead again right away.
//! Restarting it, with a backoff, is left to whatever manages the orchestrator (systemd, docker,
//! kubernetes); meanwhile the other instance takes over. A secondary in leader mode keeps
//! checking whether the primary is leading as well (split brain) and if so steps down.

mod config;
mod protocol;

use config::{Config, Role, instrument_and_load_config};
use miette::{Context, Result, bail, miette};
use protocol::{Mode, query_peer, start_server};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::lookup_host,
    select,
    sync::Notify,
    time::{MissedTickBehavior, interval, sleep},
};
use tosub::Subsystem;
use totils::CancelOn;
use tracing::{debug, error, info, warn};
use worterbuch_orchestrator_common::{
    process_manager::{ChildProcessManager, CommandDefinition, ExitPolicy},
    stats::{StatsSender, start_stats_endpoint},
};

/// How long to wait before asking a peer again whose answer did not allow a decision yet.
const NEGOTIATION_RETRY_DELAY: Duration = Duration::from_millis(200);
/// A follower process that ran for less than this is considered to have failed right away.
const MIN_STABLE_RUN_TIME: Duration = Duration::from_secs(10);
/// Upper limit for the delay before re-negotiating after the follower process failed right away.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    Leader,
    Follower,
}

impl From<Decision> for Mode {
    fn from(value: Decision) -> Self {
        match value {
            Decision::Leader => Mode::Leader,
            Decision::Follower => Mode::Follower,
        }
    }
}

/// How a split brain (both instances leading) is resolved from one instance's point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SplitBrainResolution {
    StepDown,
    KeepLeading,
}

/// Decides whether this instance steps down when both instances are leading.
///
/// Both instances evaluate this with their own and the peer's leader duration, and come to
/// complementary conclusions:
/// - If exactly one of the two took the lead less than `yield_window` ago, that one steps down,
///   even if it is the primary. This prevents a primary that took the lead because of a flaky
///   network from kicking out an established secondary leader.
/// - Otherwise (both or neither are within the window) the secondary steps down, since the
///   primary is the preferred leader.
fn resolve_split_brain(
    own_role: Role,
    own_leader_for: Duration,
    peer_leader_for: Option<Duration>,
    yield_window: Duration,
) -> SplitBrainResolution {
    if let Some(peer_leader_for) = peer_leader_for {
        let own_is_new = own_leader_for < yield_window;
        let peer_is_new = peer_leader_for < yield_window;
        if own_is_new != peer_is_new {
            return if own_is_new {
                SplitBrainResolution::StepDown
            } else {
                SplitBrainResolution::KeepLeading
            };
        }
    }

    match own_role {
        Role::Primary => SplitBrainResolution::KeepLeading,
        Role::Secondary => SplitBrainResolution::StepDown,
    }
}

fn secs(duration: Duration) -> String {
    format!("{:.1}s", duration.as_secs_f64())
}

#[derive(Debug)]
struct ModeStateInner {
    mode: Mode,
    promised_to_follow: bool,
    /// When we took the lead, if we are leader.
    leader_since: Option<Instant>,
    /// Signals the current leadership term to step down; a fresh one for every term, so a signal
    /// can never leak into the next term.
    step_down: Option<Arc<Notify>>,
}

impl ModeStateInner {
    fn leader_for(&self) -> Option<Duration> {
        self.leader_since.map(|since| since.elapsed())
    }
}

/// This instance's current mode, shared between the negotiation logic and the negotiation server.
#[derive(Debug, Clone)]
pub(crate) struct ModeState {
    inner: Arc<Mutex<ModeStateInner>>,
    leader_yield_window: Duration,
}

impl ModeState {
    fn new(leader_yield_window: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ModeStateInner {
                mode: Mode::Negotiating,
                promised_to_follow: false,
                leader_since: None,
                step_down: None,
            })),
            leader_yield_window,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ModeStateInner> {
        // the lock is never held across anything that can panic, but don't propagate poisoning anyway
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// For how long we have been leader, if we are.
    fn leader_for(&self) -> Option<Duration> {
        self.lock().leader_for()
    }

    /// The signal telling the current leadership term to step down, if we are leader.
    fn step_down_signal(&self) -> Option<Arc<Notify>> {
        self.lock().step_down.clone()
    }

    /// Returns the mode (and leader duration) to report to the peer. `peer_leader_for` is set if
    /// the peer is leader; if we are leader as well, the split brain is resolved here and we step
    /// down if we are the one to yield.
    fn answer_query(
        &self,
        own_role: Role,
        peer_role: Role,
        peer_leader_for: Option<Duration>,
    ) -> (Mode, Option<Duration>) {
        let mut state = self.lock();
        if own_role == Role::Secondary
            && peer_role == Role::Primary
            && state.mode == Mode::Negotiating
        {
            debug!("Primary asked for our mode while we are negotiating, promising to follow.");
            state.promised_to_follow = true;
            return (Mode::Follower, None);
        }

        let own_leader_for = state.leader_for();

        if let (Some(own_leader_for), Some(peer_leader_for)) = (own_leader_for, peer_leader_for) {
            match resolve_split_brain(
                own_role,
                own_leader_for,
                Some(peer_leader_for),
                self.leader_yield_window,
            ) {
                SplitBrainResolution::StepDown => {
                    warn!(
                        "Peer is in leader mode as well and has been leading for {} while we only took the lead {} ago. Stepping down …",
                        secs(peer_leader_for),
                        secs(own_leader_for)
                    );
                    if let Some(step_down) = &state.step_down {
                        step_down.notify_one();
                    }
                }
                SplitBrainResolution::KeepLeading => {
                    warn!(
                        "Peer is in leader mode as well (leading for {}, we have been leading for {}), expecting it to step down …",
                        secs(peer_leader_for),
                        secs(own_leader_for)
                    );
                }
            }
        }

        (state.mode, own_leader_for)
    }

    /// Commits the outcome of a negotiation, honouring a promise to follow made in the meantime.
    /// Returns the decision that was actually committed and the previous mode.
    fn commit(&self, decision: Decision) -> (Decision, Mode) {
        let mut state = self.lock();
        let decision = if state.promised_to_follow && decision == Decision::Leader {
            info!("We promised the primary to follow it, entering follower mode instead.");
            Decision::Follower
        } else {
            decision
        };
        state.promised_to_follow = false;
        let previous = state.mode;
        state.mode = decision.into();
        if decision == Decision::Leader {
            state.leader_since = Some(Instant::now());
            state.step_down = Some(Arc::new(Notify::new()));
        }
        (decision, previous)
    }

    fn reset(&self) -> Mode {
        let mut state = self.lock();
        let previous = state.mode;
        state.mode = Mode::Negotiating;
        state.leader_since = None;
        state.step_down = None;
        previous
    }
}

pub async fn instrument_and_run_main(subsys: Subsystem) -> Result<()> {
    let config = instrument_and_load_config(&subsys)
        .await
        .wrap_err("failed to init telemetry and config")?;

    let stats = start_stats_endpoint(&subsys, config.stats_port)
        .await
        .wrap_err("failed to create stats endpoint")?;
    stats.candidate().await;

    run_main(subsys, config, stats).await
}

async fn run_main(subsys: Subsystem, config: Config, stats: StatsSender) -> Result<()> {
    info!(
        "Starting redundancy orchestrator instance '{}' as {} (peer: {}:{}) …",
        config.instance_name, config.role, config.peer_address, config.peer_negotiation_port
    );

    let mode = ModeState::new(config.leader_yield_window);

    // the server must be up before we start negotiating, so the peer can always reach us while we do
    start_server(&subsys, &config, mode.clone())
        .await
        .wrap_err("failed to start role negotiation server")?;

    let mut rapid_failures = 0usize;
    // set when we stepped down because of a split brain: the peer is leading, so follow it
    // right away instead of negotiating, which might take the lead again on a flaky network
    let mut follow_peer = false;

    while !subsys.is_shut_down() {
        stats.candidate().await;

        let decision = if std::mem::take(&mut follow_peer) {
            info!("Following the peer we stepped down for …");
            Decision::Follower
        } else {
            let Some(decision) = negotiate(&config)
                .or_cancel_on(subsys.shutdown_requested())
                .await
            else {
                break;
            };
            decision
        };

        let (decision, previous) = mode.commit(decision);
        log_mode_change(previous, decision.into());

        let started = Instant::now();
        match decision {
            Decision::Leader => {
                stats.leader().await;
                follow_peer = lead(&subsys, &config, &mode)
                    .await
                    .wrap_err("error while running as leader")?
                    == LeadOutcome::SteppedDown;
            }
            Decision::Follower => {
                stats.follower().await;
                follow(&subsys, &config)
                    .await
                    .wrap_err("error while running as follower")?;
            }
        }

        log_mode_change(mode.reset(), Mode::Negotiating);
        stats.candidate().await;

        if subsys.is_shut_down() {
            break;
        }

        // a follower typically fails right away while the leader is still starting up; back off a
        // little so we don't hammer it. A leader only gets here after stepping down from a split
        // brain, in which case we want to re-negotiate immediately.
        if decision == Decision::Follower && started.elapsed() < MIN_STABLE_RUN_TIME {
            rapid_failures += 1;
        } else {
            rapid_failures = 0;
        }

        let backoff = backoff(rapid_failures);
        if !backoff.is_zero() {
            info!("Re-negotiating role in {} ms …", backoff.as_millis());
            if sleep(backoff)
                .or_cancel_on(subsys.shutdown_requested())
                .await
                .is_none()
            {
                break;
            }
        } else {
            info!("Re-negotiating role …");
        }
    }

    Ok(())
}

fn backoff(rapid_failures: usize) -> Duration {
    let millis = (rapid_failures as u64)
        .saturating_pow(2)
        .saturating_mul(100);
    Duration::from_millis(millis).min(MAX_BACKOFF)
}

fn log_mode_change(previous: Mode, mode: Mode) {
    if previous != mode {
        info!("Mode: {previous} -> {mode}");
    }
}

async fn negotiate(config: &Config) -> Decision {
    info!("Negotiating role with peer {} …", config.peer_address);
    let deadline = Instant::now() + config.negotiation_timeout;

    loop {
        let peer_mode = query_peer(config, None).await.map(|status| status.mode);
        let deadline_passed = Instant::now() >= deadline;

        let decision = match config.role {
            Role::Primary => Some(decide_as_primary(peer_mode)),
            Role::Secondary => decide_as_secondary(peer_mode, deadline_passed),
        };

        if let Some(decision) = decision {
            info!(
                "Peer is {}, entering {} mode.",
                peer_mode.map_or("unreachable".to_owned(), |m| format!("in mode {m}")),
                match decision {
                    Decision::Leader => "leader",
                    Decision::Follower => "follower",
                }
            );
            return decision;
        }

        sleep(NEGOTIATION_RETRY_DELAY).await;
    }
}

fn decide_as_primary(peer_mode: Option<Mode>) -> Decision {
    match peer_mode {
        // secondary has taken over, don't create a split brain
        Some(Mode::Leader) => Decision::Follower,
        // secondary is unreachable, we're on our own
        None => Decision::Leader,
        // secondary is (or has promised to become) following us; a negotiating secondary answers
        // "follower", so "negotiating" can only come from a misconfigured peer
        Some(Mode::Follower | Mode::Negotiating) => Decision::Leader,
    }
}

fn decide_as_secondary(peer_mode: Option<Mode>, deadline_passed: bool) -> Option<Decision> {
    match peer_mode {
        // primary is unreachable, take over
        None => Some(Decision::Leader),
        // primary is up and is leading or will be leading as soon as it sees we are not
        Some(Mode::Leader | Mode::Negotiating) => Some(Decision::Follower),
        // primary still thinks it is following us, but we are not leading (any more); its
        // worterbuch will notice soon and it will re-negotiate, after which it will lead
        Some(Mode::Follower) => {
            if deadline_passed {
                warn!("Primary is still in follower mode, taking the lead.");
                Some(Decision::Leader)
            } else {
                debug!("Primary is still in follower mode, waiting for it to re-negotiate …");
                None
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeadOutcome {
    /// Shutdown was requested.
    Stopped,
    /// We stepped down because of a split brain; the peer is leading.
    SteppedDown,
}

/// Runs worterbuch in leader mode until shutdown or until stepping down due to a split brain.
///
/// Returns an error if the worterbuch process exits on its own, which makes the orchestrator exit
/// with a non-zero exit code.
async fn lead(subsys: &Subsystem, config: &Config, mode: &ModeState) -> Result<LeadOutcome> {
    let Some(mut proc_manager) =
        ChildProcessManager::new(subsys, "wb-server-leader", ExitPolicy::Return)
    else {
        return Ok(LeadOutcome::Stopped);
    };

    info!("Starting worterbuch server in leader mode …");
    proc_manager.restart(leader_cmd(config)).await;

    let step_down = mode.step_down_signal().unwrap_or_default();

    let check_split_brain = config.role == Role::Secondary;
    let mut split_brain_check = interval(config.split_brain_check_interval);
    split_brain_check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // the first tick completes immediately, we just negotiated so no need to check right away
    split_brain_check.tick().await;

    let mut process_exited = false;
    let mut outcome = LeadOutcome::Stopped;

    loop {
        select! {
            _ = subsys.shutdown_requested() => break,
            _ = proc_manager.exited() => {
                error!("Worterbuch leader process stopped unexpectedly.");
                process_exited = true;
                break;
            },
            _ = step_down.notified() => {
                error!("Split brain resolved in favour of the peer, stepping down …");
                outcome = LeadOutcome::SteppedDown;
                break;
            },
            _ = split_brain_check.tick(), if check_split_brain => {
                let own_leader_for = mode.leader_for().unwrap_or_default();
                if let Some(peer) = query_peer(config, Some(own_leader_for)).await
                    && peer.mode == Mode::Leader
                {
                    match resolve_split_brain(config.role, own_leader_for, peer.leader_for, config.leader_yield_window) {
                        SplitBrainResolution::StepDown => {
                            error!("Primary is in leader mode as well, we are in a split brain situation! Stepping down …");
                            outcome = LeadOutcome::SteppedDown;
                            break;
                        }
                        SplitBrainResolution::KeepLeading => {
                            warn!(
                                "Primary is in leader mode as well, but only took the lead {} ago while we have been leading for {}. Keeping the lead, expecting the primary to step down …",
                                secs(peer.leader_for.unwrap_or_default()),
                                secs(own_leader_for)
                            );
                        }
                    }
                }
            },
        }
    }

    proc_manager
        .stop()
        .await
        .wrap_err("failed to stop worterbuch leader process")?;

    if process_exited {
        bail!(
            "worterbuch leader process exited unexpectedly; not re-negotiating, since the cause would likely make it fail again, exiting instead"
        );
    }

    Ok(outcome)
}

async fn follow(subsys: &Subsystem, config: &Config) -> Result<()> {
    let leader_addr = match resolve_peer_sync_addr(config).await {
        Ok(it) => it,
        Err(e) => {
            warn!("Could not resolve leader's sync address: {e:?}");
            return Ok(());
        }
    };

    let Some(mut proc_manager) =
        ChildProcessManager::new(subsys, "wb-server-follower", ExitPolicy::Return)
    else {
        return Ok(());
    };

    info!("Starting worterbuch server in follower mode (leader: {leader_addr}) …");
    proc_manager
        .restart(follower_cmd(config, leader_addr))
        .await;

    select! {
        _ = subsys.shutdown_requested() => (),
        _ = proc_manager.exited() => warn!("Worterbuch follower process stopped."),
    }

    proc_manager
        .stop()
        .await
        .wrap_err("failed to stop worterbuch follower process")?;

    Ok(())
}

async fn resolve_peer_sync_addr(config: &Config) -> Result<SocketAddr> {
    lookup_host((config.peer_address.as_str(), config.peer_sync_port))
        .await
        .map_err(|e| miette!("{e}"))
        .wrap_err_with(|| format!("could not resolve address {}", config.peer_address))?
        .next()
        .ok_or_else(|| miette!("could not resolve address {}", config.peer_address))
}

fn leader_cmd(config: &Config) -> CommandDefinition {
    CommandDefinition::new(
        config.worterbuch_executable.to_owned(),
        vec![
            "--instance-name".to_owned(),
            config.instance_name.to_owned(),
            "leader".to_owned(),
            "--sync-port".to_owned(),
            config.sync_port.to_string(),
        ],
    )
}

fn follower_cmd(config: &Config, leader: SocketAddr) -> CommandDefinition {
    CommandDefinition::new(
        config.worterbuch_executable.to_owned(),
        vec![
            "--instance-name".to_owned(),
            config.instance_name.to_owned(),
            "follower".to_owned(),
            "--leader-address".to_owned(),
            leader.to_string(),
        ],
    )
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn primary_decisions() {
        assert_eq!(decide_as_primary(None), Decision::Leader);
        assert_eq!(decide_as_primary(Some(Mode::Leader)), Decision::Follower);
        assert_eq!(decide_as_primary(Some(Mode::Follower)), Decision::Leader);
        assert_eq!(decide_as_primary(Some(Mode::Negotiating)), Decision::Leader);
    }

    #[test]
    fn negotiating_secondary_promises_to_follow_primary() {
        let state = ModeState::new(WINDOW);
        assert_eq!(
            state.answer_query(Role::Secondary, Role::Primary, None),
            (Mode::Follower, None)
        );
        // our own query found the primary unreachable, but we promised to follow
        assert_eq!(state.commit(Decision::Leader).0, Decision::Follower);
        // the promise only applies to one negotiation
        state.reset();
        assert_eq!(state.commit(Decision::Leader).0, Decision::Leader);
        // a leading secondary reports the truth
        let (mode, leader_for) = state.answer_query(Role::Secondary, Role::Primary, None);
        assert_eq!(mode, Mode::Leader);
        assert!(leader_for.is_some());
    }

    #[test]
    fn primary_does_not_promise_anything() {
        let state = ModeState::new(WINDOW);
        assert_eq!(
            state.answer_query(Role::Primary, Role::Secondary, None),
            (Mode::Negotiating, None)
        );
        assert_eq!(state.commit(Decision::Leader).0, Decision::Leader);
    }

    const WINDOW: Duration = Duration::from_secs(60);

    fn s(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    /// Resolves from both sides and checks the results are complementary.
    fn resolve_both(primary_for: Duration, secondary_for: Duration, window: Duration) -> Role {
        let primary = resolve_split_brain(Role::Primary, primary_for, Some(secondary_for), window);
        let secondary =
            resolve_split_brain(Role::Secondary, secondary_for, Some(primary_for), window);
        assert_ne!(
            primary, secondary,
            "both instances must not decide the same"
        );
        if primary == SplitBrainResolution::StepDown {
            Role::Primary
        } else {
            Role::Secondary
        }
    }

    #[test]
    fn new_primary_yields_to_established_secondary() {
        // the primary took the lead 3s ago, the secondary has been leading for an hour
        assert_eq!(resolve_both(s(3), s(3600), WINDOW), Role::Primary);
        // the secondary has only just left the window
        assert_eq!(resolve_both(s(59), s(60), WINDOW), Role::Primary);
    }

    #[test]
    fn new_secondary_yields_to_established_primary() {
        assert_eq!(resolve_both(s(3600), s(3), WINDOW), Role::Secondary);
    }

    #[test]
    fn secondary_steps_down_by_default() {
        // both are within the window
        assert_eq!(resolve_both(s(10), s(50), WINDOW), Role::Secondary);
        assert_eq!(resolve_both(s(50), s(10), WINDOW), Role::Secondary);
        // both are outside the window
        assert_eq!(resolve_both(s(60), s(3600), WINDOW), Role::Secondary);
        assert_eq!(resolve_both(s(3600), s(60), WINDOW), Role::Secondary);
        // equal durations, including both just having taken the lead
        assert_eq!(resolve_both(s(5), s(5), WINDOW), Role::Secondary);
        assert_eq!(resolve_both(s(0), s(0), WINDOW), Role::Secondary);
        // feature disabled
        assert_eq!(resolve_both(s(3), s(3600), Duration::ZERO), Role::Secondary);
    }

    #[test]
    fn peer_without_leader_duration_gets_default_resolution() {
        // a peer running the previous version does not report its leader duration
        assert_eq!(
            resolve_split_brain(Role::Primary, s(3), None, WINDOW),
            SplitBrainResolution::KeepLeading
        );
        assert_eq!(
            resolve_split_brain(Role::Secondary, s(3600), None, WINDOW),
            SplitBrainResolution::StepDown
        );
    }

    #[tokio::test]
    async fn yielding_leader_gets_step_down_signal() {
        let state = ModeState::new(WINDOW);
        state.commit(Decision::Leader);
        let step_down = state.step_down_signal().expect("no step down signal");
        // the secondary asks, reporting it has been leading for an hour
        let (mode, _) = state.answer_query(Role::Primary, Role::Secondary, Some(s(3600)));
        assert_eq!(mode, Mode::Leader);
        tokio::time::timeout(Duration::from_secs(1), step_down.notified())
            .await
            .expect("primary was not told to step down");
        // the signal does not leak into the next leadership term
        state.reset();
        state.commit(Decision::Leader);
        let next_term = state.step_down_signal().expect("no step down signal");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), next_term.notified())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn established_leader_does_not_get_step_down_signal() {
        let state = ModeState::new(WINDOW);
        state.commit(Decision::Leader);
        let step_down = state.step_down_signal().expect("no step down signal");
        // the secondary only just took the lead
        state.answer_query(Role::Primary, Role::Secondary, Some(Duration::ZERO));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), step_down.notified())
                .await
                .is_err()
        );
    }

    #[test]
    fn secondary_decisions() {
        assert_eq!(decide_as_secondary(None, false), Some(Decision::Leader));
        assert_eq!(
            decide_as_secondary(Some(Mode::Leader), false),
            Some(Decision::Follower)
        );
        assert_eq!(
            decide_as_secondary(Some(Mode::Negotiating), false),
            Some(Decision::Follower)
        );
        assert_eq!(decide_as_secondary(Some(Mode::Follower), false), None);
        assert_eq!(
            decide_as_secondary(Some(Mode::Follower), true),
            Some(Decision::Leader)
        );
    }

    #[test]
    fn backoff_is_capped() {
        assert_eq!(backoff(0), Duration::ZERO);
        assert_eq!(backoff(1), Duration::from_millis(100));
        assert_eq!(backoff(3), Duration::from_millis(900));
        assert_eq!(backoff(100), MAX_BACKOFF);
    }
}
