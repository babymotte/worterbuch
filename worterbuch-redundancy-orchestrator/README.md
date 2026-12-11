# Wörterbuch Redundancy Orchestrator

This is an orchestration layer for running Wörterbuch as a redundant pair of exactly two instances: one **primary** and one **secondary**. Use it instead of the [cluster orchestrator](../worterbuch-cluster-orchestrator) when there are not enough nodes for a quorum-based election (which needs at least three).

## How roles are decided

There is no raft-like election. The two orchestrator instances negotiate their roles over short-lived TCP connections (one JSON message per line). Each instance opens its negotiation server before it starts negotiating.

- **primary**: asks the secondary for its mode. If the secondary is leading, the primary follows it. Otherwise (including when the secondary is unreachable) the primary leads.
- **secondary**: asks the primary for its mode. If the primary is reachable, the secondary follows it. If not, the secondary leads.

Both instances usually negotiate at the same time, which allows a race: the secondary could find the primary unreachable (its server is not up yet) and decide to lead, while the primary asks the secondary before that decision is visible and also decides to lead. To prevent this, a negotiating secondary that is asked by the primary answers "follower" and promises to follow in the current negotiation. Answering and deciding happen under the same lock, so either the primary sees a leading secondary, or the secondary keeps its promise.

After the decision, the orchestrator starts a worterbuch process in leader or follower mode and monitors it:

- When a **follower** process exits (usually because it lost its leader), the orchestrator negotiates again. If the other instance is gone, it therefore takes over.
- When a **leader** process exits unexpectedly, the orchestrator does not negotiate again, because whatever made it fail (for example a full disk) would likely make it fail again as leader. Instead, it exits with a non-zero exit code, and the other instance takes over. Restarting it (with a backoff on repeated failures) is left to whatever manages the orchestrator: systemd (`Restart=on-failure`), docker (restart policy) or kubernetes.

While the secondary is leading, it asks the primary for its mode at a regular interval. If the primary reports leader mode as well, there is a split brain (for example after a network partition, or when the primary started while the network was flaky). In every such query both instances tell each other for how long they have been leading, and both apply the same rule to decide who steps down:

- If exactly one of the two took the lead within the last `--leader-yield-window`, that one steps down, **even if it is the primary**. This keeps an established secondary leader from being kicked out by a primary that only took the lead because it could not reach the secondary right after starting.
- Otherwise (both or neither took the lead within the window), the secondary steps down, since the primary is the preferred leader.

The instance that steps down stops its worterbuch and follows the other instance right away, without negotiating again, since it already knows the other instance is leading. If the other instance turns out to be unreachable after all, its follower fails and it negotiates as usual.

## Usage

```
worterbuch-redundancy-orchestrator primary   --peer-address wb-secondary
worterbuch-redundancy-orchestrator secondary --peer-address wb-primary
```

| Option | Environment variable | Default | Description |
|---|---|---|---|
| `<ROLE>` | `WBREDUNDANCY_ROLE` | | `primary` or `secondary` |
| `--instance-name` | `WBREDUNDANCY_INSTANCE_NAME` | the role | name of this instance |
| `--peer-address` | `WBREDUNDANCY_PEER_ADDRESS` | | host name or IP of the other instance, resolved again on every connection attempt |
| `--negotiation-port` | `WBREDUNDANCY_NEGOTIATION_PORT` | 8181 | TCP port for role negotiation |
| `--peer-negotiation-port` | `WBREDUNDANCY_PEER_NEGOTIATION_PORT` | `--negotiation-port` | the other instance's negotiation port |
| `--sync-port` | `WBREDUNDANCY_SYNC_PORT` | 8282 | port worterbuch offers to followers in leader mode |
| `--peer-sync-port` | `WBREDUNDANCY_PEER_SYNC_PORT` | `--sync-port` | the other instance's sync port |
| `--connect-timeout` | `WBREDUNDANCY_CONNECT_TIMEOUT` | 1000 | timeout for reaching the other instance (ms) |
| `--negotiation-timeout` | `WBREDUNDANCY_NEGOTIATION_TIMEOUT` | 10000 | how long a negotiating secondary waits for a primary that still reports being its follower (ms) |
| `--split-brain-check-interval` | `WBREDUNDANCY_SPLIT_BRAIN_CHECK_INTERVAL` | 2000 | how often a leading secondary checks the primary (ms) |
| `--leader-yield-window` | `WBREDUNDANCY_LEADER_YIELD_WINDOW` | 60000 | how long after taking the lead an instance yields in a split brain to a peer that has been leading for longer than that (ms, 0 disables: the secondary always steps down) |
| `--worterbuch-executable`, `-w` | `WBREDUNDANCY_WB_EXECUTABLE` | `worterbuch` | path to the worterbuch executable |
| `--stats-port` | `WBREDUNDANCY_STATS_PORT` | 8383 | port of the stats endpoint |
| `--otlp-grpc-endpoint` | `WBREDUNDANCY_OTLP_GRPC_ENDPOINT` | | OpenTelemetry gRPC endpoint for traces |
| `--otlp-http-endpoint` | `WBREDUNDANCY_OTLP_HTTP_ENDPOINT` | | OpenTelemetry HTTP endpoint for traces |

All other `WORTERBUCH_*` environment variables are passed on to the worterbuch process.

The stats endpoint's `/ready` returns 200 while the instance is leading or negotiating and 503 while it is following, so it can be used as a readiness probe to route clients to the leader.

To try it locally, run `./run-primary.sh` and `./run-secondary.sh` in two terminals.

## Kubernetes

The [helm chart](chart) deploys one primary and one secondary. Each instance reaches the other through an internal service with `publishNotReadyAddresses: true`; this is required, because a follower is never ready. Clients connect through one shared service that only routes to the ready (leading) instance.

The Docker image is built from the workspace root:

```
docker build -f worterbuch-redundancy-orchestrator/docker/Dockerfile --build-arg WORTERBUCH_VERSION=<version> .
```
