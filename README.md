<!-- Author: Felix Wu -->
<!-- Copyright 2026 Felix Wu -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# SigilFlow: Flowchart-Controlled Business Workflow Engine with Zero Code Intrusion

[![CI](https://github.com/vintagefelix/SigilFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/vintagefelix/SigilFlow/actions/workflows/ci.yml)

SigilFlow runs business workflows **from the flowchart** in `catalog-k8s` and **never asks business services to adopt an SDK, write workflow/activity code, or change their HTTP contract**. Every service still exposes its normal REST endpoints and calls the unified `/output/{tag}`. The Pod-local Go `flow-agent` proxy delivers the call and reports the hop to the central workflow engine; the engine appends the hop to PostgreSQL event history, resolves the flowchart edge, and decides the next step (continue, retry, timer, compensation) — then drives that step through `/output/{tag}`.

> **Project identifiers**: project name **SigilFlow** (flowchart-controlled) | Go module `github.com/vintagefelix/sigilflow` | image `sigilflow:1.4.8` | project root directory `SigilFlow/`. After changing code, rerun `docker build` + `kubectl apply`.

## Screenshots

Captured from the live demo cluster (flow-engine 1.4.8).

| Task Tracking (outcomes, failure reasons, flowchart progress) | Visual Orchestration (flowchart editor) |
|---|---|
| ![Task Tracking](docs/screenshots/tracking.png) | ![Visual Orchestration](docs/screenshots/design.png) |

| Test Launch | Registry & Node Modes |
|---|---|
| ![Test Launch](docs/screenshots/launch.png) | ![Registry](docs/screenshots/registry.png) |

| Durable Operations |
|---|
| ![Operations](docs/screenshots/ops.png) |

## Quick Start (One Command)

Prerequisites: Docker running (Docker Desktop with Kubernetes enabled is the tested setup; give Docker at least 8 GB memory — the stack runs Nacos, Kafka, PostgreSQL, pod-local flow-agents and nine app pods), `kubectl` pointing at that cluster, `curl`, and internet access on the first run for Go modules and base images. Expect a few minutes on the first run (image build + pulls + Nacos cold start).

> **Single-node demo**: `scripts/quickstart.sh` and `demo/k8s` target a single-node cluster for local evaluation; they are **not** a high-availability deployment. See [High availability](#high-availability) for what is multi-replica safe and what must be replaced for production.

> **Linux / macOS**: the Go `flow-agent` proxy runs on any Kubernetes node, including macOS Docker Desktop. The optional `flow-bpf` L4 guard (`demo/k8s/flow-bpf.yaml`, not applied by quickstart) requires **Linux kernel >= 5.10, cgroup v2, bpffs, and `CAP_BPF`/privileged**; see [Optional Linux eBPF Guard](#2-optional-linux-ebpf-guard-flow-bpf).

```bash
git clone https://github.com/vintagefelix/sigilflow.git
cd SigilFlow
./scripts/quickstart.sh
```

The script builds `sigilflow:1.4.8`, applies the `demo/k8s` manifests in dependency order, waits for Kafka, Nacos, PostgreSQL, the demo services and flow-engine, lets flow-engine seed the empty Nacos with the bundled defaults (routes, catalog and demo policies), posts one smoke flow, and prints the URLs:

| URL | What |
|---|---|
| `http://localhost:30190/` | Task Tracking (`/design`, `/registry`, `/config`, `/launch`) |
| `http://localhost:30081/ingest` | Flow entry |
| `http://localhost:30185/` | Manual confirmation gate |
| `http://localhost:30848/nacos/` | Nacos console (auth disabled in the demo) |

Options: `SKIP_BUILD=1 ./scripts/quickstart.sh` reuses an existing image, `TAG=...` / `IMAGE=...` override the built tag. On kind/minikube/k3d the script loads the image into the cluster, but NodePort URLs may need a `kubectl port-forward` (the script prints the command). Manual, step-by-step installation is documented under "How to run it (Kubernetes)" below.

## Architecture: Flowchart-Controlled Workflow Engine (Zero Code Intrusion)

A central workflow engine owns durable execution state and is driven by the flowchart in `catalog-k8s`, while business services keep their zero-intrusion HTTP contract.

| Principle | How it works in SigilFlow |
|---|---|
| **Controlled by the flowchart** | `catalog-k8s._flows` is the single orchestration authority. Every hop is resolved to an `edge_id` / `node_id`; the engine derives expected next tags from graph edges, not from hard-coded chains. Nodes with `serviceId: svc-workflow` are engine-owned and driven by the workflow engine; all other nodes are ordinary business services. |
| **No code intrusion** | Business services keep their existing REST endpoints and keep calling `/output/{tag}`. There is **no workflow SDK, no `workflow.ExecuteActivity`, no worker process to deploy, no deterministic-replay constraints on business code**. A non-Go or legacy service participates as-is. |
| **Durable history** | `workflow_executions` stores per-instance status/current tag/flowchart; `workflow_history` is an append-only, idempotent event log (`ActivityTaskScheduled/Completed/Failed`, `TimerStarted/Fired/Cancelled`, `SignalReceived`, `WorkflowExecutionCompleted`). A restarted engine replays from history. |
| **One unified activity queue** | `activity_tasks` (claimed with `FOR UPDATE SKIP LOCKED`) drives engine-owned work — timer fire/cancel and any future engine-scheduled step. Node retry, Saga coordination and compensation run inside the same single `RunWorkflowEngine` loop (250 ms active / 1.5 s idle tick, with `Wake()` on new work and stale-claim recovery on a separate 5 s ticker). |
| **Decentralized data plane, centralized state** | Business traffic stays service-to-service through the Pod-local `flow-agent` proxy; the engine never proxies request bodies. It only receives small hop reports and emits small control tags (`/output/{tag}`). |
| **Query and control** | `GET /api/v1/workflows`, `GET /api/v1/workflows/{id}`, `/history`, `/activities`, `POST /api/v1/workflows/{id}/signal`, `POST /api/v1/workflows/{id}/cancel`. The describe endpoint returns execution state, ordered history, pending activities and `next_graph_tags` computed from the flowchart. |

### How one workflow step closes the loop

```text
                    ┌─────────────────────────────────────────────┐
                    │  Workflow Engine (flow-engine + PostgreSQL) │
                    │  workflow_executions / workflow_history      │
                    │  activity_tasks · flowchart from catalog-k8s │
                    └───────────────┬─────────────────────────────┘
        decides next tag from history + flowchart│
                                   ▼
business service A ──/output/{tag}──▶ flow-agent proxy ──route──▶ business service B
        ▲                                   │ request/response collector
        │                                   ▼
        └──────── hop report ──────── workflow_history (append-only)
```

- **Business services** execute business logic and emit `/output/{tag}`. They never query the workflow engine and never import it.
- **flow-agent** resolves the tag route, forwards the request, and reports the request/response event.
- **The workflow engine** writes the event into `workflow_history`, resolves its flowchart edge, updates `workflow_executions`, and computes `next_graph_tags`. For engine-owned nodes it enqueues `activity_tasks` and emits the tag when due.

### Flowchart control vs. Temporal

| | Temporal | SigilFlow |
|---|---|---|
| Where orchestration logic lives | Workflow/activity code in your Worker (SDK) | `catalog-k8s._flows` flowchart + Nacos `routes-k8s` |
| What business code must change | Add SDK, write workflow/activity functions, deploy Worker, obey determinism rules | **Nothing**: keep existing HTTP endpoints and `/output/{tag}` |
| How the next step is executed | Worker's activity code makes the HTTP call | Engine emits `/output/{tag}` through the pod-local proxy; business service serves it |
| Durable state | Temporal Server Event History | PostgreSQL `workflow_history` + `workflow_executions` |
| Unified work queue | Workflow/Activity Task Queues | `activity_tasks` (+ `compensation_tasks`) |
| Trade-off | Strongest for complex, code-heavy orchestration | Best for stable topology, routing, timers, retries and Saga compensation across legacy/heterogeneous services |

> The engine does not make non-idempotent APIs safe to retry. Reliable retry/compensation still requires idempotency keys and undo endpoints in the business contract (for example `/saga/undo`); that is a distributed-call contract, not an SDK intrusion.

## Tag Model

The registry (`catalog-k8s`) seeds five flows: **Manual Process** (graph `flow-manual`, with a human-in-the-loop `wait` node), **Saga Process**, **Timer Process**, **Batch Process** (a `foreach` dynamic fan-out node) and **Resilience Process** (a `foreach` whose `each` edge carries a timeout and retry policy). The Manual Process uses five tags — `info -> infoInfo -> fusion-suggestion -> decision -> fusion-info` — where `fusion-suggestion` is routed to `flow-engine /api/v1/waits/request`, a durable `wait` node hands the decision to the external Info Assessment console at `http://localhost:30185/`, and the final tag fans out to two downstream services. The Saga Process uses the workflow-driven Saga tags (`reserve-stock`, `charge-payment`, `redeem-coupon`, `trigger-compensation`, `restore-coupon`, `refund-payment`, `release-stock`, `confirm-order`, `compensate-order`). The Timer Process uses workflow-owned timer tags: `timer-request` (routed to `flow-engine`) → `timer-fired` (or `timer-cancelled`). The Batch Process uses `fanout-request` → `fanout-item` (each) → `fanout-done` (after join); the Resilience Process uses `resilience-request` → `resilience-item` (each, retryable) → `resilience-done` (after join). `POST /ingest` reads `flow` from the JSON body (`saga` selects the Saga Process, `timer` the Timer Process, `batch` the Batch Process, `resilience` the Resilience Process, anything else the Manual Process) and resolves the matching first tag from `catalog-k8s`; the marker is preserved at every hop.

| Hop | Tag | Call |
|---|---|---|
| 1. Ingestion -> Info Algorithm | `info` | `POST /processInfo` |
| 2. Algorithm -> Fusion | `infoInfo` | `POST /processInfo` (publishes `candidateInfo`) |
| 3. Fusion -> Workflow Engine | `fusion-suggestion` | `POST /api/v1/waits/request` (persists a durable `wait` node; Fusion then synchronously creates an Info Assessment to-do at `30185`) |
| 4. Info Assessment -> Fusion | `decision` | `POST /fuseDecision` (emitted by the engine when `30185 /confirm` calls wait `/complete`) |
| 5a. Fusion -> Info Assessment (Online) | `fusion-info` | `POST /publishInfo` (`x-fanout: assessment`) |
| 5b. Fusion -> Distribution (END) | `fusion-info` | `POST /distributeInfo` (`x-fanout: distribution`, terminal) |

All canvases are top-down service boxes: `Ingestion -> Info Algorithm -> Fusion (Suggest) -> Workflow Engine · Wait for Manual Decision -> Fusion (Fused)`, then two parallel boxes `Info Assessment (Online)` and `Distribution (END)` side by side; the external `Info Assessment` actor at `http://localhost:30185/` is annotated on the wait node rather than drawn as a graph node. The semantic loop is: pre-fusion publishes `candidateInfo` (three scored candidates), the engine persists `wait:<taskid>:node-info-assessment-wait` (`kind='wait'`, `signal='manual-decision'`, default 120000 ms deadline), Fusion synchronously creates the manual to-do, and an operator **confirms one candidate** at `http://localhost:30185/`. The console calls the engine's `/complete` with the full merged business body; the engine records `WaitCompleted` and emits `decision`, and fusion emits `fusionInfo`. **Fusion then notifies both consumers in parallel**: the two calls share one tag and are separated by an `x-fanout` header condition on their connections, which `generateRoutes()` turns into two conditional targets in `routes-k8s`; both calls carry distinct span ids under the same parent and a `fanout_target` body field so Task Tracking can name the exact service. `/publishInfo` publishes the fused intelligence, `/distributeInfo` dispatches it; neither emits another tag — the 2xx responses on `fusion-info` complete the flow. The flow-engine is configured with one Info pipeline (`info,infoInfo,fusion-suggestion,decision,fusion-info`) plus the Saga Process pipelines; progress is counted in pipeline stages, so the two parallel calls never turn `5/5` into `6/5`. The flow-engine uses `-await-tags=fusion-suggestion`, so a flow waiting for confirmation is never marked stale.

## Directory Structure

> **Layering principle**: `cmd/` + `internal/` follow the standard Go layout and contain only engine binaries and libraries; all runnable samples live under `demo/`. `demo/` ships its own `cmd/` + `internal/`, so `demo/internal/*` can only be imported by demo code and the engine never depends on sample implementations. `internal/configcenter` (client + Backend abstraction) belongs to the engine because `flow-agent` relies on it to read routes; `demo/cmd/configserver` is a zero-dependency HTTP backend for local verification.

```
.
├── cmd/                       # Engine binaries (5)
│   ├── controlplane/          # Reference REST route registry for local debugging
│   ├── flow-agent/            # In-Pod local orchestration agent + trace collector
│   ├── flow-engine/               # Workflow engine + tracing service: MQ consumer, Event History, UIs, REST/SSE
│   ├── joinagent/             # Join point service: fixed-branch aggregation
│   └── loadgen/               # Flow-entry load injector (injects /ingest at a configured QPS)
├── internal/                  # Engine libraries (internal visibility)
│   ├── scheduler/             # Route storage, L7 proxy, Kafka/HTTP/Log sink
│   ├── flow-engine/               # Workflow engine (workflow_engine.go, workflow_graph.go), MQ aggregation, REST/SSE, embedded UIs
│   ├── pgstore/               # PostgreSQL durability: flow_calls, merges, timers, compensations, workflow_executions/history, activity_tasks
│   ├── joinagent/             # Join point state machine, fanout, HTTP/Kafka ingress
│   ├── configcenter/          # Engine: Client + cache/long-polling + Backend abstraction (pluggable Nacos)
│   ├── flowclient/            # Automatically attaches taskid/spanid/parent-spanid when outputting tags
│   └── loadgen/               # Load-test engine: precise rate control, latency percentiles, and backpressure stats
├── demo/                      # Runnable samples (not the engine), with its own cmd + internal
│   ├── cmd/                   # 8 demo binaries
│   │   ├── listen/            # Listener/intake (flow entry)
│   │   ├── algorithm/         # Algorithm
│   │   ├── review/            # Review (with a manual to-do page)
│   │   ├── fusion/            # Fusion
│   │   ├── dispatch/          # Dispatch
│   │   ├── branch/            # Parallel branch
│   │   ├── demorouter/        # Local route stand-in for no-K8s runs
│   │   └── configserver/      # Zero-dependency config center backend for local runs
│   ├── internal/
│   │   ├── demosvc/           # Shared demo service foundation + constructors for the six roles
│   │   └── demorouter/        # Local router implementation
│   ├── configs/
│   │   ├── local/             # demo-routes.json (runnable locally)
│   │   ├── k8s/               # configcenter-seed.json (includes routes-k8s)
│   │   └── samples/           # routes.json, conditional-routes.json, jspace-routes.json
│   └── k8s/                   # 12 K8s manifests (including info.yaml, nacos.yaml; configserver.yaml is local-demo only)
├── docs/architecture.md       # Flowchart-controlled architecture, request path, and design boundaries
├── LICENSE                    # Apache License 2.0 full text
├── NOTICE                     # Attribution notice (Copyright 2026 Felix Wu)
└── Dockerfile  go.mod  go.sum  README.md
```

## Flowchart-Controlled Scheduling

Scheduling is **owned by the central workflow engine** and **driven by the flowchart** in `catalog-k8s`: one authoritative state machine holds the event history so every execution can be recovered deterministically. Business services remain completely unaware of it.

### What is scheduled, and by whom

The engine answers one question for every execution: **given this task's event history and its flowchart, which tag should run next, and is the workflow complete?** It resolves every reported hop to a flowchart edge (`edge_id` → `target_node`), then:

- For an ordinary business node, the engine records the hop and verifies the emitted tag against the graph. The business service emits the next tag itself — **no SDK, no code change**.
- For a workflow-owned node (`serviceId` = `svc-workflow` in the catalog), the engine drives the step: Saga commit/trigger and reverse compensation, durable timer fire/cancel, automatic retry. Saga decisions and timers are persisted in the unified `activity_tasks` queue (kind `saga` / `timer`); compensation retries use durable `compensation_tasks`. Every emission goes through `/output/{tag}`.

```text
                  ┌─────────────────────────────────────────────────────┐
                  │  Workflow Engine (flow-engine, multi-replica safe)  │
                  │  PostgreSQL: workflow_executions, workflow_history,  │
                  │  activity_tasks, compensation_tasks                  │
                  └────────────┬────────────────────────────▲─────────┘
        decides next tag from  │ /output/{tag}                 │ hop report
        history + flowchart    ▼                               │ (flow-agent collector)
                 business service ──HTTP──▶ flow-agent proxy ──▶ downstream service
```

- **Ordering and locking.** `workflow_history` is append-only and idempotent per
  `(workflow_id, run_id, event_id)`; `activity_tasks` and the domain queues are claimed with
  `FOR UPDATE SKIP LOCKED`, so several engine replicas can share the load without a leader
  (verified with 2 replicas for the authoritative PG state; the shipped manifests run one
  replica and the tracing read model is per-replica — see [High availability](#high-availability)).
- **Recovery.** On restart the engine reloads `workflow_executions` + `workflow_history` — the
  flowchart edge and current node are already recorded, so it resumes at the same point.
- **Flowchart changes.** `catalog-k8s` is watched and hot-reloaded. In-flight executions keep
  their recorded `flow_id`, `edge_id` and history, so editing the canvas does not rewrite history.

### Design boundaries

- **flow-agent is the decentralized data plane.** Business request/response bodies never pass
  through the workflow engine; the Pod-local Go proxy delivers `/output/{tag}` per the hot-reloaded
  route table and reports the hop.
- **No code intrusion.** There is no SDK, no workflow/activity functions, and no worker binary
  to deploy. Services keep their existing REST endpoints and tag contract; the orchestration
  logic lives entirely in the flowchart and the engine.
- **Config center is data-only.** Nacos stores the flowchart/catalog/routes and never
  schedules a flow; its outage falls back to the local cache.

- **At-least-once external side effects.** The workflow history is effectively-once (a durable
  decision inbox and a transactional dispatch outbox guarantee that accepted hops and scheduled
  commands are never lost or untracked), but downstream HTTP calls can still be retried after an
  ambiguous timeout, so business endpoints used in retryable/compensation paths must be idempotent
  (for example `/saga/undo` and the `Idempotency-Key` header).
- **No complex code-level orchestration.** Loops, arbitrary dynamic branching, or rich
  application state machines expressed in general-purpose code are outside the model;
  SigilFlow targets stable topology, routing, timers, retries and Saga compensation across
  heterogeneous services without touching their code.
- **The control plane is on the critical path for engine-owned steps.** If the engine is down,
  business-to-business hops already in flight can still complete, but timers, retries and
  compensation pause until it recovers (PostgreSQL history guarantees no lost work).
- **The live UI task list is a read model** rebuilt from Kafka; `workflow_history` and
  `flow_calls` in PostgreSQL remain the durable records when Kafka/state is on `emptyDir`.

See `docs/architecture.md` §2.5 for the formal model and §9 for the config-center boundary.

## Go flow-agent Data Plane (Per-Pod Delivery)

The workflow engine owns orchestration decisions; `flow-agent` is the per-Pod L7 router and trace collector. It serves the zero-intrusion `/output/{tag}` contract directly on `127.0.0.1:10000` (`:10000` in Kubernetes), resolves tag routes from the config center with a local file fallback, forwards the HTTP request, and reports request/response hops to the central history. It is a single Go binary with no external proxy dependency.

### 1. Start the Local Orchestration Agent

```bash
go run ./cmd/flow-agent \
  -routes ./demo/configs/samples/routes.json \
  -proxy 127.0.0.1:10000 \
  -collector 127.0.0.1:18081 \
  -sink log
```

In production, switch `-sink` to `kafka`:

```bash
go run ./cmd/flow-agent \
  -routes /etc/flow/routes.json \
  -proxy :10000 \
  -sink kafka \
  -kafka-brokers kafka-0:9092,kafka-1:9092 \
  -kafka-topic flow-trace-events
```

`flow-agent` will:
- Read `/output/{tag}` on `-proxy`, match conditions and weighted targets, apply rewrite/timeout/retries, and forward to the selected business service;
- Promote configured body JSON fields to internal `x-flow-body-*` headers (discarding client-forged values) for condition routing;
- Report request and response events (captured payloads redacted by `-redact-fields` / `-redact-headers` / `-capture-body`) to `127.0.0.1:18081/api/v1/trace-events`, then hand them to the async Kafka writer and optional PostgreSQL durable work log;
- Hot-reload routes from the config center (`-config-url` / `-config-key`) with the `-routes` file as fallback;
- Expose Pod-local proxy metrics, passive target health, and optional OTLP/HTTP span export (see [Observability](#3-observability)).

### 2. Optional Linux eBPF Guard (`flow-bpf`)

`flow-agent` is mandatory and platform-independent. The optional `flow-bpf` node DaemonSet (`demo/k8s/flow-bpf.yaml`) attaches a **cgroup-aware** pair of `cgroup/connect4` and `cgroup/connect6` eBPF programs to the Pod cgroup. It resolves each container's cgroup v2 ID to `namespace/pod/container` via the Kubernetes API, then applies a stricter app policy to business containers that run next to a `flow-agent` sidecar:

- **Bypass detection / enforcement**: direct TCP connects from an app container to another service are counted as `bypass`, emitted as a ringbuf event (`GET /events`, with source Pod and destination IP:port), and rejected with `EPERM` when `-enforce=true`. Sidecar and infrastructure containers use the global `-allow-ports` policy.
- **Transparent redirect**: with `-redirect=true` (default in `flow-bpf.yaml`), a bypass connect is rewritten in the kernel to the pod-local proxy `127.0.0.1:10000`, and the original destination is recorded in a bpffs-pinned map keyed by `SO_COOKIE`. Paired with `flow-agent -transparent`, destination-addressed calls (e.g. `http://info-service:8080/processInfo` with `x-flow-tag: info`, or matched by Host + path) get full tag routing, capture, redaction and trace reporting **without hardcoding the sidecar address in business code**. Explicit `/output/{tag}` calls continue to work unchanged for non-Linux or opt-out deployments.
- **Selective redirect (only traced connections use the sidecar)**: with `-selective=true` (default in `flow-bpf.yaml`), `flow-bpf` watches `routes-k8s` through `-config-center-url`, resolves every enabled target service to its L4 destination, and loads that set into `flow_trace_policy`. **A Kubernetes service name never reaches eBPF**: `getaddrinfo` resolves `info-service.default.svc.cluster.local:8080` to a numeric `sockaddr_in` in userspace before `connect()`, so `bpf_sock_addr.user_ip4`/`user_port` only ever contain `ClusterIP:servicePort`. The user-space agent bridges the gap by reading `/api/v1/services` (and EndpointSlices for headless Services, whose Pod IPs and targetPorts come from there), with DNS fallback for `ExternalName`; the snapshot is refreshed on every tick and immediately on watch events so recreated ClusterIPs and headless endpoint churn are picked up (see below), and the last good set is kept on an API/DNS outage. `cgroup/connect4`/`connect6` have no L7 visibility, so the decision is L4 only: infrastructure allowlist → direct, trace target → rewrite to `127.0.0.1:10000`, anything else → direct (counted as `result="direct"`). Health probes, metrics scrapes, internal direct calls and non-traced services therefore never pay the sidecar hop, while route selection, retries, redaction and trace reporting stay intact for traced calls. Set `-selective=false` for the legacy "everything outside the allowlist is a bypass" behavior; `-enforce=true` turns unclassified direct connects into `EPERM` instead.
- **Dual-stack / IPv6 (`connect6`)**: `flow_guard6` mirrors the whole decision tree on `bpf_sock_addr.user_ip6` (20-byte policy keys, IPv6 original-destination map `flow_orig_dst6` pinned at `/sys/fs/bpf/sigilflow/orig_dst6`, IPv6 bypass events with `family=ipv6`). Port-only allowlist entries are mirrored into `flow_policy6`/`flow_app_policy6`. A traced IPv6 connect is rewritten to `[::1]:10000`, which reaches the same dual-stack `flow-agent` listener; `flow-agent` looks up the cookie in both the v4 and v6 original-destination maps. `/targets` reports `family` (`ipv4`/`ipv6`) for every destination, and `/healthz` reports `connect6` plus separate `trace_targets`/`trace_targets6` counts. If IPv6 is disabled in the node's network namespace, `connect6` fails to attach and the guard degrades to IPv4 only (`connect6=false`) instead of failing the DaemonSet. `-extra-trace-targets=IP:port,[IPv6]:port` pins extra L4 destinations into both trace maps, e.g. to exercise `connect6` on a single-stack IPv4 cluster.
- **Service restarts / IP changes**: eBPF only sees numeric `IP:port`, so the mapping must be kept fresh. The `KubeServiceResolver` reads `/api/v1/services` and EndpointSlices (authoritative, incl. dual-stack `clusterIPs` and headless Pod IPs) and **watches** both resources; any ADDED/MODIFIED/DELETED event invalidates the snapshot and wakes a debounced reconcile (200ms) in `flow-bpf`, independent of the `-refresh` tick and the 10s snapshot TTL, which remain as fallbacks. New destinations are inserted into `flow_trace_policy`/`flow_trace_policy6` **before** stale ones are deleted (make-before-break), so a Service recreation never opens a window without redirect. A destination that disappeared is kept for `-target-grace` (default 30s) to cover applications holding a stale DNS answer; the last good snapshot survives API/DNS outages, and a failed EndpointSlice query no longer drops headless targets.
- **No explicit proxy in business code**: demo services launched with `-transparent=true` watch `routes-k8s`, resolve each output tag to a downstream address via `flowclient.TagResolver`, and emit `x-flow-tag` on destination-addressed calls. `flow-bpf` redirects the kernel connect to the sidecar; `flow-agent` performs route selection, retries, redaction and trace reporting. Direct internal calls without `taskid`/`spanid` pass through to their original destination.
- **Per-Pod attribution**: `GET /metrics` exposes `sigilflow_bpf_connects_total{result="allowed"|"missed"|"bypass"|"direct"}` plus `sigilflow_bpf_pod_connects_total{namespace,pod,container,result[,comm|"cgroup_id"]}`, and churn metrics `sigilflow_bpf_trace_target_changes_total`, `sigilflow_bpf_trace_target_retired`, `sigilflow_bpf_trace_target_grace_seconds`, `sigilflow_bpf_kube_watch_events_total`, `sigilflow_bpf_kube_snapshot_age_seconds`; `GET /healthz` reports the same totals and `trace_targets`/`trace_targets6` counts plus `trace_target_changes`/`kube_watch_events`; `GET /targets` lists the resolved trace destinations by address family and `GET /debug` shows the managed comm set, the resolution source (`kubernetes` or `dns`), configured service names, `target_changes`, `target_changes_at`, `retired_targets`, `target_grace_seconds`, `kube_watch_events`, `kube_snapshot_age_seconds` and `last_kube_watch_event`. `GET /events` includes `family` and the IPv6 destination. When cgroup IDs are remapped by the container runtime (for example Docker Desktop's Linux VM), a `/proc`-backed `comm` fallback resolves the same Pod/container identity; `flow-bpf.yaml` mounts host `/proc` at `/host/proc` for this.

Requirements:

- **Linux kernel >= 5.10** with cgroup v2, bpffs mounted at `/sys/fs/bpf`, and `CAP_BPF` (or `privileged`) in the DaemonSet; the `flow-bpf` ServiceAccount needs `list/watch` on `pods` for cgroup-to-Pod attribution and on `services` / `endpointslices` for service-name-to-ClusterIP resolution. BTF/CO-RE is not required: the bytecode is assembled directly with `cilium/ebpf/asm` from stable `bpf_sock_addr` offsets.
- **macOS**: XNU does not support Linux eBPF, but Docker Desktop runs a Linux VM. The Go proxy works unchanged on macOS; the `flow-bpf` DaemonSet reports "eBPF guard unavailable" and exits without affecting the demo. On a Linux host or node with kernel >= 5.10 and cgroup v2, deploy it with `kubectl apply -f demo/k8s/flow-bpf.yaml`.

### 3. Observability

The Pod data plane contributes three complementary signals; the central engine also exposes `/metrics` and the Operations page.

| Signal | Endpoint / flags | Meaning |
|---|---|---|
| Pod proxy metrics | `GET :18081/metrics` on `flow-agent` | Prometheus counters and histograms per `tag`/`target`: `sigilflow_proxy_requests_total`, `sigilflow_proxy_duration_seconds_bucket`, plus `sigilflow_proxy_rate_limited_total`, `sigilflow_proxy_route_miss_total`, `sigilflow_proxy_retries_total`, `sigilflow_proxy_all_unhealthy_total`, `sigilflow_proxy_trace_report_errors_total`, `sigilflow_proxy_sink_errors_total`, `sigilflow_proxy_record_errors_total`. |
| Health-aware routing | `-health-threshold` (default 3, 0 disables), `-health-cooldown` (default 15s) | Consecutive 5xx/transport failures quarantine a `tag`/`target`; after the cooldown one probe restores it. If every target is quarantined, the proxy fails open and increments `sigilflow_proxy_all_unhealthy_total`. |
| OTLP/HTTP spans | `-otel http://otel-collector:4318`, `-otel-service <name>` | Optional W3C `traceparent` injection into proxied requests and batched OTLP/HTTP JSON span export to `/v1/traces`. Trace IDs derive deterministically from `taskid`, span IDs from `spanid`/`parent-spanid`; disabled by default. |
| eBPF L4 counters | `GET :18082/metrics`, `/healthz`, `/events`, `/targets`, `/debug` on `flow-bpf` | Per-Pod allow/miss/bypass/direct counts for TCP `connect()` decisions (`direct` = no flow tracing needed, sent straight to the destination), bypass ringbuf events with destination IP:port and address family, plus target-churn / Kubernetes-watch metrics (Linux only). |

### 4. Verify Trace Events

```bash
curl -X POST http://127.0.0.1:18081/api/v1/trace-events \
  -H 'content-type: application/json' \
  -d '{"phase":"request","tag":"order-created","taskid":"t-1","spanid":"s-1","parent_spanid":"s-0","path":"/output/order-created","body":"hello"}'
```

With `-sink log`, JSON is printed; with `-sink kafka`, events are written to the topic using `taskid` as the key.

## Header Propagation When Outputting Tags

The `flow-agent` proxy only **reads and passes through** the following three headers; it does not generate them on behalf of business services:

| Header | Meaning | Maintained by |
|---|---|---|
| `taskid` | Unique across the entire flow; unchanged at every step | Generated at the flow entry, passed through by downstream services |
| `spanid` | Unique ID for this `/output/{tag}` call | A new value is generated each time a tag is emitted |
| `parent-spanid` | The spanid of the step that triggered the current work | The current service writes the received `spanid` into it |

Task IDs generated by the flow entry use a readable `YYYYMMDD-HHMMSS-<random hex>` format in China Standard Time (for example `20261204-213500-7f3a9c2e`); `spanid` remains a random hexadecimal value. `flowclient.NewTaskID()` is used by the listener and the load generator, while `flowclient.NewID()` is still used for spans.

`internal/flowclient` provides a minimal Go implementation:

```go
import "github.com/vintagefelix/sigilflow/internal/flowclient"

// Extract the context when handling an upstream request (auto-generated if missing, used for the flow entry)
ctx := flowclient.FromRequest(r)

// Emit the next tag: taskid unchanged, new spanid generated, parent-spanid = ctx.SpanID
resp, err := flowclient.New("").Output(ctx, "info", body, nil)
defer resp.Body.Close()
```

The `extra` parameter can carry headers for conditional branching (e.g. `level`), but it cannot override these three flow headers. Non-Go services can simply set the headers following the same rules; the three header names are lowercase, hyphenated, and the corresponding JSON fields in MQ events are `taskid` / `spanid` / `parent_spanid`.

## Conditional Branch Routing

Routing rules support conditional branching on header or body fields at the data plane:

```json
{
  "tag": "info",
  "targets": [
    {
      "service": "algorithm-high.default.svc.cluster.local", "port": 8080, "weight": 100,
      "rewrite": "/processInfoHigh",
      "match": [{ "source": "header", "name": "level", "op": "eq", "value": "high" }]
    },
    {
      "service": "algorithm-urgent.default.svc.cluster.local", "port": 8080, "weight": 100,
      "rewrite": "/processInfoUrgent",
      "match": [{ "source": "body", "name": "priority", "op": "eq", "value": "urgent" }]
    },
    {
      "service": "algorithm-service.default.svc.cluster.local", "port": 8080, "weight": 100,
      "rewrite": "/processInfo"
    }
  ],
  "timeout_ms": 5000, "retries": 2, "enabled": true
}
```

- Multiple `match` entries on the same target are combined with AND; different targets are matched in configuration order, and **the first hit wins**.
- A target without `match` is the fallback branch; if there is no fallback, unmatched requests return 404.
- Supported operations: `eq`, `ne`, `contains`, `prefix`, `suffix`, `regex`, `in`, `not_in`, `exists`, `not_exists`.
- For `source: body`, the Go proxy extracts JSON top-level fields into an internal header `x-flow-body-<field>` before matching; numbers are also converted to strings. Client-supplied `x-flow-body-*` headers are discarded before extraction and forwarding.
- See `demo/configs/samples/conditional-routes.json` for a complete example.

```bash
go run ./cmd/flow-agent -routes ./demo/configs/samples/conditional-routes.json \
  -proxy 127.0.0.1:10000 -collector 127.0.0.1:18081 -sink log
```

Conditional routing is a **stateless per-request decision** — it only looks at the current request's header/body, not at flow history. Parallel branch aggregation, timers, retries and compensation are driven by the workflow engine from `catalog-k8s` and PostgreSQL history.

## Capability Selector (Dynamic Dispatch for One Tag)

`match` conditions are deterministic rules: every branch has to be enumerated in
the route table. When the best processor of a data type is **not known in
advance** — for example chosen by an LLM-like analysis — the **Registry**
declares which service interfaces can handle a tag. `catalog-k8s` is the
authority: each tag may carry a `contract`, a selector policy and a `handlers`
list that binds a capability to a registered service + REST interface.
`routes-k8s` is only the compiled, Pod-local routing table produced from it by
`/design`'s `generateRoutes()`. The `info` tag in the Kubernetes demo is the
working example: one data contract (`info.raw.v1`), three registered
capabilities that can handle the same raw data.

| capability | service | strengths | quality | latency | cost |
|---|---|---|---|---|---|
| `baseline` | `info-service` | balanced | 0.80 | 40ms | 1.0 |
| `precision` | `info-ml-service` | precision | 0.92 | 120ms | 2.5 |
| `realtime` | `info-rules-service` | realtime, low-latency, bulk | 0.72 | 15ms | 0.4 |

Registry declaration (`catalog-k8s`). `/registry` is organised as two panels:
**Tags** (each tag lists its handlers as service names) and **Services & interfaces**
(click a service to see its interfaces, each marked with the tag it can handle and
its capability). `+ Bind tag` on an interface and `Handlers` on a tag edit the
same `handlers[]` array, so the two views always agree:

```json
{
  "id": "tag-info", "name": "info", "producer": "svc-ingestion", "slot": "ingest",
  "contract": "info.raw.v1", "min_confidence": 0.55, "fallback": "weight",
  "handlers": [
    { "serviceId": "svc-info-algorithm", "interfaceId": "if-info-algorithm-processInfo",
      "capability": "baseline", "label": "Info Algorithm · Baseline",
      "strengths": ["balanced"], "quality": 0.8, "latency_ms": 40, "cost": 1.0 },
    { "serviceId": "svc-info-ml", "interfaceId": "if-info-ml-processInfo",
      "capability": "precision", "label": "Info Algorithm · ML",
      "strengths": ["precision"], "quality": 0.92, "latency_ms": 120, "cost": 2.5 },
    { "serviceId": "svc-info-rules", "interfaceId": "if-info-rules-processInfo",
      "capability": "realtime", "label": "Info Algorithm · Rules",
      "strengths": ["realtime", "low-latency", "bulk"], "quality": 0.72, "latency_ms": 15, "cost": 0.4 }
  ]
}
```

Compiled route (`routes-k8s`, consumed by each `flow-agent`):

```json
{
  "tag": "info",
  "targets": [
    { "service": "info-service.default.svc.cluster.local", "port": 8080, "weight": 100, "rewrite": "/processInfo", "capability": "baseline" },
    { "service": "info-ml-service.default.svc.cluster.local", "port": 8080, "weight": 100, "rewrite": "/processInfo", "capability": "precision" },
    { "service": "info-rules-service.default.svc.cluster.local", "port": 8080, "weight": 100, "rewrite": "/processInfo", "capability": "realtime" }
  ],
  "selector": { "contract": "info.raw.v1", "min_confidence": 0.55, "fallback": "weight",
    "capabilities": [ { "id": "baseline", "strengths": ["balanced"], "quality": 0.8, "latency_ms": 40, "cost": 1 } ] },
  "timeout_ms": 15000, "retries": 0, "enabled": true
}
```

The bounded design that keeps this safe:

- **Analysis selects intent, not an address.** The `Selector` interface only sees
  capability IDs, declared metadata and payload features (`data_profile`,
  `priority`, `flow`, `taskid`, …). The physical `service:port` stays in
  `Target`, so Service recreation, ClusterIP changes and EndpointSlice churn are
  still handled by the Kubernetes watcher, make-before-break map updates and the
  target grace window. An optional `selector_hint` (a structured capability id
  from an external analysis step, i.e. where an LLM would plug in) is validated
  against the candidate whitelist; unknown hints are ignored.
- **Adjudication before execution.** Whitelist check, `min_confidence`, target
  health and the `fallback` policy (`weight` or `first`) gate every decision.
  `shadow: true` scores and records but keeps deterministic routing — use it to
  evaluate a new policy before letting it take effect. The default
  `AnalysisSelector` is a local, deterministic, offline-capable stand-in for a
  remote model; replacing it never touches the proxy path.
- **Decision pinning.** `decisionID` is a stable hash of tag, contract, taskid,
  features and the candidate set, so retries, compensation and replay reuse the
  same choice. `x-flow-decision-id|chosen|source|confidence|reason` are written
  into the trace event and forwarded; `resolveTarget()` honours
  `x-flow-decision-chosen` so `target_service` names the processor that really
  ran. Client-supplied decision headers are stripped before selection.
- **Flowchart.** A node whose upstream tag declares multiple handlers is drawn
  as an unmistakable **SELECTOR** box in `/design`, not as an ordinary service
  box: violet border and header, a `◇` decision icon and `SELECTOR` kind badge,
  a policy banner (`contract`, handler count, `min_confidence`, `fallback`), a
  `DISPATCH · N candidates` chip, a diamond-prefixed incoming edge label and a
  coloured arrow into the node. The service name shown on that box is only the
  default/fallback handler — the sidecar chooses one handler per request.
  Dashed, read-only candidate boxes (`candidate 1/N`) fan out from it, and the
  Inspector shows the full selector policy. Candidates come from the capability
  registry, not from dragging boxes: adding a processor requires no graph edit.
  `generateRoutes()` compiles the handlers into `selector.capabilities` and the
  `capability`-tagged targets on Save and Deploy; the design page reads only
  `catalog-k8s` for planning.
- **Test Launch.** `/launch` exposes **Data profile** and **Analysis hint** for
  the info flow. `data_profile` / `selector_hint` travel in the business body,
  are visible on every hop and are echoed in the launch summary.
- **Observability.** flow-agent logs `selector tag=... chosen=... confidence=...
  decision_id=...`, and `/metrics` on the Pod-local proxy exposes
  `sigilflow_selector_decisions_total{tag,capability,source}` plus
  `sigilflow_selector_fallbacks_total{tag}`.

As with all `cgroup/connect4|6` decisions, only **new** connections are
affected: an existing keep-alive socket is not re-decided when a capability
changes. See the eBPF section above for that L4 boundary.

## Config Center (Nacos in the Cluster, Built-in Server for Local Demo)

The config center **does not participate in flow orchestration**: it only provides configuration data; business processes keep a local cache + long-polling updates, and fall back to the cache or a file when the center is unavailable. But the "config center" is not a single component in this project, so ownership must be clear:

| Component | Ownership | Description |
|---|---|---|
| `internal/configcenter.Client` + `Backend` | **Engine** | `internal/flowagent/local_agent.go` depends on it to read `routes-k8s` (tag→service mapping) and directly drives the Pod-local route table. This is core orchestration data, not a demo toy, and must not be moved out of `internal/`. |
| `flow-agent` in the 8 business Pods | Engine consumer | **All read the same key**, keeping the routing tables consistent across Pods — this is the real meaning of "shared configuration". |
| 8 demo services | demo consumers | Each reads its own key for demo policy (`merge`, `resume`, `stop_tags`, etc.), while output tags are resolved from the Registry (`catalog-k8s`). |
| `demo/cmd/configserver`, seed, `demo/k8s/configserver.yaml` | **demo / reference implementation** | A zero-dependency HTTP backend kept for local verification. Its K8s Deployment, Service and seed ConfigMap are not deployed; the cluster uses Nacos. |
| `demo/k8s/nacos.yaml` + the live Nacos instance | **demo infrastructure** | Nacos standalone with embedded Derby and a 2Gi PVC. It is the active config source for every engine and demo container. |

The boundary between delivery and configuration: **hop delivery is per-Pod** (each Pod's flow-agent routes locally), while **flowchart and routes are a single shared config source**. The config center is that shared data source, but it makes no scheduling decisions — the workflow engine owns workflow state and engine-driven steps.

In the shipped deployment, `demo/k8s/nacos.yaml` runs Nacos standalone; all engine and demo containers set `CONFIG_CENTER_BACKEND=nacos` and point `CONFIG_CENTER_URL` at `http://nacos.default.svc.cluster.local:8848/nacos`. Twelve dataIds are in use: nine demo policy keys (`listen`, `info`, `algorithm`, `fusion`, `info-assessment`, `branch`, `review`, `dispatch`, `node-modes`), `routes-k8s`, `catalog-k8s` (written by the `/design` and `/registry` pages) and the local `routes` alias. `routes-k8s` holds the compiled routing table consumed by the Pod-local agents; `catalog-k8s` is the single authority for services, interfaces, output tags and the tag handlers/capabilities that `routes-k8s` is compiled from.

**Pluggable Backends**

| Backend | How to enable | Suitable scenarios |
|---|---|---|
| Built-in HTTP | Default, or `CONFIG_CENTER_BACKEND=builtin` | Local demo, zero-dependency validation |
| Nacos (recommended for production) | `CONFIG_CENTER_BACKEND=nacos`, `CONFIG_CENTER_URL=http://<nacos>:8848/nacos` | UI, namespace/group, version history, canary releases |

Nacos-related environment variables: `NACOS_GROUP` (default `DEFAULT_GROUP`) and `NACOS_TENANT` (optional namespace). Under Nacos, `key` maps to `dataId`, e.g. `listen` or `routes-k8s`. Store content as `{"version":3,"data":{...}}` so versions remain auditable; plain business JSON is also supported and gets a content-hash version. Long-polling uses `/nacos/v1/cs/configs/listener` with the standard `Listening-Configs` field (`dataId \x02 group \x02 md5 [\x02 tenant] \x01`); the trailing `\x01` line terminator is required for Nacos to register the probe.

**Start the built-in config center (local demo)**

```bash
go run ./demo/cmd/configserver \
  -addr 127.0.0.1:18070 \
  -seed ./demo/configs/k8s/configcenter-seed.json \
  -state /tmp/configcenter-state.json
```

Built-in backend API:

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/configs` | List all keys and versions |
| `GET` | `/api/v1/configs/{key}` | Read config; supports `?version=N&wait=30s` long-polling, returns 304 when unchanged |
| `PUT` | `/api/v1/configs/{key}` | Write arbitrary JSON, version increments |
| `DELETE` | `/api/v1/configs/{key}` | Logical delete; long-polling clients are notified too |
| `GET` | `/healthz` | Health check |

```bash
curl -X PUT http://127.0.0.1:18070/api/v1/configs/info \
  -H 'content-type: application/json' -d '{"mode":"fast"}'
curl http://127.0.0.1:18070/api/v1/configs/info
```

**Service Integration**

All eight demo services support `-config-url`, `-config-key`, `-config-cache` (the address can also come from `CONFIG_CENTER_URL`):

```bash
go run ./demo/cmd/listen -addr 127.0.0.1:8081 \
  -config-url http://127.0.0.1:18070 -config-key listen \
  -config-cache /tmp/demo-config-cache
curl http://127.0.0.1:8081/config   # View the service's current config, version, and last error
```

Every service resolves its output tags from the Registry (`catalog-k8s`) and hot-reloads changes without a restart (see [Registry-Driven Output Tags](#registry-driven-output-tags)); `GET /config` shows the effective tags. `flow-agent` also supports `-config-url/-config-key/-config-cache`: routes are read from the config center first (e.g. `routes-k8s`) and fall back to the `-routes` file on failure, so the Pod-local proxy does not lose its routes when the config center fails.

## Demo Guide: Flows and Usage

### What the demo is

`demo/` is a **runnable sample**, not the engine. `cmd/` + `internal/` contain the SigilFlow
engine (five binaries); `demo/` ships its own `cmd/` (eight binaries) and `internal/demosvc`,
so engine code never imports sample implementations. The demo exists to prove three things
end to end:

1. a business flow can be orchestrated with output tags, per-Pod routing rules and the
   flowchart-controlled workflow engine described above;
2. `taskid` / `spanid` / `parent-spanid` lineage survives every hop, including a manual pause
   and a parallel fan-out;
3. a human decision can be inserted into a distributed chain through an engine-owned `wait` node.

| Path | Contents |
|---|---|
| `demo/cmd/{listen,algorithm,branch,fusion,review,dispatch,demorouter,configserver}` | Eight demo binaries |
| `demo/internal/demosvc` | Shared foundation: HTTP server, `flowclient` tag emission, Registry tag resolution, PVC-backed pending queue |
| `demo/k8s/*.yaml` | Twelve manifests: Kafka, Nacos, Postgres, eight business Deployments, flow-engine + replay gateway, joinagent, plus local / centralized reference manifests |
| `demo/configs/k8s/configcenter-seed.json` | Cold-start configuration: the `routes-k8s` table, the `catalog-k8s` Registry and demo policy keys (also contains the local `routes` alias) |
| `demo/configs/local/*.json` | Router tables for the no-K8s local run with `demorouter` |

Two binaries are deployed twice, under different Deployment names and different Nacos dataIds:
`algorithm` runs as `info-service` (key `info`, named "Info Algorithm") and as
`algorithm-service` (key `algorithm`, used by the Saga Process as Payment Service); `branch` runs
as `info-assessment-service` (key `info-assessment`) and as `branch-service` (key
`branch`, named "Distribution"). The additional `review`, `dispatch`, `demorouter` and `configserver` binaries support local
experiments and the offline local-run mode; the five seeded flows use the roles above.

### The Manual Process

The Manual Process (graph id `flow-manual`, launch marker `info`) uses five tags in one five-stage chain with an engine-owned durable `wait` node. `POST /ingest` selects the chain from the body's `flow` field (`saga` selects the Saga Process; anything else selects the Manual Process) and writes the normalized marker into the JSON body. Every hop preserves it, so each service picks its output tag from its own Nacos policy and **no body match conditions are needed** in `routes-k8s`.

```text
Manual: Ingestion -info-> Info Algorithm -infoInfo-> Fusion (Suggest)
              -fusion-suggestion-> Workflow Engine · Wait for Manual Decision -decision-> Fusion (Fused)
              -fusion-info-> Info Assessment (Online)   [x-fanout: assessment]
              -fusion-info-> Distribution (END)         [x-fanout: distribution]
        External actor: Info Assessment (30185) creates/confirms the to-do via wait /complete
```

| Stage | Tag | Caller → endpoint | Payload / behaviour |
|---|---|---|---|
| 0 | — | client → `listen-service /ingest` | generates `taskid` (`YYYYMMDD-HHMMSS-<hex>`) and the root `spanid` |
| 1 | `info` | listen → `/processInfo` | algorithm marks the raw data |
| 2 | `infoInfo` | algorithm → fusion `/processInfo` | publishes `candidateInfo`: three scored candidates `S1` (0.92), `S2` (0.74), `S3` (0.61) |
| 3 | `fusion-suggestion` | fusion → `flow-engine /api/v1/waits/request` | **engine persists a durable wait** (`wait:<taskid>:node-info-assessment-wait`); Fusion then POSTs `/assessments` to `info-assessment-service` (30185) with the wait id, deadline and full body |
| 4 | `decision` | engine → fusion `/fuseDecision` | emitted as a continuation activity **only after `30185 /confirm` calls wait `/complete`** with the merged decision body |
| 5 | `fusion-info` ×2 | fusion → assessment `/publishInfo` + branch `/distributeInfo` | two concurrent calls, one tag, split by `x-fanout: assessment\|distribution`; terminal, emits nothing |

Stage 5 fires twice, so a completed task shows **five stages / six calls**; progress is counted
in stages, never `6/5`. The two calls carry distinct span ids under the same parent and a
`fanout_target` body field so Task Tracking can name each downstream service. `/publishInfo`
publishes `fusionInfo` and `/distributeInfo` dispatches it; the 2xx responses on the terminal tag
complete the flow.

The live `routes-k8s` for those tags:

| Tag | Target service | Rewritten path |
|---|---|---|
| `info` | `info-service` | `/processInfo` |
| `infoInfo` | `fusion-service` | `/processInfo` |
| `fusion-suggestion` | `flow-engine` | `/api/v1/waits/request` |
| `decision` | `fusion-service` | `/fuseDecision` |
| `fusion-info` (2 targets) | `info-assessment-service` / `branch-service` | `/publishInfo` (`x-fanout: assessment`) / `/distributeInfo` (`x-fanout: distribution`) |

### How to run it (Kubernetes)

The normal way to use the demo is the K8s deployment; the no-K8s local variant is documented
under "One-Command Local Run (No Kafka)" below.

```bash
# Or let the wrapper do everything below (and seed an empty Nacos): ./scripts/quickstart.sh

# 1. Build the versioned image (IfNotPresent: bump the tag after every code change)
docker build -t sigilflow:1.4.8 .

# 2. Infrastructure, then business workloads, then the UI
kubectl apply -f demo/k8s/kafka.yaml                     # Kafka (namespace kafka)
kubectl apply -f demo/k8s/nacos.yaml                    # Nacos standalone + PVC
kubectl apply -f demo/k8s/postgres.yaml                 # PostgreSQL flow_calls + PVC
kubectl apply -f demo/k8s/demo-services.yaml            # 6 three-container Pods
kubectl apply -f demo/k8s/info.yaml  # info + assessment + PVC
kubectl apply -f demo/k8s/flow-engine.yaml                  # flow-engine UI + replay gateway

# 3. Wait for readiness
kubectl rollout status statefulset/kafka -n kafka
for d in nacos postgres listen-service algorithm-service review-service fusion-service \
         dispatch-service branch-service \
         info-service info-assessment-service flow-engine; do
  kubectl rollout status deployment/$d
done
```

`configserver.yaml`, `controlplane.yaml`, `flow-bpf.yaml`, `pod-local.yaml` and
`sample-upstream.yaml` are reference manifests and are **not** part of the default deployment.
Nacos needs the twelve dataIds described in "Config Center": `routes-k8s`, `catalog-k8s` (written
by the `/design` and `/registry` pages), and the demo policy keys
(`listen`, `info`, `algorithm`, `fusion`, `info-assessment`, `branch`, `review`,
`dispatch`, `node-modes`, plus the local `routes` alias). `demo/configs/k8s/configcenter-seed.json`
is the cold-start source; it is embedded into flow-engine, which publishes every missing key into
Nacos on startup and never overwrites an existing key (disable with `-seed-configs=false`). You can
still edit them afterwards through the flow-engine's `PUT /api/v1/configs/{key}` proxy, the
`/config` / `/registry` pages, or the Nacos console at `http://localhost:30848/nacos/`.

Fixed NodePorts (no `port-forward` needed on Docker Desktop):

| URL | What |
|---|---|
| `http://localhost:30190/` | Task Tracking; `/design`, `/registry`, `/config`, `/resume`, `/launch` |
| `http://localhost:30081/ingest` | Flow entry |
| `http://localhost:30185/` | **Info Assessment confirmation page** (active flows) |
| `http://localhost:30848/nacos/` | Nacos console (no credentials; auth is disabled in the demo) |

The Task Tracking task list shows 5 tasks per page with continuous row numbers across pages and no
inner scrollbar; the narrower left column (40%) lets 5 rows share its full height, while each row is capped
at 112px so 1–4 tasks never stretch into tall cards (the unused space simply stays at the bottom). The wider
right column owns the single scrollbar for the flow diagram and Call Details. The pager reaches every
stored task, and filtering/searching applies to the full history before pagination.
The page loads that history via
`GET /api/v1/flows?limit=all&compact=1` (plain numeric `limit` still caps API responses). `compact=1`
omits the per-event log and HTTP payloads from the list response while keeping step tags, statuses and
stats, so 1000+ task histories refresh quickly; selecting a task still fetches its full trace from
`GET /api/v1/flows/{taskid}`. Live SSE bursts are debounced and throttled to one refresh per 5 seconds
with an in-flight guard, and a failed refresh keeps the last known task list.

Neither operator page requires a login. Nacos 2.5.1 has no server-side language switch: click
`En` in the console (or set `localStorage["docsite_language"]="en-US"` and reload) for English.

### How to use it, step by step

```bash
# 1. Start an info flow (omit "flow" for info, or set it explicitly)
curl -X POST http://localhost:30081/ingest -H 'Content-Type: application/json' \
  -d '{"order_id":"EL-1"}'
# => 200 {"service":"Listener","received":{"taskid":"20261208-..."},"emitted":{"tag":"info",...}}

# Start a Saga Process task
curl -X POST http://localhost:30081/ingest -H 'Content-Type: application/json' \
  -d '{"flow":"saga","order_id":"ORD-1"}'

# 2. Watch it stop at the manual gate
curl -s http://localhost:30185/assessments | python3 -m json.tool    # pending items
curl -s http://localhost:30190/api/v1/stats | python3 -m json.tool    # running count
```

Open `http://localhost:30185/`, pick a candidate (`S1` / `S2` / `S3`) and click **Confirm**.
Until you do, the flow stays at stage 3 — that is by design, not a hang. The flow-engine is started
with `-await-tags=fusion-suggestion`, so a waiting task is never marked stale.

```bash
# The same action without a browser. Use the taskid returned by /ingest or listed by
# GET /assessments; candidate_id is optional (omit it to pick the highest score).
curl -X POST http://localhost:30185/confirm -H 'Content-Type: application/json' \
  -d '{"taskid":"<taskid>","candidate_id":"S1"}'
# => status: confirmed, emitted.tag = decision, emitted.parent_spanid = buffered span

# 3. Verify completion and the span chain
curl -s http://localhost:30190/api/v1/stats | python3 -m json.tool
curl -s http://localhost:30190/api/v1/flows/<taskid> | python3 -m json.tool
```

On the Task Tracking page the task now shows `completed / 100%`, five stages and six calls;
each step's `parent-spanid` equals the previous step's `spanid`. Pending decisions survive
Pod replacement because they are persisted to the `assessment-data` PVC at
`/var/lib/assessment/tasks.json`.

### Other things to try

| Goal | How |
|---|---|
| Re-run any diagram line | Click `↻ RUN` on a diagram line (replays that call and everything downstream, without re-running the node above it; terminal nodes have no outgoing line, so use `↻ Re-run here` on their Call Details call), or `POST /api/v1/flows/{taskid}/replay` with `{"spanid":"..."}` / `{"entry":true}`; the taskid is kept and only the latest run is retained |
| Change which tag a service emits | `/registry` page (edit the tag's `producer` / `slot` / `flow`); hot-reloaded, no rebuild |
| Change tag → service routing | `/config` page or `PUT /api/v1/configs/routes-k8s`; every flow-agent hot-updates its routes within seconds |
| Inspect the durable work log | `/resume` page, `GET /api/v1/pg/rows`, `GET /api/v1/pg/stats` |
| Load test | `go run ./cmd/loadgen -target http://127.0.0.1:30081/ingest -qps 30 -duration 10s`; **first set `-auto-assess=true` on `info-assessment-service`**, otherwise every task waits at the gate |
| Run without K8s | "One-Command Local Run (No Kafka)" below (uses `demorouter`, a local route stand-in) |

### Common surprises

| Symptom | Explanation |
|---|---|
| Task stays `running` at `fusion-suggestion` | The manual confirmation gate is working as intended. Confirm on `30185`. |
| Task shows a `stale` badge | Display-only flag for `running` tasks older than `-stale-after=10m`; it does not delete or change the task, and `-await-tags` exempts `fusion-suggestion` plus `timer-request`. Manual/Batch/Resilience flows mirror the workflow execution's terminal status (`workflow_status`), so a retried-but-recovered run reads `completed` (the 503 attempts stay visible in Call Details) and a timed-out manual wait reads `failed` instead of lingering as `stale`. While an execution is still `running`, intermediate retry attempts (for example a resilience item returning 503 before its next attempt) keep the task `running`/`awaiting` rather than flickering to `failed`; only a terminal engine outcome or an error outside any active workflow marks it failed. |
| Tasks disappear after a restart | The flow-engine read model is rebuilt from Kafka and its state file is `emptyDir`; PostgreSQL `flow_calls` is the authoritative record. |
| `Re-run failed: ... context deadline exceeded` | The replay HTTP client has a 30s timeout; a transient network/control-plane stall after heavy load. Retry; check `/api/v1/replay/config` and the `flow-replay-gateway` endpoints. |
| A 2xx from `/ingest` but the task is not completed | The entry returns as soon as its downstream hop responds; always cross-check `/api/v1/stats`. |

## Demo Business Services (Six Independent Services)

Each role is an independent binary, independent process, and independent Dockerfile build target. The six services share the HTTP/logging/tag-emission infrastructure in `demo/internal/demosvc`, but each has its own constructor (`NewListen`, `NewAlgorithm`, `NewReview`, `NewFusion`, `NewDispatch`, `NewBranch`) and startup command. Each service only simulates business logic + emits the next tag; headers are maintained uniformly by `flowclient`: **the `spanid` brought in by an upstream call to this service becomes the `parent-spanid` of this service's output**.

| Service | Startup command | Business endpoints | Emitted tag | Next service |
|---|---|---|---|---|
| Listener/intake | `go run ./demo/cmd/listen` | `POST /ingest` | `info` / saga tags | Info `/processInfo`, Saga Process `/saga/branch` |
| Info Algorithm | `go run ./demo/cmd/algorithm` (`-name=Info Algorithm`) | `POST /processInfo` | `infoInfo` | Fusion `/processInfo` |
| Fusion | `go run ./demo/cmd/fusion` | `POST /processInfo`, `POST /fuseDecision` | `fusion-suggestion`, then `fusion-info` twice (parallel) | Info Assessment `/assessSuggestion`, then `/publishInfo` + Distribution `/distributeInfo` |
| Info Assessment | `go run ./demo/cmd/branch` (`-name=Info Assessment`) | `POST /assessSuggestion`, `GET /assessments`, `POST /confirm`, `POST /publishInfo` | `decision` (only after `/confirm`; `/publishInfo` emits nothing) | Fusion `/fuseDecision`; terminal `/publishInfo` emits nothing |
| Distribution | `go run ./demo/cmd/branch` (`-name=Distribution`) | `POST /distributeInfo` | none (terminal) | — |

Output tags are data, not code: each service reads them from the Registry (`catalog-k8s`), keyed by producer service, emission slot and optional flow. See [Registry-Driven Output Tags](#registry-driven-output-tags). `GET /config` shows the effective tags. `flow-agent` also supports `-config-url/-config-key/-config-cache`: routes are read from the config center first (e.g. `routes-k8s`) and fall back to the `-routes` file on failure, so the Pod-local proxy does not lose its routes when the config center fails.

> `NewReview` and `NewDispatch` are additional sample roles. fan-in is implemented by the algorithm service merge decider described in [docs/flow-merge-design.md](docs/flow-merge-design.md).

### Manual Assessment Confirmation Gate

`POST /assessSuggestion` persists the incoming `taskid`, `spanid`, `parent-spanid` and full `candidateInfo` body, then returns HTTP 200 `{"status":"pending"}`. **No `decision` tag is emitted**, so the flow remains at step 3 until an operator acts. The flow-engine is configured with `-await-tags=fusion-suggestion`, so waiting flows are not marked stale after 10 minutes.

Open the operator page:

```text
http://localhost:30185/
```

It lists pending decisions, shows the three scored candidates with radio buttons, and calls:

```text
POST /confirm {"taskid":"...","candidate_id":"S2"}
```

On confirm the service reuses the buffered context: `taskid` stays constant, a new `spanid` is generated for `*-decision`, and `parent-spanid` is the span saved at `/assessSuggestion`. `GET /assessments` exposes the same pending list as JSON. Pending decisions are persisted to a `hostpath` PVC at `/var/lib/assessment/tasks.json`, so they survive container/Pod replacement.

For automated E2E and load tests, add `-auto-assess=true` to the Info Assessment Deployment args. `auto-assess=true` enables automatic highest-score selection for load tests; the default is manual.

## Management Pages (Business Tracing Service)

The business tracing service hosts both the UI read model and the central workflow engine. It aggregates events across Pods, records them into the authoritative `workflow_history`, and drives engine-owned steps (retry, timer, Saga compensation) from the flowchart. The top navigation has four primary entries — **Task Tracking**, **Visual Orchestration**, **Registry** and **Test Launch** — plus an **Advanced** dropdown for Flow Configuration and Resume Control:

| Page | Path | Nav | Purpose |
|---|---|---|---|
| Task tracing | `/` | Primary | Shows the same service-only top-down flow as `/design`, with completed nodes green and failed nodes red, plus span / HTTP status / latency / payload for each hop |
| Visual orchestration | `/design` | Primary | A service-only canvas: connect services serially or in parallel, click a connection to choose the output tag and target REST interface, then deploy the generated routing table |
| Registry | `/registry` | Primary | Maintain the design-time catalog used by the canvas: services, REST interfaces offered by each service, output tags and node modes |
| Test launch | `/launch` | Primary | Starts a batch of tasks with a flow, task count, priority, merge count and optional stop node |
| Flow config | `/config` | Advanced | Advanced form/JSON editor for the `tag → downstream service` mapping; after saving, each Pod's flow-agent hot-updates its routes |
| Resume control | `/resume` | Advanced | Prints the PostgreSQL `flow_calls` table (Total / Pending / Failed / Claimed / Completed / Cancelled, full headers, body, task/span ids) and toggles each service's Nacos replay policy |

All pages load one embedded stylesheet (`internal/engine/ui/common.css`, served at `/common.css`) and one shared dropdown script (`internal/engine/ui/common.js`, served at `/common.js`). The stylesheet pins the top bar at a fixed 64 px with `position: sticky`, gives the brand block and each primary nav link a fixed width, disables `flex-wrap`, and sets `scrollbar-gutter: stable` so a page growing a scrollbar cannot shift the centred layout. The nav markup is identical on every page; page-level stylesheets must not redefine `.topbar`, `.logo`, `.brand`, `.nav`, `.nav a` or `.top-actions`.

A service box carries no output tag: it does not decide which tag it will produce. The tag lives only on an outgoing connection, where the scheduler maps it to a downstream REST call. Selecting a service shows only its identity and connection count; selecting a line shows its tag, target interface, weight, conditions and enabled state.

Task Tracking reads the same `_flows` graphs from `catalog-k8s` and renders the same service-only, top-down diagram for the task's flow (selected from the `flow` field in the request body, with `info` / `infoInfo` tags as fallback). Each flow has a configurable name in `/design` (`+ Flow` prompts for a name, `Rename` edits the current one), and that name is shown as the task's **Flow Type** in the task list and detail header. A node turns green when its outgoing tag call succeeds and red when that call fails; calling nodes are blue and untouched nodes are grey. The detailed call timeline and payload viewer remain below the diagram.

The visual page keeps an additional Nacos dataId `catalog-k8s` containing `{tags:[...],services:[...],graphVersion:3,_flows:[{id,name,graph:{nodes,edges}}],_graph:{nodes,edges}}`, where `_flows` holds one independent top-to-bottom canvas per flow and `_graph` holds the active flow. Use the flow selector in the canvas toolbar to switch flows, `+ Flow` to add one, and `Save and Deploy` generates one merged `routes-k8s` table from every flow. The registry contains the Manual Process tags and services: **Manual Process** uses `info → infoInfo → fusion-suggestion → decision → fusion-info`. Its canvas has seven boxes: `Ingestion → Algorithm → Fusion (Suggest) → Workflow Engine · Wait for Manual Decision → Fusion (Fused)`, then `Info Assessment (Online)` and `Distribution (END)` side by side. The first Fusion pass publishes `candidateInfo` (three scored candidates, `stage=candidateInfo`) in the request body and routes `fusion-suggestion` to `/api/v1/waits/request`; Fusion creates the to-do on the external Info Assessment console (`30185`), which calls the engine's wait `/complete` and causes the engine to emit `decision` (`stage=decision`); the second Fusion pass emits `fusionInfo` (`stage=fusionInfo`) twice in parallel on the same terminal tag: one call reaches Info Assessment's `/publishInfo` endpoint, the other reaches Distribution's `/distributeInfo`. Those two connections carry `x-fanout: assessment` / `x-fanout: distribution` header conditions, which become two conditional targets in `routes-k8s`; each call also carries a `fanout_target` body field so Call Details can name the exact downstream service. Every tag belongs to exactly one chain, so no body `flow` match conditions are needed. The only match conditions are the two `x-fanout` header conditions on the parallel terminal connections. The `Distribution` node carries `end:true` and renders an **END** badge; both `/publishInfo` and `/distributeInfo` return 200 without emitting another tag, so the flow-engine marks the flow completed once the terminal tag's calls succeed. Example: `curl -X POST http://127.0.0.1:30081/ingest -H 'Content-Type: application/json' -d '{"order_id":"ORD-1"}'`. Info Algorithm and Info Assessment are independent Deployments/Services (`info-service`, `info-assessment-service` in `demo/k8s/info.yaml`, with their own `info` / `info-assessment` config dataIds); Distribution uses the `branch-service` interface (the `algorithm-service` Pod is kept as the Saga Process Payment Service). There is no synthetic ingress node: the first box is the registered `Ingestion` service (backed by `listen-service.default.svc.cluster.local:8080` in the demo), followed by `info-service`, `fusion-service`, `info-assessment-service` and `branch-service`. Every node is a service box; boxes are laid out top-to-bottom, with the output port at the bottom and the input port at the top of each box. Every directed connection is one local-agent call. On a connection, the **upstream output tag** comes from the tag list and the **downstream REST interface** comes from the target service's interface list — the agent rewrites that tag to the selected downstream API. Multiple connections from one box create serial or parallel branches; connections sharing one output tag become multiple targets in `routes-k8s`. The target address/port come from the registered service and the path from the registered interface. Optional per-connection match conditions become flow-agent route conditions. The canvas supports pan, zoom, node dragging, port-to-port connections, import/export, auto-layout and a local draft.

**Layout is persisted data, not a rendering choice.** Each node's `x` / `y` in `catalog-k8s._flows[].graph.nodes` is authoritative: `/design` loads those coordinates verbatim and writes them back on `Save and Deploy`, and Task Tracking draws the same `_flows` graph. When editing a flow, change nodes/edges/config **in place** and keep existing coordinates; insert a new serial node at `y = previous.y + 160` with the same `x`, and a parallel sibling at `x + 288` with the same `y`. Do not regenerate `_flows` from `routes-k8s` or run `Auto Layout` unless a full re-layout is intended — `Auto Layout` computes a deterministic top-down layout (`x = 80 + i*300`, `y = 70 + d*160`, stable sibling order). `Save and Deploy` checks both `catalog-k8s` and `routes-k8s` versions before writing and refuses to overwrite a registry that changed externally (prompting a Reload), so a stale browser tab cannot clobber a published layout. `TestSeedFlowLayoutsAreStable` enforces `graphVersion >= 3`, complete coordinates, and the top-down Manual Process chain. **Never re-publish the seed catalog over a live Nacos `catalog-k8s`**: `demo/configs/k8s/configcenter-seed.json` mirrors the layout last saved from `/design`, and a rollout must only update `routes-k8s` (or merge missing fields into `catalog-k8s`) without replacing existing `_flows` node coordinates.

All pages use flow-engine's same-origin `/api/v1/configs` API, so the browser only accesses a single flow-engine port — no CORS and no new service. With `CONFIG_CENTER_BACKEND=nacos`, `internal/configcenter.NacosAPI` translates those REST calls to the Nacos Open API; with the default `builtin` backend, flow-engine reverse-proxies to `configserver`. Use `-config-center-url` to specify the backend; when it is not set, the page shows "Offline · local draft" and works from seeded/local data without deployment.

```bash
# Local: management pages + demo flow data, connected to the local config center
go run ./demo/cmd/configserver -addr 127.0.0.1:18070 \
  -seed ./demo/configs/k8s/configcenter-seed.json &
go run ./cmd/flow-engine -demo -http 127.0.0.1:18090 \
  -config-center-url http://127.0.0.1:18070
# Open http://127.0.0.1:18090 in a browser and switch to "Visual Orchestration" or "Flow Config" (under Advanced) in the top navigation
```

The tracking and advanced config pages also support **offline preview**: open `internal/engine/ui/index.html` / `config.html` directly in a browser, or visit `?demo=1`, and built-in sample data is shown automatically (with the save button disabled). The visual page is served from `/design` (or `/design.html`) and falls back to a local draft when the config center is unavailable. The server exposes `/`, `/config`, `/design`, `/registry`, `/resume`, `/launch` and their `.html` aliases.

Connect to a real MQ:

```bash
go run ./cmd/flow-engine \
  -http 0.0.0.0:18090 \
  -brokers kafka-0:9092,kafka-1:9092 \
  -topic flow-trace-events \
  -group flow-engine \
  -pipeline info,infoInfo,fusion-suggestion,decision,fusion-info;reserve-stock,charge-payment,redeem-coupon,confirm-order \
  -state /var/lib/flow-engine/state.json
```

### Test Launch Page `/launch`

The `/launch` page starts one batch of tasks without asking for a group label. Pick **Manual Process**, **Saga Process**, **Timer Process**, **Batch Process** or **Resilience Process**, enter a task count (1–100), a priority (1–10, low number first), and optionally choose a stop node (Manual Process only). Merging (`0` = none; `2`–task count = randomly pick that many; `1` is rejected because a merge needs at least two tasks) is available **only for Manual Process**; the other flows always run independently and reject `merge_count > 0`. For **Timer Process** set the fire delay (`timer_delay_ms`, 50–600000) and optionally a cancel delay (`timer_cancel_ms`, 0 = never cancel); `0 < timer_cancel_ms < timer_delay_ms` exercises the Timer Cancelled branch.

The sample flows exercise the engine's node types and reliability policies from the same page:

- **Manual Process** (`info`, graph `flow-manual`): Fusion emits `fusion-suggestion` to the engine's `/api/v1/waits/request`, so the engine persists a `kind=wait` activity (`wait:<taskid>:node-info-assessment-wait`) instead of calling a business service, and Fusion then synchronously creates a manual to-do at `http://localhost:30185/`. Set *Auto-confirm after* (`auto_confirm` is page-only; default 1500 ms, `0` = manual) and the page polls `GET /api/v1/workflows/{id}/activities`, finds the pending wait id and calls `30185 /confirm` (or directly `POST /api/v1/workflows/{id}/activities/{waitId}/complete`) with `{"candidate_id":"S1"}`. *Wait timeout* sends `wait_timeout_ms` (0 uses the flowchart node's 120000 ms, otherwise 50–600000) and overrides the wait deadline for that run; make it smaller than the auto-confirm delay to exercise `WaitTimedOut` and a failed task, with the `30185` to-do reconciled to `expired`.
- **Batch Process** (`batch`): *Items to fan out* (`batch_size`, 1–20, default 3) generates `items: [{sku, qty, item_ref}]`; the listener emits `fanout-request` and the flowchart `foreach` node expands the array into N durable `fanout:<taskid>:<node>:<index>` activities.
- **Resilience Process** (`resilience`): *Failure scenario* (`retry_mode`, `recover` default or `reject`) sends items into the same `fanout-request` path, but the `resilience-item` edge is configured with `timeoutMs: 1500` and `retry {maxAttempts:4, backoffMs:200, maxBackoffMs:1000, nonRetryableStatus:[409]}`. In `recover`, one item succeeds immediately, one returns 503 twice then succeeds (retry with backoff), and one sleeps 2500 ms once so the first attempt exceeds the timeout — the engine writes `ActivityTaskTimedOut` with `in_doubt:true`, retries with the same per-activity `Idempotency-Key`, and the `/resilience/flaky` demo handler answers the retry with `deduplicated:true`. In `reject`, an item returns 409, which the edge policy classifies as non-retryable, so `ActivityTaskFailed` is written immediately and the execution fails. The listener's `/resilience/flaky` handler accepts `fail_times`, `fail_status`, `slow_ms`, `slow_times` and answers JSON with `attempt`, `idempotency_key` and `deduplicated`.

*Periodic schedule* creates a durable `POST /api/v1/schedules` row for the selected flow (interval `every_ms` ≥ 1000 or a 5-field cron expression, exactly one); the same flow fields are forwarded as `input`, and the backend fills missing sample markers/items so a scheduled Manual/Batch/Resilience run behaves like a manual launch. The list shows `runs`, `next_run_at`, `last_workflow_id` and `last_error` with Pause/Resume/Delete actions.

The page calls the same-origin API:

```bash
curl -X POST http://127.0.0.1:30190/api/v1/demo/launch \
  -H 'Content-Type: application/json' \
  -d '{"flow":"info","count":3,"merge_count":2}'
```

The response contains `batch`, `flow`, `priority`, the created `taskids`, the selected merge task ids and any `failures`. Each task id links to `?task=<id>`. The page itself uses `POST /api/v1/demo/launch/stream`, which emits one NDJSON `progress` event per completed ingest (with `done`, `total`, `taskid` and `batch`) followed by a `done` event carrying the same summary; task id chips appear as soon as each task starts, and the button shows `Launching N… (x/N)` instead of waiting silently for the whole batch. `Clear all data` (`POST /api/v1/demo/clear`) also calls `POST /clear-assessments` on Info Assessment so stale buffered decisions on its PVC cannot later resume a cleared task with only its downstream calls, which would render upstream diagram nodes as unexecuted. For targeted cleanup, `POST /api/v1/demo/delete-tasks` with `{"confirm":true,"taskids":[...]}` (1–500 ids) purges only those tasks from PostgreSQL (`flow_calls`, merges, activities, workflow history/executions, timers and fan-out rows) and from the tracker read model and snapshot, leaving unrelated tasks untouched. While a task is parked on an engine-owned durable step, Task Tracking shows an amber `awaiting` badge, the **Awaiting** chip and the `⏳ Awaiting` header counter instead of `running`; once the wait times out or fails, the engine outcome flips it to `failed`. The API generates an internal batch key for merge eligibility and proxies to the listener using `SIGILFLOW_LISTEN_URL` (default `http://listen-service.default.svc.cluster.local:8080/ingest`). With `merge_count = 0`, every task carries `merge_solo = true` and skips the coalescer entirely, so no merging happens; with `merge_count = K`, only K randomly selected tasks are eligible (they may merge into one survivor and its absorbed members) and the rest run independently. Setting `merge_count` equal to the task count makes all tasks eligible. The internal key is not a flow-engine group and is not displayed in any page.

**Saga Process (workflow-driven compensation)**: selecting `Saga Process` (`flow: "saga"`) turns the listener into the **Order Service**, which creates one order (`order_id`, `sku`, `qty`, `amount_cny`, `coupon_id`, `payment_method`) and starts the transaction by emitting three tag routes in parallel through the pod-local proxy: `reserve-stock` → Inventory Service (`info-service`), `charge-payment` → Payment Service (`algorithm-service`), `redeem-coupon` → Coupon Service (`branch-service`). The Order Service returns `transaction_started` and makes **no commit or compensation decision** (see `demo/internal/demosvc/saga.go`). The workflow layer (`internal/engine/saga_coordinator.go`, running in `flow-engine`) watches the traced responses for those three steps; when all have responded it automatically emits `confirm-order` if every branch returned 2xx, or `trigger-compensation` on partial success. That tag routes to the Workflow Engine's `POST /api/v1/saga/compensate`, which persists one durable compensation row and emits undo tags in reverse order for the succeeded branches (with backoff retries) — `restore-coupon` → `refund-payment` → `release-stock` — and finishes with `compensate-order`. The `Saga Process` diagram reflects the actual tag emitters: the Order Service node only connects to the three forward branches (reserve stock / charge payment / redeem coupon), while the `Workflow Engine · Saga Decision` node emits `confirm-order` to `Order Confirmed` and `trigger-compensation` to the `Workflow Engine · Compensation` node (the flow-engine's `/api/v1/saga/compensate` endpoint), which in turn emits the reverse undo tags (release stock / refund payment / restore coupon) and `compensate-order` to `Order Cancelled`. Nothing calls from the Order Service to the coordinator: the engine derives the decision from its own workflow history. The diagram uses three ranks — the three forward branches and `Order Confirmed` on top, the Order Service, `Workflow Engine · Saga Decision` and `Workflow Engine · Compensation` in the middle, and reverse compensation plus `Order Cancelled` on the bottom — so every edge stays in the gap between adjacent ranks and no lines cross node boxes. The page's **Simulate failure** selector sets `saga_fail_branch` (`stock`, `payment` or `coupon`), injecting a realistic business error (`insufficient_stock`, `payment_declined`, `coupon_expired`) without recording that step's side effect. Branch handlers (`POST /saga/branch`, `POST /saga/undo`) are idempotent on `(taskid, branch)`, so duplicate compensation is a no-op. All forward, decision and compensation hops go through the pod-local proxy and appear on the `Saga Process` catalog diagram in Task Tracking; a compensated task ends in status `compensated` (with the injected failure still visible in Call Details). The central `flow-engine` records the decision in workflow history and drives compensation from there; business services import no SDK and make no commit/rollback decision.

**Timer Process (workflow-owned delayed delivery and cancellation)**: selecting `Timer Process` (`flow: "timer"`) makes the Listener emit `timer-request` through its local flow-agent proxy. The `routes-k8s` entry for `timer-request` points at `flow-engine` `POST /api/v1/timers/request`, so the engine persists one row in the unified PostgreSQL `activity_tasks` queue (kind `timer`, with `taskid`, span lineage, request body/headers, `due_at`, resume tag) and returns immediately. The single `flow-engine` scan loop claims due activities with `FOR UPDATE SKIP LOCKED` (safe for multiple flow-engine replicas, stale claims recovered on restart) and emits `timer-fired` — or `timer-cancelled` when cancelled before firing — through the replay gateway's flow-agent proxy, with the original `taskid`/`spanid` lineage. There is no separate `timer_tasks` table and no standalone timer scanner; the timer queue API is a projection over `activity_tasks`. `timer-fired` routes to Order Service `POST /timer/due`, whose 2xx response completes the flow; `-await-tags=fusion-suggestion,timer-request` prevents a waiting task from being marked stale and `-complete-tags=timer-cancelled` completes cancelled timers. Manual cancellation is available at `POST /api/v1/timers/cancel`; `GET /api/v1/timers` lists the durable timer projection. No standalone timer Deployment exists.

> Registry vs runtime: the Visual Orchestration / Registry pages edit design metadata in Nacos `catalog-k8s`; actual Local Agent forwarding comes from `routes-k8s`. A flow only runs if its tag exists in `routes-k8s`, but the canvas also needs each service in `catalog-k8s` to carry a REST interface. The Manual Process uses `info-service:/processInfo` and emits `infoInfo`, which routes to Fusion `/processInfo`; `fusion-suggestion` routes to `flow-engine:/api/v1/waits/request`.

### Task Tracing Page `/`

- Top stats: total tasks / running / completed / failed / merged
- Left task list: search by taskid, tag or flow type; sort by **Priority (high first)**; **status / flow type filters** (the `Merger` chip is a cross-status view of all survivors), progress bar, start time and last update time. The list is **sorted by `started_at`, newest first** with a `Newest first / Oldest first` toggle; a **start-time filter** offers `Last 15 min`, `Last 1 hour`, `Today`, `Last 24 hours`, `Last 7 days` and a custom `datetime-local` from/to range. Tasks without a start time are excluded while a time filter is active.
- **Find stuck tasks by node**: the `Any node` picker is populated from the catalog graphs and grouped by flow (`Manual Process`, `Saga Process`, `Timer Process`). A task matches only the node that **received** its `current` / latest step tag — picking `Info Algorithm` shows tasks waiting at `infoInfo`, and `Fusion (Suggest)` shows tasks at `fusion-suggestion`. The upstream emitter is not counted. A task with no emitted call yet is placed at the entry node. Tasks restored from PostgreSQL with no Kafka steps use their merge-inferred current tag. Combine it with `Running only`, `Stalled > 5/15/30 min` or the explicit `0% / 1-49% / 50-99% / 100%` progress buckets; stalled rows also get a `stalled Nm` badge. Each task row shows its flow type and start time; the detail panel shows both as well.
- Right detail: the same top-down service diagram as `/design`, with completed nodes green, failed nodes red, calling nodes blue and pending nodes grey. Connections have a wide vertical gap and carry a two-line label (`tag → METHOD /path` plus the target service name); Call Details is ordered by the orchestration chain and each entry shows the tag, the downstream service, its REST interface and address, plus span/HTTP status/latency/Pod, request and response payloads, and raw events
- Each demo hop adds a compact simulated JSON body (`service`, `output_tag`, `mock.case_no`, `mock.amount`, `mock.currency`, `mock.items`, `mock.region`) to the `/output/{tag}` request; Task Tracking pretty-prints it under **View Payload** (expanded by default) and in raw events
- Real-time push via SSE (`/api/v1/stream`) with automatic reconnect; manual refresh or pause is also available
- **Manual re-run on any diagram line**: click `↻ RUN` on a line (the call from one node to the next), or `↻ Re-run here` on any Call Details step. The line maps to the recorded `/output/{tag}` call that travelled on it, and the flow-engine re-issues that call through the `/output/{tag}` proxy with the original request body, so the downstream node and the whole remaining chain execute and are traced again — **the node above the line is not re-executed**. Nodes have no RUN control; clicking a node opens its service page. The last two nodes (Info Assessment Online and Distribution) are terminal and have no outgoing line, so they show no RUN; replay their branch with `↻ Re-run here` on the recorded call. The line entering a MANUAL node waiting for human input has no RUN (its inbound and outbound calls are also blocked from replay) until the pending assessment is confirmed on the operator page. Once confirmed, **only** the `decision` line's `↻ RUN` replays the confirmed `decision` call straight to Fusion (`/fuseDecision`) — executing the following steps without asking for confirmation again (that line carries `replay_skip_manual`). Any re-run **entering** the MANUAL node (e.g. its `fusion-suggestion` line, or an earlier line / full-flow re-run) does not carry that marker, so the flow stops at the manual node and buffers a fresh pending assessment for human confirmation. The `Manual Re-run` bar shows the downstream HTTP result; the task ID is always kept. Re-run tasks are badged `Re-run of <taskid> from <tag>`.

The same page filters are available on the API: `GET /api/v1/flows?type=info&status=completed&limit=200`. `type` accepts `info` / `saga`; `status` is an exact match. The response also carries a `flow_type` field.

### Manual Re-run From Any Node

The flow-engine's read model only observes Kafka; it does **not** fabricate trace events for a re-run. Instead, `POST /api/v1/flows/{taskid}/replay` replays one recorded business call through the `/output/{tag}` proxy, which emits real trace events. Steps after the chosen node then execute normally.

```bash
# Replay from a specific recorded call (spanid comes from Call Details / raw events)
curl -X POST http://127.0.0.1:30190/api/v1/flows/20261206-141457-ddfb760c/replay \
  -H 'Content-Type: application/json' \
  -d '{"spanid":"d234d545ffc8fe80f5fc9eb23c31f606"}'

# Replay from the Ingestion node (whole flow, through /ingest)
curl -X POST http://127.0.0.1:30190/api/v1/flows/<taskid>/replay \
  -H 'Content-Type: application/json' -d '{"entry":true}'
```

The response contains `taskid`, `from`, `tag`, `spanid`, `mode`, `run_id`, `downstream_status` and the downstream body. The replay merges `replay_of` / `replay_from` / `replay_mode` / `replay_run` into the business body; every hop merges the upstream JSON object, so the markers reach the flow-engine and the re-run is labeled automatically. The taskid **never changes**: `mode` is always `same`. The first event carrying a new `replay_run` replaces the stored steps and events **from the chosen start node onward**: earlier stages stay in Call Details. If the start call is a fan-out branch, only that `fanout_target` is replaced — the sibling branch's call and diagram node stay untouched. Only the latest run of each affected call is kept instead of accumulating retries. A full re-run from Ingestion rebuilds the whole flow. `x-fanout` is restored from the recorded `fanout_target` field, which is required for the two conditional targets of the terminal tag.

**Choosing the line to re-run**: each diagram line maps to the `/output/{tag}` call it carried into the downstream node. For the line from Info Assessment (Decision) to Fusion (Fused) that is `decision`, so its `↻ RUN` re-emits `fusion-info` and **both** conditional branches (`distribution` and `assessment`) run again. The two `fusion-info` lines share one tag but each carries an `x-fanout` condition; a line's `↻ RUN` selects its own recorded step by `fanout_target`, so only that branch is re-executed. Call Details lists those two calls separately with a `fanout=distribution` / `fanout=assessment` badge, and `↻ Re-run here` likewise replays **only the selected branch**. The last two diagram nodes (Info Assessment Online and Distribution) are terminal: they have no outgoing line and emit nothing, so they show **no RUN button**. Use `↻ Re-run here` on the corresponding recorded call to replay one terminal branch.

**Diagram state on a re-run**: clicking a line's `↻ RUN` or `↻ Re-run here` immediately shows a toast (`Re-run started on <taskid> from <node>`) with a spinner, then a success/error toast when the proxy answers. The flow-engine keeps the current task selected, immediately clears the old Call Details from the selected call onward, and polls only that task's detail endpoint in place until the first event with that `run_id` appears (restoring the old details if the request fails). The page, task list, stats bar and scroll position are not refreshed or reset; the selection stays pinned for 30 seconds so a live filter excluding the replayed task cannot jump the detail pane to another task, and the normal background refresh updates the list afterwards. Once the run finishes, nodes the latest partial run did not execute are rendered **Not executed** (grey, dashed border); the injected call's upstream node and an untouched fan-out branch are not coloured. A full re-run from Ingestion executes every node.

Flags: `-replay-output-url` (default `http://127.0.0.1:10000`) and `-replay-ingest-url` (default `http://127.0.0.1:8080/ingest`). In K8s, `demo/k8s/flow-engine.yaml` points them at the `flow-replay-gateway` Service, which exposes the `listen-service` Pod's flow-agent proxy (`10000`) and app port (`8080`); all flow-agents watch the same `routes-k8s` dataId, so any Pod's proxy can route any tag. `GET /api/v1/replay/config` reports the configured endpoints.

### Cross-Task Merge (Fan-In)

Several info tasks that describe one business target can be combined at the Info Algorithm (`/processInfo`) and continue as **one** downstream chain. This is a cross-task fan-in, different from the same-task fan-out at `fusion-info`.

The algorithm service makes the decision. Its Nacos dataId (`info`) has a `merge` block that only sets bounds (`enabled`, `match_key`, `max_members`, `max_wait_ms`, `decider`, `survivor_rule`, `engine_url`); the decider in `demo/internal/demosvc/merge.go` groups the buffered candidates and may decide **not** to merge. With `enabled:false` or no grouping metadata (`group` / `group_id`), every task emits its own `infoInfo`. The shipped config enables merging for `info` with an 800 ms window.

When a merge happens, one source task (**survivor**, smallest taskid by default) emits the single `infoInfo`; the others (**members**) stop at their inbound `info` and emit nothing downstream. The survivor's taskid is reused. Before emitting, the algorithm records the fact with `POST /api/v1/flows/merge`; the flow-engine writes `flow_merges` + `flow_merge_members` in PostgreSQL, then updates its read model. Body markers (`merge_id`, `merge_point`, `merge_next_tag`, `merge_survivor`, `merge_members`, `merge_reason`, `merge_rule`) are propagated by the existing `WithJSONFields` path, so Fusion, Assessment and Distribution need no changes.

**UI**: both roles show a **Merge relationship** card listing the survivor and every member as clickable chips, so you can jump from a merged task to its survivor or from a survivor to any task it absorbed in one click; a `← Back to <taskid>` link returns to the task you came from. In the task list, each row puts the taskid, status and retry count (`↻ retry n/m`) on one line; merge and re-run badges sit on a separate line below, so a long taskid is never clipped. `Merged into <survivor>` jumps straight to the survivor and the survivor's `Merged from N` badge expands the member chips inline. The survivor also shows an `N in → 1 out` badge on the Algorithm node and `merge=<id>` on the `infoInfo` edge; members show a `MERGED` algorithm node and grey downstream nodes. Both roles render the full flow diagram, and the merge node has one clickable purple square link per counterpart: a survivor links to every member it absorbed, and a member links back to the survivor. Clicking a box jumps straight to that task, with the full taskid in a tooltip. The task list adds `merged` to the status filter and shows badges on both sides. Merge facts are reloaded from PostgreSQL on flow-engine startup, so a Pod replacement does not lose them.

**Replay rules** (enforced in both UI and API):

- A **member** can never be re-executed: no diagram RUN, no `Re-run here`, no full-flow replay; `POST /api/v1/flows/{taskid}/replay` returns 400 for any entry.
- A **survivor** may only be re-run from the call after the merge point (`merge_next_tag`, `infoInfo` in the demo) onward. Ingestion, the Algorithm node and full-flow (`entry:true`) replay are rejected.
- Replaying a survivor keeps `merge_id` and members unchanged and only adds a fresh `replay_run`.

Query APIs: `GET /api/v1/merges?taskid=<id>`, `GET /api/v1/merges/{merge_id}`, and `GET /api/v1/flows?status=merged`. Full design and known limits (Pod-local coalescer, one replica, no multi-level merge) are in `docs/flow-merge-design.md`.

### Flow Config Page `/config`

- Left route list: search by tag / service name, one-click enable/disable, shows target count and condition count
- Right form: tag, timeout, retries, enabled; each target can edit `service / port / weight / rewrite`, add/remove, move up/down (order determines condition priority)
- Conditional branches: add multiple rules per target (`source` = header or body, field name, `op` = eq/ne/contains/prefix/suffix/regex/in/not_in/exists/not_exists, match value); rules within a target are combined with AND, and targets are matched in configuration order with the first hit winning
- Chain preview: lists `tag → primary target service` in routing-table order; click to jump to editing
- JSON source view: edit the entire routing table directly and parse it back into the form; supports exporting JSON and discarding changes
- Local validation before saving (tag uniqueness and legal characters, non-empty service, port range, condition op and required values); after saving, the new `version` is shown with a note that each Pod's flow-agent will hot-update within seconds
- The config key can switch between `routes-k8s` (K8s cluster) / `routes` (local config center); it only writes to the config center and never touches the proxy or business processes directly

> The chain preview is ordered by **routing-table order** and is for reference only; the actual execution order is determined by the tags emitted by business services.

API:

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Embedded task tracing UI |
| `GET` | `/config` | Embedded flow config UI |
| `GET` | `/api/v1/configs` | Proxy to config center: list config keys |
| `GET` / `PUT` / `DELETE` | `/api/v1/configs/{key}` | Proxy to config center: read / write / delete route config |
| `GET` | `/api/v1/flows?limit=100&status=running` | Task list + pipeline + stats |
| `GET` | `/api/v1/flows/{taskid}` | Steps and raw events for a single task |
| `POST` | `/api/v1/flows/{taskid}/replay` | Manually re-run the flow from any recorded call (`spanid` / `tag` / `entry`); taskid is preserved |
| `POST` | `/api/v1/flows/{taskid}/cancel` | Single unified cancel entry (same handler as `/api/v1/workflows/{id}/cancel`) with `{"reason":"..."}` (optional): marks the tracker task cancelled, stops pending `flow_calls`, and cancels the durable execution, activities, dispatches, timers and child workflows; terminal — blocks retry, resume and replay |
| `GET` | `/api/v1/replay/config` | Configured replay endpoints (`output_url` / `ingest_url`) |
| `GET` | `/api/v1/stats` | Status statistics (including `cancelled`) |
| `GET` | `/api/v1/pipeline` | Current pipeline configuration |
| `GET` | `/api/v1/stream` | SSE real-time change notifications |
| `GET` | `/api/v1/transactions?limit=100` | Transaction ledger list (most recently updated first; `limit=all` returns everything) |
| `GET` | `/api/v1/transactions/{transaction_id}` | Ledger entry of one transaction: status, declared/observed/attempt/compensation counts and calls |
| `GET` | `/api/v1/compensations` | Durable compensation tasks with per-step retry status |
| `GET` | `/healthz`, `/livez` | Process liveness check (always 200 while responsive; never fails on dependency outages) |
| `GET` | `/readyz` | Readiness check: verifies configured PostgreSQL / Kafka / config-center dependencies and returns 503 while draining on SIGTERM |

### Transaction Ledger (Saga Process)

A business transaction is identified by `x-transaction-id` in the request header, independent of `taskid`. The listener generates one when a Saga starts (`tx-YYYYMMDD-HHMMSS-<hex>`, or reuses a caller-supplied header) and every call of that transaction carries it downstream, together with `x-transaction-role` (`forward` / `commit` / `trigger` / `compensate` / `rollback`) and `x-transaction-branch` (`stock` / `payment` / `coupon`). `flowclient` reads these three headers with `FromRequest` and writes them back on each `/output/{tag}` call, so intermediate services propagate them without extra code; the workflow coordinator sets `commit` / `trigger` / `compensate` / `rollback` on its own emissions and manual replay preserves the transaction id.

The `flow-agent` proxy records the request headers in every trace event, and the flow-engine folds events carrying `x-transaction-id` into one ledger entry:

| Field | Meaning |
|---|---|
| `declared_calls` | Logical calls expected by the workflow definition (Saga: 3 forward branches + 1 commit = 4) |
| `observed_logical_calls` | Distinct `(tag, branch)` calls actually observed |
| `physical_attempts` | Distinct `spanid` executions; a retry adds an attempt, not a logical call |
| `forward_calls` / `commit_calls` / `compensation_calls` / `rollback_calls` | Logical call counts per role |
| `status` | `running` → `compensating` → `compensated`, or `running` → `committed`; a running/compensating transaction with no event for 30s becomes `in_doubt` |

Completion is decided by the terminal tag (`confirm-order` / `compensate-order`), never by a count; the counts expose half-open transactions. The ledger is rebuilt from persisted flow events on flow-engine restart, and cleared by the clear-demo endpoint.

#### Durable Compensation Retries

`trigger-compensation` is handled by `POST /api/v1/saga/compensate`, which persists one `compensation_tasks` row in PostgreSQL (idempotent on `compensation_id = cmp-<taskid>`) with the reverse undo steps (`restore-coupon` → `refund-payment` → `release-stock`). The flow-engine's `CompensationEngine` claims due rows with `FOR UPDATE SKIP LOCKED`, emits one undo tag per step through `/output/{tag}`, and retries failed steps with exponential backoff (`500 ms`, `1 s`, `2 s`, `4 s`, `8 s`, max 5 attempts). Each attempt gets its own span so failures and recoveries are visible in Task Tracking while the transaction ledger folds them into one logical call with a higher `physical_attempts` count. `compensate-order` is emitted only after every undo step has succeeded or exhausted its retries; exhausted steps are reported as `"saga_result":"compensation_failed"` with HTTP 500 so the transaction stays `in_doubt` for manual intervention. Inspect pending/failed work with `GET /api/v1/compensations`. On the Test Launch page, *Simulate compensation failure* (`saga_undo_fail_branch` / `saga_undo_fail_times`) injects transient undo failures to demonstrate retries (or exhaustion with 10 failures). Generic node auto-retry deliberately skips workflow-owned Saga tags so undo steps are never retried twice.

## Mode 2: Centralized Control Plane (Optional)

```bash
go run ./cmd/controlplane \
  -rest 127.0.0.1:18080 \
  -store /tmp/flow-routes.json

curl -X PUT http://127.0.0.1:18080/api/v1/tags/order-created \
  -H 'content-type: application/json' \
  -d '{"targets":[{"service":"order-service.default.svc.cluster.local","port":8080,"weight":100}],"timeout_ms":5000,"retries":2,"enabled":true}'

curl http://127.0.0.1:18080/api/v1/version
```

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/tags` | List all tags |
| `PUT` | `/api/v1/tags/{tag}` | Create/update a mapping and persist it |
| `DELETE` | `/api/v1/tags/{tag}` | Delete a mapping and persist it |
| `GET` | `/api/v1/version` | Current route table version |
| `GET` | `/healthz` | Health check |

## K8s Deployment

First build the image (local clusters such as Docker Desktop can use the local image directly; the manifests already set `imagePullPolicy: IfNotPresent`; remote clusters need a push and your own image name). The manifests use the tag `sigilflow:1.4.8`; **after changing code, rerun `docker build` + `kubectl apply`**. Note that `IfNotPresent` will not re-pull an image whose tag is already cached, so force a pull if you rebuild under the same tag:

```bash
docker build -t sigilflow:1.4.8 .
```

Deploy in dependency order:

```bash
kubectl apply -f demo/k8s/kafka.yaml                    # Single-node KRaft Kafka for the demo; use a managed MQ in production
kubectl apply -f demo/k8s/nacos.yaml                   # Active config center: Nacos standalone + PVC
kubectl apply -f demo/k8s/postgres.yaml                # Durable work log (flow_calls) + PVC
kubectl apply -f demo/k8s/demo-services.yaml           # Demo services incl. timer trio (app + flow-agent)
kubectl apply -f demo/k8s/info.yaml # Info Algorithm + Info Assessment + assessment PVC
kubectl apply -f demo/k8s/flow-engine.yaml                 # Tracing UI + replay gateway
```

`postgres.yaml` and `info.yaml` are required for the active flows: the
former provides the durable `flow_calls` table and `-pg-dsn` target, the latter provides
`info-service`, `info-assessment-service` and the `assessment-data` PVC behind
the NodePort 30185 confirmation page. See the "Demo Guide" above for the full walkthrough.

Wait for readiness:

```bash
kubectl rollout status statefulset/kafka -n kafka
for d in nacos postgres listen-service algorithm-service review-service fusion-service dispatch-service branch-service info-service info-assessment-service flow-engine; do
  kubectl rollout status deployment/$d
done
```

### Fixed Access Endpoints (NodePort)

The user-facing Services are `NodePort` with **explicit, fixed node ports**. On Docker Desktop Kubernetes they are reachable directly at `localhost` — there is no `kubectl port-forward` process to start, and the entry points survive Pod replacement, `rollout restart` and session changes.

| What | URL | Service | NodePort |
|---|---|---|---|
| Management UI, REST API, SSE, manual replay, test launcher | `http://localhost:30190/` | `flow-engine` | 30190 |
| Flow entry (`POST /ingest`) | `http://localhost:30081/ingest` | `listen-service` | 30081 |
| Info Assessment confirmation page (active flows; Confirm) | `http://localhost:30185/` | `info-assessment-service` | 30185 |
| Manual Review sample page (Approve/Reject; local experiments) | `http://localhost:30186/` | `review-service` | 30186 |
| Nacos console | `http://localhost:30848/nacos/` | `nacos` (http) | 30848 |
| Nacos gRPC (in-cluster clients only) | — | `nacos` (grpc) | 30849 |

Neither operator page requires login or credentials. The confirmation page at `30185` lists pending `candidateInfo` decisions created by `POST /assessSuggestion` and lets the operator select one candidate and click Confirm; until then the flow stays at the assessment node. Inspect overall flow state through `http://localhost:30190/`.

All six pages (`/`, `/design`, `/registry`, `/config`, `/resume`, `/launch`) plus the shared `/common.css` and `/common.js` are served from the single flow-engine port. Config reads/writes are proxied by flow-engine to Nacos over the in-cluster DNS name `nacos.default.svc.cluster.local:8848`, so the browser never needs the Nacos port. The ClusterIP and every internal DNS name are unchanged — `NodePort` only adds an external entry point alongside the existing ClusterIP.

`kubectl port-forward` is also available (for example `kubectl port-forward svc/flow-engine 18190:80`), but it is bound to one specific Pod and ends when that Pod is replaced or the session ends. Prefer the fixed NodePorts above; node ports are in the 30000–32767 range.

The six Deployments in `demo-services.yaml` are all two-container Pods: `app`, `flow-agent`; routes are mounted from the ConfigMap `demo-flow-routes` at `/etc/flow/routes.json` as a fallback, while flow-agent reads the authoritative `routes-k8s` dataId from Nacos (Manual Process tags plus the Saga Process tags; `fusion-info` has two conditional targets). `flow-engine.yaml` deploys the tracing service and hosts the management pages; its Nacos API adapter makes `/config` read and write Nacos directly. It also creates the `flow-replay-gateway` Service (proxy port `10000` + app port `8080` of the `listen-service` Pod) used by the flow-engine's manual replay, and wires `-replay-output-url` / `-replay-ingest-url` to it. Open `http://localhost:30190/` for tracing, `/design` for orchestration, `/registry` for the registry and `/config` to inspect routes. The shipped manifests use Nacos; `configserver.yaml` is a local reference manifest.

Start either chain from the single entry point. The flow stops at Info Assessment; open `http://localhost:30185/`, select a candidate and click Confirm for each task, then Fusion fans out to the two terminal consumers:

```bash
# Info: info -> infoInfo -> fusion-suggestion -> decision -> fusion-info (x2 parallel fan-out)
curl -X POST http://127.0.0.1:30081/ingest -H 'Content-Type: application/json' \
  -d '{"source":"k8s","order_id":"EL-1"}'

# Saga Process: reserve-stock -> charge-payment -> redeem-coupon -> confirm-order
curl -X POST http://127.0.0.1:30081/ingest -H 'Content-Type: application/json' \
  -d '{"flow":"saga","order_id":"ORD-1"}'

# Start two Manual Process tasks; merge eligibility is carried by the Test
# Launch page's internal merge markers.
curl -X POST http://127.0.0.1:30081/ingest -H 'Content-Type: application/json' \
  -d '{"flow":"info","order_id":"R-1"}'
curl -X POST http://127.0.0.1:30081/ingest -H 'Content-Type: application/json' \
  -d '{"flow":"info","order_id":"R-2"}'

# Open http://localhost:30185/ and Confirm both pending assessments, then
# open http://localhost:30190 : both tasks show completed / 100% (five stages, six calls)
```

The `flow` field is set once at ingestion and preserved through every hop, so no body match conditions are required; the only route conditions are the two `x-fanout` headers on the terminal fan-out. Each flow shows its own Flow Type on the tracking page.

> **Synchronous chain and timeouts**: the business calls in this demo form a synchronous blocking chain — a single `emit` waits for the entire downstream chain to return, and each hop's flow-agent must also synchronously deliver trace events to the local collector. The longer the chain, the longer it takes, so the business services provide `-client-timeout` (default 5s), uniformly set to `30s` in the K8s manifests. Production should switch to MQ-based asynchronous orchestration instead of relying on relaxed timeouts. For the trade-offs of synchronous trace delivery, see the "Trace Event Delivery" section of the architecture document.

## Offline Release Bundle (Export / One-Click Install)

`scripts/export-release.sh` snapshots a running SigilFlow deployment into a self-contained directory, and `scripts/install.sh` restores it on a target server with a single command. This is the supported way to move the demo to another machine — copying the Nacos PVC files alone does **not** work, because the authoritative data lives in embedded Derby (`derby-data/seg0/*.dat`) while `config-data/DEFAULT_GROUP/*` is only a dump cache.

### Export on the source machine

```bash
# Both scripts read the cluster reachable by the current kubectl context.
./scripts/export-release.sh ./release/sigilflow-v1     # full bundle
./scripts/export-release.sh /srv/tmp/sf-bundle --skip-images   # already have the images on target
./scripts/export-release.sh /srv/tmp/sf-bundle --skip-data     # clean install, no work log
```

The bundle contains: seven deployment manifests (PVC documents removed), a generated `manifests/00-storage.yaml` with **static hostPath PVs/PVCs**, five `.tar.gz` images from `docker save` (`sigilflow:1.4.8`, Nacos, PostgreSQL, Kafka), all Nacos dataIds exported byte-for-byte through the Open API, a PostgreSQL custom-format dump of `flow_calls` plus a plain SQL copy, the pending-assessment snapshot, `VERSION`, `SHA256SUMS` and `install.sh`.

Kafka and the flow-engine read model use `emptyDir`, so they are intentionally **not** exported: Kafka starts fresh on the target and the flow-engine read model is rebuilt from new traffic, while the durable `flow_calls` work log is restored.

### Install on the target server

**Copy only the timestamped bundle directory, not `scripts/`.** `install.sh` is already duplicated inside every bundle root; `scripts/` is only needed on the source machine to produce new bundles. Copying it to the server is harmless but useless. Copy one specific bundle (not the `release/` parent if it contains several):

```bash
scp -r ./release/sigilflow-20261213-082518 user@server:~/
ssh user@server
cd sigilflow-20261213-082518          # MUST cd into the bundle: paths are relative to the script's directory
sudo ./install.sh                     # full restore, hostPath root /var/lib/sigilflow
```

Running `sudo ./scripts/install.sh` from elsewhere fails — the script resolves `manifests/`, `images/`, `configs/`, `database/` and `SHA256SUMS` relative to its own directory, and `scripts/` has none of them.

Server prerequisites:

- **Single-node Kubernetes** (Docker Desktop / k3s / kubeadm), `kubectl` configured with admin rights.
- Run the script **on the node itself** with `sudo` — images must be loaded into that node's Docker/containerd and the static PVs use local `hostPath`.
- NodePorts 30081 / 30185 / 30186 / 30190 / 30848 free; about 2 GB disk for unpacked images plus PVCs.

Other installer options:

```bash
sudo ./install.sh --prefix=/srv/sigilflow      # alternative hostPath root
sudo ./install.sh --runtime=ctr                # force containerd import (k3s auto-detected)
sudo ./install.sh --nacos-url=http://127.0.0.1:30848
sudo ./install.sh --skip-checksum --skip-data  # troubleshooting / clean install
sudo ./install.sh --smoke                      # post one {} ingest, then confirm it on 30185
```

The installer verifies checksums, detects the node's container runtime from `status.nodeInfo.containerRuntimeVersion` (Docker vs containerd; `k3s ctr` and the k3s socket are handled), loads the image archives, creates the storage directories, applies manifests in order, restores `flow_calls`, imports every Nacos config through `POST /nacos/v1/cs/configs`, waits for all rollouts, then probes NodePorts 30081 / 30185 / 30190 / 30848 and prints the access URLs.

> **Warning**: a full install runs `pg_restore --clean --if-exists`, which drops and recreates `flow_calls`. Do not point it at a cluster whose data you want to keep. Use `--skip-data` for a clean install.

Because the PVs are static `hostPath` volumes bound by `volumeName`, no default StorageClass or dynamic provisioner is required. Multi-node clusters need shared storage and are out of scope for this bundle. For a production install, switch Nacos to external MySQL and enable authentication first (see Production Readiness).

## Load Testing (loadgen)

`cmd/loadgen` injects requests into the flow entry `POST /ingest` at a specified QPS, each with a unique `taskid`, and reports entry success rate, status-code distribution, latency percentiles, and **actual QPS vs. concurrent wait count**. It only injects and draws no conclusions: whether the flow actually completes must be checked via flow-engine's `/api/v1/stats` and UI.

### Run It

The fixed NodePorts above need no setup. Pass the entry NodePort explicitly:

```bash
go run ./cmd/loadgen -target http://127.0.0.1:30081/ingest \
  -qps 100 -duration 10s -concurrency 200 -timeout 30s
```

`-json` outputs a machine-readable report for comparing multiple load levels. **Before load testing, set `-auto-assess=true` on `info-assessment-service`**, otherwise all injected tasks remain pending at the manual gate. **Ramp up in steps; do not start at 100 QPS**:

```bash
for q in 10 30 60 100; do
  go run ./cmd/loadgen -qps "$q" -duration 10s -prefix "step-$q" -json > "/tmp/load-$q.json"
  curl -s http://127.0.0.1:30190/api/v1/stats
done
```

First check whether actual QPS meets the target at 10 QPS, whether `blocked` is 0, and whether flow-engine's `completed` equals the injected count, then increase step by step. If any level shows `blocked > 0` or non-2xx, the synchronous chain is already under backpressure; pushing further will only measure timeouts.

### Observation Checklist

| Location | What to look at |
|---|---|
| loadgen report | `actual_qps` vs `target_qps`, `blocked`, p95/p99, status-code distribution |
| flow-engine | Whether total/completed/failed in `/api/v1/stats` match the injected count; the span chain for each step in the UI |
| flow-agent proxy | 502/504/upstream errors in `kubectl logs <pod> -c flow-agent`; route lookup failures (`unknown tag`) |
| flow-agent | Kafka write errors in `kubectl logs <pod> -c flow-agent` (lost events leave the flow running forever) |
| Kafka | Single-node KRaft backlog; lag of the flow-engine consumer group |
| Pod | RESTARTS in `kubectl get pods`; whether the Docker Desktop API starts TLS timeouts |

> A 2xx from the injector only means the **entry** returned successfully, not that the whole flow completed. Always cross-check with flow-engine's `completed` count; otherwise, when a downstream of the synchronous chain times out, the entry may already have returned.

## Trace Event Format

```json
{
  "phase": "request",
  "tag": "order-created",
  "taskid": "t-1",
  "spanid": "s-1",
  "parent_spanid": "s-0",
  "method": "POST",
  "path": "/output/order-created",
  "status": "200",
  "body": "...(up to 1 MiB, body_truncated marks any cut)...",
  "body_truncated": false,
  "headers": {"taskid": "t-1", "spanid": "s-1", "parent-spanid": "s-0", "x-fanout": "assessment", "content-type": "application/json"},
  "source_service": "order-app",
  "target_service": "info-assessment-service",
  "target_path": "/assessment",
  "pod": "order-app-xxx",
  "timestamp": "2026-11-30T12:00:00Z"
}
```

The `flow-agent` proxy reports once in each of the request/response phases via a **synchronous** localhost HTTP POST to `127.0.0.1:18081/api/v1/trace-events` (1 s timeout). The synchronous report keeps request-phase events from being cancelled when the main request ends and the stream closes. Asynchronous decoupling is handled by the collector's `Async` Kafka writer, so downstream orchestration is never blocked on MQ. See the "Trace Event Delivery" section of the architecture document.

The proxy serialises the **complete request header set** (not just the three flow headers) and reuses it for the response-phase event. `flow-agent` resolves `target_service` / `target_path` from its own `routes-k8s` table, then writes the event synchronously to PostgreSQL before publishing the Kafka copy. Captured bodies are capped at 1 MiB (`MaxCapturedBodyBytes`); `body_truncated` records any cut.

## Durable Work Log and Crash Resume

The Kafka trace copy is an in-memory `emptyDir` best-effort stream. The **durable work log** is PostgreSQL on a PVC (`demo/k8s/postgres.yaml`, table `flow_calls`), deployed as `postgres:5432`. Every hop's full request headers, body, `taskid`, `spanid`, `parent_spanid`, source/target service, rewritten path and HTTP outcome are stored there with `(taskid, spanid)` as the primary key. A request-phase event inserts `pending`; a 2xx response marks `completed`, a non-2xx marks `failed`.

If service B is down when A calls it, the call stays `pending`/`failed` in `flow_calls`. After B restarts it can query its own unfinished work and continue it. Replay is **opt-in per service via its own Nacos config**: add a `resume` block to the service's dataId (`listen`, `algorithm`, `info`, `review`, `fusion`, `info-assessment`, `dispatch`, `branch`). The `/resume` page edits these toggles through the existing `/api/v1/configs` proxy.

```json
{
  "resume": {
    "enabled": true,
    "lookback": "24h",
    "interval": "5s",
    "max_attempts": 3,
    "lease_seconds": 60
  }
}
```

With `enabled: false` (the default) the service never pulls work. With it enabled, `demo/internal/demosvc` runs a worker that:

1. polls `GET /api/v1/pending-tasks?service=<service>&from=<lookback>&limit=20`;
2. `POST /api/v1/pending-tasks/claim` atomically leases the call (an expired lease is reclaimable, so a crashed worker cannot lose a task);
3. replays the recorded request to its **own** app on `127.0.0.1:8080<target_path>` with the original headers and body, so the original `spanid` becomes the parent of the resumed downstream hops;
4. `POST /api/v1/pending-tasks/complete` releases the lease. On success the flow-engine injects a synthetic 200 response event so Task Tracking turns that step green.

The flow-engine also exposes `GET /api/v1/pg/rows` (dump of the table, used by `/resume`) and `GET /api/v1/pg/stats`. Start flow-agent/flow-engine with `-pg-dsn` (or `PG_DSN`); the manifests set it for all eleven demo flow-agents and the flow-engine. PG connection failures are non-fatal: `sql.DB` reconnects and the schema is retried in the background, so a database restart never crash-loops the tracing chain.

**Durability boundary.** The flow-engine rebuilds Task Tracking from Kafka with `-offset=first`; because Kafka and the flow-engine `-state` file are both `emptyDir` in this demo, a broker or flow-engine Pod replacement clears the live view while `flow_calls` on the PVC retains every call. The `recovered` marker on a resumed flow is a display-only in-memory flag — PostgreSQL is the authoritative record. If historical views must survive restarts, give Kafka and the flow-engine state PVCs (or use an external broker) and reconcile the recovery marker from `flow_calls` rows with `attempts > 0` at flow-engine startup.

```
A --(sync HTTP, full headers/body)--> flow-agent proxy --(sync POST)--> collector --+--> Kafka (trace copy, emptyDir)
                                                                              +--> PostgreSQL flow_calls (PVC, durable)
B restarts --> GET /api/v1/pending-tasks?service=B --> claim --> replay --> complete
```

## Registry-Driven Output Tags

**Output tags are data, not code.** The Registry (`catalog-k8s`) is the single authority for runtime tags: every tag is globally unique and bound to the service that emits it and one emission slot. Each demo service watches `catalog-k8s`, so editing a tag in the Registry takes effect on the next request without rebuilding or restarting it.

```json
{
  "tags": [
    {"name": "info", "producer": "svc-ingestion", "slot": "ingest", "flow": "info"},
    {"name": "fusion-suggestion", "producer": "svc-fusion", "slot": "suggestion", "flow": "*"},
    {"name": "decision", "producer": "svc-info-assessment", "slot": "decision", "flow": "*"},
    {"name": "fusion-info", "producer": "svc-fusion", "slot": "info", "flow": "*"}
  ]
}
```

Schema:

| Field | Meaning |
|---|---|
| `name` | Globally unique tag name (bare tag or `/output/info`, normalised to `info`) |
| `producer` | Registry service ID of the service that emits this tag (required) |
| `slot` | Emission point of that producer: `ingest`, `process`, `suggestion`, `info`, `decision`, ... (required) |
| `flow` | `*` (any flow) or `info` / `saga` / `timer`; an exact flow match wins over `*`. Only the Listener needs per-flow entries (`info` / `saga`); the timer tags use `flow: timer`. |

After Fusion's entry (`/processInfo`), the chain continues on `fusion-suggestion → decision → fusion-info`. Registry enforces uniqueness of tag names, `(producer, slot, flow)`, service names/addresses and interface paths.

Verification and editing:

* `/registry` is the **Registry** management page: two panels — tags (producing service, slot, optional flow, data contract and handlers shown as service names) and services whose REST interfaces appear when the service is selected, each interface declaring which tag it can handle; saved through `/api/v1/configs/catalog-k8s`.
* `GET /api/v1/registry/slots` returns the canonical producer/slot definitions and built-in fallback tags.
* `GET /config` on any demo service reports `effective_output_tags` — the tag that would actually be emitted for each endpoint and flow.
* If `catalog-k8s` is unavailable, services fall back to the defaults in `internal/tagpolicy`, so a config-center outage never breaks a chain.

> Changing a tag also requires a matching `tag → downstream service` route in `routes-k8s` (the `/config` page); otherwise the emitted call has nowhere to go.

## Early Stop (Terminated)

Any service can be configured as an early-stop point by adding `stop_tags` to its own Nacos dataId. The
The `flow-agent` proxy promotes the incoming `/output/<tag>` to `x-flow-tag`; when that tag is listed, the
service emits the reserved `terminated` tag instead of its normal next hop. The task is shown with status
**Terminated** (own filter chip and statistics card) and is neither failed nor completed.

```json
{
  "stop_tags": ["info"]
}
```

The example above on the `info` dataId stops info tasks at its algorithm node; on the
`algorithm` dataId it stops Saga Process branch tasks at their shared node. Add the incoming tag
of any other node to that service's dataId to stop there instead.
Remove the `stop_tags` block (or the tag) to restore the normal chain; changes are hot-reloaded without a
restart. The reserved `terminated` tag is routed to a sink endpoint that emits nothing further.

The **Test Launch** page (`/launch`) can also set a stop point per launch without touching Nacos. Pick a node
under **Stop at node**; the launch API adds `stop_at: <incoming-tag>` to the ingest payload, and that marker
travels with every hop. When a task enters the matching service it emits `terminated` instead of its normal
next tag, so only that task is shown as Terminated. The selector is populated by
`GET /api/v1/demo/stop-tags`; a per-task marker wins for that task, while the service-level `stop_tags`
policy continues to apply to all tasks. Stopping at the algorithm entry also bypasses merge buffering.

The terminating service records `stop_tag`, `stop_reason` and its own `service` in the `terminated` call
payload. The flow-engine marks the receiving service node cyan on the diagram, puts the short reason directly
on that node, and shows the full reason in the **Termination** card and the `terminated` Call Details row.
A Nacos-policy stop uses the fallback reason `service stop policy matched <tag>`.

## Priority and cancellation

Test Launch accepts a **priority** from 1 to 10 (default 5). The number is written into every task body and travels with the flow, so it is visible in Task Tracking and in the PostgreSQL `flow_calls` work log. When services recover unfinished calls after an outage, the durable resume queue returns priority 1 before 10 (`ORDER BY priority ASC, created_at ASC`). The tracking list also offers a **Priority (high first)** sort and shows the value on each task row.

Operators can stop a running task from the Flow Details panel with **Cancel task** (an optional reason is recorded), or directly:

```bash
curl -X POST http://127.0.0.1:30190/api/v1/flows/<taskid>/cancel \
  -H 'Content-Type: application/json' -d '{"reason":"operator stop"}'
```

Cancellation is a terminal state: the flow-engine keeps any late trace events for the audit trail but the flow stays `cancelled`, no automatic retry or resume picks it up, and replay returns 409. Pending work-log rows for that task are marked `cancelled` so a restarting service will not resume it. The status bar includes a **Cancelled** counter.

## Overload fast-fail

Two layers shed load instead of growing an unbounded queue:

- **Pod-local Go proxy**: the request path starts with a token bucket refilled once per second. The default is 200 requests/second per Pod, above the demo loadgen target; tune it with `-output-rate-limit` on flow-agent (`0` disables it). Excess `/output` calls get **429**; the proxy retries only 5xx/transport failures, so it never retries 429.
- **Listener ingress**: `POST /ingest` has a bounded in-flight gate controlled by `SIGILFLOW_MAX_INFLIGHT` (default 64). Once every slot is busy, new requests get **429** with `Retry-After: 1` immediately.

The 429 status is propagated through every hop and excluded from flow-engine retries, so shedding traffic does not turn into a retry storm. Failed work that was already recorded stays in the durable work log and can still be resumed or replayed by an operator.

## Node Modes and Automatic Retry

Every node in the orchestration graph is either **AUTO** or **MANUAL**. The policy lives in the
`node-modes` Nacos dataId (editable on the **Registry** page under each service's *Node mode* selector):

```json
{
  "default": "auto",
  "services": { "info-assessment-service": "manual" },
  "max_retries": 3,
  "timeout_seconds": 30,
  "interval_seconds": 30
}
```

`services` is keyed by the Kubernetes service name (the first label of the cluster address). Info
Assessment is the only MANUAL node; everything else falls back to `default: auto`. The flow-engine hot-reloads
this dataId and reads the same `routes-k8s` table as the flow-agents to work out which node a recorded
`/output/{tag}` call entered.

An AUTO node is expected to call its downstream service itself. When the tail call into an AUTO node
returns a **non-2xx status** (for example the downstream is down and returns 503/504), the tracking service
re-issues that recorded call through the `/output/{tag}` replay gateway on behalf of the upstream node,
spaced by `interval_seconds`, at most `max_retries` (3) times per task and tag. A slow but successful call
is left alone — there is no timeout-based retry. A **429 overload response is not retried** because retrying
overload would amplify traffic. Terminal tags are expected to stop the chain and are never retried.
**MANUAL nodes are never retried**: they wait for a human decision for as long as needed.

The retried request keeps the original taskid and parent span, gets a fresh spanid, and carries
`retry_of`, `retry_count`, `retry_max`, `retry_reason` plus a fresh `replay_run` / `replay_from` in the
business body. Since every hop merges the body, the read model replaces the stale tail from the retried
node onward with the newly traced attempt. The used/max retry count is shown on the retried diagram node,
as a `↻ retry n/3` badge in the task list, and in an **Automatic retry** detail card with the reason and
last attempt. `GET /api/v1/node-modes` exposes the effective policy and `GET /api/v1/node-retries`
exposes the in-flight retry states. The tracker retry loop never replays flowchart edges owned by the
durable activity queue (`foreach` `each`/`after` edges, `wait` continuations and other workflow-owned nodes):
those steps are retried by the engine with the edge policy and the activity's `Idempotency-Key`. A fan-out
failure or wait timeout records `WorkflowExecutionFailed` and keeps the execution `failed` — late trace events
still land in history but cannot flip the terminal status back to `running`.

## Workflow Engine Reliability and Async Orchestration

The engine provides durable execution under the zero-intrusion contract: a durable decision inbox and transactional dispatch outbox give effectively-once workflow history, each execution pins its flowchart snapshot, per-step timeout and retry policy come from the flowchart edge, long histories are continued-as-new, and closed workflows expire by retention policy. **Schedules**, **dynamic fan-out (`foreach`)** and **external completion (`wait`)** ship as flowchart node types and durable tables.

### Durable decisions, dispatch outbox and flowchart version pinning

| Table | Guarantee |
|---|---|
| `decision_inbox` | Inbound Kafka hop reports are written idempotently into PostgreSQL **before** the consumer commits its offset (`POST /api/v1/trace-events` returns 503 until the write succeeds). `Scan` claims due decisions with `FOR UPDATE SKIP LOCKED`, applies them to `workflow_history`, and retries failures with capped backoff up to 25 attempts before dead-lettering. A PostgreSQL outage stalls acknowledgement rather than dropping decisions; stale claims are recovered on restart. |
| `dispatch_outbox` | `EnqueueActivity` commits the `activity_tasks` row, the `ActivityTaskScheduled` history event and one dispatch intent in a single transaction (command-before-dispatch). Only the outbox loop emits through `/output/{tag}` with the same `Idempotency-Key`; success/failure settles the activity, outbox and completion/failure history atomically. Stale claims are reset by `Scan`, so a crash between planning and emission cannot leave an untracked side effect or a history hole. |
| `workflow_executions.graph_version` / `graph_snapshot` | Every new execution pins the catalog content hash and the exact `catalog-k8s` snapshot it started with. Hot-reloading `catalog-k8s` affects only new executions; in-flight runs keep resolving edges, timeouts and retries against their pinned flowchart, surviving engine restarts and catalog edits. |

#### Why commit the dispatch intent before calling downstream

A natural question is: *if Kafka already retains the trace events and replays them when PostgreSQL comes back, why does the engine need to write `dispatch_outbox` before emitting the HTTP call?* The answer separates two different guarantees:

- **Kafka replay gives liveness (no lost events), not safety (no duplicate side effects).** The engine already relies on replay on the **inbound** side: `awaitDecisionHooks` in `internal/engine/consumer.go` retries `OnTraceEvent` → `EnqueueDecision` until the PostgreSQL insert succeeds, and `CommitMessages` runs only afterwards. A PostgreSQL outage stalls acknowledgement on the current offset; recovery re-consumes the same event without loss.
- **The outbound hop is an HTTP side effect, not a Kafka message.** There is no distributed transaction spanning PostgreSQL, Kafka and the downstream business service. Kafka replay can re-deliver the *trigger*, but it cannot undo an HTTP call that already created an order, reserved stock or sent a notification. Moreover, the decision itself ("which node is next, with which `taskid`, under which pinned flowchart") lives in PostgreSQL (`workflow_executions`, `workflow_history`, `graph_snapshot`); with PostgreSQL down the engine cannot decide the next hop at all. Persisting the intent is not an extra write beside the decision — it *is* the durable decision.


`Idempotency-Key: <activity-task-id>` (`processDispatches` in `internal/engine/reliability.go`) is the second line of defense, not a substitute for the outbox: not every business endpoint implements idempotency (notifications, sequence numbers and other inherently non-idempotent effects), and the engine still needs an authoritative `ActivityTaskScheduled` fact for history, fan-out joins and cancellation. Together, Kafka replay and the transactional outbox turn at-least-once delivery into effectively-once workflow history with bounded external side effects.

`TestP0ReliabilityAgainstPostgres` (enabled with `PG_DSN`) exercises all three guarantees end-to-end against PostgreSQL.

### Operational APIs

| Capability | API / storage | Behavior |
|---|---|---|
| Workflow Update | `POST /api/v1/workflows/{id}/update`, `GET /api/v1/workflows/{id}/updates` | Idempotent `update_id` + `WorkflowUpdateApplied` history + JSONB merge into `workflow_executions.state`. Completed nodes/history stay immutable; unexecuted steps receive the merged state on dispatch via `effectiveBody`. External actors with long-lived state (30185) get an optional best-effort push to `/updates`. |
| Child workflows | `POST /api/v1/subflows/request`, `kind='subflow'` tasks, `processSubflows` | A `type: "subflow"` node with `config.subflowFlow` starts an independent child execution (`parent_workflow_id` / `parent_node` / `parent_run_id`) with its own history and retries. Parent continues on child completion, fails on child failure/timeout, and `Cancel` propagates to descendants. |
| Heartbeat & cancel propagation | `heartbeat_details`, `heartbeat_timeout_ms`, `abortWorkflowCalls` | Wait heartbeats persist JSON checkpoints and enforce a heartbeat timeout; `Cancel` aborts in-flight HTTP dispatch via a per-workflow cancelable context, drops late results in `CompleteDispatch`, and propagates `r.Context()` through `flowclient.Context` to downstream `/output/{tag}` calls. 30185 reconciles pending todos against engine wait status. |
| Visibility & observability | `GET /api/v1/workflows?status=&flow_type=&business_key=&region=&tenant_id=&since=&until=`, `GET /api/v1/audit`, `GET /metrics` | Indexed search attributes (`business_key`, `region`, `tenant_id`, `parent_workflow_id`), Prometheus text metrics from PostgreSQL queue depths, and an immutable operational audit log. |
| Schedules | `timezone`, `overlap_policy` (`skip`/`allow`/`buffer`), `catchup_ms`, `POST /api/v1/schedules/{id}/trigger`, `GET /api/v1/schedules/{id}/runs` | IANA timezone-aware cron, overlap control against running instances (`skip` drops the slot and advances to the next occurrence, `buffer` keeps the slot queued until the active run ends, `allow` launches immediately), bounded catch-up of missed slots, manual trigger, and durable per-run history. Every schedule endpoint enforces the tenant header. |
| Security & tenant isolation | `-api-token`, `-tls-cert`/`-tls-key`, `-require-tenant`, `X-SigilFlow-Tenant`, UI **Auth** popover | Optional Bearer token on `/api/v1/*` (`/metrics`, `/healthz`, `/livez`, `/readyz` and HTML/CSS/JS exempt), optional HTTPS, and row-level tenant scoping across workflow, schedule and audit APIs. The top-bar **Auth** button stores a token/tenant in `sessionStorage` and injects them into every same-origin API call and the authenticated SSE stream. All are off by default to preserve the local demo. |

`TestP1AgainstPostgres` and `TestP1SubflowReconciliationAgainstPostgres` (enabled with `PG_DSN`) exercise the P1 APIs end-to-end against PostgreSQL.

### Operations and recovery controls

The **Operations** page (`/ops`, top navigation) is the operator-facing view of these controls; every control action is written to `workflow_audit` with the workflow's `tenant_id`.

| Capability | API | Behavior |
|---|---|---|
| Decision dead-letter inspection & redrive | `GET /api/v1/decisions?status=dead_letter&workflow_id=`, `POST /api/v1/decisions/{id}/redrive` | Lists durable decisions by status/workflow/tenant. Redrive resets a `dead_letter` row to `pending` with a fresh 25-attempt budget (guarded by `status='dead_letter'`, so repeated calls are idempotent). This is the recovery path after the ack barrier has committed a Kafka offset, because Kafka will not replay the event again. |
| Cross-replica cancel propagation | durable `workflow_executions.cancel_requested_at`, `processCancelSignals` | `Cancel` persists a cancel signal; each engine replica aborts its own in-flight HTTP calls for the workflow on the next scan, so cancellation works with more than one engine replica. |
| Tenant credential binding | `-tenant-tokens tenant=token,...` (or `SIGILFLOW_TENANT_TOKENS`) | Binds each tenant to its own Bearer token; a caller must present the token matching `X-SigilFlow-Tenant` (403 on mismatch, 401 when the header is missing). Audit rows for cancel/update now carry the workflow's tenant. |
| Launch request idempotency | optional `request_id` on `POST /api/v1/demo/launch(/stream)` | The first caller reserves the request id and launches; retries and concurrent duplicates return the original task ids with `deduplicated: true`. Reusing a request id with different flow/count/tenant returns 409. |
| Latency metrics | `GET /metrics`, `GET /api/v1/ops/metrics` | Adds `sigilflow_decision_duration_seconds` and `sigilflow_dispatch_duration_seconds` histograms plus failure/redrive/reset counters to the PostgreSQL gauges; the JSON summary feeds the Operations page. |
| Flow-level SLA & timeliness | `GET /api/v1/ops/sla?window=24h`, config center `sla-targets` | End-to-end `started_at → closed_at` p50/p95/p99 per flow, SLA compliance and the slowest executions, computed from authoritative `workflow_executions`. Targets are editable in the Operations page and hot-loaded from `sla-targets` (`{"default":{"target_ms":5000,"percentile":0.95},"flows":{...}}`). |
| Execution heatmap & drift | `GET /api/v1/ops/heatmap?window=24h` | Per-tag call volume, p95 latency and error rate from `flow_calls`, plus drift detection (`undeclared_tag`, `unrouted_tag`, `unused_edge`) comparing catalog, routes and observed calls. The **Heatmap** button on Visual Orchestration overlays node health and a drift panel. |
| Release governance | `GET /api/v1/ops/releases`, `GET /api/v1/ops/releases/diff`, `POST /api/v1/ops/releases/validate`, `POST /api/v1/ops/releases/{id}/rollback\|canary\|promote` | Every `routes-k8s` deployment is snapshotted together with `catalog-k8s` in `catalog_revisions`. Supports diff, shadow validation (dry-run with 24h blast-radius estimate), route-weight canary, promote and one-click rollback of both config keys. In-flight executions keep their pinned `graph_version` snapshot. |
| Payload redaction & compliance switches | `-redact-fields`, `-redact-headers`, `-capture-body` on `flow-agent` and `flow-engine` | Field-level JSON masking (`***`), sensitive header masking (`[REDACTED]`, default `authorization`, `cookie`, `set-cookie`, `x-api-key`, `proxy-authorization`, `x-auth-token`), and body capture on/off. Applied in the flow-agent proxy before telemetry capture and defensively in the collector and `pgstore.Record`; condition routing promotes body fields into internal headers. |
| Pause, resume and authoritative reset | `POST /api/v1/workflows/{id}/pause\|resume\|reset` | Pause parks decisions, dispatches and waits (claims skip paused workflows) without cancelling them. Reset to `event_id` truncates history after that event, drops later activities/dispatches, requeues its decision and records `WorkflowExecutionReset`. |

`TestOpsAgainstPostgres` (enabled with `PG_DSN`) covers dead-letter redrive, pause/resume, cancel signals, history reset, launch idempotency, tenant token binding and tenant-scoped audit.

### Per-edge timeout, retry policy and error classification

An edge in `catalog-k8s._flows[].graph.edges` can carry `timeoutMs` and a `retry` object; both are copied onto the engine's `activity_tasks` row when the step is scheduled:

```json
{
  "id": "edge-charge-payment", "from": "node-order", "to": "node-payment",
  "tagId": "tag-charge-payment", "interfaceId": "if-payment-charge", "role": "each",
  "timeoutMs": 4000,
  "retry": {
    "maxAttempts": 5, "backoffMs": 500, "maxBackoffMs": 8000,
    "retryableStatus": [408, 425, 429, 500, 502, 503, 504],
    "nonRetryableStatus": [409]
  }
}
```

| Field | Default | Meaning |
|---|---|---|
| `timeoutMs` | 15000 | Hard deadline of **one** attempt; the HTTP client has no fixed timeout, each attempt runs under `context.WithTimeout`. |
| `retry.maxAttempts` | 5 | Total attempts including the first. |
| `retry.backoffMs` | 500 | Exponential backoff base: `backoffMs * 2^(attempt-1)`, capped by `maxBackoffMs`. |
| `retry.maxBackoffMs` | 8000 | Backoff cap. |
| `retry.retryableStatus` | — | When set, a whitelist of retryable HTTP statuses (non-retryable statuses still win). |
| `retry.nonRetryableStatus` | — | Statuses that are terminal business rejections even if in the whitelist / 5xx range. |

Without an explicit whitelist, transport errors and **5xx / 408 / 425 / 429** are retried, while other **4xx** are terminal (a 400/404 business rejection is never retried). A timeout records one deterministic `ActivityTaskTimedOut` history event per failed attempt (attributes include `attempt`, `timeout_ms`, `error` and `in_doubt: true`); because the request may have reached the service, every retry reuses the same **`Idempotency-Key: <activity-task-id>`** header so business endpoints can dedupe (the lineage `taskid` header stays the workflow id; each fan-out item, wait continuation or decision has its own activity task id). When attempts are exhausted or the status is non-retryable, the engine writes `ActivityTaskFailed` with the downstream response body, marks the execution failed (for a `fanout` item the item is failed instead), and stops the step.

A whole flow can also carry `timeoutMs` on its `_flows[]` object. It becomes `workflow_executions.deadline_at`; expired running executions get `WorkflowExecutionTimedOut`, unfinished activities are cancelled and the execution becomes `timed_out`.

### History continuation and retention

`flow-engine` runs maintenance once a minute (flags in `cmd/flow-engine`):

| Flag | Default | Behaviour |
|---|---|---|
| `-max-history-events` | 2000 | When a **running** execution's history exceeds this count, the engine appends one `WorkflowExecutionContinuedAsNew` snapshot event carrying the authoritative execution state and deletes all but the newest `maxHistory/2` events (at least 20). The execution keeps its id and continues from the snapshot. |
| `-history-retention` | `168h` (7 days) | Closed (`completed` / `failed` / `cancelled` / `timed_out`) executions older than this are purged together with their history, activities, compensations and fan-out rows by `PurgeWorkflowData`. `0` disables purging. |
| `-archive-dir` | empty | When set, each expired workflow is first archived as `<workflow-id>.json` (execution + history + activities, written via temp file + rename). If archiving fails the rows are kept for the next pass. |

Retention and continuation are idempotent: event ids are deterministic and the snapshot is only written when the count is still over the limit.

### Schedules (periodic flow launches)

Schedules are durable rows in PostgreSQL (`schedules`), claimed with `FOR UPDATE SKIP LOCKED` by the engine scan loop, so they survive restarts and work across engine replicas. A trigger calls the same listener `/ingest` as Test Launch, so scheduled runs use the exact same data plane and history.

| Method & path | Purpose |
|---|---|
| `POST /api/v1/schedules` | Create: `{schedule_id?, flow: info\|saga\|timer\|batch\|resilience, every_ms? OR cron?, input?, start_at?, paused?}` — exactly one of `every_ms` (≥1000) or `cron` (5-field: minute hour day month weekday, supports `*`, lists, ranges, steps and `JAN-DEC`/`SUN-SAT`; `7` = Sunday). Missing flow markers/sample payloads in `input` are filled per flow (`fanout_tag`, batch/resilience items, timer delay, `wait_timeout_ms`); a batch schedule without explicit `items` honors `batch_size` (1–20, default 3). |
| `GET /api/v1/schedules`, `GET /api/v1/schedules/{id}` | List / read (`runs`, `next_run_at`, `last_run_at`, `last_workflow_id`, `last_error`). |
| `POST /api/v1/schedules/{id}/pause` · `/resume` | Pause (stops further launches; `next_run_at` is kept) or resume with the next occurrence after now. |
| `DELETE /api/v1/schedules/{id}` | Remove the schedule; already-launched workflows keep running. |

Each claim leases the schedule (`next_run_at = now + 30s`) before launching; a failed launch releases it with a 5-second retry delay and records `last_error`, while a successful launch advances `next_run_at` by `every_ms` or the next cron occurrence and stores the launched workflow id.

### Dynamic fan-out (`foreach` node)

A `foreach` node is a normal flowchart node with `type: "foreach"`, `serviceId: "svc-workflow"` and a `config` object:

```json
{"id": "node-batch-fanout", "type": "foreach", "serviceId": "svc-workflow", "label": "Workflow Engine · Dynamic Fan-out",
 "config": {"items": "$.items", "join": "all", "maxItems": 50}}
```

The cardinality `N` is never drawn on the canvas — the node is a template and each run expands it at runtime. A service (or the listener) enters the node via a tag whose route points at `POST /api/v1/fanout/request` (pass the incoming tag in `x-sigilflow-tag`, `?tag=`, or `fanout_tag`/`tag` in the body). The engine extracts the JSON array at `items` (e.g. `$.items`, `$.order.lines`, supports array indexes), rejects empty arrays / more than `maxItems`, persists one `fanout_runs` row and one `fanout_items` row per element, and enqueues `N` independent `activity_tasks` with deterministic ids `fanout:<taskid>:<node>:<index>`. Each item task is emitted on the node's **`each`** edge with the item fields merged into the original body (plus `fanout_id`, `fanout_index`, `fanout_total`), under the `each` edge's own timeout/retry policy.

When every item is terminal the engine joins them:

- `join: "all"` (default) succeeds only when no item failed; `join: "any"` succeeds if at least one item succeeded.
- On success the aggregated body `{fanout_id, node_id, total, completed, failed, join, items:[{index,status,result|error}]}` is emitted once on the node's **`after`** edge as a `continuation` activity, and `FanoutCompleted` is recorded in history. If the `after` tag is empty the run just completes.
- On failure the engine records `FanoutFailed` and fails the execution.

Edges use an explicit `role` (`"each"` / `"after"`); without roles the first enabled outgoing edge is `each` and the second `after`. Each item's result and errors are visible in `GET /api/v1/workflows/{id}` under `fanouts`.

### External asynchronous completion (`wait` node)

A `wait` node models a step whose completion comes from outside the request/response chain (human decision, third-party webhook, batch job):

```json
{"id": "node-info-assessment-wait", "type": "wait", "serviceId": "svc-workflow", "label": "Workflow Engine · Wait for Manual Decision",
 "config": {"timeoutMs": 120000, "signal": "manual-decision",
            "externalActor": {"name": "Info Assessment", "url": "http://localhost:30185/",
                              "label": "Open manual decision console"}}}
```

Entering the node (via a tag routed to `POST /api/v1/waits/request`, tag passed as `x-sigilflow-tag`, `?tag=`, `wait_tag`, `tag` or `output_tag`) creates one `activity_tasks` row with `kind='wait'`, a `due_at` deadline (`config.timeoutMs`, overridable by the incoming edge's `timeoutMs`, by the body field `wait_timeout_ms` in 50–600000 ms for a single run; default 60s) and records `WaitStarted`. Wait tasks are **not** emitted through the proxy. An external actor drives the step through the engine API:

| Method & path | Purpose |
|---|---|
| `POST /api/v1/workflows/{id}/activities/{taskId}/complete` | Complete the wait with a JSON result body (non-JSON is wrapped as `{"result": ...}`). Records `WaitCompleted`, then emits the wait node's outgoing edge as a `continuation` activity carrying the completion body (conditional outgoing edges are matched against that body); with no outgoing edge the execution completes. |
| `POST /api/v1/workflows/{id}/activities/{taskId}/fail` | `{error}` marks `WaitFailed` and fails the execution. |
| `POST /api/v1/workflows/{id}/activities/{taskId}/heartbeat` | `{timeout_ms}` extends `due_at` (default 60s) for long-running external work. |

If a wait reaches its deadline without completion, the scan loop records `WaitTimedOut` and fails the execution. `taskId` is the wait row id, e.g. `wait:<taskid>:<node-id>`.

**External actor (to-do creation):** the Manual Process's external actor is the `info-assessment-service` console at `http://localhost:30185/` (NodePort `30185`, no sidecar). It lives outside the tag-routed flow: once `fusion-service` has emitted `fusion-suggestion` and the engine persisted the wait, Fusion (configured with `-assessment-url=http://info-assessment-service.default.svc.cluster.local:8080`) synchronously calls `POST /assessments` with `taskid`, the deterministic `wait_id` (`wait:<taskid>:node-info-assessment-wait`), the node/signal, `deadline` and the full business body, so an operator sees a to-do at `http://localhost:30185/`. Confirm on that page calls the engine's `/complete` API (`POST /confirm`) with the merged decision body and only marks the to-do decided after the engine accepts it; engine 404 (`no pending wait`) expires the to-do, and past-deadline pending todos are reconciled against `GET /api/v1/workflows/{id}/activities` on page load. If the console is down, `/processInfo` returns 502 instead of silently creating an unstaffed wait. The same engine API can be driven by any external actor; no flowchart change is needed.

The `wait` node's `config.externalActor` (`name`, `url`, `label`, `note`, `waitId`) annotates this out-of-flow relationship without adding a graph node or changing routing; `/design` renders an "External actor" badge and link on the wait card and in its Inspector, while the Task Tracking flow diagram renders a dashed `EXTERNAL · Info Assessment ↗` callout that opens `http://localhost:30185/?taskid=<taskid>` to focus that task's to-do.

### Demo flows for flowchart node types and reliability policies

Five flows are seeded in `catalog-k8s` and `routes-k8s` (and in `demo/configs/k8s/configcenter-seed.json`); all are launchable from the Test Launch page:

```bash
# Manual Process (wait node): ingest -> info -> infoInfo -> fusion-suggestion (flow-engine wait)
curl -s -X POST http://localhost:30081/ingest -H 'Content-Type: application/json' \
  -d '{"flow":"info","wait_timeout_ms":120000}'
# => taskid=<taskid>; Fusion creates the 30185 to-do; wait id is wait:<taskid>:node-info-assessment-wait
curl -s -X POST http://localhost:30185/confirm -H 'Content-Type: application/json' \
  -d '{"taskid":"<taskid>","candidate_id":"S1"}'
# => 30185 calls engine /complete; engine records WaitCompleted, emits decision -> fusion-info -> /publishInfo + /distributeInfo

# Batch Process (foreach node): ingest -> fanout-request -> N x fanout-item -> fanout-done
curl -s -X POST http://localhost:30081/ingest -H 'Content-Type: application/json' \
  -d '{"flow":"batch","fanout_tag":"fanout-request","items":[{"sku":"A"},{"sku":"B"},{"sku":"C"}]}'
# => 3 fanout activity tasks, FanoutStarted/FanoutCompleted history, aggregated after-join call

# Resilience Process (retryable foreach): ingest -> resilience-request -> N x resilience-item (each: timeout 1500ms, retry 4) -> resilience-done
curl -s -X POST http://localhost:30081/ingest -H 'Content-Type: application/json' -d '{
  "flow":"resilience","fanout_tag":"resilience-request",
  "items":[
    {"sku":"SKU-FAST","qty":1},
    {"sku":"SKU-FLAKY","qty":2,"fail_times":2,"fail_status":503},
    {"sku":"SKU-SLOW","qty":3,"slow_ms":2500,"slow_times":1}
  ]}'
# recover: SKU-FLAKY is retried after two 503s; SKU-SLOW records ActivityTaskTimedOut (in_doubt)
# then succeeds on a retry whose Idempotency-Key matches and returns deduplicated:true.
# Replace the last item with {"sku":"SKU-REJECTED","qty":1,"fail_times":1,"fail_status":409}
# to see a non-retryable business rejection fail fast without retry.
```

Tags for these flows: `fanout-request` / `fanout-item` / `fanout-done` (Batch Process) and `resilience-request` / `resilience-item` / `resilience-done` (Resilience Process); Manual Process reuses `fusion-suggestion` as the wait trigger. Because flow-agent rewrites `/output/{tag}` to the engine endpoint, the demo passes the incoming tag in the body field (`fanout_tag`); a route may equivalently pass it as `?tag=` or a caller may set `x-sigilflow-tag`. The `/resilience/flaky` endpoint on the listener (`Order Service`) is a demo-only handler that simulates transient 503s, a slow in-doubt call and a 409 business rejection; it tracks attempt counts and applied side effects per `Idempotency-Key` in memory so retries dedupe (`deduplicated:true`).

## Tests

```bash
go test ./...
```

> Custom headers do not automatically form B3/W3C parent-child relationships; the business tracing service should aggregate by `taskid`, or map these headers to standard trace context.

## High availability

SigilFlow separates **engine-level multi-replica safety** from the **single-node demo stack**. Do not treat `scripts/quickstart.sh` or `demo/k8s` as an HA deployment.

| Layer | Status | Details |
|---|---|---|
| `flow-engine` (authoritative workflow state) | Multi-replica safe, **verified with 2 replicas** | No leader election: `activity_tasks`, `decision_inbox`, `schedules`, `dispatch_outbox`, `compensation_tasks` and node-retry rows are claimed with `FOR UPDATE SKIP LOCKED`; Kafka events are split across consumer group `flow-engine`; `cancel_requested_at` propagates cancellation to every replica; `/readyz` + `/livez` and graceful SIGTERM draining support rolling updates. PostgreSQL is the authoritative state (`/api/v1/workflows/*`) and is identical across replicas. |
| Tracing read model (`/api/v1/flows/*`, Task Tracking UI) | **Per-replica local — not shared** | Each replica builds its own read model from the Kafka partitions it consumes and persists it to `-state` (`emptyDir` in the demo). With more than one replica, a flow can appear as `running` or `404` on one Pod while being `cancelled` on another; a cancel performed on one Pod only updates that Pod's read model immediately, even though the PG execution is cancelled on all replicas. For multi-replica deployments, back the UI read model with PostgreSQL or route UI reads to a single replica. |
| Shipped demo manifests | **Single-node only** | Every Deployment has `replicas: 1`; PostgreSQL is a single-replica Deployment on a `hostpath` PVC (`strategy: Recreate`); Kafka is a single KRaft broker with `emptyDir` storage (data is lost on Pod replacement); Nacos runs standalone with embedded Derby and no auth; fixed NodePorts and `storageClassName: hostpath` assume one node. |
| Demo business services | Pod-local state — scale with care | Info Algorithm's merge coalescer, `info-assessment-service` (`-assessment-store` on a `ReadWriteOnce` PVC) and `review-service` (`-review-store`) keep local state; adding replicas requires moving that state to a shared store. |
| Config seeding | Minor concurrent-start caveat | `-seed-configs` only writes keys missing from Nacos, but has no compare-and-set; simultaneous first boots of several replicas may publish the same default key more than once. |

**Multi-replica verification**: with 2 `flow-engine` replicas (including a Pod kill mid-batch), every flow reaches the `fusion-suggestion` gate with contiguous history, zero duplicate `(workflow, event_type, tag, event_id)` rows, identical `/api/v1/workflows/*` status/cancel reason/history on both Pods, no unexpected error logs, and `/readyz` returns 503 while the terminating Pod drains. The only divergence is the per-replica tracing read model described above.

To deploy HA, replace the demo infrastructure with managed or replicated PostgreSQL, a 3+ broker Kafka cluster and a Nacos cluster backed by external MySQL with authentication; then scale `flow-engine` to 2–3 replicas, move the business services' local state out of Pods, and make the Task Tracking read model PG-backed (or pin UI reads to one replica). Replace fixed NodePorts with an Ingress/Service and add `NetworkPolicy` isolation (see [Enabling authentication and safe rollouts](#enabling-authentication-and-safe-rollouts)).

## Production Readiness Recommendations

- Replace the demo Nacos standalone (embedded Derby, no auth) with a production deployment: replicated Nacos, external MySQL, authentication and namespace isolation. Keep local caches and defaults in business services so a config center outage cannot block the orchestration chain.
- Put route config into a CRD (`FlowRoute`); each Pod's flow-agent watches its own namespace.
- Add local disk buffering + retries to the collector to avoid losing events during brief MQ unavailability.
- Redact and length-limit body content; report only necessary fields.
- Have the entry proxy sanitize headers such as `taskid` to prevent spoofing.
- Run dependency-graph cycle detection on tag configurations to avoid self-loops in flows.

### Enabling authentication and safe rollouts

The demo manifests keep authentication off so `scripts/quickstart.sh` works out of the box. To secure a deployment:

1. Pass `-api-token=<secret>` (or `SIGILFLOW_API_TOKEN`) and optionally `-tenant-tokens=tenantA=tokenA,tenantB=tokenB`, `-require-tenant`, `-tls-cert` / `-tls-key` to `flow-engine`. Probes (`/livez`, `/readyz`, `/healthz`), `/metrics` and the static UI files remain open so Kubernetes probes and the login shell still work; every `/api/v1/*` call requires a valid Bearer token.
2. Open any management page and click **Auth** in the top bar. Enter the Bearer token (or the tenant's bound token) and, when using tenant tokens, the tenant name. Credentials live in `sessionStorage` for that browser tab only and are sent to the same origin on every `/api/v1/*` request, including the SSE stream (`/api/v1/stream` uses a fetch-based client because `EventSource` cannot send headers). A 401/403 turns the Auth button red.
3. **Backend-to-backend calls**: `-api-token` applies to all `/api/v1/*` requests regardless of caller. If you enable it, the demo services that call the engine (`resume.go` `/api/v1/pending-tasks*`, `merge.go` `/api/v1/flows/merge`, `branch.go` `/api/v1/workflows/...`, and `info-assessment-service` via `-engine-url`) must send the same token. Alternatively keep the engine open inside the cluster, put authentication at the Ingress edge, and add a Kubernetes `NetworkPolicy` restricting ingress to `flow-engine`, PostgreSQL, Kafka and Nacos to trusted Pods.
4. **Health probes and shutdown**: the manifest uses `/readyz` for readiness (checks configured PG, Kafka and Nacos; fails immediately while draining) and `/livez` for liveness (process-only, so a brief dependency outage never restarts the Pod and kills in-flight workflows). On SIGTERM the engine flips `/readyz` to `503 draining`, waits `-shutdown-delay` (default 2s) for endpoint propagation, then drains in-flight HTTP requests for up to `-shutdown-timeout` (default 15s), closes the SSE stream, stops Kafka consumption, flushes state and finally closes PostgreSQL. `terminationGracePeriodSeconds: 45` gives this room to complete.

## Contributing

Contributions are welcome via fork + Pull Request. See [CONTRIBUTING.md](CONTRIBUTING.md)
for the development workflow, test commands, commit/privacy guidelines, and PR checklist.
Please follow our [Code of Conduct](CODE_OF_CONDUCT.md) and report security issues
privately as described in [SECURITY.md](SECURITY.md).

## License

Copyright 2026 Felix Wu.

Licensed under the Apache License, Version 2.0 (the "License"); you may not use
this project except in compliance with the License. You may obtain a copy of the
License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software distributed
under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.

See [LICENSE](LICENSE) for the full license text and [NOTICE](NOTICE) for the
attribution notices. Source, configuration, and documentation files carry an
`SPDX-License-Identifier: Apache-2.0` header alongside the
`Author: Felix Wu` attribution.

