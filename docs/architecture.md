<!-- Author: Felix Wu -->
<!-- Copyright 2026 Felix Wu -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# SigilFlow: Business Orchestration and Tracing Architecture Design

## 1. Architecture Positioning

SigilFlow keeps the zero-intrusion HTTP tag contract and puts a central flowchart-controlled
workflow engine behind it. The system is three cooperating layers:

| Layer | Role | Responsibility |
|---|---|---|
| Data plane | Go `flow-agent` in each Pod | Serves `/output/{tag}`, resolves routes/conditions/weights, passes through `taskid/spanid/parent-spanid`, and reports every hop (proxy + collector → Kafka + PostgreSQL → engine) |
| Workflow control plane | `flow-engine` workflow engine + PostgreSQL 16 tables | Owns `workflow_executions`, append-only `workflow_history` and the unified `activity_tasks` queue; resolves each hop against the `catalog-k8s` flowchart; decides and emits engine-owned tags (retry, timer, Saga commit/compensation) through `/output/{tag}` |
| Declarative configuration | Nacos (`catalog-k8s`, `routes-k8s`, `node-modes`, …) | Stores the flowchart, REST interfaces, tag routes and node modes; hot-reloaded, never schedules anything itself |

In one sentence: **business services only execute business logic and emit `/output/{tag}` —
there is no SDK and no workflow code to write; the Pod-local proxy delivers, and the flowchart-driven workflow
engine owns history and decides every engine-orchestrated step.**

### 1.1 Zero Code Intrusion Contract

- A business service exposes ordinary REST endpoints and calls `/output/{tag}`. It does not
  import a workflow SDK, does not implement workflow/activity functions, and does not need to
  know the whole graph.
- The engine never proxies business request bodies. It receives small hop reports and emits
  small control tags; payloads stay on the decentralized proxy data path.
- Reliable retry and compensation still require business-side idempotency keys and undo
  endpoints (`/saga/undo`); that is a distributed-call contract, not code intrusion.

### 1.2 Tag Model

The registry (`catalog-k8s`) declares the Manual Process (graph `flow-manual`, launch marker `info`) as five tags with no hidden nodes, plus the Saga Process tags and the Timer Process delayed-delivery tags. The Manual Process's last tag **fans out** to two downstream services.

```
Manual Process:
              Ingestion -info-> Info Algorithm -infoInfo-> Fusion (Suggest)
              -fusion-suggestion-> Workflow Engine · Wait for Manual Decision -decision-> Fusion (Fused)
              -fusion-info-> Info Assessment (Online)   [x-fanout: assessment]
              -fusion-info-> Distribution (END)                [x-fanout: distribution]
        External actor: Info Assessment 30185 (POST /assessments, POST /confirm -> wait /complete)

Saga Process:
              Ingestion -reserve-stock-> Inventory -charge-payment-> Payment
              -redeem-coupon-> Coupon -confirm-order-> Order (END)
              and its compensation chain trigger-compensation -> restore-coupon ->
              refund-payment -> release-stock -> compensate-order.

Timer Process:
              Ingestion -timer-request-> flow-agent -> flow-engine (persist activity_tasks kind=timer)
              flow-engine -timer-fired-> Order Service /timer/due (END)
              optional: flow-engine -timer-cancelled-> /terminated (END)
```

The Timer Process is owned by `flow-engine`: the route sends `timer-request` to
`timer-request` tag and calls `POST /api/v1/timers/request`,
which persists one durable row in the unified PostgreSQL `activity_tasks` queue
(kind `timer`). The single workflow engine scan loop claims due activities with
`FOR UPDATE SKIP LOCKED` and emits `timer-fired` (or `timer-cancelled`) via the
replay gateway's flow-agent proxy, resuming the Order Service. There is no separate timer
table or standalone timer scanner.

The two terminal connections share one output tag and are separated by an `x-fanout` header condition; the scheduler turns them into two conditional targets in `routes-k8s`. Fusion's `/fuseDecision` handler issues both calls concurrently from the same parent span, each with a distinct span id and a `fanout_target` body field (`assessment` / `distribution`), so Task Tracking can resolve the exact service and REST interface per call. `/publishInfo` publishes the fused intelligence and `/distributeInfo` dispatches it; neither emits another tag, so the 2xx responses on the terminal tag complete the flow.

The entry point reads `flow` from the JSON body (`info` is the default; `saga` selects the Saga Process chain, `timer` / `batch` / `resilience` select their respective chains) and the marker is preserved by every hop, so each service can pick its chain-specific output tag. No body `match` conditions are needed to select a chain. The semantic loop is: pre-fusion publishes `candidateInfo`, the engine persists a durable `wait` node and Fusion creates the to-do on the external Info Assessment console; after an operator confirms, the engine emits `decision` and fusion emits `fusionInfo` twice in parallel. `-await-tags=fusion-suggestion,timer-request` prevents waiting flows from being marked stale; each chain's last tag completes its own flows. Progress is counted in flowchart stages, so the two parallel calls never turn `5/5` into `6/5`.

### 1.3 The Demo as a Reference Implementation

`demo/` is a **runnable sample**, not part of the engine (`cmd/` + `internal/`). It ships its
own eight binaries, `internal/demosvc`, twelve K8s manifests and a cold-start config seed. Its
purpose is to make the architecture above observable: a flow is driven by output tags and
per-Pod routes only, `taskid/spanid/parent-spanid` lineage survives every hop, and a human
decision can be inserted into a distributed chain without introducing a central scheduler.

The primary reference flow is the Info chain in §1.2 —
`info → infoInfo → fusion-suggestion → decision → fusion-info`. It has five stages
and six calls, because the terminal tag fans out to `/publishInfo` and `/distributeInfo` in parallel under
`x-fanout` header conditions. The Saga Process reuses the same model for a Saga transaction with
stock, payment and coupon services plus its compensation chain. The manual confirmation gate shows
the division of labour: `POST /assessSuggestion` buffers `(taskid, spanid, parent-spanid, body)` in
the assessment service's PVC-backed local queue and emits nothing; the engine records the
`ActivityTaskCompleted` history event at `fusion-suggestion` and waits. `POST /confirm` lets the
service emit `*-decision` with the buffered span as parent; the engine records that hop and
continues along the flowchart.

Minimal usage (full walkthrough in `README.md` → "Demo Guide"):

```bash
# 1. Deploy the manifests in dependency order: kafka, nacos, postgres,
#    demo-services, info-info, flow-engine.
# 2. Start a flow (omit "flow" for the Manual Process, or use "saga" for the Saga Process).
curl -X POST http://localhost:30081/ingest -H 'Content-Type: application/json' \
  -d '{"source":"k8s","order_id":"EL-1"}'
# 3. Confirm the buffered candidateInfo on http://localhost:30185/ (or POST /confirm).
curl -X POST http://localhost:30185/confirm -H 'Content-Type: application/json' \
  -d '{"taskid":"<taskid>","candidate_id":"S1"}'
# 4. Verify five stages / six calls and the span chain on http://localhost:30190/.
curl -s http://localhost:30190/api/v1/stats
```

The fixed NodePorts are 30190 (flow-engine UI/API), 30081 (ingest), 30185 (active assessment
confirmation) and 30848/30849 (Nacos). The README's Demo Guide
contains the full service/endpoint table, the two chain diagrams, `routes-k8s` targets,
manifest apply order, re-run / `/registry` / `/config` / `/resume` / load-test instructions and a
troubleshooting table. §8 below is the minimal no-K8s verification path.

---

## 2. Architecture Model

### 2.1 Layer responsibilities

| Layer | Role | Responsibility |
|---|---|---|
| Data plane | Go `flow-agent` in each Pod | Serves `/output/{tag}`, forwards by route table, passes through `taskid/spanid/parent-spanid`, and reports every hop (proxy + collector → Kafka + PostgreSQL) |
| Workflow control plane | `flow-engine` workflow engine + PostgreSQL tables | Owns `workflow_executions`, append-only `workflow_history` and the unified `activity_tasks` queue; resolves every hop against the `catalog-k8s` flowchart; decides and emits engine-owned tags through `/output/{tag}` |
| Declarative configuration | Nacos (`catalog-k8s`, `routes-k8s`, `node-modes`, …) | Stores the flowchart, REST interfaces, tag routes and policies; hot-reloaded, never schedules anything |

### 2.2 Shared configuration and per-Pod delivery

Each Pod runs one `flow-agent` container (Go L7 proxy + trace collector). It reads `routes-k8s` and `catalog-k8s` from the config center (with a local cache and `-routes` file fallback) and hot-reloads its in-memory route table atomically. An agent failure affects only that Pod, and a config-center outage does not remove routes.

### 2.3 Delivery vs. orchestration boundary

Hop delivery is per-Pod (each flow-agent routes locally; there is no runtime central router for business hops). The flowchart is a single shared source in `catalog-k8s`, and the authoritative workflow state lives in PostgreSQL under `flow-engine`. Conditional routing in the proxy is a stateless per-request decision on header/body; cross-request state, timers, retries, fan-out joins and compensation are driven by the workflow engine from the flowchart and history.

### 2.4 Optional Linux eBPF L4 Guard

`flow-agent` is the required L7 data plane and runs on any platform that can run Go and Docker. On Linux nodes, an optional `flow-bpf` DaemonSet (`demo/k8s/flow-bpf.yaml`) attaches a `cgroup/connect4` eBPF program to the Pod cgroup root. It inspects TCP `connect()` destination `(user_ip4, user_port)` and checks a per-cgroup allowlist map; a miss returns 1 in observe mode (default) or 0 (`EPERM`) in enforce mode.

- **Kernel requirements**: Linux **>= 5.10**, cgroup v2, `/sys/fs/bpf` (bpffs), and `CAP_BPF` (or `privileged`). The bytecode is assembled directly with `cilium/ebpf/asm` from stable `bpf_sock_addr` field offsets; no clang, BPF CO-RE or BTF is required. Non-TCP connections are passed through.
- **macOS**: XNU has no Linux eBPF. On macOS with Docker Desktop, the Go proxy runs unchanged inside the Linux VM; `flow-bpf` detects the missing kernel/cgroup interfaces, logs that the guard is unavailable, and exits cleanly without affecting the demo. Full eBPF enforcement requires a Linux host or Linux nodes with kernel >= 5.10 and cgroup v2.
- **Scope**: the eBPF guard is L4 egress policy and kernel-level connection filtering; L7 tag routing, condition/weight selection, body capture, redaction and trace reporting remain in the Go `flow-agent` proxy.
- **Counters**: a per-CPU `flow_stats` `PerCPUArray` map (index 0 = allowed, 1 = missed TCP connects) is summed by `Guard.Stats()` and served as `GET /metrics` (`sigilflow_bpf_connects_total{result="allowed"|"missed"}`) and JSON in `GET /healthz` on `:18082`.

### 2.5 Flowchart-Controlled Scheduling Model

The flowchart is the orchestration authority; this section states what "controlled by the flowchart" means operationally.

**The flowchart is the orchestration authority.** `catalog-k8s._flows` defines every node and
edge (`from`, `to`, `tagId`, `interfaceId`, `conditions`). The engine resolves every reported hop
to an `edge_id` and target node, derives `next_graph_tags` from outgoing edges, and records both
on the history event and the execution row.

| Responsibility | Location | Central? |
|---|---|---|
| Flowchart (who calls whom, which tag) | `catalog-k8s._flows` (Nacos) | Shared declarative data |
| Hop delivery | Go `flow-agent` L7 proxy | No (per-Pod) |
| Hop reporting | flow-agent proxy → collector → Kafka → workflow engine | Data path per Pod |
| Authoritative workflow state | PostgreSQL `workflow_executions`, `workflow_history` | Yes — the engine owns it |
| Engine-owned steps (retry, timer, Saga, compensation) | `RunWorkflowEngine` loop + unified `activity_tasks` + domain tables | Yes — claimed with `FOR UPDATE SKIP LOCKED` |
| Cross-Pod UI | flow-engine read model from Kafka | Yes — rebuilt from history/PG |

Design rules:

- **Ordinary node:** the business service emits the next tag; the engine validates the
  hop against the flowchart edge and appends it to history. **No code change.**
- **Workflow-owned node** (`serviceId` = `svc-workflow`): the engine drives the step. Timers
  become `TimerStarted` history + `activity_tasks` (kind `timer`); Saga decisions and reverse
  compensation are recorded as history events, with Saga decisions emitted through the same
  unified activity queue (kind `saga`) and compensation retries in durable `compensation_tasks`.
  Every emission still goes through `/output/{tag}` so it is traced.
- **One adaptive engine loop:** `RunWorkflowEngine` ticks every 250 ms while authoritative
  queues have work, then relaxes to 1.5 s after four empty scans; `Wake()` from inbound trace
  events, launches and cancels returns it to 250 ms immediately. Stale-claim recovery (60 s
  leases) runs on a separate 5 s ticker. The same loop runs the unified activity queue, node
  retry, Saga coordination and compensation.
- **History is append-only and idempotent:** unique `(workflow_id, run_id, event_id)` with
  deterministic event ids (`spanid:phase:tag`), so duplicate Kafka delivery is ignored.
- **Flowchart-owned node types:** besides `serviceId: svc-workflow` boxes, a node can set
  `type: "foreach"` (dynamic fan-out) or `type: "wait"` (external completion). A `foreach` node
  extracts a runtime JSON array (`config.items`, e.g. `$.items`), persists one `fanout_runs` row
  plus per-item rows, enqueues `N` deterministic `activity_tasks` (`fanout:<taskid>:<node>:<i>`)
  emitted on its `each` edge, and joins them (`join: all|any`) before emitting the aggregated
  result once on its `after` edge (`FanoutStarted` / `FanoutCompleted` / `FanoutFailed`).
  A `wait` node persists one `kind='wait'` activity with a deadline and is never emitted through
  Engine API: external actors complete, fail or heartbeat it via
  `POST /api/v1/workflows/{id}/activities/{taskId}/complete|fail|heartbeat`; completion records
  `WaitCompleted` and emits the outgoing edge (conditional edges match the completion body),
  expiry records `WaitTimedOut` and fails the execution.
- **Flowchart hot reload with version pinning:** `catalog-k8s` is watched; each new execution
  pins `graph_version` (content hash) and `graph_snapshot` on `workflow_executions`, so in-flight
  runs keep resolving edges and policies against the flowchart they started with even across
  engine restarts and catalog edits, while canvas changes apply to new executions immediately.
- **Durable decisions and dispatch:** inbound hop reports are acknowledged into `decision_inbox`
  before Kafka offsets commit and retried with backoff; `dispatch_outbox` commits the
  `ActivityTaskScheduled` history fact together with each activity task before any proxy emission
  `/output/{tag}` call, settling activity, outbox and completion history atomically.

**Design rationale — why the dispatch intent is persisted first:** Kafka retention and offset
replay already guarantee that an inbound hop report is not lost when PostgreSQL is unavailable
(`awaitDecisionHooks` retries `OnTraceEvent` → `EnqueueDecision`; the offset is committed only
after the insert succeeds). That guarantees *liveness*, not *safety*. The outbound hop is an
external HTTP side effect with no distributed transaction across PostgreSQL, Kafka and the
business service, so replay can re-deliver a trigger but cannot undo a call that already
happened. If the engine emitted `/output/{tag}` first and PostgreSQL failed before recording
`ActivityTaskScheduled`, recovery would either execute the downstream step twice or leave a
history hole that never completes. Committing `activity_tasks`, `ActivityTaskScheduled` and
`dispatch_outbox` in one transaction (`EnqueueActivity`) closes that window: a PostgreSQL
outage aborts the transaction before any call is emitted, and replay re-decides from durable
state. `Idempotency-Key: <activity-task-id>` on retries complements this for business
endpoints, but cannot replace it for non-idempotent effects or for the engine's own history,
fan-out joins and cancellation state.

Query and control API:

| Method & path | Purpose |
|---|---|
| `GET /api/v1/workflows` | List execution states (`limit`, `status`, `tenant_id`, `since`/`until`, `offset`; keyset `cursor` + `next_cursor` for deep pages via `workflow_executions_updated_idx`) |
| `GET /api/v1/workflows/{taskid}` | Describe execution + ordered history + activities + `fanouts` + `next_graph_tags` |
| `GET /api/v1/workflows/{taskid}/history` | Append-only event history |
| `GET /api/v1/workflows/{taskid}/activities` | Unified activity tasks |
| `POST /api/v1/workflows/{taskid}/signal` | Unified control (`cancel`, `timer-cancel`, …); appends `SignalReceived` first |
| `POST /api/v1/flows/{taskid}/cancel` | Canonical unified cancel endpoint (tracking page and ops page buttons both call it): read model + `flow_calls` + durable execution/activities/dispatches/timers/children |
| `POST /api/v1/workflows/{taskid}/cancel` | Alias of the single unified cancel handler; cancels the durable execution, pending activities/dispatches/timers, child workflows and the tracker read model (operator `reason` becomes `last_error`) |
| `POST /api/v1/fanout/request` | Entry command for a `foreach` node: expands the runtime items array into `N` durable activities |
| `POST /api/v1/waits/request` | Entry command for a `wait` node: persists a durable wait activity with a deadline |
| `POST /api/v1/workflows/{id}/activities/{taskId}/complete\|fail\|heartbeat` | External completion / failure / lease extension for a pending wait |
| `POST/GET /api/v1/schedules`, `GET/DELETE /api/v1/schedules/{id}`, `POST …/pause\|resume` | Durable interval/cron schedules that launch flows through the same `/ingest` listener |

**Reliability controls:** each flowchart edge can carry `timeoutMs` and a
`retry {maxAttempts, backoffMs, maxBackoffMs, retryableStatus, nonRetryableStatus}` policy; the
engine runs each attempt under its own deadline, records `ActivityTaskTimedOut` (`in_doubt: true`)
for timeouts, retries only retryable statuses (default 5xx/408/425/429, other 4xx terminal) with
exponential backoff and sends `Idempotency-Key: <activity-task-id>` on every attempt (the
lineage `taskid` header remains the workflow id). A flow-level
`timeoutMs` yields `WorkflowExecutionTimedOut` / `timed_out`. Maintenance runs once a minute:
running histories above `-max-history-events` get a `WorkflowExecutionContinuedAsNew` snapshot and
their older events truncated; closed workflows older than `-history-retention` are archived to
`-archive-dir` (optional) and purged. Schedules are claimed with `FOR UPDATE SKIP LOCKED` and a
lease, so they survive restarts and multiple engine replicas cannot double-launch a slot.

**Sample flows in Test Launch:** the `/launch` page offers **Manual Process** (a human-in-the-loop
`wait` node: `fusion-suggestion` routes to `flow-engine
/api/v1/waits/request`, Fusion synchronously creates the to-do at `info-assessment-service` 30185,
and the operator's `/confirm` calls the engine's wait `/complete` to emit `decision`;
`node-info-assessment-wait.config.externalActor` annotates that external actor on the diagram
and links to its console, including `?taskid=` from Task Tracking), **Batch Process** (`foreach`
over generated items) and **Resilience Process** (a retryable `foreach`: one item is 503 twice and
retried with backoff, one sleeps past the 1500 ms edge timeout so the engine records
`ActivityTaskTimedOut` and retries with the same `Idempotency-Key`, and the `reject` scenario
returns a non-retryable 409 that fails fast). The listener's `/resilience/flaky` handler simulates
those responses and dedupes retries by `Idempotency-Key`. The page also creates and manages
interval/cron Schedules for any flow, sending the same sample markers/items through the normal
`/ingest` path.

**Operations and recovery:** the `/ops` page exposes the engine's durable queues. Dead-lettered
decisions (`decision_inbox.status='dead_letter'` after 25 attempts) stay queryable and can be
redriven; because the ack barrier already committed the Kafka offset, redrive is the only
recovery path. Cancellation persists `cancel_requested_at` so every replica aborts its own
in-flight HTTP calls on the next scan. Pause parks claims for a workflow, and reset to a history
event truncates later facts, drops later activities/dispatches and requeues the matching
decision. Optional `-tenant-tokens` binds credentials to tenants, launch requests accept an
idempotent `request_id`, and `/metrics` adds decision/dispatch latency histograms beside the
PostgreSQL gauge block.

**What this model still does not provide:** exactly-once delivery of external HTTP side effects
(workflow history is effectively-once via `decision_inbox` + `dispatch_outbox`, but retries still
reuse `Idempotency-Key` so business endpoints must dedupe), arbitrary code-level orchestration
(loops/conditions written in a general-purpose language), or a control plane that can be offline
while engine-owned steps run. In-flight flows pause when the engine is down and resume from
history; Temporal remains the better fit when complex orchestration logic must be written in
application code.

The demo in §1.3 is a concrete instance of this model: the Info chain, its manual gate, and a
Saga Process whose decisions and compensation are driven from the flowchart.

### 2.6 Data Plane Observability

Because the data plane is decentralized, per-hop signals are produced where the hop actually executes:

| Signal | Owner | Interface |
|---|---|---|
| Proxy metrics | `flow-agent` | `GET :18081/metrics` — Prometheus counters/histograms per `tag`/`target` (`sigilflow_proxy_requests_total`, `sigilflow_proxy_duration_seconds_bucket`) plus rate-limit, route-miss, retry, all-unhealthy fail-open, trace-report, sink and durable-record error counters |
| Passive target health | `flow-agent` | `-health-threshold` (default 3, 0 disables) and `-health-cooldown` (default 15s): consecutive 5xx/transport failures quarantine a `tag`/`target`; after cooldown one probe restores it; if all targets are quarantined the proxy fails open and increments `sigilflow_proxy_all_unhealthy_total` |
| Distributed traces | `flow-agent` | Optional `-otel http://otel-collector:4318` and `-otel-service`: injects W3C `traceparent` when absent and exports batched OTLP/HTTP JSON spans to `/v1/traces`; W3C trace ID derives deterministically from `taskid`, span ID from `spanid`/`parent-spanid`; off by default |
| L4 connection counters | `flow-bpf` | `GET :18082/metrics` and `/healthz` — allowed/missed TCP `connect()` decisions (`sigilflow_bpf_connects_total`) |
| Engine metrics | `flow-engine` | `GET /metrics` — PostgreSQL queue gauges, decision/dispatch histograms, audit events |

The three layers are complementary rather than redundant: `flow-agent` metrics and spans describe HTTP requests and route decisions, `flow-bpf` counters describe node-level TCP egress decisions, and `flow-engine` metrics describe workflow state progression.

---

## 3. Request and Trace Path

```mermaid
sequenceDiagram
    participant A as Subsystem A (App)
    participant P as flow-agent proxy (in Pod)
    participant L as flow-agent collector (in Pod)
    participant M as MQ (Kafka)
    participant T as Business tracing service
    participant B as Downstream subsystem B

    A->>P: POST /output/order-created<br/>taskid/spanid/parent-spanid
    P->>P: Resolve route, extract body fields, redact telemetry
    P->>L: POST /api/v1/trace-events (request phase, synchronous)
    L->>L: Synchronous PostgreSQL flow_calls write
    L->>M: Async publish (taskid as key)
    P->>B: Forward by target/service/rewrite
    B-->>P: 200 OK
    P->>L: POST /api/v1/trace-events (response phase, synchronous)
    L->>M: Async publish (taskid as key)
    M->>T: Consume events
    T->>T: Aggregate by taskid and show business progress
```

`flow-agent` reports once in the request phase and once in the response phase via a **synchronous** localhost HTTP POST to `127.0.0.1:18081/api/v1/trace-events` (1 s timeout). The synchronous report keeps request-phase events from being cancelled when the main request ends and the stream closes. The asynchronous decoupling happens in the collector's `Async` Kafka writer. See section 6.2, "Trace Event Delivery".

### 3.1 Responsibility for Header Generation and Propagation

Three key headers must be present on business-service requests to `/output/{tag}`:

| Header | Rule | Responsible party |
|---|---|---|
| `taskid` | Generated at the flow entry, unchanged end to end | Generated by the entry service; other services pass it through unchanged |
| `spanid` | A new value is generated each time a tag is emitted | The service emitting the tag |
| `parent-spanid` | The `spanid` of the hop that triggered this step | The service emitting the tag writes the current request's `spanid` into it |

**The proxy only reads and passes through; it neither generates nor rewrites.** The collector takes values from request headers and writes them into MQ events; if a business service does not carry them, the event fields are empty and the trace chain breaks. `internal/flowclient` in the repo is the Go reference implementation: `FromRequest(r)` obtains the current context, and `Output(ctx, tag, body, extra)` automatically sets the same `taskid`, a new `spanid`, and `parent-spanid = ctx.SpanID`. Other languages can simply set the headers following the same rules.

The JSON field in MQ events is `parent_spanid` (underscore), while the HTTP header is `parent-spanid` (hyphen).

---

## 4. Pod-Local Proxy Routing Model

`flow-agent` (`internal/flowagent/proxy.go`) is a single Go HTTP server per Pod. It serves `POST /output/{tag}` on `:10000` (default `127.0.0.1:10000` for local runs) and applies the hot-reloaded route table directly:

- **Route lookup**: exact `tag` match against enabled routes. Unknown tags return 404.
- **Overload gate**: a token bucket (`-output-rate-limit`, default 200 req/s per Pod) sheds excess `/output` calls with 429 before any downstream work.
- **Condition evaluation**: target `match` conditions are evaluated in configuration order, first hit wins; unconditional targets serve as weighted fallbacks (canary/AB).
- **Body-field promotion**: for `source: body`, flat top-level JSON string/number fields named by conditions are extracted into internal `x-flow-body-<field>` headers. Any `x-flow-body-*` header supplied by the client is discarded before forwarding and matching, preventing spoofing.
- **Health-aware selection**: targets quarantined by the passive circuit breaker (`-health-threshold`/`-health-cooldown`) are skipped by `pickTarget`; when all candidates are quarantined the proxy fails open so availability is preserved.
- **Forwarding**: path rewrite (`target.rewrite`), request body (up to 1 MiB in telemetry, full body forwarded), per-route timeout (`timeout_ms`) and retries (`retries`, retrying 5xx/transport errors only, never 429), and optional W3C `traceparent` injection when `-otel` is enabled.
- **Telemetry capture and redaction**: request and response bodies/headers are masked by `-redact-fields` / `-redact-headers` / `-capture-body` before reporting; the forwarded payload is unchanged.
- **Reporting**: request and response `TraceEvent`s are POSTed synchronously to the in-Pod collector, which resolves `target_service`/`target_path` from the same route table, writes to PostgreSQL `flow_calls`, and publishes to Kafka; the collector also serves `GET /metrics` on `:18081` and optionally exports OTLP/HTTP spans.

---

## 5. Business Orchestration Service API / Config Format

Routes are managed through the config center REST API (`/api/v1/configs/{key}`) or a local JSON file:

```json
[
  {
    "tag": "order-created",
    "targets": [
      {
        "service": "order-service.default.svc.cluster.local",
        "port": 8080,
        "weight": 90
      },
      {
        "service": "order-canary.default.svc.cluster.local",
        "port": 8080,
        "weight": 10
      }
    ],
    "timeout_ms": 5000,
    "retries": 2,
    "enabled": true
  }
]
```

`targets` supports weights, directly enabling canary/AB; `rewrite` is optional and rewrites `/output/{tag}` to the path the downstream expects.

### 5.1 Conditional Branching

Conditional branching also lives in the rules and needs no central scheduler. Each target can carry a `match` array whose fields are combined with AND:

| Field | Description |
|---|---|
| `source` | `header` (default) or `body` |
| `name` | Header name (case-insensitive) or top-level body JSON field name |
| `op` | `eq` / `ne` / `contains` / `prefix` / `suffix` / `regex` / `in` / `not_in` / `exists` / `not_exists` |
| `value` / `values` | Single-value operations use `value`; `in`/`not_in` use `values` |

Evaluation rules in `flowagent.pickTarget`:

- Without `match`, targets are selected by `weight` (canary/AB).
- With `match`, conditional targets are evaluated in configuration order, first hit wins; unconditional targets are appended as fallbacks. Without a fallback, a 404 is returned.
- For `source: body`, the proxy extracts top-level JSON string/number fields named by conditions into `x-flow-body-<field>` and discards any client-supplied `x-flow-body-*` headers. Only flat fields are supported, not nested paths or JSON arrays.
- All operators (`eq`, `ne`, `contains`, `prefix`, `suffix`, `regex`, `in`, `not_in`, `exists`, `not_exists`) are implemented directly in `flowagent.matchOne`.

**Boundary**: conditional branching is a stateless per-request decision that only looks at the current call's header/body. It can express "route high-priority traffic to another algorithm service"; cross-request state logic such as waiting for previous results, parallel branch aggregation and failure compensation is driven by the workflow engine from `catalog-k8s` and PostgreSQL history.

**Boundary for storage-type calls**: calls like data persistence that complete synchronously and do not need to participate in flow decisions should be treated like a "hard disk" — the business service calls the data service's K8s Service directly, without going through `/output/{tag}`, proxy routing, or MQ events. Data management does not appear in the orchestration topology, produces no `tag`, and does not participate in flow aggregation by `taskid`.

**Boundary for manual steps**: manual review does not require a BPMN engine; in Manual Process it is modeled as an engine-owned `wait` node. Fusion emits `fusion-suggestion`, which the proxy routes to `flow-engine /api/v1/waits/request`; after persisting the `activity_tasks` row (`wait:<taskid>:node-info-assessment-wait`), Fusion creates the to-do on `info-assessment-service` (30185) and the engine owns the deadline, timeout and continuation. After a human confirms on that page, the console calls the engine's `/complete` with the merged decision body, and the engine emits `decision` as a continuation activity to Fusion `/fuseDecision`. The tracing service uses `-await-tags fusion-suggestion` to avoid mistaking long human waits for `stale`; the decision outcome is placed in the header/body, and the conditional branching from 5.1 can be reused directly to decide the next step.

---

## 6. Headers and Trace Events

### 6.1 Header Pass-Through

The proxy forwards all request headers to the selected target; `taskid/spanid/parent-spanid` are preserved unchanged. Client-supplied `x-flow-body-*` headers are stripped.

### 6.2 Trace Event Delivery

The `flow-agent` proxy reports separately in the request and response phases using a synchronous localhost HTTP POST to the in-Pod collector; the collector then decouples from the business path with an async Kafka writer:

```json
{
  "phase": "request",
  "tag": "order-created",
  "taskid": "t-1",
  "spanid": "s-1",
  "parent_spanid": "s-0",
  "method": "POST",
  "path": "/output/order-created",
  "status": "",
  "body": "...(up to 1 MiB; body_truncated marks any cut)...",
  "body_truncated": false,
  "headers": {"taskid": "t-1", "spanid": "s-1", "parent-spanid": "s-0", "x-fanout": "assessment"},
  "source_service": "order-app",
  "target_service": "info-assessment-service",
  "target_path": "/assessment",
  "pod": "order-app-7d9f8c9f45-x2k",
  "timestamp": "2026-11-30T12:00:00Z"
}
```

After receiving it, `flow-agent` resolves the downstream service and rewritten path from its `routes-k8s` table, writes the event **synchronously** to the PostgreSQL `flow_calls` work log, and also publishes it to the Kafka topic with `taskid` as the key; the business tracing service consumes Kafka and aggregates the full progress by taskid. Writing PG is best-effort from the business path's point of view: a database outage is logged but does not stop the Kafka trace copy or the orchestration chain, and `sql.DB` reconnects automatically.

The proxy serialises the **complete request header set**, not just the three flow headers, and reuses it for the response-phase event (HTTP response headers do not contain custom request headers). Captured bodies are capped at 1 MiB (`MaxCapturedBodyBytes`) and `body_truncated` records whether the body was cut. This is what makes the durable log replayable: a restarting service receives the exact headers, body and span identity of the original call.

#### Synchronous emit Chain and Timeouts

The demo's business calls form a synchronous blocking chain: one `emit` waits for the entire downstream chain to return, and each hop's `flow-agent` also delivers events synchronously. The longer the chain, the longer it takes, so the business services provide `-client-timeout` (default 5s), set to `30s` in the K8s manifests; route `retries` in `demo/k8s/*.yaml` is set to `0` to avoid duplicate events from timeout retries. **Production should switch to MQ-based asynchronous orchestration** rather than stacking long flows with a synchronous HTTP chain and relaxed timeouts.

> Note: custom `spanid/parent-spanid` are not treated as B3/W3C parent-child relationships by an OpenTelemetry tracer. They exist as tracing tags and MQ event fields; for a complete call chain, use standard trace context on the application side, or reconstruct the parent-child relationships by taskid in the tracing service.

### 6.3 Flow State Aggregation and Display

The business tracing service (`cmd/flow-engine`) is also the host of the workflow engine: it aggregates events across Pods, appends them to `workflow_history`, and drives engine-owned steps from the flowchart. Business-to-business hops already in flight can still complete if it is down, while timers, retries and compensation pause until it recovers.

- Kafka is partitioned by `taskid`; `flow-agent` writes with `taskid` as the key, so events for one flow are ordered.
- Aggregation rule: `request` + `response` with the same `spanid` merge into one `Step`; different spans become separate steps even if the tag is the same.
- Status determination: any step with non-2xx → `failed`; terminal tags in `-failure-tags` count as `failed` even when they return 2xx; a step whose tag is the last tag of any configured chain (`fusion-info` by default) returning 2xx → `completed`; otherwise `running`. The terminal tag fans out into two calls with distinct span ids, and either successful response completes the flow. For flows owned by the workflow engine, the terminal execution status mirrored from `workflow_executions` (`completed` / `failed` / `cancelled` / `timed_out`) takes precedence over step inspection: a retried edge legitimately leaves 503 attempts in the trace and a timed-out `wait` has no HTTP error hop at all. The engine chains (`fanout-request,fanout-item,fanout-done`, `resilience-request,resilience-item,resilience-done`) are built in, so their terminal tags complete the flow and reach 100% progress without extra `-pipeline` flags; outcomes that arrive before the tracker flow is hydrated from the PG call log are buffered and applied when the flow appears.
- Progress: computed from whichever chain the task's tags belong to, so the Info chain reaches 100% after its fifth **stage**. `-pipeline` accepts several `;`-separated chains; the first is exposed as the UI step-count pipeline. Step count is capped at the number of stages, so a fan-out adds calls but never turns `5/5` into `6/5`. `running` beyond `-stale-after` is marked `stale`, unless the current tag is listed in `-await-tags` (empty by default).
- The read model is kept in memory and optionally persisted periodically with `-state`; Kafka is the source of truth for the **display** read model, so an instance can be rebuilt by replaying from the topic (`-offset=first`). Both Kafka and `-state` use `emptyDir`, so they lose history on Pod replacement. Historical queries and crash recovery therefore use the PostgreSQL `flow_calls` table on a PVC (see section 6.5).
- The UI pulls lists/details via REST and receives change notifications via SSE; the frontend does no orchestration, only display.

### 6.4 Manual Re-run On Any Line

Each service node in the Task Tracking diagram also opens that service's own page at `/service/{id}`. The flow-engine proxies the registered cluster address through `/api/v1/service-page/{id}/` and injects a fetch shim so the console's absolute API paths stay on the flow-engine origin. AUTO services publish an intentionally empty default page; MANUAL services (Info Assessment) publish their operator console with pending work and confirm/approve actions. The Task Tracking header and stat row count running flows parked at non-leaf MANUAL nodes and offer an **Awaiting Human** filter; a second **Awaiting** filter and `⏳ Awaiting` badge cover flows parked on an engine-owned durable step (`wait` / `timer` / `foreach` entered via `fusion-suggestion`, `timer-request`, `fanout-request` or `resilience-request`), which render amber in the diagram and never as `failed` or `stale` while the engine wait is still pending. Automatic retry counts remain on the retried call's edge only.

An operator can re-execute a flow starting at **any diagram line** from Task Tracking. This is a management action, not a synthetic trace event: the flow-engine re-issues the recorded business call through the `/output/{tag}` proxy, so the proxy filter produces real request/response events and the downstream hops run exactly as in the original execution. The `↻ RUN` control sits on the line, not on the node: clicking a node only opens its service page, and replaying a line does not re-execute the node above it. A terminal node (the two final `/publishInfo` and `/distributeInfo` nodes) has no outgoing line, so no RUN is drawn there; that branch is replayed from its recorded call in Call Details.

- Each diagram line maps to the `/output/{tag}` call that travelled on it into the downstream node. The line from Info Assessment (Decision) to Fusion (Fused) carries `decision`, so its RUN re-emits the terminal tag and both fan-out branches execute. The terminal tag fans out into two calls sharing one tag; each line's `x-fanout` condition plus the recorded `fanout_target` body field select the right step. Call Details shows those two calls separately with a `fanout=...` badge, and `↻ Re-run here` replays only the selected branch because the recorded `x-fanout` is restored.
- `POST /api/v1/flows/{taskid}/replay` reads the step from the read model, keeps its `request_body`, generates a fresh `spanid` and `run_id`, preserves the original `parent-spanid`, and forwards `taskid` / `spanid` / `parent-spanid` / `x-fanout` to the proxy. The recorded body is merged with `replay_of`, `replay_from`, `replay_mode` and `replay_run`; because every hop merges (never replaces) the upstream JSON object, the markers survive the whole tail and the flow-engine labels the re-run.
- There is a single mode: the original taskid is **always** reused. When the first event with a new `replay_run` arrives, the flow-engine replaces only the calls that run actually re-executes: stages before `replay_from` always stay, and at/after the start stage the trim is scoped to the replay's `fanout_target`, so replaying one `fusion-info` branch keeps the sibling branch's call and events. A full re-run from Ingestion clears the whole flow. The task number therefore never changes.
- `flow-replay-gateway` is a ClusterIP Service exposing the `listen-service` Pod's flow-agent proxy (`10000`) and app port (`8080`). All Pod flow-agents watch the same `routes-k8s` dataId from Nacos, so any Pod's proxy can route any tag. Flags `-replay-output-url` / `-replay-ingest-url` tell the flow-engine where to deliver the call; they default to `127.0.0.1:10000` and `127.0.0.1:8080/ingest` for local demos.
- A replay from a middle node stores only the remaining calls of that run (for example from `infoInfo`: `infoInfo → fusion-suggestion → decision → fusion-info`), each with a fresh spanid. Earlier hops stay in the read model, so Call Details shows the original upstream chain plus only the latest tail rather than an accumulating history. PostgreSQL still retains every hop as the durable work log. The periodic PG reconciliation (`ReloadMerges` → `hydrateMissingRows`) only folds back gaps belonging to the current run or its preserved upstream hops; it never lets an older `replay_run` reset the current run or trim away already executed upstream steps.
- The tracking diagram keeps the current task selected after RUN is clicked. Clicking `↻ RUN` or `↻ Re-run here` shows an immediate toast with a spinner and a follow-up success/error toast, and clears the old Call Details from the selected call onward so stale payloads are never shown for the new run. Once the run reaches a terminal state, nodes not executed by the latest partial run render as **Not executed** (grey, dashed border), including the injected call's upstream node. A conditional fan-out connection is coloured only when the recorded `fanout_target` names that branch, so replaying one terminal call does not colour its sibling.

#### 6.4.1 Cross-task merge (fan-in) and its replay boundary

The Info Algorithm can combine several independent tasks that describe one target. The service buffers `/processInfo` calls for `max_wait_ms` (Pod-local, one replica), then a Go decider—not a static Nacos rule—selects the tasks to merge; it may decline. The `merge` block in the `info` dataId only supplies bounds and the match key. If no `group` / `group_id` is present, tasks are emitted individually.

The chosen **survivor** emits one `infoInfo`; other **members** end at their inbound `info` and emit nothing. The survivor's taskid is reused. Before emitting, the service calls `POST /api/v1/flows/merge`; the flow-engine writes two PostgreSQL tables (`flow_merges`, `flow_merge_members`) and marks members `merged` in its read model. Merge markers travel in the business body through `WithJSONFields`, so no downstream service changes are needed. On flow-engine startup, `ReloadMerges()` re-applies all PG facts because Kafka and `-state` are on `emptyDir`. The tracking UI renders the full flow diagram for both roles; the merge node has clickable square links to the counterpart task(s), so a survivor reaches every absorbed member and a member reaches its survivor in one click.

Replay is deliberately restricted: a member is terminal and every replay entry returns 400; a survivor is only allowed to start at `merge_next_tag` (`infoInfo`) or later, and `entry:true` is rejected. The server re-checks this in `replayBlockReason` with `Store.TagAtOrAfter`; the UI predicate is only a convenience. A survivor replay keeps `merge_id`, members and member statuses intact and adds a new `replay_run`.

### 6.5 Durable Work Log and Crash Resume

The Kafka trace copy and the flow-engine snapshot both live on `emptyDir`, so they are display-only and cannot support recovery after a Pod restart. The durable work log is PostgreSQL (`demo/k8s/postgres.yaml`, a Deployment with a `postgres-data` PVC): `internal/pgstore` creates `flow_calls` with `(taskid, spanid)` as the primary key and an index on `(target_service, status, created_at)`.

| Column group | Content |
|---|---|
| Identity | `taskid`, `spanid`, `parent_spanid` |
| Routing | `source_service`, `target_service`, `tag`, `method`, `path`, `target_path` |
| Replay payload | `headers` (jsonb, complete request header set), `body`, `body_truncated` |
| Outcome | `phase`, `http_status`, `status` (`pending` / `failed` / `claimed` / `completed`) |
| Lease | `attempts`, `leased_by`, `lease_until`, `last_error` |
| Time | `created_at`, `updated_at`, `completed_at` |

A request-phase event inserts `pending`; a 2xx response marks `completed`, a non-2xx `failed`. If downstream service B is down, the failed call remains in the table. `target_service` comes from the flow-agent's route table (including `x-fanout` conditions), so B can ask for exactly its own work.

Replay is **opt-in per service via its own Nacos dataId**, using a `resume` block: `{enabled, lookback, interval, max_attempts, lease_seconds}`. The `/resume` management page edits these keys through the flow-engine's `/api/v1/configs` proxy. With `enabled: false` (default) the service runs no worker.

Enabled services poll `GET /api/v1/pending-tasks?service=B&from=<lookback>`, then `POST /api/v1/pending-tasks/claim` (atomic lease, expired leases reclaimable), replay the recorded request to their own app on `127.0.0.1:8080<target_path>` using the original headers and body, and `POST /api/v1/pending-tasks/complete`. Because the original `spanid` is preserved, the resumed downstream hops chain to the same task and the flow-engine's read model is updated with a synthetic 200 response event injected by the complete handler. `GET /api/v1/pg/rows` dumps the table for the management page; `GET /api/v1/pg/stats` summarises it.

This is a durable-work-queue pattern, not a distributed transaction: the business call and the trace record are not atomic, so a crash between them can lose a record; replay must be idempotent, which the `(taskid, spanid)` key and the lease enforce. `pgstore.Open` never fails startup on a transient PG outage — `sql.DB` reconnects and schema creation is retried in the background — so a database restart cannot crash-loop the tracing chain.

**Durability boundary.** The flow-engine's `-offset=first` consumer rebuilds its read model from Kafka on startup, but Kafka is also an `emptyDir` in this demo: a broker or flow-engine Pod replacement clears the live view while `flow_calls` still holds every row. Task Tracking is therefore a live, best-effort view, not a durable history. The `Flow.Recovered` marker that reports a resumed flow as `completed` is likewise in-memory (persisted only in the flow-engine's `emptyDir` snapshot), so a flow-engine Pod replacement can drop it even though the original upstream 502 step errors remain visible. PostgreSQL is the only authoritative recovery record. If historical views must survive restarts, back Kafka with a PVC (or an external broker), move `-state` to a PVC, and reconcile recovery markers from `flow_calls` rows with `attempts > 0` at flow-engine startup.

### 6.6 Registry-Driven Output Tags

Output tags are data resolved from the **Registry (`catalog-k8s`), the single authority**: every tag is globally unique and bound to a producer service, an emission slot and an optional flow (`*` means any flow). `internal/tagpolicy` holds the canonical producer/slot catalog and built-in fallbacks; `demo/internal/demosvc/registry_tags.go` parses `catalog-k8s` and resolves the tag at request time.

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

Resolution: `(producer service, endpoint, flow) → exact flow match → * / empty flow → built-in catalog default`. The Registry is hot-reloaded by every demo service through `configcenter.Client.Watch` / `OnChange`, so editing a tag takes effect on the next request without rebuilding or restarting. `GET /config` on a service exposes `effective_output_tags`; `GET /api/v1/registry/slots` serves the canonical producer/slot catalog; the `/registry` management page maintains tags, services and interfaces with uniqueness checks. Because a tag maps to a downstream call, changing one also requires a matching route in `routes-k8s`.

### 6.7 Manual Assessment Gate (engine wait + external actor)

The active Manual Process pauses at the `node-info-assessment-wait` `wait` node. Fusion emits `fusion-suggestion` to `flow-engine /api/v1/waits/request`, which persists the durable `activity_tasks` row `wait:<taskid>:node-info-assessment-wait` (`kind='wait'`, `signal='manual-decision'`, default `timeoutMs=120000`), and then synchronously calls `POST /assessments` on `info-assessment-service` (30185) with the deterministic `wait_id`, `deadline`, buffered span/parent-span and full body; if that call fails, Fusion returns 502 so no unstaffed wait is left behind. The operator page at `http://localhost:30185/` reads `GET /assessments`, renders the candidates, and calls `POST /confirm` with `taskid` and `candidate_id`, which calls the engine's `/complete` with the merged decision body; the engine records `WaitCompleted` and emits `decision` as a continuation activity to Fusion `/fuseDecision`, which emits `fusion-info` to `/publishInfo` and `/distributeInfo`. Engine 404 expires the to-do, and past-deadline pending todos are reconciled against `GET /api/v1/workflows/{id}/activities` on page load. Pending decisions are kept in the `assessment-data` PVC at `/var/lib/assessment/tasks.json`; `-auto-assess=true` restores automatic highest-score selection for load tests. Flow-Engine's `-await-tags=fusion-suggestion,timer-request` prevents waiting flows from being marked stale.

---

### 6.8 Engine Runtime Guarantees

Four guarantees keep the scan loop responsive as data and concurrency grow:

- **Bounded concurrent dispatch.** `Scan` claims at most the replica's free worker slots (`DispatchConcurrency`, default 8, capped by `DispatchClaimBatch`=50) and hands each claimed outbox intent to its own goroutine instead of calling downstream inline, so a slow `/output/{tag}` does not stall decisions, timers, waits or cancel-signal scanning for other workflows.
- **Lease tied to task timeout, settlement fenced on owner.** `ResetStaleDispatchClaims` / `ResetStaleActivityClaims` treat a claim as stale only after `max(staleAfter, timeout_ms + 10s)`; `CompleteDispatch` / `RequeueDispatch` require `claimed_by = owner`, so a worker whose lease was reclaimed cannot settle another worker's claim (a late completion is dropped without appending history). Together these prevent duplicate side effects for edges whose `timeout_ms` exceeds the 60s default lease.
- **Per-statement timeout.** The pgstore driver wrapper bounds every `QueryContext` / `ExecContext` with `pgstore.QueryTimeout` (default 3s); a lock wait or missing index surfaces as an error on that round instead of hanging the scan loop or an HTTP handler forever.
- **Incremental read-model sync.** After the one full `ReloadMerges` at startup, the 30s ticker calls `SyncMerges`, which pages `flow_merges` and `flow_calls` by a `(created_at, id)` keyset cursor (`MergesSince`, `TaskIDsSince`) and hydrates only rows created since the last pass. Maintenance (history continuation, retention purge, archiving) runs in its own background goroutine instead of inside the 250ms scan tick.

---

## 7. Risks and Recommendations

| Risk | Description | Recommendation |
|---|---|---|
| The proxy is not a workflow engine | It can only "forward by tag" and cannot express "wait for the previous node to succeed before calling the next" | Use the workflow engine's `foreach`/`wait` nodes, Saga coordination and compensation for cross-request state; the proxy only does routing |
| tag naming collisions | `/output/a` and `/output/a-b` are easy to confuse | Use `path_separated_prefix` + tag regex validation |
| Local agent config drift | ConfigMap versions mounted by different Pods may briefly differ | Use K8s atomic ConfigMap / CRD updates; shorten the agent polling interval |
| Trace event loss | synchronous localhost report failure + brief local agent unavailability | collector local buffering + retries; partition MQ by taskid to guarantee ordering; PostgreSQL `flow_calls` durable log |
| Oversized body | Captures at most 1 MiB by default (`body_truncated` marks a cut) | Redact sensitive fields; report only a digest/hash for large bodies |
| Header spoofing | Clients can forge taskid | Sanitize headers at the entry proxy/Ingress, trusting only values written by the gateway |
| Cyclic calls | A downstream of tag A calls tag A again | Run dependency-graph cycle detection in the orchestration config |

---

## 8. Local Verification Path

```bash
# Local data-plane agent
go run ./cmd/flow-agent \
  -routes ./demo/configs/samples/routes.json \
  -proxy 127.0.0.1:10000 \
  -collector 127.0.0.1:18081 \
  -sink log

# Post a trace event to the collector above
curl -X POST http://127.0.0.1:18081/api/v1/trace-events \
  -H 'content-type: application/json' \
  -d '{"phase":"request","tag":"order-created","taskid":"t-1","spanid":"s-1","parent_spanid":"s-0","path":"/output/order-created"}'
```

See the `demo/k8s/` directory for the complete K8s manifests.

---

## 9. Config Center: A Side Dependency Decoupled from Orchestration

The config center only provides configuration data (routes, flowchart, node modes) and never advances a flow, so it is **not a centralized orchestrator**. Hop delivery remains per-Pod (each flow-agent routes locally), while the flowchart is a single shared source; workflow state and engine-owned steps are owned by the workflow engine in `cmd/flow-engine`.

**Ownership boundary** (the project directories are split accordingly):

| Component | Ownership | Rationale |
|---|---|---|
| `internal/configcenter.Client` + `Backend` | Engine | `internal/flowagent/local_agent.go` depends on it to read `routes-k8s` (tag→service mapping) and directly drives the Pod-local route table; it is core orchestration data. |
| `flow-agent` in the 8 business Pods | Engine consumer | All read the same key, keeping the routing tables consistent across Pods. |
| 8 demo services | demo consumers | Each reads its own key for demo policy and resolves its output tags from `catalog-k8s` (Registry). |
| `demo/cmd/configserver` + seed + `demo/k8s/configserver.yaml` | demo / reference implementation | A zero-dependency HTTP backend for local verification; the shipped K8s manifests use Nacos. |
| `demo/k8s/nacos.yaml` + live Nacos standalone | demo infrastructure | The active config source: Nacos with embedded Derby and a 2Gi PVC, serving twelve dataIds in `DEFAULT_GROUP` (nine demo policy keys, `routes-k8s`, `catalog-k8s` and the local `routes` alias). |

- The client reads the local cache first, then pulls from the backend; when the backend is unavailable it falls back to the cache or a file, so a config center failure does not prevent business processes from starting or make them lose routes.
- Pluggable backends: the built-in HTTP `configserver` (zero dependencies, suitable for local demos) and Nacos (used by the shipped manifests). The **read side** is selected with `CONFIG_CENTER_BACKEND=nacos` + `CONFIG_CENTER_URL`; both consumption paths start `config.Watch(ctx)` (`flow-agent` fetches the latest value from `Entry()` via periodic `reload`, demo services rely on `OnChange`), with no changes to business code.
- **The write side is adapted by `internal/configcenter.NacosAPI`**: flow-engine exposes the same `/api/v1/configs/{key}` REST shape used by the `/config` page and translates `GET/PUT/DELETE` to the Nacos Open API. This preserves same-origin browser access and avoids CORS; save responses retry briefly to avoid returning a stale version after publish.
- Under Nacos, `key` maps to `dataId`, and `group` / `tenant` correspond to Nacos's group / namespace. Long-polling uses `/nacos/v1/cs/configs/listener` with `Listening-Configs = dataId \x02 group \x02 md5 [\x02 tenant] \x01`; the trailing `\x01` is required, otherwise Nacos accepts the request but never registers the probe.
- `flow-agent` takes routes from the config center first (e.g. `routes-k8s`) and falls back to the `-routes` file snapshot on failure; the route table is still local to each Pod.
- **Execution policy is part of the orchestration graph.** `/design.html` stores `mode` (`auto` / `manual`) and `timeout_seconds` on each non-leaf node of `catalog-k8s`; leaf nodes are notification-only and carry no policy. The flow-engine watches `catalog-k8s` and merges these values over the registry's `node-modes` fallback (`default`, `services`, `timeouts`, `max_retries`, `interval_seconds`). `GET /api/v1/node-modes` exposes the effective registry policy, the orchestration `node_policies` and the `tag_services` attribution, so the task-tracking diagram and the retry loop use the same rules. A node switched to MANUAL is never retried; an AUTO node is retried only when its downstream call returns a non-2xx status other than 429 (overload shedding). Flowchart edges owned by the durable activity queue (`foreach` `each`/`after`, `wait` continuations and other workflow-owned nodes) are excluded from the tracker retry loop: the engine retries them itself using the edge's timeout/retry policy and the activity's `Idempotency-Key`, and a terminal fan-out failure or wait timeout records `WorkflowExecutionFailed` and pins the execution to `failed`.
- demo services expose the current config version and their effective output tags via `GET /config`; Registry tag changes are hot-reloaded.

The shipped deployment runs Nacos standalone (`demo/k8s/nacos.yaml`) with `sigilflow:1.4.8`. On a fresh install flow-engine embeds `demo/configs/k8s/configcenter-seed.json` and publishes any missing key on startup (existing keys are never overwritten; `-seed-configs=false` disables it), so a newly created Nacos needs no manual seeding; `scripts/quickstart.sh` automates the whole install. Every engine/demo container points at `nacos:8848/nacos` with `CONFIG_CENTER_BACKEND=nacos`; twelve dataIds are in use (nine demo policy keys, `routes-k8s`, `catalog-k8s` and the local `routes` alias). Flow-Engine's management pages read and write through `NacosAPI`, and flow-agent hot-reloads on config changes. The built-in config server is a local reference implementation.

Production selection advice: use Nacos when you need a UI, version history, and canary releases; use etcd when you only need strongly consistent KV + Watch and already have etcd infrastructure; use ConfigMap/Secret for lightweight pure-K8s scenarios, though they lack versioning and canary capabilities. The built-in configserver is only for local verification and demos.

### 9.1 Fixed Access Endpoints (NodePort)

The user-facing Services are declared `type: NodePort` with explicit fixed ports: `flow-engine` **30190** (management UI, REST, SSE and manual replay), `listen-service` **30081** (`POST /ingest`), `info-assessment-service` **30185** (operator confirmation page), and `nacos` **30848** / **30849** (console / gRPC). On Docker Desktop Kubernetes these are reachable at `localhost` directly, so no per-session `kubectl port-forward` is needed. A port-forward is a foreground process bound to one specific Pod and dies when that Pod is replaced or the session ends; a NodePort is held by the Service and follows the replacement Pod automatically. ClusterIPs, in-cluster DNS names (`nacos.default.svc.cluster.local:8848`, `flow-replay-gateway`) and all business traffic are unchanged — NodePort only adds an external entry point.

---

## 10. License

Copyright 2026 Felix Wu. This project is licensed under the Apache License,
Version 2.0. See [LICENSE](../LICENSE) for the full text and [NOTICE](../NOTICE)
for the attribution notices. Source, configuration, and documentation files carry
an `SPDX-License-Identifier: Apache-2.0` header; the README states the same terms
in its License section.
