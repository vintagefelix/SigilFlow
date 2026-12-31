#!/usr/bin/env bash
# Author: Felix Wu
# Copyright 2026 Felix Wu
# SPDX-License-Identifier: Apache-2.0
#
# One-command demo deployment: build the image, apply the manifests, wait for
# the stack, verify that the config center was seeded and post one smoke flow.
#
# Prerequisites: Docker (running), kubectl pointing at a cluster with a default
# StorageClass and enough room for the demo (Docker Desktop with Kubernetes
# enabled and >= 8 GB memory is the tested setup), curl, internet access for
# the first image pull.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="${TAG:-1.4.8}"
IMAGE="${IMAGE:-sigilflow:$TAG}"
SKIP_BUILD="${SKIP_BUILD:-0}"
NS="default"

log()  { printf '\033[1;34m[quickstart]\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[quickstart]\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31m[quickstart]\033[0m %s\n' "$*" >&2; exit 1; }

for cmd in docker kubectl curl; do
  command -v "$cmd" >/dev/null 2>&1 || die "missing required command: $cmd"
done
docker info >/dev/null 2>&1 || die "Docker daemon is not running"
kubectl cluster-info >/dev/null 2>&1 || die "kubectl cannot reach a Kubernetes cluster (enable Kubernetes in Docker Desktop first)"
kubectl get namespace default >/dev/null 2>&1 || die "namespace 'default' not found"

CONTEXT="$(kubectl config current-context 2>/dev/null || true)"
log "Using kube context: ${CONTEXT:-unknown}"

# The manifests hardcode *.default.svc.cluster.local and a storage class named
# "hostpath" (Docker Desktop's default). Pick the cluster default instead when
# it differs so kind/minikube/cloud clusters can bind the PVC too.
DEFAULT_SC="$(kubectl get storageclass \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.annotations.storageclass\.kubernetes\.io/is-default-class}{"\n"}{end}' 2>/dev/null \
  | awk '$2=="true"{print $1; exit}')"
[ -n "$DEFAULT_SC" ] || die "no default StorageClass found; enable one (e.g. Docker Desktop's 'hostpath') and retry"
log "Default StorageClass: $DEFAULT_SC"

if [ "$SKIP_BUILD" != "1" ]; then
  log "Building $IMAGE (first build downloads Go modules and can take a few minutes)..."
  docker build -t "$IMAGE" "$ROOT"
fi
docker image inspect "$IMAGE" >/dev/null 2>&1 || die "image $IMAGE not found; run without SKIP_BUILD=1 or build it first"

case "$CONTEXT" in
  kind-*|*kind*)
    if command -v kind >/dev/null 2>&1; then
      log "Loading $IMAGE into kind cluster"
      kind load docker-image "$IMAGE" >/dev/null
    else
      warn "kind context detected but 'kind' CLI not found; make sure $IMAGE is loaded into the cluster"
    fi ;;
  minikube)
    if command -v minikube >/dev/null 2>&1; then
      log "Loading $IMAGE into minikube"
      minikube image load "$IMAGE" >/dev/null
    fi ;;
  k3d-*)
    if command -v k3d >/dev/null 2>&1; then
      log "Importing $IMAGE into k3d cluster ${CONTEXT#k3d-}"
      k3d image import "$IMAGE" -c "${CONTEXT#k3d-}" >/dev/null
    fi ;;
esac

apply() { kubectl -n "$NS" apply -f "$1" >/dev/null; }

log "Applying manifests"
kubectl apply -f "$ROOT/demo/k8s/kafka.yaml" >/dev/null
apply "$ROOT/demo/k8s/nacos.yaml"
apply "$ROOT/demo/k8s/postgres.yaml"
apply "$ROOT/demo/k8s/demo-services.yaml"

INFO_MANIFEST="$ROOT/demo/k8s/info.yaml"
if [ "$DEFAULT_SC" != "hostpath" ]; then
  TMP_MANIFEST="$(mktemp "${TMPDIR:-/tmp}/sigilflow-info.XXXXXX").yaml"
  sed "s/storageClassName: hostpath/storageClassName: $DEFAULT_SC/" "$INFO_MANIFEST" > "$TMP_MANIFEST"
  INFO_MANIFEST="$TMP_MANIFEST"
fi
apply "$INFO_MANIFEST"
apply "$ROOT/demo/k8s/flow-engine.yaml"
apply "$ROOT/demo/k8s/joinagent.yaml"

wait_rollout() {
  local kind="$1" name="$2" ns="$3" timeout="$4"
  log "Waiting for $kind/$name ($ns) ..."
  if ! kubectl -n "$ns" rollout status "$kind/$name" --timeout="$timeout" >/dev/null 2>&1; then
    kubectl -n "$ns" get pods -o wide || true
    die "timed out waiting for $kind/$name in namespace $ns; check 'kubectl -n $ns describe pod' for image pull or scheduling errors"
  fi
}

wait_rollout statefulset kafka kafka 420s
wait_rollout deployment nacos "$NS" 480s
wait_rollout deployment postgres "$NS" 240s
for d in listen-service algorithm-service review-service fusion-service dispatch-service branch-service \
         info-service info-assessment-service flow-engine; do
  wait_rollout deployment "$d" "$NS" 360s
done

# Temporary port-forwards make the checks independent of NodePort routing
# (which differs on kind/minikube); they are torn down on exit.
PF1_LOG="$(mktemp "${TMPDIR:-/tmp}/sigilflow-pf-engine.XXXXXX")"
PF2_LOG="$(mktemp "${TMPDIR:-/tmp}/sigilflow-pf-listen.XXXXXX")"
kubectl -n "$NS" port-forward svc/flow-engine 13090:80 >"$PF1_LOG" 2>&1 &
PF1=$!
kubectl -n "$NS" port-forward svc/listen-service 13081:8080 >"$PF2_LOG" 2>&1 &
PF2=$!
cleanup() {
  kill "$PF1" "$PF2" 2>/dev/null || true
  wait "$PF1" "$PF2" 2>/dev/null || true
  rm -f "$PF1_LOG" "$PF2_LOG"
  if [ -n "${TMP_MANIFEST:-}" ]; then rm -f "$TMP_MANIFEST"; fi
}
trap cleanup EXIT

log "Waiting for flow-engine API and first-boot config seeding ..."
ready=0
for _ in $(seq 1 150); do
  if curl -fsS -m 3 "http://127.0.0.1:13090/readyz" >/dev/null 2>&1 \
     && curl -fsS -m 3 "http://127.0.0.1:13090/api/v1/configs/catalog-k8s" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
if [ "$ready" != "1" ]; then
  kubectl -n "$NS" logs deploy/flow-engine --tail=30 || true
  die "flow-engine did not become ready or config seeding did not finish; see logs above"
fi
log "Config center is seeded (routes, catalog and demo policies)."

# Smoke test: one info flow must be accepted and become visible in the engine.
log "Posting a smoke test flow ..."
RESP="$(curl -fsS -m 20 -X POST "http://127.0.0.1:13081/ingest" \
  -H 'Content-Type: application/json' -d '{"source":"quickstart","priority":"high"}')" \
  || die "smoke ingest failed"
TASKID="$(printf '%s' "$RESP" | sed -n 's/.*"taskid":"\([^"]*\)".*/\1/p')"
[ -n "$TASKID" ] || { printf '%s\n' "$RESP"; die "smoke ingest response did not contain a taskid"; }
ok=0
for _ in $(seq 1 20); do
  if curl -fsS -m 3 "http://127.0.0.1:13090/api/v1/flows/$TASKID" 2>/dev/null | grep -q "$TASKID"; then
    ok=1
    break
  fi
  sleep 1
done
[ "$ok" = "1" ] || die "smoke flow $TASKID was not visible in flow-engine"
log "Smoke flow $TASKID recorded."

cat <<EOF

SigilFlow demo is up.
  Task tracking : http://localhost:30190/
  Design/Registry/Launch : http://localhost:30190/design  /registry  /launch
  Flow entry    : http://localhost:30081/ingest
  Manual gate   : http://localhost:30185/
  Nacos console : http://localhost:30848/nacos/

Start another flow:
  curl -X POST http://localhost:30081/ingest -H 'Content-Type: application/json' -d '{"source":"sensor-1","priority":"high"}'

EOF
if [ "$CONTEXT" != "docker-desktop" ]; then
  warn "NodePort URLs above assume the cluster exposes NodePorts on localhost (Docker Desktop)."
  warn "On other clusters use: kubectl -n default port-forward svc/flow-engine 30190:80"
fi
