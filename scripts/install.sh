#!/usr/bin/env bash
# Author: Felix Wu
# Copyright 2026 Felix Wu
# SPDX-License-Identifier: Apache-2.0
#
# One-click installer for a SigilFlow release bundle.
# Run this on the target Kubernetes node (single-node cluster assumed).
set -euo pipefail

BUNDLE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PREFIX="/var/lib/sigilflow"
SKIP_DATA=0
SKIP_CHECKSUM=0
RUNTIME="auto"
NACOS_URL="http://127.0.0.1:30848"
SMOKE=0

while (( $# )); do
  case "$1" in
    --prefix=*)      PREFIX="${1#*=}" ;;
    --runtime=*)     RUNTIME="${1#*=}" ;;
    --nacos-url=*)   NACOS_URL="${1#*=}" ;;
    --skip-data)     SKIP_DATA=1 ;;
    --skip-checksum) SKIP_CHECKSUM=1 ;;
    --smoke)         SMOKE=1 ;;
    -h|--help)       sed -n '2,16p' "$0"; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 2 ;;
  esac
  shift
done

for cmd in kubectl tar gzip curl; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "Missing required command: $cmd" >&2; exit 1; }
done
kubectl cluster-info >/dev/null 2>&1 || { echo "kubectl cannot reach the target cluster" >&2; exit 1; }

if (( ! SKIP_CHECKSUM )) && [[ -f "$BUNDLE_DIR/SHA256SUMS" ]]; then
  echo "[1/9] Verifying bundle checksums ..."
  if command -v sha256sum >/dev/null 2>&1; then
    (cd "$BUNDLE_DIR" && sha256sum -c SHA256SUMS)
  else
    (cd "$BUNDLE_DIR" && shasum -a 256 -c SHA256SUMS)
  fi
else
  echo "[1/9] Checksum verification skipped"
fi

# ------------------------------------------------------------- image loading
if [[ "$RUNTIME" == "auto" ]]; then
  cr="$(kubectl get nodes -o jsonpath='{.items[0].status.nodeInfo.containerRuntimeVersion}' 2>/dev/null || true)"
  case "$cr" in
    *docker*)     RUNTIME="docker" ;;
    *containerd*) RUNTIME="ctr" ;;
    *) if command -v docker >/dev/null 2>&1; then RUNTIME="docker"; else RUNTIME="ctr"; fi ;;
  esac
fi
echo "[2/9] Container runtime: $RUNTIME"

if [[ ! -f "$BUNDLE_DIR/images/SKIPPED" ]]; then
  found=0
  for archive in "$BUNDLE_DIR"/images/*.tar.gz "$BUNDLE_DIR"/images/*.tar; do
    [[ -e "$archive" ]] || continue
    found=1
    echo "      loading $(basename "$archive")"
    case "$RUNTIME" in
      docker)
        docker load -i "$archive" >/dev/null
        ;;
      ctr)
        if command -v k3s >/dev/null 2>&1 && k3s ctr version >/dev/null 2>&1; then
          k3s ctr -n=k8s.io images import "$archive"
        elif [[ -S /run/k3s/containerd/containerd.sock ]]; then
          ctr --address /run/k3s/containerd/containerd.sock -n=k8s.io images import "$archive"
        else
          ctr -n=k8s.io images import "$archive"
        fi
        ;;
      *)
        echo "Unsupported runtime: $RUNTIME (use docker or ctr)" >&2
        exit 1
        ;;
    esac
  done
  (( found )) || { echo "No image archives found in images/" >&2; exit 1; }
else
  echo "      image export skipped at bundle time - images must already exist on the target"
fi

# -------------------------------------------------------------- host storage
echo "[3/9] Preparing hostPath storage under $PREFIX"
for d in nacos-data postgres-data assessment-data; do
  mkdir -p "$PREFIX/$d"
done
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT
sed "s#/var/lib/sigilflow#$PREFIX#g" "$BUNDLE_DIR/manifests/00-storage.yaml" \
  > "$TMP_DIR/00-storage.yaml"
kubectl apply -f "$TMP_DIR/00-storage.yaml"

if (( ! SKIP_DATA )) && [[ -f "$BUNDLE_DIR/database/assessment-tasks.json" ]]; then
  cp "$BUNDLE_DIR/database/assessment-tasks.json" "$PREFIX/assessment-data/tasks.json"
  chmod 644 "$PREFIX/assessment-data/tasks.json" 2>/dev/null || true
  echo "      assessment queue snapshot copied into hostPath"
fi

# ------------------------------------------------------------------ infra
echo "[4/9] Applying Kafka / Nacos / PostgreSQL manifests"
for f in 01-kafka.yaml 02-nacos.yaml 03-postgres.yaml; do
  kubectl apply -f "$BUNDLE_DIR/manifests/$f"
done
kubectl -n kafka rollout status statefulset/kafka --timeout=300s
kubectl rollout status deployment/nacos --timeout=300s
kubectl rollout status deployment/postgres --timeout=600s

# ------------------------------------------------------------ PostgreSQL data
if (( ! SKIP_DATA )) && [[ -s "$BUNDLE_DIR/database/flow_calls.dump" ]]; then
  echo "[5/9] Restoring PostgreSQL flow_calls"
  PG_POD="$(kubectl get pods -l app=postgres -o jsonpath='{.items[0].metadata.name}')"
  kubectl exec -i "$PG_POD" -- sh -c \
    'PGPASSWORD=sigilflow pg_restore -U sigilflow -d sigilflow --clean --if-exists --no-owner --no-privileges' \
    < "$BUNDLE_DIR/database/flow_calls.dump"
  ROWS="$(kubectl exec "$PG_POD" -- sh -c \
    'PGPASSWORD=sigilflow psql -U sigilflow -d sigilflow -t -A -c "SELECT count(*) FROM flow_calls;"' | tr -d ' ')"
  echo "      flow_calls rows restored: $ROWS"
else
  echo "[5/9] PostgreSQL restore skipped (--skip-data or no dump)"
fi

# -------------------------------------------------------------- Nacos configs
echo "[6/9] Importing Nacos configs"
ready=0
for _ in $(seq 1 90); do
  if curl -fsS "$NACOS_URL/nacos/v1/console/health/readiness" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
(( ready )) || { echo "Nacos not healthy at $NACOS_URL" >&2; exit 1; }
count=0
for cfg in "$BUNDLE_DIR"/configs/nacos/*.json; do
  [[ -e "$cfg" ]] || continue
  did="$(basename "$cfg" .json)"
  curl -fsS -X POST "$NACOS_URL/nacos/v1/cs/configs" \
    --data-urlencode "dataId=$did" \
    --data-urlencode 'group=DEFAULT_GROUP' \
    --data-urlencode 'type=json' \
    --data-urlencode "content@$cfg" >/dev/null
  count=$((count + 1))
done
echo "      imported $count configs"

# -------------------------------------------------------------------- apps
echo "[7/9] Applying demo services / assessment / flow-engine / joinagent"
for f in 04-demo-services.yaml 05-info.yaml 06-flow-engine.yaml 07-joinagent.yaml; do
  kubectl apply -f "$BUNDLE_DIR/manifests/$f"
done
for deploy in listen-service algorithm-service review-service fusion-service \
              dispatch-service branch-service info-service \
              info-assessment-service flow-engine; do
  kubectl rollout status "deployment/$deploy" --timeout=300s
done

# ------------------------------------------------------------------ verify
echo "[8/9] Verifying endpoints"
curl -fsS -o /dev/null http://127.0.0.1:30081/healthz \
  && echo "      listen  30081  OK" || echo "      listen  30081  NOT READY"
curl -fsS -o /dev/null http://127.0.0.1:30185/ \
  && echo "      assess  30185  OK" || echo "      assess  30185  NOT READY"
curl -fsS -o /dev/null http://127.0.0.1:30190/ \
  && echo "      flow-engine 30190  OK" || echo "      flow-engine 30190  NOT READY"
curl -fsS -o /dev/null "$NACOS_URL/nacos/" \
  && echo "      nacos   30848  OK" || echo "      nacos   30848  NOT READY"

if (( SMOKE )); then
  echo "      Starting one demo flow (confirm it at http://localhost:30185/) ..."
  curl -fsS -X POST http://127.0.0.1:30081/ingest \
    -H 'Content-Type: application/json' -d '{}'
  echo
fi

echo "[9/9] Done."
echo
echo "  Task Tracking : http://localhost:30190/"
echo "  Assessment    : http://localhost:30185/   (pending decisions)"
echo "  Listen / API  : http://localhost:30081/ingest"
echo "  Nacos console : $NACOS_URL/nacos/         (auth disabled)"
echo
echo "  Nacos language: open console DevTools -> localStorage.setItem('docsite_language','en-US'); location.reload()"
