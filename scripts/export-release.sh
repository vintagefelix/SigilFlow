#!/usr/bin/env bash
# Author: Felix Wu
# Copyright 2026 Felix Wu
# SPDX-License-Identifier: Apache-2.0
#
# Export a self-contained SigilFlow release bundle from the current machine:
#   - 7 K8s manifests (normalized: PVCs replaced by static hostPath PVs)
#   - 5 container images saved with `docker save` (gzip compressed)
#   - Nacos config snapshot (all dataIds, fetched via Open API)
#   - PostgreSQL flow_calls dump (custom format + plain SQL for review)
#   - Info Assessment pending-queue snapshot
#   - install.sh (one-click installer) + checksums
#
# Usage:
#   ./scripts/export-release.sh [TARGET_DIR] [--skip-images] [--skip-data] [--no-gzip]
#
# TARGET_DIR defaults to ./release/sigilflow-<timestamp> under the repo root.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

TARGET_DIR="${1:-$REPO_ROOT/release/sigilflow-$(date +%Y%m%d-%H%M%S)}"
SKIP_IMAGES=0
SKIP_DATA=0
NO_GZIP=0
for arg in "${@:2}"; do
  case "$arg" in
    --skip-images) SKIP_IMAGES=1 ;;
    --skip-data)   SKIP_DATA=1 ;;
    --no-gzip)     NO_GZIP=1 ;;
    *) echo "Unknown option: $arg" >&2; exit 2 ;;
  esac
done

for cmd in kubectl docker python3 curl; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "Missing required command: $cmd" >&2; exit 1; }
done
kubectl cluster-info >/dev/null 2>&1 || { echo "kubectl cannot reach the current cluster" >&2; exit 1; }

mkdir -p "$TARGET_DIR"
TARGET_DIR="$(cd "$TARGET_DIR" && pwd)"
for sub in manifests images configs/nacos database; do mkdir -p "$TARGET_DIR/$sub"; done
echo "Bundle directory: $TARGET_DIR"

# ---------------------------------------------------------------- manifests
declare -a MANIFEST_PAIRS=(
  "01-kafka.yaml:kafka"
  "02-nacos.yaml:nacos"
  "03-postgres.yaml:postgres"
  "04-demo-services.yaml:demo-services"
  "05-info.yaml:info-info"
  "06-flow-engine.yaml:flow-engine"
  "07-joinagent.yaml:joinagent"
)
for pair in "${MANIFEST_PAIRS[@]}"; do
  out="${pair%%:*}"
  src="${pair#*:}"
  cp "$REPO_ROOT/demo/k8s/$src.yaml" "$TARGET_DIR/manifests/$out"
done

# Strip PVC documents - the installer supplies static hostPath PVs/PVCs instead,
# so the bundle works on any single-node cluster even without a default SC.
python3 - "$TARGET_DIR/manifests" <<'PY'
import os, re, sys
d = sys.argv[1]
for name in ["02-nacos.yaml", "03-postgres.yaml", "05-info.yaml"]:
    p = os.path.join(d, name)
    text = open(p, encoding="utf-8").read()
    header = "\n".join(line for line in text.splitlines()[:4] if line.startswith("#"))
    parts = re.split(r"(?m)^---[ \t]*\n?", text)
    kept = [part.rstrip("\n") for part in parts
            if not re.search(r"(?m)^kind:\s*PersistentVolumeClaim\s*$", part)]
    out = (header + "\n" if header else "") + "\n---\n".join(kept) + "\n"
    open(p, "w", encoding="utf-8").write(out)
PY

cat > "$TARGET_DIR/manifests/00-storage.yaml" <<'YAML'
# Author: Felix Wu
# Copyright 2026 Felix Wu
# SPDX-License-Identifier: Apache-2.0
# Static single-node storage. install.sh rewrites /var/lib/sigilflow with --prefix.
apiVersion: v1
kind: PersistentVolume
metadata:
  name: sf-nacos-data
spec:
  capacity: { storage: 2Gi }
  accessModes: ["ReadWriteOnce"]
  persistentVolumeReclaimPolicy: Retain
  hostPath: { path: /var/lib/sigilflow/nacos-data, type: DirectoryOrCreate }
  claimRef: { namespace: default, name: nacos-data }
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: nacos-data
  namespace: default
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: ""
  volumeName: sf-nacos-data
  resources: { requests: { storage: 2Gi } }
---
apiVersion: v1
kind: PersistentVolume
metadata:
  name: sf-postgres-data
spec:
  capacity: { storage: 2Gi }
  accessModes: ["ReadWriteOnce"]
  persistentVolumeReclaimPolicy: Retain
  hostPath: { path: /var/lib/sigilflow/postgres-data, type: DirectoryOrCreate }
  claimRef: { namespace: default, name: postgres-data }
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: postgres-data
  namespace: default
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: ""
  volumeName: sf-postgres-data
  resources: { requests: { storage: 2Gi } }
---
apiVersion: v1
kind: PersistentVolume
metadata:
  name: sf-assessment-data
spec:
  capacity: { storage: 1Gi }
  accessModes: ["ReadWriteOnce"]
  persistentVolumeReclaimPolicy: Retain
  hostPath: { path: /var/lib/sigilflow/assessment-data, type: DirectoryOrCreate }
  claimRef: { namespace: default, name: assessment-data }
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: assessment-data
  namespace: default
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: ""
  volumeName: sf-assessment-data
  resources: { requests: { storage: 1Gi } }
YAML

cat > "$TARGET_DIR/manifests/apply-order.txt" <<'TXT'
# Applied by install.sh in this order.
00-storage.yaml
01-kafka.yaml
02-nacos.yaml
03-postgres.yaml
# PostgreSQL dump restored here, Nacos configs imported here.
04-demo-services.yaml
05-info.yaml
06-flow-engine.yaml
07-joinagent.yaml
TXT

# ------------------------------------------------------------------- images
IMAGES=(
  "sigilflow:1.4.8"
  "nacos/nacos-server:v2.5.1"
  "postgres:16"
  "apache/kafka:3.9.0"
)
: > "$TARGET_DIR/images/images.txt"
if (( SKIP_IMAGES )); then
  echo "Image export skipped (--skip-images)" | tee "$TARGET_DIR/images/SKIPPED"
else
  for img in "${IMAGES[@]}"; do
    docker image inspect "$img" >/dev/null 2>&1 || { echo "Local image missing: $img (build or pull it first)" >&2; exit 1; }
    safe="$(printf '%s' "$img" | tr '/:' '__')"
    if (( NO_GZIP )); then
      file="$safe.tar"
      docker save "$img" > "$TARGET_DIR/images/$file"
    else
      file="$safe.tar.gz"
      docker save "$img" | gzip -1 > "$TARGET_DIR/images/$file"
    fi
    size="$(wc -c < "$TARGET_DIR/images/$file" | tr -d ' ')"
    printf '%s|%s|%s\n' "$img" "$file" "$size" >> "$TARGET_DIR/images/images.txt"
    printf '  %-42s %s (%s bytes)\n' "$img" "$file" "$size"
  done
fi

# ------------------------------------------------------------ nacos configs
python3 - "$TARGET_DIR/configs/nacos" "$TARGET_DIR/configs/nacos-configs.json" <<'PY'
import json, sys, urllib.request
out_dir, combined_path = sys.argv[1], sys.argv[2]
base = "http://localhost:30848/nacos/v1/cs/configs"
listing = json.load(urllib.request.urlopen(
    base + "?search=blur&dataId=&group=&pageNo=1&pageSize=100", timeout=15))
combined = {}
for item in listing["pageItems"]:
    did = item["dataId"]
    raw = urllib.request.urlopen(
        f"{base}?dataId={did}&group=DEFAULT_GROUP", timeout=15).read()
    with open(f"{out_dir}/{did}.json", "wb") as fh:
        fh.write(raw)
    try:
        combined[did] = json.loads(raw)
    except Exception:
        combined[did] = raw.decode("utf-8", "replace")
with open(combined_path, "w", encoding="utf-8") as fh:
    json.dump(combined, fh, ensure_ascii=False, indent=2)
print(f"  Nacos configs exported: {len(combined)}")
PY

# --------------------------------------------------------------- databases
if (( SKIP_DATA )); then
  echo "Database export skipped (--skip-data)" | tee "$TARGET_DIR/database/SKIPPED"
  printf '{"items":[]}\n' > "$TARGET_DIR/database/assessment-tasks.json"
else
  PG_POD="$(kubectl get pods -l app=postgres -o jsonpath='{.items[0].metadata.name}')"
  [[ -n "$PG_POD" ]] || { echo "No PostgreSQL pod found" >&2; exit 1; }
  echo "  Dumping flow_calls from $PG_POD ..."
  kubectl exec -i "$PG_POD" -- sh -c \
    'PGPASSWORD=sigilflow pg_dump -U sigilflow -d sigilflow -Fc --clean --if-exists' \
    > "$TARGET_DIR/database/flow_calls.dump"
  kubectl exec -i "$PG_POD" -- sh -c \
    'PGPASSWORD=sigilflow pg_dump -U sigilflow -d sigilflow -Fp --clean --if-exists' \
    > "$TARGET_DIR/database/flow_calls.sql"

  ASSESS_POD="$(kubectl get pods -l app=info-assessment-service \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -n "$ASSESS_POD" ]]; then
    kubectl exec "$ASSESS_POD" -c app -- cat /var/lib/assessment/tasks.json \
      > "$TARGET_DIR/database/assessment-tasks.json" 2>/dev/null \
      || printf '{"items":[]}\n' > "$TARGET_DIR/database/assessment-tasks.json"
  else
    printf '{"items":[]}\n' > "$TARGET_DIR/database/assessment-tasks.json"
  fi
fi

# ------------------------------------------------------------ installer + meta
cp "$SCRIPT_DIR/install.sh" "$TARGET_DIR/install.sh"
chmod +x "$TARGET_DIR/install.sh"

{
  echo "bundle=$(basename "$TARGET_DIR")"
  echo "created_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "image_tag=sigilflow:1.4.8"
  echo "k8s_client=$(kubectl version --client -o json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["clientVersion"]["gitVersion"])' 2>/dev/null || echo unknown)"
  echo "nacos_configs=$(find "$TARGET_DIR/configs/nacos" -type f -name '*.json' | wc -l | tr -d ' ')"
  echo "manifests=$(find "$TARGET_DIR/manifests" -type f -name '*.yaml' | wc -l | tr -d ' ')"
} > "$TARGET_DIR/VERSION"

cat > "$TARGET_DIR/README.md" <<'MD'
# SigilFlow Release Bundle

Generated by `scripts/export-release.sh`. Contents:

| Path | What it is |
|---|---|
| `manifests/00-storage.yaml` | Static hostPath PVs + PVCs (3 x 2Gi/2Gi/1Gi) |
| `manifests/01..07-*.yaml` | The 7 deployment manifests, with PVC documents removed |
| `images/*.tar.gz` | 5 container images (`docker save`, gzip) |
| `images/images.txt` | `image_ref|filename|size` |
| `configs/nacos/<dataId>.json` | Exact live Nacos content, one file per dataId |
| `configs/nacos-configs.json` | Same configs as one JSON map, for review |
| `database/flow_calls.dump` | PostgreSQL custom-format dump (`--clean --if-exists`) |
| `database/flow_calls.sql` | Plain SQL dump for review / manual restore |
| `database/assessment-tasks.json` | Pending assessment queue snapshot |
| `install.sh` | One-click installer |
| `SHA256SUMS` | Checksums for every other file |

## Install on the target server

Copy **only this directory** (the `scripts/` folder on the build machine is not
needed — `install.sh` is already here). Then `cd` into it before running:
paths are resolved relative to the script's own location, so invoking it from
elsewhere fails. Requirements: single-node Kubernetes (Docker Desktop, k3s or
kubeadm) with `kubectl` admin access; run on the node itself with `sudo`;
NodePorts 30081 / 30185 / 30186 / 30190 / 30848 free; ~2 GB disk.

```bash
scp -r <this-directory> user@server:~/
ssh user@server
cd <bundle-name>
sudo ./install.sh                          # full install, restores data + configs
sudo ./install.sh --prefix=/srv/sigilflow  # alternative hostPath root
sudo ./install.sh --runtime=ctr            # force containerd import (k3s auto-detected)
sudo ./install.sh --skip-data              # clean install: no PG restore / no pending queue
sudo ./install.sh --smoke                  # post one {} ingest, confirm it on 30185
```

A full install runs `pg_restore --clean --if-exists`, which drops and recreates
`flow_calls`, `flow_merges` and `flow_merge_members` — do not run it against a
cluster whose data you want to keep.

The installer loads images into the node's container runtime, creates the
static storage directories, applies manifests in order, restores PostgreSQL,
imports Nacos configs through its Open API, waits for all rollouts and prints
the access URLs.

Kafka and the flow-engine read model use `emptyDir` and are intentionally not
exported: after install, Kafka starts fresh and the flow-engine read model is
rebuilt from new traffic, while the durable `flow_calls` work log is restored.

See `VERSION` for the source image tag and export time.
MD

if command -v shasum >/dev/null 2>&1; then
  (cd "$TARGET_DIR" && find . -type f ! -name SHA256SUMS ! -name .DS_Store -print0 | xargs -0 shasum -a 256 > SHA256SUMS)
else
  (cd "$TARGET_DIR" && find . -type f ! -name SHA256SUMS ! -name .DS_Store -print0 | xargs -0 sha256sum > SHA256SUMS)
fi

echo "------------------------------------------------------------------"
echo "Bundle ready: $TARGET_DIR"
echo "  size: $(du -sh "$TARGET_DIR" | cut -f1)"
echo "  files: $(find "$TARGET_DIR" -type f | wc -l | tr -d ' ')"
echo "Install on target: cd $TARGET_DIR && sudo ./install.sh"
