#!/bin/bash
# Build a complete proof worker image. Does not start a prover or publish an image.
# Usage: build-proof-image.sh OUTPUT_IMAGE VALIDATED_GPU_IMAGE@sha256:DIGEST
set -euo pipefail
[ "$#" = 2 ] || { echo "usage: $0 OUTPUT_IMAGE VALIDATED_GPU_IMAGE@sha256:DIGEST" >&2; exit 2; }
SRC=$(cd "$(dirname "$0")/.." && pwd)
cd "$SRC"
# Supply the operator-validated GPU build of the Ziren revision the workspace pins.
GPU_IMAGE=$2
[[ "$GPU_IMAGE" =~ ^[^[:space:]@]+@sha256:[0-9a-f]{64}$ ]] || { echo 'GPU image must be a validated registry digest' >&2; exit 2; }
STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT
# Keep the build context minimal: never send workspace credentials or artifacts.
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/zkm-fleet/proof-image}
# The Ziren revision: Cargo.toml names it, Cargo.lock fixes its commit, and every Ziren
# crate in the lock must be at that one commit.
SDK_REV=$(python3 - "$SRC/Cargo.lock" <<'PY'
import sys, tomllib
with open(sys.argv[1], 'rb') as source:
    packages = tomllib.load(source)['package']
ziren = [p for p in packages if p.get('source', '').startswith('git+https://github.com/ProjectZKM/Ziren')]
commits = {p['source'].rsplit('#', 1)[1] for p in ziren}
if len(commits) != 1 or not {'zkm-sdk', 'zkm-prover', 'zkm-cuda'} <= {p['name'] for p in ziren}:
    raise SystemExit(f'Cargo.lock must pin the Ziren SDK at one commit, not {sorted(commits)}')
print(commits.pop())
PY
)
cargo build --manifest-path "$SRC/Cargo.toml" --locked --release -p fleet-ziren-node
docker pull "$GPU_IMAGE"
# The GPU server proves with its own Ziren build, so it must be the same revision.
GPU_REV=$(docker image inspect --format '{{index .Config.Labels "io.projectzkm.ziren.revision"}}' "$GPU_IMAGE")
[ "${#GPU_REV}" -ge 7 ] && [[ "$SDK_REV" == "$GPU_REV"* ]] || {
    echo "GPU image is Ziren ${GPU_REV:-unlabelled}, the workspace pins $SDK_REV" >&2; exit 2; }
cp "$CARGO_TARGET_DIR/release/fleet-ziren-node" "$STAGE/"
cp "$SRC/deploy/images/prover/"{Dockerfile,entrypoint.sh} "$STAGE/"
python3 - "$STAGE" "$SDK_REV" "$GPU_IMAGE" <<'PY'
import hashlib, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
root.joinpath('build.json').write_text(json.dumps({
    'sdk_revision': sys.argv[2], 'gpu_image': sys.argv[3],
    'worker_sha256': hashlib.file_digest(root.joinpath('fleet-ziren-node').open('rb'), 'sha256').hexdigest()
}) + '\n')
PY
docker build --build-arg "GPU_IMAGE=$GPU_IMAGE" --label "org.projectzkm.ziren.revision=$SDK_REV" -t "$1" "$STAGE"
