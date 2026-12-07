#!/usr/bin/env bash
set -euo pipefail

mkdir -p /workspace /workspace/inputs /output
ln -sfn /workspace/inputs /input 2>/dev/null || true

JUPYTER_PORT="${JUPYTER_PORT:-44771}"
export JUPYTER_RUNTIME_DIR="$(mktemp -d /tmp/opensandbox-jupyter.XXXXXXXXXX)"
chmod 0700 "${JUPYTER_RUNTIME_DIR}"

ARGS=(
  --ip=127.0.0.1
  --port="${JUPYTER_PORT}"
  --ServerApp.root_dir=/workspace
  --NotebookApp.root_dir=/workspace
  --no-browser
  --allow-root
)
if [[ -n "${JUPYTER_TOKEN:-}" ]]; then
  ARGS+=(--IdentityProvider.token="${JUPYTER_TOKEN}" --NotebookApp.token="${JUPYTER_TOKEN}")
else
  ARGS+=(--IdentityProvider.token="" --NotebookApp.token="")
fi

exec jupyter notebook "${ARGS[@]}" >"${JUPYTER_RUNTIME_DIR}/jupyter.log" 2>&1
