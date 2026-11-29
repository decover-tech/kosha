#!/usr/bin/env bash
# Bootstraps deploy/selfhost, writes data with the Python SDK, restarts the
# stack (process restart, down/up with the volumes kept, then down/up with
# the kosha data volume deleted) and checks
# that flushed documents, deletions, the schema and a branch survive.
#
#   scripts/smoke/selfhost_restart.sh [PIP_SPEC]   (default: clients/python)
#
# Removes the stack and its volumes on exit unless KEEP=1.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
PIP_SPEC="${1:-clients/python}"
STACK=deploy/selfhost
[ ! -f "$STACK/.env" ] || { echo "$STACK/.env exists: this test deletes the stack's volumes; run it on a checkout without a deployment" >&2; exit 1; }
VENV="$(mktemp -d)"
cleanup() {
  [ "${KEEP:-0}" = 1 ] || (cd "$STACK" && docker compose down -v >/dev/null 2>&1 && rm -f .env kosha.env) || true
  rm -rf "$VENV"
}
trap cleanup EXIT

if [ "$PIP_SPEC" = clients/python ]; then
  # Install from a clean copy: the tracked clients/python/build/ can be stale.
  mkdir -p "$VENV/src" && (cd clients/python && tar --exclude=./build --exclude='*.egg-info' -cf - .) | tar -C "$VENV/src" -xf -
  PIP_SPEC="$VENV/src"
fi
python3 -m venv "$VENV" && "$VENV/bin/pip" install -q "$PIP_SPEC"
"$STACK/bootstrap.sh"
set -a; . "$STACK/kosha.env"; set +a

"$VENV/bin/python" scripts/smoke/selfhost_restart.py write

echo "--- docker compose restart kosha"
(cd "$STACK" && docker compose restart kosha >/dev/null) && "$STACK/bootstrap.sh" check
"$VENV/bin/python" scripts/smoke/selfhost_restart.py verify

echo "--- docker compose down && up (volumes kept)"
(cd "$STACK" && docker compose down >/dev/null) && "$STACK/bootstrap.sh"
"$VENV/bin/python" scripts/smoke/selfhost_restart.py verify

echo "--- lose the kosha volume (local disk); the WAL and segments are in the object store"
(cd "$STACK" && docker compose down >/dev/null && docker volume rm -f kosha-selfhost_kosha-data >/dev/null) && "$STACK/bootstrap.sh"
"$VENV/bin/python" scripts/smoke/selfhost_restart.py verify
echo "self-hosted restart check passed"
