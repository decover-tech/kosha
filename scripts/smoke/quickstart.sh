#!/usr/bin/env bash
# Runs the README's "60-second quickstart" exactly as a new user would, then
# the Python client against the same server.
#
#   scripts/smoke/quickstart.sh [IMAGE] [PIP_SPEC]
#
# IMAGE     image to run in place of the README's decoverai/kosha:latest
#           (default: the README's own image, i.e. the published one)
# PIP_SPEC  what to `pip install` for the client check (default:
#           kosha-client, i.e. whatever PyPI serves; pass clients/python to
#           test the checkout)
#
# The shell commands come from README.md itself (the two ```bash blocks under
# "## 60-second quickstart"), so the README cannot drift from what is tested.
# Fails unless every step succeeds and both searches return the indexed doc.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
IMAGE="${1:-}"
PIP_SPEC="${2:-kosha-client}"
NAME="kosha-quickstart-smoke-$$"
WORK="$(mktemp -d)"
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT

# The ```bash blocks of the quickstart section, one file per block.
awk -v dir="$WORK" '
  /^## 60-second quickstart/ { in_sec = 1; next }
  in_sec && /^## /           { exit }
  in_sec && /^```bash/       { n++; out = dir "/block" n ".sh"; next }
  in_sec && /^```/           { out = ""; next }
  out                        { print > out }
' README.md
[ -s "$WORK/block1.sh" ] && [ -s "$WORK/block2.sh" ] \
  || { echo "README quickstart: expected two bash blocks (docker run, curl)"; exit 1; }

# Block 1 (docker run, foreground) runs detached under a known name.
grep -q 'docker run' "$WORK/block1.sh" || { echo "block 1 has no docker run"; exit 1; }
sed -i.bak "s/docker run /docker run -d --name $NAME /" "$WORK/block1.sh"
if [ -n "$IMAGE" ]; then
  sed -i.bak -E "s#decoverai/kosha:[A-Za-z0-9._-]+#$IMAGE#" "$WORK/block1.sh"
else
  # A new user has no cached copy: test what the registry serves now, for
  # this host's platform, not whatever `:latest` this machine pulled last.
  docker pull --quiet "$(grep -oE 'decoverai/kosha:[A-Za-z0-9._-]+' "$WORK/block1.sh")"
fi
echo "--- server: $(tr -s ' \\\n' ' ' < "$WORK/block1.sh")"
bash -euo pipefail "$WORK/block1.sh" >/dev/null

for _ in $(seq 1 60); do
  curl -sf localhost:8080/healthz >/dev/null && break
  sleep 1
done
curl -sf localhost:8080/healthz >/dev/null \
  || { echo "server never became healthy"; docker logs "$NAME"; exit 1; }

# Block 2: the curl flow. Every response is a JSON object on one line.
echo "--- README curl flow"
bash -euo pipefail "$WORK/block2.sh" | tee "$WORK/curl.out"
echo
if grep -q '"error"' "$WORK/curl.out"; then
  echo "FAIL: a quickstart request returned an error"; docker logs "$NAME"; exit 1
fi
grep -q '"doc_id":"1"' "$WORK/curl.out" \
  || { echo "FAIL: search did not return doc 1"; docker logs "$NAME"; exit 1; }

# The Python client the README points at, against the same server.
echo "--- python client: pip install $PIP_SPEC"
python3 -m venv "$WORK/venv"
"$WORK/venv/bin/pip" install --quiet --disable-pip-version-check --no-cache-dir "$PIP_SPEC"
"$WORK/venv/bin/pip" show kosha-client | grep '^Version'
"$WORK/venv/bin/python" - <<'EOF'
from kosha_client import KoshaClient

c = KoshaClient(hosts="http://localhost:8080", api_key="sk-kosha-dev")
assert c.ping(), "ping failed"
c.index(index="smoke-py", id="1", body={"title": "breach of contract"})
c.indices.refresh(index="smoke-py")
for ns in ("smoke-py", "demo"):  # demo: the namespace the curl flow made
    r = c.search(index=ns, body={"query": {"match": {"title": "breach"}}})
    ids = [h["_id"] for h in r["hits"]["hits"]]
    assert "1" in ids, f"{ns}: expected doc 1, got {ids}"
    print(f"{ns}: {ids}")
EOF
echo "PASS"
