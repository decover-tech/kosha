#!/usr/bin/env bash
# Runs the three quickstarts in clean projects against $KOSHA_HOST with
# $KOSHA_API_KEY.
#
#   run.sh published [SDK...]  install what PyPI, npm and the Go proxy serve
#                              (the versions in this checkout's package metadata,
#                              i.e. SDK.md's compatibility matrix)
#   run.sh checkout [SDK...]   install this checkout's SDKs instead
#
# SDK is python, typescript, go or rust (default: python typescript go).
#
# Nothing else is used: no source tree on the import path, no flush.
set -euo pipefail
MODE="${1:-published}"
shift || true
SDKS="${*:-python typescript go}"
want() { case " $SDKS " in *" $1 "*) return 0 ;; esac; return 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"
CLIENTS="$(cd "$HERE/../.." && pwd)"
: "${KOSHA_HOST:?set KOSHA_HOST}" "${KOSHA_API_KEY:?set KOSHA_API_KEY}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
PY_VERSION="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$CLIENTS/python/pyproject.toml")"
TS_VERSION="$(node -p "require('$CLIENTS/typescript/package.json').version")"
GO_VERSION="$(sed -n 's/^const Version = "\(.*\)"$/\1/p' "$CLIENTS/go/version.go")"
RUST_VERSION="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$CLIENTS/rust/Cargo.toml" | head -n 1)"

if want python; then
echo "--- python ($MODE)"
python3 -m venv "$WORK/py"
if [ "$MODE" = published ]; then "$WORK/py/bin/pip" install -q "kosha-client==$PY_VERSION"
else
  # Build from a clean copy: the checkout's tracked build/ directory can be stale.
  mkdir -p "$WORK/pysrc" && (cd "$CLIENTS/python" && tar --exclude=./build --exclude='*.egg-info' -cf - .) | tar -C "$WORK/pysrc" -xf -
  "$WORK/py/bin/pip" install -q "$WORK/pysrc"
fi
(cd "$WORK" && "$WORK/py/bin/python" "$HERE/python/quickstart.py")
# The snippets docs/quickstart.md shows, against the released package (#687). Checkout mode
# skips them: the docs may already use API the pinned server image does not serve yet.
if [ "$MODE" = published ]; then
  (cd "$WORK" && "$WORK/py/bin/python" "$HERE/doc_snippets.py" "$CLIENTS/../docs/quickstart.md")
fi
fi

if want typescript; then
echo "--- typescript ($MODE)"
mkdir "$WORK/ts" && cp "$HERE/typescript/"* "$WORK/ts/"
if [ "$MODE" = published ]; then (cd "$WORK/ts" && npm install --no-audit --no-fund -q "@decover/kosha@$TS_VERSION")
else
  (cd "$CLIENTS/typescript" && npm ci --no-audit --no-fund -q && npm run -s build && npm pack -q --pack-destination "$WORK" >/dev/null)
  (cd "$WORK/ts" && npm install --no-audit --no-fund -q "$WORK"/decover-kosha-*.tgz)
fi
(cd "$WORK/ts" && node quickstart.mjs)
fi

if want go; then
echo "--- go ($MODE)"
mkdir "$WORK/go" && cp "$HERE/go/"* "$WORK/go/"
(
cd "$WORK/go"
if [ "$MODE" = published ]; then go mod edit -require="github.com/decover-tech/kosha/clients/go@v$GO_VERSION"
else go mod edit -replace="github.com/decover-tech/kosha/clients/go=$CLIENTS/go"; fi
GOFLAGS=-mod=mod go run .
)
fi

if want rust; then
echo "--- rust ($MODE)"
cp -R "$HERE/rust" "$WORK/rust"
(
cd "$WORK/rust"
if [ "$MODE" = published ]; then
  sed -i.bak "s|^kosha-client = .*|kosha-client = \"=$RUST_VERSION\"|" Cargo.toml && rm -f Cargo.toml.bak
else
  sed -i.bak "s|^kosha-client = .*|kosha-client = { path = \"$CLIENTS/rust\" }|" Cargo.toml && rm -f Cargo.toml.bak
fi
cargo run --quiet
)
fi
echo "quickstarts passed: $SDKS ($MODE)"
