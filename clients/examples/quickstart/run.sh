#!/usr/bin/env bash
# Runs the SDK quickstarts in clean projects against $KOSHA_HOST with
# $KOSHA_API_KEY.
#
#   run.sh published [SDK...]  install what each package registry serves
#                              (the versions in this checkout's package metadata,
#                              i.e. SDK.md's compatibility matrix)
#   run.sh checkout [SDK...]   install this checkout's SDKs instead
#
# SDK is python, typescript, go, rust, java, ruby, dotnet or php
# (default: python typescript go).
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
MVN="${MVN:-mvn}"
RUBY="${RUBY:-ruby}"
GEM="${GEM:-gem}"
DOTNET="${DOTNET:-dotnet}"
PHP="${PHP:-php}"
COMPOSER_CMD="${COMPOSER_CMD:-composer}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
PY_VERSION="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$CLIENTS/python/pyproject.toml")"
TS_VERSION="$(node -p "require('$CLIENTS/typescript/package.json').version")"
GO_VERSION="$(sed -n 's/^const Version = "\(.*\)"$/\1/p' "$CLIENTS/go/version.go")"
RUST_VERSION="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$CLIENTS/rust/Cargo.toml" | head -n 1)"
JAVA_VERSION="$(sed -n 's|^  <version>\(.*\)</version>$|\1|p' "$CLIENTS/java/pom.xml" | head -n 1)"
RUBY_VERSION="$(sed -n 's/.*VERSION = "\(.*\)".*/\1/p' "$CLIENTS/ruby/lib/kosha/version.rb" | head -n 1)"
DOTNET_VERSION="$(sed -n 's|.*<Version>\(.*\)</Version>.*|\1|p' "$CLIENTS/dotnet/src/Decover.Kosha/Decover.Kosha.csproj" | head -n 1)"
PHP_VERSION="$(sed -n "s/.*VERSION = '\(.*\)'.*/\1/p" "$CLIENTS/php/src/Kosha.php" | head -n 1)"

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

if want java; then
echo "--- java ($MODE)"
cp -R "$HERE/java" "$WORK/java"
if [ "$MODE" = checkout ]; then
  (cd "$CLIENTS/java" && "$MVN" -B -q install -DskipTests)
fi
(
cd "$WORK/java"
sed -i.bak "s|<version>0\.1\.0</version>|<version>$JAVA_VERSION</version>|g" pom.xml && rm -f pom.xml.bak
"$MVN" -B -q compile exec:java
)
fi

if want ruby; then
echo "--- ruby ($MODE)"
cp -R "$HERE/ruby" "$WORK/ruby"
mkdir -p "$WORK/gems"
if [ "$MODE" = published ]; then
  "$GEM" install --no-document --install-dir "$WORK/gems" kosha-client -v "$RUBY_VERSION"
else
  (cd "$CLIENTS/ruby" && "$GEM" build kosha-client.gemspec --output "$WORK/kosha-client-$RUBY_VERSION.gem" >/dev/null)
  "$GEM" install --no-document --install-dir "$WORK/gems" "$WORK/kosha-client-$RUBY_VERSION.gem" >/dev/null
fi
(cd "$WORK/ruby" && GEM_HOME="$WORK/gems" GEM_PATH="$WORK/gems" "$RUBY" quickstart.rb)
fi

if want dotnet; then
echo "--- dotnet ($MODE)"
cp -R "$HERE/dotnet" "$WORK/dotnet"
(
cd "$WORK/dotnet"
if [ "$MODE" = published ]; then
  "$DOTNET" run -c Release -p:KoshaPackageVersion="$DOTNET_VERSION"
else
  sed -i.bak "s|\.\.\\\\\.\.\\\\\.\.\\\\dotnet\\\\src\\\\Decover\.Kosha\\\\Decover\.Kosha\.csproj|$CLIENTS/dotnet/src/Decover.Kosha/Decover.Kosha.csproj|g" Quickstart.csproj && rm -f Quickstart.csproj.bak
  "$DOTNET" run -c Release
fi
)
fi

if want php; then
echo "--- php ($MODE)"
cp -R "$HERE/php" "$WORK/php"
if [ "$MODE" = checkout ]; then
  "$PHP" -r '
    $p = $argv[1] . "/composer.json";
    $d = json_decode(file_get_contents($p), true);
    $d["repositories"] = [["type" => "path", "url" => $argv[2], "options" => ["versions" => ["decover/kosha" => $argv[3]]]]];
    $d["require"]["decover/kosha"] = $argv[3];
    file_put_contents($p, json_encode($d, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES) . "\n");
  ' "$WORK/php" "$CLIENTS/php" "$PHP_VERSION"
else
  "$PHP" -r '
    $p = $argv[1] . "/composer.json";
    $d = json_decode(file_get_contents($p), true);
    $d["require"]["decover/kosha"] = $argv[2];
    file_put_contents($p, json_encode($d, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES) . "\n");
  ' "$WORK/php" "$PHP_VERSION"
fi
(cd "$WORK/php" && $COMPOSER_CMD install --no-interaction --no-progress --quiet && "$PHP" quickstart.php)
fi

echo "quickstarts passed: $SDKS ($MODE)"
