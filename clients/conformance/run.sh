#!/usr/bin/env bash
# Runs the SDK conformance runners (Python, TypeScript, Go, Rust, Java, Ruby,
# C#/.NET, PHP) against a running Kosha (default: the integration stack's query
# pod on :8081) through faultproxy.py. Exits non-zero if any runner fails;
# JUnit / logs land in build/conformance/.
#
#   clients/conformance/run.sh [upstream-url]
#
# Set CONFORMANCE_SDKS="python typescript ..." to run a subset.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
UPSTREAM=${1:-${KOSHA_CONFORMANCE_UPSTREAM:-http://localhost:8081}}
PROXY_PORT=${FAULTPROXY_PORT:-18081}
CONTROL_PORT=${FAULTPROXY_CONTROL_PORT:-18091}
PYTHON=${PYTHON:-python3}
GO=${GO:-go}
MVN=${MVN:-mvn}
RUBY=${RUBY:-ruby}
DOTNET=${DOTNET:-dotnet}
PHP=${PHP:-php}
SDKS=${CONFORMANCE_SDKS:-"python typescript go rust java ruby dotnet php"}
want() { case " $SDKS " in *" $1 "*) return 0 ;; esac; return 1; }

OUT="$ROOT/build/conformance"
mkdir -p "$OUT"

"$PYTHON" clients/conformance/faultproxy.py --upstream "$UPSTREAM" \
  --listen "$PROXY_PORT" --control "$CONTROL_PORT" >"$OUT/faultproxy.log" 2>&1 &
PROXY_PID=$!
trap 'kill $PROXY_PID 2>/dev/null || true' EXIT
for _ in $(seq 1 50); do
  curl -fsS "http://127.0.0.1:$CONTROL_PORT/healthz" >/dev/null 2>&1 && break
  sleep 0.2
done
curl -fsS "http://127.0.0.1:$CONTROL_PORT/healthz" >/dev/null || { cat "$OUT/faultproxy.log"; exit 1; }

export KOSHA_CONFORMANCE_URL="http://127.0.0.1:$PROXY_PORT"
export KOSHA_CONFORMANCE_CONTROL="http://127.0.0.1:$CONTROL_PORT"
export KOSHA_CONFORMANCE_RUN_ID=${KOSHA_CONFORMANCE_RUN_ID:-$(date +%s)}

status=0
if want python; then
  echo "== python"
  "$PYTHON" -m pytest clients/python/tests/conformance -q --junitxml="$OUT/python.xml" || status=1
fi
if want typescript; then
  echo "== typescript"
  (cd clients/typescript && npx vitest run test/conformance.test.ts \
    --reporter=default --reporter=junit --outputFile.junit="$OUT/typescript.xml") || status=1
fi
if want go; then
  echo "== go"
  (cd clients/go && "$GO" test -tags conformance -run Conformance -count=1 -v ./... 2>&1 | tee "$OUT/go.log") || status=1
fi
if want rust; then
  echo "== rust"
  (cd clients/rust && cargo test --test conformance -- --nocapture 2>&1 | tee "$OUT/rust.log") || status=1
fi
if want java; then
  echo "== java"
  (cd clients/java && "$MVN" -B test -Dtest=ConformanceTest 2>&1 | tee "$OUT/java.log") || status=1
fi
if want ruby; then
  echo "== ruby"
  (cd clients/ruby && "$RUBY" -Ilib:test test/conformance_test.rb 2>&1 | tee "$OUT/ruby.log") || status=1
fi
if want dotnet; then
  echo "== dotnet"
  (cd clients/dotnet && "$DOTNET" test --filter "FullyQualifiedName~ConformanceTests" --logger "console;verbosity=normal" 2>&1 | tee "$OUT/dotnet.log") || status=1
fi
if want php; then
  echo "== php"
  (cd clients/php && "$PHP" vendor/bin/phpunit tests/ConformanceTest.php --log-junit "$OUT/php.xml" 2>&1 | tee "$OUT/php.log") || status=1
fi

[ "$status" = 0 ] && echo "conformance: all requested SDKs passed ($SDKS)" || echo "conformance: FAILED (see $OUT)"
exit "$status"
