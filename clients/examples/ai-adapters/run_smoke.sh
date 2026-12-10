#!/usr/bin/env bash
# Live smoke tests for TypeScript & Python AI framework adapters + RAG/agent-memory examples (#758, #759).
# Expects KOSHA_HOST and KOSHA_API_KEY in the environment.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
PYTHON="${PYTHON:-python3}"
: "${KOSHA_HOST:?set KOSHA_HOST}" "${KOSHA_API_KEY:?set KOSHA_API_KEY}"

echo "== AI adapters (Python: LangChain, LlamaIndex, OpenAI/Anthropic tools)"
PYTHONPATH="$ROOT/clients/python${PYTHONPATH:+:$PYTHONPATH}" "$PYTHON" "$ROOT/clients/examples/ai-adapters/python/langchain_example.py"
PYTHONPATH="$ROOT/clients/python${PYTHONPATH:+:$PYTHONPATH}" "$PYTHON" "$ROOT/clients/examples/ai-adapters/python/llamaindex_example.py"
PYTHONPATH="$ROOT/clients/python${PYTHONPATH:+:$PYTHONPATH}" "$PYTHON" "$ROOT/clients/examples/ai-adapters/python/tool_use_example.py"

echo "== RAG & Agent Memory (Python)"
PYTHONPATH="$ROOT/clients/python${PYTHONPATH:+:$PYTHONPATH}" "$PYTHON" "$ROOT/clients/examples/rag/test_rag.py"
PYTHONPATH="$ROOT/clients/python${PYTHONPATH:+:$PYTHONPATH}" "$PYTHON" "$ROOT/clients/examples/agent-memory/test_memory.py"

echo "== AI adapters, RAG & Agent Memory (TypeScript)"
(cd "$ROOT/clients/typescript" && npm run -s build)
node "$ROOT/clients/examples/ai-adapters/typescript/vercel-ai.mjs"
node "$ROOT/clients/examples/rag/rag.mjs"
node "$ROOT/clients/examples/agent-memory/memory.mjs"

echo "== RAG & Agent Memory (Go)"
(cd "$ROOT/clients/examples/rag/go" && go run .)
(cd "$ROOT/clients/examples/agent-memory/go" && go run .)

echo "ai-adapters + examples smoke: ALL PASSED"
