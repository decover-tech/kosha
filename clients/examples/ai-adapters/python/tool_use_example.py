"""End-to-end OpenAI & Anthropic tool-use recipe backed by Kosha / AsyncKosha.

    export KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-kosha-dev
    python clients/examples/ai-adapters/python/tool_use_example.py
"""

from __future__ import annotations

import asyncio
import json
import uuid

from kosha_client import NATURAL_LANGUAGE_SCHEMA, AsyncKosha, Kosha
from kosha_client.adapters.tools import AsyncKoshaToolRunner, KoshaToolRunner


async def verify_async(ns_name: str) -> None:
    async with AsyncKosha() as kosha:
        runner = AsyncKoshaToolRunner(kosha.namespace(ns_name))
        tool_result = await runner.anthropic_tool_result("tu_async", "kosha_count", {})
        payload = json.loads(tool_result["content"])
        assert payload["count"] == 2, payload


def main() -> None:
    ns_name = f"ai-tools-{uuid.uuid4().hex[:8]}"
    with Kosha() as kosha:
        ns = kosha.namespace(ns_name, types={"status": "keyword"})
        ns.create(schema=NATURAL_LANGUAGE_SCHEMA)
        try:
            ns.upsert(
                [
                    {"id": "1", "title": "Indemnity clause in MSA", "status": "open"},
                    {"id": "2", "title": "Merger antitrust review", "status": "closed"},
                ]
            )
            runner = KoshaToolRunner(ns)
            assert any(t["function"]["name"] == "kosha_search" for t in runner.openai_tools)
            assert any(t["name"] == "kosha_get" for t in runner.anthropic_tools)

            msg = runner.openai_tool_message("call_1", "kosha_search", json.dumps({"query": "indemnity", "limit": 3}))
            res = json.loads(msg["content"])
            assert res["hits"][0]["id"] == "1", res

            got = runner.execute("kosha_get", {"id": "2"})
            assert got["found"] and got["document"]["status"] == "closed", got

            asyncio.run(verify_async(ns_name))
            print("ai-adapters (python/tools): ok")
        finally:
            ns.drop()


if __name__ == "__main__":
    main()
