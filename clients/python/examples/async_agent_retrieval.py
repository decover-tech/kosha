"""Bounded-concurrency agent retrieval using ``AsyncKoshaClient`` (#595).

Runs multiple retrieval sub-queries in parallel against a Kosha namespace while
bounding in-flight requests with an explicit ``asyncio.Semaphore`` and closing
connections automatically via ``async with``.

    KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-... python examples/async_agent_retrieval.py
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Sequence
from typing import Any

from kosha_client import AsyncKoshaClient, AsyncNativeNamespace as AsyncNamespace, KoshaConfigError


async def retrieve_parallel(
    namespace: AsyncNamespace,
    queries: Sequence[str],
    *,
    max_concurrency: int = 4,
    max_results: int = 5,
    filter: dict[str, Any] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Execute ``queries`` concurrently with at most ``max_concurrency`` in flight.

    Cancels sibling tasks automatically if the caller cancels the outer task.
    """
    if max_concurrency < 1:
        raise KoshaConfigError("max_concurrency must be at least 1")

    semaphore = asyncio.Semaphore(max_concurrency)

    async def run_one(query: str) -> tuple[str, list[dict[str, Any]]]:
        body: dict[str, Any] = {"query_text": query, "max_results": max_results}
        if filter is not None:
            body["filter"] = filter
        async with semaphore:
            response = await namespace.search(body)
        return query, list(response.get("results") or [])

    tasks = [asyncio.create_task(run_one(q)) for q in queries]
    try:
        pairs = await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise

    return dict(pairs)


async def main() -> None:
    ns_name = os.environ.get("KOSHA_NAMESPACE", "async-agent-demo")
    queries = [
        "indemnification cap",
        "limitation of liability",
        "termination for convenience",
        "governing law",
        "confidentiality obligations",
        "renewal notice period",
    ]
    async with AsyncKoshaClient() as client:
        ns = client.namespace(ns_name)
        results = await retrieve_parallel(ns, queries, max_concurrency=3, max_results=5)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
