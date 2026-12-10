"""OpenAI function-calling and Anthropic tool-use helpers backed by Kosha / AsyncKosha.

Strictly layered over ``Namespace`` and ``AsyncNamespace`` (``clients/SDK.md``):
no duplicated HTTP transport or wire serialization.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from .. import filters as F
from ..native import KoshaConfigError
from ..sdk import AsyncNamespace, Namespace

_TOOL_SPECS: list[dict[str, Any]] = [
    {
        "name": "kosha_search",
        "description": "Lexical BM25 search over documents in the Kosha namespace.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search query text."},
                "limit": {"type": "integer", "minimum": 1, "description": "Maximum hits to return."},
                "filter": {"type": "object", "description": "Optional native Kosha filter clause."},
                "highlight": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional field names to highlight.",
                },
            },
            "required": ["query"],
            "additionalProperties": False,
        },
    },
    {
        "name": "kosha_semantic_search",
        "description": "Vector kNN similarity search over documents in the Kosha namespace.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Query text embedded server-side."},
                "vector": {
                    "type": "array",
                    "items": {"type": "number"},
                    "description": "Pre-computed query vector.",
                },
                "k": {"type": "integer", "minimum": 1, "description": "Number of nearest neighbours."},
                "filter": {"type": "object", "description": "Optional native Kosha filter clause."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "kosha_hybrid_search",
        "description": "Hybrid BM25 + vector kNN search fused with Reciprocal Rank Fusion (RRF).",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Lexical and semantic query text."},
                "vector": {
                    "type": "array",
                    "items": {"type": "number"},
                    "description": "Optional pre-computed query vector.",
                },
                "limit": {"type": "integer", "minimum": 1, "description": "Maximum fused hits."},
                "k": {"type": "integer", "minimum": 1, "description": "kNN candidate pool size."},
                "filter": {"type": "object", "description": "Optional native Kosha filter clause."},
            },
            "required": ["query"],
            "additionalProperties": False,
        },
    },
    {
        "name": "kosha_get",
        "description": "Fetch a single document by its id.",
        "parameters": {
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "Document id."},
                "select": {"type": "array", "items": {"type": "string"}, "description": "Optional stored fields."},
            },
            "required": ["id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "kosha_count",
        "description": "Count documents matching an optional filter or query.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Optional query text."},
                "filter": {"type": "object", "description": "Optional native Kosha filter clause."},
            },
            "additionalProperties": False,
        },
    },
]


def _selected_specs(include_vector: bool) -> list[dict[str, Any]]:
    if include_vector:
        return list(_TOOL_SPECS)
    return [s for s in _TOOL_SPECS if s["name"] not in ("kosha_semantic_search", "kosha_hybrid_search")]


def openai_tools(*, include_vector: bool = False) -> list[dict[str, Any]]:
    """Return tool schemas formatted for OpenAI Chat Completions / Responses ``tools=``."""
    return [
        {
            "type": "function",
            "function": {
                "name": spec["name"],
                "description": spec["description"],
                "parameters": spec["parameters"],
            },
        }
        for spec in _selected_specs(include_vector)
    ]


def anthropic_tools(*, include_vector: bool = False) -> list[dict[str, Any]]:
    """Return tool schemas formatted for Anthropic Messages ``tools=``."""
    return [
        {
            "name": spec["name"],
            "description": spec["description"],
            "input_schema": spec["parameters"],
        }
        for spec in _selected_specs(include_vector)
    ]


def _parse_args(arguments: str | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(arguments, str):
        parsed = json.loads(arguments)
        if not isinstance(parsed, dict):
            raise KoshaConfigError("tool arguments JSON must decode to an object")
        return parsed
    return dict(arguments)


def _merge_filter(base: Mapping[str, Any] | None, extra: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if base and extra:
        return F.all_of(dict(base), dict(extra))
    if extra is not None:
        return dict(extra)
    if base is not None:
        return dict(base)
    return None


class KoshaToolRunner:
    """Executes OpenAI or Anthropic tool calls synchronously over a ``Namespace``."""

    def __init__(
        self,
        namespace: Namespace,
        *,
        vector_field: str | None = None,
        default_limit: int = 5,
        max_limit: int = 25,
        operator: str | None = "or",
        base_filter: Mapping[str, Any] | None = None,
        select: Sequence[str] | None = None,
        consistency: str | None = None,
    ) -> None:
        self.namespace = namespace
        self.vector_field = vector_field
        self.default_limit = default_limit
        self.max_limit = max_limit
        self.operator = operator
        self.base_filter = dict(base_filter) if base_filter is not None else None
        self.select = list(select) if select is not None else None
        self.consistency = consistency

    @property
    def openai_tools(self) -> list[dict[str, Any]]:
        return openai_tools(include_vector=bool(self.vector_field))

    @property
    def anthropic_tools(self) -> list[dict[str, Any]]:
        return anthropic_tools(include_vector=bool(self.vector_field))

    def _cap(self, value: Any) -> int:
        n = self.default_limit if value is None else int(value)
        if n < 1:
            raise KoshaConfigError(f"limit must be >= 1, got {n}")
        return min(n, self.max_limit)

    def execute(self, name: str, arguments: str | Mapping[str, Any]) -> dict[str, Any]:
        args = _parse_args(arguments)
        eff_filter = _merge_filter(self.base_filter, args.get("filter"))
        if name == "kosha_search":
            kw: dict[str, Any] = {"limit": self._cap(args.get("limit"))}
            if eff_filter is not None:
                kw["filter"] = eff_filter
            if self.operator is not None:
                kw["operator"] = self.operator
            if self.select is not None:
                kw["select"] = self.select
            if self.consistency is not None:
                kw["consistency"] = self.consistency
            if args.get("highlight"):
                kw["highlight"] = list(args["highlight"])
            return self.namespace.search(args["query"], **kw)
        if name == "kosha_semantic_search":
            if not self.vector_field:
                raise KoshaConfigError("kosha_semantic_search requires vector_field")
            return self.namespace.semantic_search(
                self.vector_field,
                text=args.get("query"),
                vector=args.get("vector"),
                k=self._cap(args.get("k")),
                filter=eff_filter,
                select=self.select,
                consistency=self.consistency,
            )
        if name == "kosha_hybrid_search":
            if not self.vector_field:
                raise KoshaConfigError("kosha_hybrid_search requires vector_field")
            return self.namespace.hybrid_search(
                args["query"],
                self.vector_field,
                vector=args.get("vector"),
                k=int(args.get("k") or 50),
                limit=self._cap(args.get("limit")),
                filter=eff_filter,
                select=self.select,
                consistency=self.consistency,
            )
        if name == "kosha_get":
            doc = self.namespace.get(args["id"], select=args.get("select", self.select), consistency=self.consistency)
            return {"found": doc is not None, "document": doc}
        if name == "kosha_count":
            return self.namespace.count(eff_filter, text=args.get("query", ""), consistency=self.consistency)
        raise KoshaConfigError(f"unknown tool {name!r}")

    def openai_tool_message(self, tool_call_id: str, name: str, arguments: str | Mapping[str, Any]) -> dict[str, Any]:
        """Run a tool call and format an OpenAI ``role="tool"`` message."""
        return {"role": "tool", "tool_call_id": tool_call_id, "content": json.dumps(self.execute(name, arguments))}

    def anthropic_tool_result(self, tool_use_id: str, name: str, arguments: str | Mapping[str, Any]) -> dict[str, Any]:
        """Run a tool call and format an Anthropic ``tool_result`` block."""
        return {
            "type": "tool_result",
            "tool_use_id": tool_use_id,
            "content": json.dumps(self.execute(name, arguments)),
        }


class AsyncKoshaToolRunner:
    """Async twin of ``KoshaToolRunner`` backed by ``AsyncNamespace``."""

    def __init__(
        self,
        namespace: AsyncNamespace,
        *,
        vector_field: str | None = None,
        default_limit: int = 5,
        max_limit: int = 25,
        operator: str | None = "or",
        base_filter: Mapping[str, Any] | None = None,
        select: Sequence[str] | None = None,
        consistency: str | None = None,
    ) -> None:
        self.namespace = namespace
        self.vector_field = vector_field
        self.default_limit = default_limit
        self.max_limit = max_limit
        self.operator = operator
        self.base_filter = dict(base_filter) if base_filter is not None else None
        self.select = list(select) if select is not None else None
        self.consistency = consistency

    @property
    def openai_tools(self) -> list[dict[str, Any]]:
        return openai_tools(include_vector=bool(self.vector_field))

    @property
    def anthropic_tools(self) -> list[dict[str, Any]]:
        return anthropic_tools(include_vector=bool(self.vector_field))

    def _cap(self, value: Any) -> int:
        n = self.default_limit if value is None else int(value)
        if n < 1:
            raise KoshaConfigError(f"limit must be >= 1, got {n}")
        return min(n, self.max_limit)

    async def execute(self, name: str, arguments: str | Mapping[str, Any]) -> dict[str, Any]:
        args = _parse_args(arguments)
        eff_filter = _merge_filter(self.base_filter, args.get("filter"))
        if name == "kosha_search":
            kw: dict[str, Any] = {"limit": self._cap(args.get("limit"))}
            if eff_filter is not None:
                kw["filter"] = eff_filter
            if self.operator is not None:
                kw["operator"] = self.operator
            if self.select is not None:
                kw["select"] = self.select
            if self.consistency is not None:
                kw["consistency"] = self.consistency
            if args.get("highlight"):
                kw["highlight"] = list(args["highlight"])
            return await self.namespace.search(args["query"], **kw)
        if name == "kosha_semantic_search":
            if not self.vector_field:
                raise KoshaConfigError("kosha_semantic_search requires vector_field")
            return await self.namespace.semantic_search(
                self.vector_field,
                text=args.get("query"),
                vector=args.get("vector"),
                k=self._cap(args.get("k")),
                filter=eff_filter,
                select=self.select,
                consistency=self.consistency,
            )
        if name == "kosha_hybrid_search":
            if not self.vector_field:
                raise KoshaConfigError("kosha_hybrid_search requires vector_field")
            return await self.namespace.hybrid_search(
                args["query"],
                self.vector_field,
                vector=args.get("vector"),
                k=int(args.get("k") or 50),
                limit=self._cap(args.get("limit")),
                filter=eff_filter,
                select=self.select,
                consistency=self.consistency,
            )
        if name == "kosha_get":
            doc = await self.namespace.get(
                args["id"], select=args.get("select", self.select), consistency=self.consistency
            )
            return {"found": doc is not None, "document": doc}
        if name == "kosha_count":
            return await self.namespace.count(eff_filter, text=args.get("query", ""), consistency=self.consistency)
        raise KoshaConfigError(f"unknown tool {name!r}")

    async def openai_tool_message(
        self, tool_call_id: str, name: str, arguments: str | Mapping[str, Any]
    ) -> dict[str, Any]:
        return {
            "role": "tool",
            "tool_call_id": tool_call_id,
            "content": json.dumps(await self.execute(name, arguments)),
        }

    async def anthropic_tool_result(
        self, tool_use_id: str, name: str, arguments: str | Mapping[str, Any]
    ) -> dict[str, Any]:
        return {
            "type": "tool_result",
            "tool_use_id": tool_use_id,
            "content": json.dumps(await self.execute(name, arguments)),
        }
