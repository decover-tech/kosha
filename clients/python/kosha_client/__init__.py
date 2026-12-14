"""Kosha client.

``Kosha`` / ``AsyncKosha`` are the native SDK: ordinary dict documents,
namespace handles, lexical/semantic/hybrid search, filters (``F``), counts,
aggregations, branches (see clients/SDK.md)::

    from kosha_client import Kosha, F
    kosha = Kosha()  # KOSHA_HOST, KOSHA_API_KEY
    docs = kosha.namespace("docs")
    docs.upsert([{"id": "1", "title": "Indemnity clause", "year": 2024}])
    docs.search("indemnity", filter=F.range_("year", gte=2020))["hits"]

``KoshaClient`` is the OpenSearch compatibility adapter, a drop-in
replacement for opensearchpy.OpenSearch.

Usage (swap two lines where you build your OpenSearch client)::

    # Before:
    # from opensearchpy import OpenSearch
    # client = OpenSearch(hosts=[...], http_auth=(...))

    # After:
    from kosha_client import KoshaClient as OpenSearch
    client = OpenSearch(hosts=[...], http_auth=(...))

All existing opensearch_dsl code (Search, Q, Document.save, helpers.bulk)
works because KoshaClient.search(), .index(), .bulk() return dicts in the
same shape as the OpenSearch / Elasticsearch JSON API.

``KoshaClient.search_all()`` and ``.bulk_index()`` take native /v1 bodies
and behave like the TypeScript and Go SDKs' ``searchAll`` / ``bulkIndex``.

``AgentTools`` is the agent-facing SDK behind the ``kosha-mcp`` MCP server.
"""

from . import filters
from .agent import AgentTools, AsyncAgentTools
from .async_client import AsyncKoshaClient
from .async_client import AsyncNamespace as AsyncNativeNamespace
from .async_transport import AsyncTransport
from .client import KoshaClient
from .cutover import (
    AsyncShadowReader,
    CutoverMode,
    DualWriter,
    DualWriteStats,
    ShadowComparison,
    ShadowReader,
    ShadowStats,
    compute_top_k_overlap,
    extract_hit_ids,
)
from .native import AsyncSearchIterator, BulkError, KoshaCompatibilityWarning, KoshaConfigError
from .native import Namespace as NativeNamespace
from .sdk import NATURAL_LANGUAGE_SCHEMA, AsyncKosha, AsyncNamespace, Kosha, Namespace
from .transport import KoshaRequestError

F = filters

__all__ = [
    "AgentTools",
    "AsyncAgentTools",
    "AsyncKosha",
    "AsyncKoshaClient",
    "AsyncNamespace",
    "AsyncNativeNamespace",
    "AsyncSearchIterator",
    "AsyncShadowReader",
    "AsyncTransport",
    "BulkError",
    "CutoverMode",
    "DualWriteStats",
    "DualWriter",
    "F",
    "Kosha",
    "NATURAL_LANGUAGE_SCHEMA",
    "KoshaClient",
    "KoshaCompatibilityWarning",
    "KoshaConfigError",
    "KoshaRequestError",
    "Namespace",
    "NativeNamespace",
    "ShadowComparison",
    "ShadowReader",
    "ShadowStats",
    "compute_top_k_overlap",
    "extract_hit_ids",
    "filters",
]
