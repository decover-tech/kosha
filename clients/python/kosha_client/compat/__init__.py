"""Compatibility shims for OpenSearch and Turbopuffer.

- ``Serializer`` and ``Transport`` provide the duck-typed objects that
  ``opensearchpy.helpers.bulk()`` and ``opensearch_dsl`` expect so that
  ``KoshaClient`` works as a drop-in replacement for ``opensearchpy.OpenSearch``.
- ``kosha_client.compat.turbopuffer`` provides a supported drop-in Turbopuffer
  client adapter and request/response translation layer (#964).
"""

from __future__ import annotations

import json
from typing import Any

from ..transport import json_default


class Serializer:
    """Mimics ``opensearchpy.serializer.JSONSerializer``.

    ``opensearchpy.helpers.bulk()`` grabs ``client.transport.serializer.dumps``
    to encode action lines.  This shim makes that work without importing
    opensearchpy itself.
    """

    def dumps(self, data: Any) -> str:
        if isinstance(data, str):
            return data
        return json.dumps(data, default=json_default)


class Transport:
    """Duck-typed transport for ``opensearchpy.helpers.bulk()``.

    ``helpers.bulk()`` reads ``client.transport.serializer``.  That's the
    *only* attribute it accesses — no actual HTTP transport logic.
    """

    def __init__(self) -> None:
        self.serializer = Serializer()


__all__ = ["Serializer", "Transport"]
