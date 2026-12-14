"""Zero-downtime cutover helpers: dual-write & async shadow-read (#966).

Provides lightweight, dependency-free primitives for migrating production
search traffic from a legacy engine (Elasticsearch, OpenSearch, Turbopuffer,
LanceDB, etc.) to Kosha:

- :class:`DualWriter` / :class:`AsyncDualWriter`: writes to the primary engine
  synchronously and mirrors upserts/deletes to Kosha (synchronously or in a
  background worker), isolating Kosha errors during shadow/cutover phases.
- :class:`ShadowReader` / :class:`AsyncShadowReader`: serves responses from the
  primary engine while asynchronously shadowing a configurable fraction of
  reads against Kosha, computing top-k overlap and latency deltas.
- :class:`CutoverMode`: single knob to progress from ``SHADOW`` ->
  ``PRIMARY_KOSHA`` (with optional reverse-shadowing back to legacy).
"""

from __future__ import annotations

import asyncio
import random
import threading
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from enum import Enum
from typing import Any, Generic, TypeVar

T = TypeVar("T")


class CutoverMode(str, Enum):
    """Traffic routing stage for zero-downtime migration."""

    #: Legacy engine is primary; Kosha receives best-effort mirrored writes and sampled shadow reads.
    SHADOW = "shadow"
    #: Kosha is primary; legacy engine optionally receives reverse-mirrored writes/shadow reads for fast rollback.
    PRIMARY_KOSHA = "primary_kosha"


@dataclass
class DualWriteStats:
    """Cumulative counters tracked by :class:`DualWriter` / :class:`AsyncDualWriter`."""

    primary_writes: int = 0
    secondary_writes: int = 0
    secondary_errors: int = 0
    primary_deletes: int = 0
    secondary_deletes: int = 0


@dataclass
class ShadowComparison:
    """Result of comparing one primary read against its Kosha shadow read."""

    operation: str
    primary_ids: list[str]
    shadow_ids: list[str]
    top_k_overlap: float
    primary_latency_ms: float
    shadow_latency_ms: float
    error: Exception | None = None


@dataclass
class ShadowStats:
    """Cumulative counters tracked by :class:`ShadowReader` / :class:`AsyncShadowReader`."""

    total_reads: int = 0
    shadowed_reads: int = 0
    shadow_errors: int = 0
    overlap_sum: float = 0.0
    comparisons: int = 0

    @property
    def mean_overlap(self) -> float | None:
        if self.comparisons == 0:
            return None
        return self.overlap_sum / self.comparisons


def extract_hit_ids(result: Any, k: int = 10) -> list[str]:
    """Extract top-k document IDs from a Kosha SDK result, ES/OS dict, or sequence of dicts/strings."""
    if result is None:
        return []
    items: Sequence[Any]
    if isinstance(result, Mapping):
        if "hits" in result:
            hits = result["hits"]
            if isinstance(hits, Mapping) and "hits" in hits:
                # Elasticsearch / OpenSearch response shape
                items = hits["hits"]
            elif isinstance(hits, Sequence):
                # Kosha native SDK response shape
                items = hits
            else:
                return []
        elif "results" in result and isinstance(result["results"], Sequence):
            items = result["results"]
        elif "rows" in result and isinstance(result["rows"], Sequence):
            items = result["rows"]
        else:
            return []
    elif isinstance(result, Sequence) and not isinstance(result, (str, bytes)):
        items = result
    else:
        return []

    out: list[str] = []
    for item in items[:k]:
        if isinstance(item, str):
            out.append(item)
        elif isinstance(item, Mapping):
            ident = item.get("id") or item.get("_id") or item.get("doc_id")
            if ident is not None:
                out.append(str(ident))
    return out


def compute_top_k_overlap(primary_ids: Sequence[str], shadow_ids: Sequence[str], k: int = 10) -> float:
    """Fraction of ``primary_ids[:k]`` present in ``shadow_ids[:k]``."""
    p = list(primary_ids[:k])
    if not p:
        return 1.0 if not shadow_ids else 0.0
    p_set = set(p)
    hits = sum(1 for doc_id in shadow_ids[:k] if doc_id in p_set)
    return min(hits / len(p), 1.0)


class DualWriter:
    """Synchronous dual-write wrapper for zero-downtime migration cutovers.

    In :attr:`CutoverMode.SHADOW` (default), ``primary_upsert`` / ``primary_delete``
    are authoritative and ``kosha_upsert`` / ``kosha_delete`` run best-effort
    (synchronously or via a background thread pool). Failures on the secondary
    never fail the primary request and are forwarded to ``on_error``.

    Flip ``mode=CutoverMode.PRIMARY_KOSHA`` once ``kosha migrate verify`` passes
    to make Kosha authoritative while optionally keeping legacy warm for rollback.
    """

    def __init__(
        self,
        *,
        primary_upsert: Callable[[Sequence[Mapping[str, Any]]], Any],
        kosha_upsert: Callable[[Sequence[Mapping[str, Any]]], Any],
        primary_delete: Callable[[Sequence[str]], Any] | None = None,
        kosha_delete: Callable[[Sequence[str]], Any] | None = None,
        mode: CutoverMode = CutoverMode.SHADOW,
        async_secondary: bool = False,
        max_workers: int = 4,
        on_error: Callable[[str, Exception], None] | None = None,
    ) -> None:
        self.primary_upsert = primary_upsert
        self.kosha_upsert = kosha_upsert
        self.primary_delete = primary_delete
        self.kosha_delete = kosha_delete
        self.mode = mode
        self.async_secondary = async_secondary
        self.on_error = on_error
        self._lock = threading.Lock()
        self._stats = DualWriteStats()
        self._executor = ThreadPoolExecutor(max_workers=max_workers) if async_secondary else None
        self._pending: list[Future[Any]] = []

    @property
    def stats(self) -> DualWriteStats:
        with self._lock:
            return DualWriteStats(**self._stats.__dict__)

    def _run_secondary(self, op: str, fn: Callable[[], Any], is_delete: bool) -> None:
        def _task() -> None:
            try:
                fn()
                with self._lock:
                    if is_delete:
                        self._stats.secondary_deletes += 1
                    else:
                        self._stats.secondary_writes += 1
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self._stats.secondary_errors += 1
                if self.on_error is not None:
                    self.on_error(op, exc)

        if self._executor is not None:
            fut = self._executor.submit(_task)
            with self._lock:
                self._pending = [f for f in self._pending if not f.done()]
                self._pending.append(fut)
        else:
            _task()

    def upsert(self, documents: Iterable[Mapping[str, Any]]) -> Any:
        docs = list(documents)
        if self.mode == CutoverMode.SHADOW:
            result = self.primary_upsert(docs)
            with self._lock:
                self._stats.primary_writes += 1
            self._run_secondary("upsert", lambda: self.kosha_upsert(docs), is_delete=False)
            return result
        result = self.kosha_upsert(docs)
        with self._lock:
            self._stats.primary_writes += 1
        self._run_secondary("upsert", lambda: self.primary_upsert(docs), is_delete=False)
        return result

    def delete(self, ids: Iterable[str]) -> Any:
        id_list = [str(i) for i in ids]
        if self.mode == CutoverMode.SHADOW:
            if self.primary_delete is None:
                raise ValueError("primary_delete callback is not configured")
            result = self.primary_delete(id_list)
            with self._lock:
                self._stats.primary_deletes += 1
            if self.kosha_delete is not None:
                self._run_secondary("delete", lambda: self.kosha_delete(id_list), is_delete=True)
            return result
        if self.kosha_delete is None:
            raise ValueError("kosha_delete callback is not configured")
        result = self.kosha_delete(id_list)
        with self._lock:
            self._stats.primary_deletes += 1
        if self.primary_delete is not None:
            self._run_secondary("delete", lambda: self.primary_delete(id_list), is_delete=True)
        return result

    def flush_pending(self, timeout: float | None = None) -> None:
        """Wait for any background secondary writes submitted with ``async_secondary=True``."""
        with self._lock:
            pending = list(self._pending)
        for fut in pending:
            fut.result(timeout=timeout)

    def close(self) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=True)


class ShadowReader(Generic[T]):
    """Synchronous primary read with background shadow read and parity tracking."""

    def __init__(
        self,
        *,
        primary_read: Callable[..., T],
        kosha_read: Callable[..., Any],
        mode: CutoverMode = CutoverMode.SHADOW,
        sample_rate: float = 1.0,
        top_k: int = 10,
        max_workers: int = 4,
        id_extractor: Callable[[Any, int], list[str]] = extract_hit_ids,
        on_comparison: Callable[[ShadowComparison], None] | None = None,
        on_error: Callable[[str, Exception], None] | None = None,
        rng: random.Random | None = None,
    ) -> None:
        if not 0.0 <= sample_rate <= 1.0:
            raise ValueError(f"sample_rate must be in [0.0, 1.0], got {sample_rate}")
        self.primary_read = primary_read
        self.kosha_read = kosha_read
        self.mode = mode
        self.sample_rate = sample_rate
        self.top_k = top_k
        self.id_extractor = id_extractor
        self.on_comparison = on_comparison
        self.on_error = on_error
        self._rng = rng or random.Random()
        self._lock = threading.Lock()
        self._stats = ShadowStats()
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        self._pending: list[Future[Any]] = []

    @property
    def stats(self) -> ShadowStats:
        with self._lock:
            return ShadowStats(**self._stats.__dict__)

    def read(self, *args: Any, operation: str = "search", **kwargs: Any) -> T:
        if self.mode == CutoverMode.SHADOW:
            active_fn, shadow_fn = self.primary_read, self.kosha_read
        else:
            active_fn, shadow_fn = self.kosha_read, self.primary_read

        t0 = time.perf_counter()
        primary_result = active_fn(*args, **kwargs)
        primary_ms = (time.perf_counter() - t0) * 1000.0

        should_shadow = self.sample_rate >= 1.0 or (
            self.sample_rate > 0.0 and self._rng.random() < self.sample_rate
        )
        with self._lock:
            self._stats.total_reads += 1
            if should_shadow:
                self._stats.shadowed_reads += 1

        if should_shadow:
            primary_ids = self.id_extractor(primary_result, self.top_k)

            def _shadow() -> None:
                st0 = time.perf_counter()
                try:
                    shadow_result = shadow_fn(*args, **kwargs)
                    shadow_ms = (time.perf_counter() - st0) * 1000.0
                    shadow_ids = self.id_extractor(shadow_result, self.top_k)
                    overlap = compute_top_k_overlap(primary_ids, shadow_ids, self.top_k)
                    with self._lock:
                        self._stats.overlap_sum += overlap
                        self._stats.comparisons += 1
                    comp = ShadowComparison(
                        operation=operation,
                        primary_ids=primary_ids,
                        shadow_ids=shadow_ids,
                        top_k_overlap=overlap,
                        primary_latency_ms=primary_ms,
                        shadow_latency_ms=shadow_ms,
                    )
                    if self.on_comparison is not None:
                        self.on_comparison(comp)
                except Exception as exc:  # noqa: BLE001
                    shadow_ms = (time.perf_counter() - st0) * 1000.0
                    with self._lock:
                        self._stats.shadow_errors += 1
                    if self.on_error is not None:
                        self.on_error(operation, exc)
                    if self.on_comparison is not None:
                        self.on_comparison(
                            ShadowComparison(
                                operation=operation,
                                primary_ids=primary_ids,
                                shadow_ids=[],
                                top_k_overlap=0.0,
                                primary_latency_ms=primary_ms,
                                shadow_latency_ms=shadow_ms,
                                error=exc,
                            )
                        )

            fut = self._executor.submit(_shadow)
            with self._lock:
                self._pending = [f for f in self._pending if not f.done()]
                self._pending.append(fut)

        return primary_result

    def flush_pending(self, timeout: float | None = None) -> None:
        with self._lock:
            pending = list(self._pending)
        for fut in pending:
            fut.result(timeout=timeout)

    def close(self) -> None:
        self._executor.shutdown(wait=True)


class AsyncShadowReader(Generic[T]):
    """Asyncio shadow-read helper that fires shadow queries via ``asyncio.create_task``."""

    def __init__(
        self,
        *,
        primary_read: Callable[..., Awaitable[T]],
        kosha_read: Callable[..., Awaitable[Any]],
        mode: CutoverMode = CutoverMode.SHADOW,
        sample_rate: float = 1.0,
        top_k: int = 10,
        id_extractor: Callable[[Any, int], list[str]] = extract_hit_ids,
        on_comparison: Callable[[ShadowComparison], None] | None = None,
        on_error: Callable[[str, Exception], None] | None = None,
        rng: random.Random | None = None,
    ) -> None:
        if not 0.0 <= sample_rate <= 1.0:
            raise ValueError(f"sample_rate must be in [0.0, 1.0], got {sample_rate}")
        self.primary_read = primary_read
        self.kosha_read = kosha_read
        self.mode = mode
        self.sample_rate = sample_rate
        self.top_k = top_k
        self.id_extractor = id_extractor
        self.on_comparison = on_comparison
        self.on_error = on_error
        self._rng = rng or random.Random()
        self.stats = ShadowStats()
        self._tasks: set[asyncio.Task[Any]] = set()

    async def read(self, *args: Any, operation: str = "search", **kwargs: Any) -> T:
        if self.mode == CutoverMode.SHADOW:
            active_fn, shadow_fn = self.primary_read, self.kosha_read
        else:
            active_fn, shadow_fn = self.kosha_read, self.primary_read

        t0 = time.perf_counter()
        primary_result = await active_fn(*args, **kwargs)
        primary_ms = (time.perf_counter() - t0) * 1000.0

        self.stats.total_reads += 1
        should_shadow = self.sample_rate >= 1.0 or (
            self.sample_rate > 0.0 and self._rng.random() < self.sample_rate
        )
        if should_shadow:
            self.stats.shadowed_reads += 1
            primary_ids = self.id_extractor(primary_result, self.top_k)

            async def _shadow() -> None:
                st0 = time.perf_counter()
                try:
                    shadow_result = await shadow_fn(*args, **kwargs)
                    shadow_ms = (time.perf_counter() - st0) * 1000.0
                    shadow_ids = self.id_extractor(shadow_result, self.top_k)
                    overlap = compute_top_k_overlap(primary_ids, shadow_ids, self.top_k)
                    self.stats.overlap_sum += overlap
                    self.stats.comparisons += 1
                    if self.on_comparison is not None:
                        self.on_comparison(
                            ShadowComparison(
                                operation=operation,
                                primary_ids=primary_ids,
                                shadow_ids=shadow_ids,
                                top_k_overlap=overlap,
                                primary_latency_ms=primary_ms,
                                shadow_latency_ms=shadow_ms,
                            )
                        )
                except Exception as exc:  # noqa: BLE001
                    shadow_ms = (time.perf_counter() - st0) * 1000.0
                    self.stats.shadow_errors += 1
                    if self.on_error is not None:
                        self.on_error(operation, exc)
                    if self.on_comparison is not None:
                        self.on_comparison(
                            ShadowComparison(
                                operation=operation,
                                primary_ids=primary_ids,
                                shadow_ids=[],
                                top_k_overlap=0.0,
                                primary_latency_ms=primary_ms,
                                shadow_latency_ms=shadow_ms,
                                error=exc,
                            )
                        )

            task = asyncio.create_task(_shadow())
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

        return primary_result

    async def flush_pending(self) -> None:
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)


__all__ = [
    "AsyncShadowReader",
    "CutoverMode",
    "DualWriteStats",
    "DualWriter",
    "ShadowComparison",
    "ShadowReader",
    "ShadowStats",
    "compute_top_k_overlap",
    "extract_hit_ids",
]
