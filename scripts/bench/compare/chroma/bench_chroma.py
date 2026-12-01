#!/usr/bin/env python3
"""Local small-scale comparison: Kosha vs Chroma (vector kNN + filtered kNN).

Generates a deterministic, clustered synthetic corpus of float32 unit-normalized
vectors with structured metadata, computes exact brute-force cosine ground
truth with NumPy, ingests the identical corpus into both Kosha and Chroma over
HTTP, and measures:

  - Ingest latency & throughput (bulk upsert + flush/index ready)
  - Unfiltered kNN latency (p50/p90/p95/p99/mean) & recall@10 / top-1
  - Filtered kNN latency & recall@10 (10% selectivity equality filter)
  - Compound filtered kNN latency & recall@10 (~5% selectivity equality + range)
  - On-disk data directory footprint for each engine

This is a single-machine local microbench. It does not replace the 10M MS MARCO
scale benchmarks in docs/benchmarks.md.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import requests


# ══════════════════════════════════════════════════════════════════════
# Deterministic clustered corpus & exact ground truth
# ══════════════════════════════════════════════════════════════════════

NUM_CLUSTERS = 50
NUM_CATEGORIES = 10
YEARS = (2020, 2021, 2022, 2023, 2024, 2025)


def generate_dataset(
    n_docs: int,
    n_queries: int,
    dim: int,
    seed: int,
    n_clusters: int = NUM_CLUSTERS,
) -> tuple[list[str], np.ndarray, list[dict[str, Any]], np.ndarray, list[dict[str, Any]]]:
    """Generate unit-normalized clustered vectors and deterministic metadata.

    Clustered Gaussian mixtures avoid the curse-of-dimensionality concentration
    of uniform random vectors on the unit sphere, so ANN indexes (IVF/SPFresh
    and HNSW) exercise realistic neighborhood structure.
    """
    rng = np.random.default_rng(seed)

    # Cluster centers on the unit sphere.
    centers = rng.standard_normal((n_clusters, dim), dtype=np.float32)
    centers /= np.linalg.norm(centers, axis=1, keepdims=True)

    # Corpus vectors: assign each doc to a cluster and add isotropic noise
    # scaled by 1/sqrt(dim) so ||noise|| ≈ 0.45 relative to ||center|| = 1.0
    # (intra-cluster cosine similarity ~0.83, matching typical 384-d text
    # embeddings instead of uniform high-dimensional noise).
    noise_scale = np.float32(0.45 / np.sqrt(dim))
    doc_clusters = rng.integers(0, n_clusters, size=n_docs)
    noise = rng.standard_normal((n_docs, dim), dtype=np.float32) * noise_scale
    doc_vecs = centers[doc_clusters] + noise
    doc_vecs /= np.linalg.norm(doc_vecs, axis=1, keepdims=True)

    doc_ids = [f"d{i}" for i in range(n_docs)]
    categories = rng.integers(0, NUM_CATEGORIES, size=n_docs)
    tiers = rng.random(size=n_docs)
    years = rng.integers(YEARS[0], YEARS[-1] + 1, size=n_docs)

    doc_meta = [
        {
            "category": f"cat{int(categories[i])}",
            "tier": "gold" if tiers[i] < 0.25 else "standard",
            "year": int(years[i]),
        }
        for i in range(n_docs)
    ]

    # Query vectors from the same mixture distribution.
    q_clusters = rng.integers(0, n_clusters, size=n_queries)
    q_noise = rng.standard_normal((n_queries, dim), dtype=np.float32) * noise_scale
    query_vecs = centers[q_clusters] + q_noise
    query_vecs /= np.linalg.norm(query_vecs, axis=1, keepdims=True)

    query_filters = [
        {
            "category": f"cat{i % NUM_CATEGORIES}",
            "min_year": 2023,
        }
        for i in range(n_queries)
    ]

    return doc_ids, doc_vecs, doc_meta, query_vecs, query_filters


def exact_topk(
    doc_ids: list[str],
    doc_vecs: np.ndarray,
    query_vecs: np.ndarray,
    k: int,
    mask: np.ndarray | None = None,
) -> list[list[str]]:
    """Exact cosine top-k (vectors are already L2-normalized -> dot product)."""
    # Compute in chunks to keep memory modest.
    sims = query_vecs @ doc_vecs.T  # shape (n_queries, n_docs)
    if mask is not None:
        # mask has shape (n_queries, n_docs), True where eligible.
        sims = np.where(mask, sims, -np.inf)

    truth: list[list[str]] = []
    for qi in range(sims.shape[0]):
        row = sims[qi]
        eligible = int(np.sum(np.isfinite(row)))
        take = min(k, eligible)
        if take == 0:
            truth.append([])
            continue
        if take < row.shape[0]:
            idx = np.argpartition(row, -take)[-take:]
            idx = idx[np.argsort(row[idx])[::-1]]
        else:
            idx = np.argsort(row)[::-1]
        truth.append([doc_ids[int(j)] for j in idx])
    return truth


def build_filter_masks(
    doc_meta: list[dict[str, Any]],
    query_filters: list[dict[str, Any]],
) -> tuple[np.ndarray, np.ndarray]:
    """Return boolean masks (n_queries, n_docs) for equality and compound filters."""
    cats = np.array([m["category"] for m in doc_meta])
    years = np.array([m["year"] for m in doc_meta], dtype=np.int32)

    eq_mask = np.zeros((len(query_filters), len(doc_meta)), dtype=bool)
    comp_mask = np.zeros((len(query_filters), len(doc_meta)), dtype=bool)
    for qi, qf in enumerate(query_filters):
        c_hit = cats == qf["category"]
        eq_mask[qi] = c_hit
        comp_mask[qi] = c_hit & (years >= qf["min_year"])
    return eq_mask, comp_mask


# ══════════════════════════════════════════════════════════════════════
# Metrics helpers
# ══════════════════════════════════════════════════════════════════════


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def latency_summary(samples_ms: list[float]) -> dict[str, Any]:
    if not samples_ms:
        return {"n": 0, "p50_ms": 0.0, "p90_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "mean_ms": 0.0}
    return {
        "n": len(samples_ms),
        "p50_ms": round(percentile(samples_ms, 50), 3),
        "p90_ms": round(percentile(samples_ms, 90), 3),
        "p95_ms": round(percentile(samples_ms, 95), 3),
        "p99_ms": round(percentile(samples_ms, 99), 3),
        "mean_ms": round(statistics.mean(samples_ms), 3),
        "min_ms": round(min(samples_ms), 3),
        "max_ms": round(max(samples_ms), 3),
    }


def recall_summary(
    observed: list[list[str]],
    truth: list[list[str]],
    k: int,
) -> dict[str, Any]:
    recalls: list[float] = []
    top1_hits = 0
    zero_hits = 0
    for got, exp in zip(observed, truth):
        if not got:
            zero_hits += 1
        if not exp:
            recalls.append(1.0 if not got else 0.0)
            continue
        exp_k = exp[:k]
        got_k = got[:k]
        recalls.append(len(set(got_k) & set(exp_k)) / len(exp_k))
        if got_k and got_k[0] == exp_k[0]:
            top1_hits += 1
    return {
        "recall_at_k_mean": round(statistics.mean(recalls), 4) if recalls else 0.0,
        "recall_at_k_median": round(statistics.median(recalls), 4) if recalls else 0.0,
        "recall_at_k_min": round(min(recalls), 4) if recalls else 0.0,
        "top1_match_rate": round(top1_hits / len(truth), 4) if truth else 0.0,
        "zero_hit_queries": zero_hits,
    }


def dir_size_bytes(path: Path | None) -> int | None:
    if path is None or not path.exists():
        return None
    total = 0
    for p in path.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total


# ══════════════════════════════════════════════════════════════════════
# Kosha client
# ══════════════════════════════════════════════════════════════════════


def kosha_ingest(
    session: requests.Session,
    host: str,
    namespace: str,
    doc_ids: list[str],
    doc_vecs: np.ndarray,
    doc_meta: list[dict[str, Any]],
    batch_size: int,
) -> dict[str, Any]:
    # Delete namespace if it exists from an earlier run.
    session.delete(f"{host}/v1/namespaces/{namespace}", timeout=30)

    t0 = time.monotonic()
    n = len(doc_ids)
    for start in range(0, n, batch_size):
        end = min(start + batch_size, n)
        docs = []
        for i in range(start, end):
            m = doc_meta[i]
            docs.append(
                {
                    "id": doc_ids[i],
                    "fields": [
                        {"name": "category", "field_type": "Keyword", "value": m["category"]},
                        {"name": "tier", "field_type": "Keyword", "value": m["tier"]},
                        {"name": "year", "field_type": "Integer", "value": str(m["year"])},
                        {
                            "name": "vector",
                            "field_type": "Vector",
                            "value": json.dumps(doc_vecs[i].tolist()),
                        },
                    ],
                }
            )
        resp = session.post(
            f"{host}/v1/namespaces/{namespace}/documents",
            json={"documents": docs},
            timeout=120,
        )
        resp.raise_for_status()
    upsert_s = time.monotonic() - t0

    t_flush = time.monotonic()
    resp = session.post(f"{host}/v1/namespaces/{namespace}/flush", json={}, timeout=300)
    resp.raise_for_status()
    flush_s = time.monotonic() - t_flush
    total_s = upsert_s + flush_s

    return {
        "upsert_seconds": round(upsert_s, 3),
        "flush_seconds": round(flush_s, 3),
        "total_seconds": round(total_s, 3),
        "docs_per_second": round(n / total_s, 1) if total_s > 0 else 0.0,
    }


def kosha_search(
    session: requests.Session,
    host: str,
    namespace: str,
    vector: list[float],
    k: int,
    num_candidates: int,
    filter_clause: dict[str, Any] | None = None,
) -> tuple[list[str], float]:
    knn: dict[str, Any] = {
        "field": "vector",
        "vector": vector,
        "k": k,
        "num_candidates": num_candidates,
        "scoring": "cosine",
    }
    if filter_clause is not None:
        knn["filter"] = filter_clause

    body: dict[str, Any] = {
        "query_text": "",
        "max_results": k,
        "no_cache": True,
        "source_includes": [],
        "knn": knn,
    }

    t0 = time.monotonic()
    resp = session.post(f"{host}/v1/namespaces/{namespace}/search", json=body, timeout=60)
    elapsed_ms = (time.monotonic() - t0) * 1000.0
    resp.raise_for_status()
    results = resp.json().get("results", [])
    return [r["doc_id"] for r in results], elapsed_ms


def kosha_filter_eq(qf: dict[str, Any]) -> dict[str, Any]:
    return {"term": {"category": qf["category"]}}


def kosha_filter_compound(qf: dict[str, Any]) -> dict[str, Any]:
    return {
        "bool": {
            "must": [
                {"term": {"category": qf["category"]}},
                {"range": {"year": {"gte": str(qf["min_year"])}}},
            ]
        }
    }


# ══════════════════════════════════════════════════════════════════════
# Chroma client
# ══════════════════════════════════════════════════════════════════════


def chroma_connect(host: str, port: int):
    import chromadb

    return chromadb.HttpClient(host=host, port=port)


def chroma_ingest(
    client: Any,
    collection_name: str,
    doc_ids: list[str],
    doc_vecs: np.ndarray,
    doc_meta: list[dict[str, Any]],
    batch_size: int,
) -> tuple[Any, dict[str, Any]]:
    try:
        client.delete_collection(name=collection_name)
    except Exception:
        pass

    collection = client.create_collection(
        name=collection_name,
        configuration={"hnsw": {"space": "cosine"}},
    )

    t0 = time.monotonic()
    n = len(doc_ids)
    for start in range(0, n, batch_size):
        end = min(start + batch_size, n)
        collection.add(
            ids=doc_ids[start:end],
            embeddings=doc_vecs[start:end].tolist(),
            metadatas=doc_meta[start:end],
        )
    total_s = time.monotonic() - t0

    return collection, {
        "upsert_seconds": round(total_s, 3),
        "flush_seconds": 0.0,
        "total_seconds": round(total_s, 3),
        "docs_per_second": round(n / total_s, 1) if total_s > 0 else 0.0,
    }


def chroma_search(
    collection: Any,
    vector: list[float],
    k: int,
    where: dict[str, Any] | None = None,
) -> tuple[list[str], float]:
    kwargs: dict[str, Any] = {
        "query_embeddings": [vector],
        "n_results": k,
        "include": ["distances"],
    }
    if where is not None:
        kwargs["where"] = where

    t0 = time.monotonic()
    res = collection.query(**kwargs)
    elapsed_ms = (time.monotonic() - t0) * 1000.0
    ids = res["ids"][0] if res.get("ids") else []
    return ids, elapsed_ms


def chroma_filter_eq(qf: dict[str, Any]) -> dict[str, Any]:
    return {"category": {"$eq": qf["category"]}}


def chroma_filter_compound(qf: dict[str, Any]) -> dict[str, Any]:
    return {
        "$and": [
            {"category": {"$eq": qf["category"]}},
            {"year": {"$gte": qf["min_year"]}},
        ]
    }


# ══════════════════════════════════════════════════════════════════════
# Workload runner
# ══════════════════════════════════════════════════════════════════════


def run_workload(
    query_lists: list[list[float]],
    query_filters: list[dict[str, Any]],
    truth: list[list[str]],
    k: int,
    reps: int,
    search_fn,
) -> dict[str, Any]:
    # 1 untimed warmup pass over all queries.
    for qi, vec in enumerate(query_lists):
        search_fn(vec, query_filters[qi])

    latencies: list[float] = []
    first_pass_results: list[list[str]] = []
    errors = 0

    for rep in range(reps):
        for qi, vec in enumerate(query_lists):
            try:
                ids, elapsed_ms = search_fn(vec, query_filters[qi])
                latencies.append(elapsed_ms)
                if rep == 0:
                    first_pass_results.append(ids)
            except Exception as exc:
                errors += 1
                if rep == 0:
                    first_pass_results.append([])
                print(f"WARN query {qi} rep {rep} failed: {exc}", flush=True)

    return {
        "latency": latency_summary(latencies),
        "quality": recall_summary(first_pass_results, truth, k),
        "errors": errors,
    }


def collect_machine_info() -> dict[str, Any]:
    info: dict[str, Any] = {
        "os": platform.platform(),
        "arch": platform.machine(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
    }
    if platform.system() == "Darwin":
        for key, sysctl_key in (("cpu_brand", "machdep.cpu.brand_string"), ("ram_bytes", "hw.memsize")):
            try:
                out = subprocess.check_output(["sysctl", "-n", sysctl_key], text=True).strip()
                info[key] = int(out) if key == "ram_bytes" else out
            except Exception:
                pass
    return info


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--kosha-host", default="http://127.0.0.1:18080")
    ap.add_argument("--chroma-host", default="127.0.0.1")
    ap.add_argument("--chroma-port", type=int, default=18000)
    ap.add_argument("--namespace", default="chroma-compare")
    ap.add_argument("--docs", type=int, default=10_000)
    ap.add_argument("--queries", type=int, default=100)
    ap.add_argument("--dim", type=int, default=384)
    ap.add_argument("--k", type=int, default=10)
    ap.add_argument("--num-candidates", type=int, default=100)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--batch-size", type=int, default=500)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--kosha-data-dir", type=Path, default=None)
    ap.add_argument("--chroma-data-dir", type=Path, default=None)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()

    import chromadb

    print(
        f"Generating {args.docs:,} docs x {args.dim}-d f32 + {args.queries} queries (seed={args.seed})...",
        flush=True,
    )
    doc_ids, doc_vecs, doc_meta, query_vecs, query_filters = generate_dataset(
        n_docs=args.docs,
        n_queries=args.queries,
        dim=args.dim,
        seed=args.seed,
    )
    query_lists = [query_vecs[i].tolist() for i in range(args.queries)]

    print("Computing exact brute-force cosine ground truth...", flush=True)
    eq_mask, comp_mask = build_filter_masks(doc_meta, query_filters)
    truth_unfiltered = exact_topk(doc_ids, doc_vecs, query_vecs, args.k)
    truth_eq = exact_topk(doc_ids, doc_vecs, query_vecs, args.k, mask=eq_mask)
    truth_comp = exact_topk(doc_ids, doc_vecs, query_vecs, args.k, mask=comp_mask)

    eq_selectivity = float(eq_mask.mean())
    comp_selectivity = float(comp_mask.mean())
    print(
        f"Filter selectivities: eq={eq_selectivity:.3%}, compound={comp_selectivity:.3%}",
        flush=True,
    )

    # ── Kosha ──────────────────────────────────────────────────────────
    kosha_session = requests.Session()
    print(f"Ingesting {args.docs:,} docs into Kosha ({args.kosha_host})...", flush=True)
    kosha_ingest_stats = kosha_ingest(
        kosha_session,
        args.kosha_host,
        args.namespace,
        doc_ids,
        doc_vecs,
        doc_meta,
        args.batch_size,
    )
    print(f"Kosha ingest: {kosha_ingest_stats}", flush=True)

    print("Running Kosha workloads...", flush=True)
    kosha_results = {
        "ingest": kosha_ingest_stats,
        "disk_bytes": dir_size_bytes(args.kosha_data_dir),
        "workloads": {
            "knn_unfiltered": run_workload(
                query_lists,
                query_filters,
                truth_unfiltered,
                args.k,
                args.reps,
                lambda vec, _qf: kosha_search(
                    kosha_session, args.kosha_host, args.namespace, vec, args.k, args.num_candidates
                ),
            ),
            "knn_filter_eq": run_workload(
                query_lists,
                query_filters,
                truth_eq,
                args.k,
                args.reps,
                lambda vec, qf: kosha_search(
                    kosha_session,
                    args.kosha_host,
                    args.namespace,
                    vec,
                    args.k,
                    args.num_candidates,
                    filter_clause=kosha_filter_eq(qf),
                ),
            ),
            "knn_filter_compound": run_workload(
                query_lists,
                query_filters,
                truth_comp,
                args.k,
                args.reps,
                lambda vec, qf: kosha_search(
                    kosha_session,
                    args.kosha_host,
                    args.namespace,
                    vec,
                    args.k,
                    args.num_candidates,
                    filter_clause=kosha_filter_compound(qf),
                ),
            ),
        },
    }

    # ── Chroma ─────────────────────────────────────────────────────────
    print(f"Ingesting {args.docs:,} docs into Chroma ({args.chroma_host}:{args.chroma_port})...", flush=True)
    c_client = chroma_connect(args.chroma_host, args.chroma_port)
    c_collection, chroma_ingest_stats = chroma_ingest(
        c_client,
        args.namespace,
        doc_ids,
        doc_vecs,
        doc_meta,
        args.batch_size,
    )
    print(f"Chroma ingest: {chroma_ingest_stats}", flush=True)

    print("Running Chroma workloads...", flush=True)
    chroma_results = {
        "ingest": chroma_ingest_stats,
        "disk_bytes": dir_size_bytes(args.chroma_data_dir),
        "workloads": {
            "knn_unfiltered": run_workload(
                query_lists,
                query_filters,
                truth_unfiltered,
                args.k,
                args.reps,
                lambda vec, _qf: chroma_search(c_collection, vec, args.k),
            ),
            "knn_filter_eq": run_workload(
                query_lists,
                query_filters,
                truth_eq,
                args.k,
                args.reps,
                lambda vec, qf: chroma_search(c_collection, vec, args.k, where=chroma_filter_eq(qf)),
            ),
            "knn_filter_compound": run_workload(
                query_lists,
                query_filters,
                truth_comp,
                args.k,
                args.reps,
                lambda vec, qf: chroma_search(
                    c_collection, vec, args.k, where=chroma_filter_compound(qf)
                ),
            ),
        },
    }

    git_sha = None
    try:
        git_sha = subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip()
    except Exception:
        pass

    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "git_sha": git_sha,
        "machine": collect_machine_info(),
        "versions": {
            "chromadb": chromadb.__version__,
            "numpy": np.__version__,
        },
        "config": {
            "docs": args.docs,
            "queries": args.queries,
            "dim": args.dim,
            "k": args.k,
            "kosha_num_candidates": args.num_candidates,
            "chroma_hnsw": {"space": "cosine", "defaults": "M=16, ef_construction=100, ef_search=100"},
            "reps": args.reps,
            "batch_size": args.batch_size,
            "seed": args.seed,
            "n_clusters": NUM_CLUSTERS,
            "filter_selectivity": {
                "knn_filter_eq": round(eq_selectivity, 4),
                "knn_filter_compound": round(comp_selectivity, 4),
            },
        },
        "kosha": kosha_results,
        "chroma": chroma_results,
    }

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    print(f"\nWrote {args.out}", flush=True)

    # Print concise summary table.
    print("\n=== Summary (Kosha vs Chroma) ===")
    print(
        f"Ingest: Kosha {kosha_ingest_stats['total_seconds']:.2f}s "
        f"(upsert {kosha_ingest_stats['upsert_seconds']:.2f}s + flush {kosha_ingest_stats['flush_seconds']:.2f}s, "
        f"{kosha_ingest_stats['docs_per_second']:.0f} docs/s) | "
        f"Chroma {chroma_ingest_stats['total_seconds']:.2f}s ({chroma_ingest_stats['docs_per_second']:.0f} docs/s)"
    )
    for wname in ("knn_unfiltered", "knn_filter_eq", "knn_filter_compound"):
        kw = kosha_results["workloads"][wname]
        cw = chroma_results["workloads"][wname]
        print(
            f"\n[{wname}]\n"
            f"  Kosha : p50={kw['latency']['p50_ms']:.2f}ms  p90={kw['latency']['p90_ms']:.2f}ms  "
            f"p99={kw['latency']['p99_ms']:.2f}ms  mean={kw['latency']['mean_ms']:.2f}ms  "
            f"recall@{args.k}={kw['quality']['recall_at_k_mean']:.4f}  top1={kw['quality']['top1_match_rate']:.4f}  err={kw['errors']}\n"
            f"  Chroma: p50={cw['latency']['p50_ms']:.2f}ms  p90={cw['latency']['p90_ms']:.2f}ms  "
            f"p99={cw['latency']['p99_ms']:.2f}ms  mean={cw['latency']['mean_ms']:.2f}ms  "
            f"recall@{args.k}={cw['quality']['recall_at_k_mean']:.4f}  top1={cw['quality']['top1_match_rate']:.4f}  err={cw['errors']}"
        )


if __name__ == "__main__":
    main()
