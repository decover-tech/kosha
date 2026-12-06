#!/usr/bin/env python3
"""Run the #701 http_logs log-analytics benchmark against Kosha, OpenSearch, or Elasticsearch.

Measures all four dimensions required by #701:
  1. Sustained ingest: events/sec, bulk batch p50/p90/p99 latency, server CPU & RSS.
  2. Time until searchable: p50/p99 from write ack to visible in search.
  3. Query latency (p50/p90/p99), cold and warm, across the log dashboard queries
     (15m / 24h / 7d range+term+sort, date_histogram+terms, percentiles, full-text
     match in time window) with strict non-zero + cross-engine hit parity (#83).
  4. Storage footprint (bytes and list-price $/GB-month retained).

Example (local smoke / baseline against Kosha):
    python3 scripts/bench/http_logs/run_http_logs.py \\
        --engine kosha --host http://127.0.0.1:8080 --api-key sk-kosha-dev \\
        --namespace http-logs-bench --docs 100000 --days 30 --iterations 15 \\
        --out /tmp/kosha_http_logs.json
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

# Reuse the repo's canonical percentile helper.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "bm25_scale"))
from query_bench import percentile  # noqa: E402

import http_logs_spec as spec  # noqa: E402


def _kosha_headers(api_key: str | None) -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    return headers


def sample_process_metrics(pid: int | None) -> dict[str, float | int | None]:
    """Sample CPU% and RSS bytes for a local server PID using `ps`."""
    if not pid:
        return {"cpu_pct": None, "rss_bytes": None}
    try:
        out = subprocess.check_output(
            ["ps", "-p", str(pid), "-o", "%cpu=,rss="], text=True, stderr=subprocess.DEVNULL
        ).strip()
        if not out:
            return {"cpu_pct": None, "rss_bytes": None}
        parts = out.split()
        return {"cpu_pct": float(parts[0]), "rss_bytes": int(parts[1]) * 1024}
    except (OSError, subprocess.CalledProcessError, ValueError, IndexError):
        return {"cpu_pct": None, "rss_bytes": None}


def setup_index(
    session: requests.Session,
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    shards: int,
    recreate: bool,
) -> None:
    if engine == "kosha":
        headers = _kosha_headers(api_key)
        if recreate:
            resp = session.delete(
                f"{host}/v1/namespaces/{namespace}?confirm=true",
                headers=headers,
                timeout=60,
            )
            if resp.status_code not in (200, 204, 404):
                resp.raise_for_status()
        resp = session.post(
            f"{host}/v1/namespaces",
            headers=headers,
            json={"namespace": namespace, "schema": spec.kosha_namespace_schema()},
            timeout=60,
        )
        if resp.status_code not in (200, 201, 409):
            resp.raise_for_status()
        if shards > 1:
            r = session.post(
                f"{host}/v1/namespaces/{namespace}/shards",
                headers=headers,
                json={"shards": shards},
                timeout=60,
            )
            if r.status_code not in (200, 201, 409):
                r.raise_for_status()
    else:
        if recreate:
            resp = session.delete(f"{host}/{namespace}", timeout=60)
            if resp.status_code not in (200, 404):
                resp.raise_for_status()
        resp = session.put(
            f"{host}/{namespace}",
            json=spec.lucene_index_body(shards=shards, replicas=0, refresh_interval="1s"),
            timeout=60,
        )
        resp.raise_for_status()


def post_batch(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    events: list[dict],
    timeout: float,
) -> float:
    t0 = time.perf_counter()
    with requests.Session() as session:
        if engine == "kosha":
            docs = [spec.to_kosha_document(ev) for ev in events]
            resp = session.post(
                f"{host}/v1/namespaces/{namespace}/documents",
                headers=_kosha_headers(api_key),
                json={"documents": docs},
                timeout=timeout,
            )
            resp.raise_for_status()
        else:
            body = spec.to_lucene_bulk_ndjson(events, namespace)
            resp = session.post(
                f"{host}/_bulk",
                data=body.encode("utf-8"),
                headers={"Content-Type": "application/x-ndjson"},
                timeout=timeout,
            )
            resp.raise_for_status()
            payload = resp.json()
            if payload.get("errors"):
                failed = [it for it in payload["items"] if it["index"].get("status", 200) >= 300]
                raise RuntimeError(f"bulk had {len(failed)} failures, e.g. {failed[:2]}")
    return (time.perf_counter() - t0) * 1000.0


def run_ingest(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    events_iter,
    batch_size: int,
    concurrency: int,
    timeout: float,
    server_pid: int | None,
) -> dict:
    batch_latencies_ms: list[float] = []
    cpu_samples: list[float] = []
    rss_samples: list[int] = []
    docs_ingested = 0
    max_ts_ms = 0
    lock = threading.Lock()
    stop_sampler = threading.Event()

    def sampler():
        while not stop_sampler.is_set():
            m = sample_process_metrics(server_pid)
            if m["cpu_pct"] is not None:
                cpu_samples.append(m["cpu_pct"])
            if m["rss_bytes"] is not None:
                rss_samples.append(m["rss_bytes"])
            stop_sampler.wait(0.5)

    sampler_thread = threading.Thread(target=sampler, daemon=True)
    if server_pid:
        sampler_thread.start()

    def send(batch: list[dict]) -> None:
        nonlocal docs_ingested
        lat_ms = post_batch(engine, host, namespace, api_key, batch, timeout)
        with lock:
            batch_latencies_ms.append(lat_ms)
            docs_ingested += len(batch)

    t_start = time.perf_counter()
    buf: list[dict] = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = []
        for ev in events_iter:
            if ev["_ts_ms"] > max_ts_ms:
                max_ts_ms = ev["_ts_ms"]
            buf.append(ev)
            if len(buf) >= batch_size:
                futures.append(pool.submit(send, buf))
                buf = []
                if len(futures) >= concurrency * 4:
                    futures.pop(0).result()
        if buf:
            futures.append(pool.submit(send, buf))
        for fut in futures:
            fut.result()

    ingest_secs = time.perf_counter() - t_start
    stop_sampler.set()
    if server_pid:
        sampler_thread.join(timeout=2)

    # Flush / refresh so subsequent query phases see 100% of ingested events.
    with requests.Session() as session:
        t_flush = time.perf_counter()
        if engine == "kosha":
            session.post(
                f"{host}/v1/namespaces/{namespace}/flush",
                headers=_kosha_headers(api_key),
                json={},
                timeout=600,
            ).raise_for_status()
        else:
            session.post(f"{host}/{namespace}/_refresh", timeout=600).raise_for_status()
        flush_s = time.perf_counter() - t_flush

    return {
        "docs": docs_ingested,
        "duration_s": round(ingest_secs, 3),
        "flush_or_refresh_s": round(flush_s, 3),
        "events_per_sec": round(docs_ingested / ingest_secs, 2) if ingest_secs > 0 else 0.0,
        "batches": len(batch_latencies_ms),
        "batch_p50_ms": round(percentile(batch_latencies_ms, 50), 3),
        "batch_p90_ms": round(percentile(batch_latencies_ms, 90), 3),
        "batch_p99_ms": round(percentile(batch_latencies_ms, 99), 3),
        "writer_cpu_pct_max": round(max(cpu_samples), 2) if cpu_samples else None,
        "writer_rss_bytes_max": max(rss_samples) if rss_samples else None,
        "max_ts_ms": max_ts_ms,
    }


def measure_time_to_searchable(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    anchor_epoch_ms: int,
    probes: int,
    timeout: float,
) -> dict:
    """Write individual probe events and measure ack -> visible in search latency."""
    latencies_ms: list[float] = []
    with requests.Session() as session:
        for i in range(probes):
            probe_id = f"probe-{int(time.time() * 1000)}-{i}"
            # Put probe timestamp slightly BEFORE anchor so it does not skew benchmark windows.
            ts_ms = anchor_epoch_ms - 1000 - i
            ev = {
                "id": probe_id,
                "@timestamp": spec.format_iso_utc(ts_ms),
                "_ts_ms": ts_ms,
                "clientip": "127.0.0.1",
                "request": f"GET /probe/{probe_id} HTTP/1.1",
                "status": 299,
                "size": 1,
                "method": "GET",
            }
            post_batch(engine, host, namespace, api_key, [ev], timeout)
            t_ack = time.perf_counter()
            deadline = t_ack + 30.0
            found = False
            while time.perf_counter() < deadline:
                if engine == "kosha":
                    resp = session.post(
                        f"{host}/v1/namespaces/{namespace}/search",
                        headers=_kosha_headers(api_key),
                        json={
                            "query_text": "",
                            "max_results": 1,
                            "no_cache": True,
                            "filter": {"ids": {"values": [probe_id]}},
                        },
                        timeout=timeout,
                    )
                    resp.raise_for_status()
                    hits = resp.json().get("results", [])
                else:
                    resp = session.post(
                        f"{host}/{namespace}/_search",
                        params={"request_cache": "false"},
                        json={"size": 1, "query": {"ids": {"values": [probe_id]}}},
                        timeout=timeout,
                    )
                    resp.raise_for_status()
                    hits = resp.json().get("hits", {}).get("hits", [])
                if hits:
                    latencies_ms.append((time.perf_counter() - t_ack) * 1000.0)
                    found = True
                    break
                time.sleep(0.01)
            if not found:
                raise RuntimeError(f"probe {probe_id} never became searchable within 30s")

    return {
        "probes": probes,
        "p50_ms": round(percentile(latencies_ms, 50), 3),
        "p90_ms": round(percentile(latencies_ms, 90), 3),
        "p99_ms": round(percentile(latencies_ms, 99), 3),
    }


def execute_one_query(
    session: requests.Session,
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    qdef: dict,
    no_cache: bool,
    timeout: float,
) -> tuple[float, int, dict]:
    t0 = time.perf_counter()
    if engine == "kosha":
        body = dict(qdef["kosha"])
        if no_cache:
            body["no_cache"] = True
        resp = session.post(
            f"{host}/v1/namespaces/{namespace}/search",
            headers=_kosha_headers(api_key),
            json=body,
            timeout=timeout,
        )
        resp.raise_for_status()
        data = resp.json()
        lat_ms = (time.perf_counter() - t0) * 1000.0
        total_hits = int(data.get("total_hits", len(data.get("results", []))))
        aggs = data.get("aggregations") or data.get("aggs") or {}
        return lat_ms, total_hits, aggs
    else:
        params = {"request_cache": "false"} if no_cache else {}
        resp = session.post(
            f"{host}/{namespace}/_search",
            params=params,
            json=qdef["lucene"],
            timeout=timeout,
        )
        resp.raise_for_status()
        data = resp.json()
        lat_ms = (time.perf_counter() - t0) * 1000.0
        if data.get("timed_out") or (data.get("_shards") or {}).get("failed", 0) > 0:
            raise RuntimeError(f"partial search failure: {data.get('_shards')}")
        total = data.get("hits", {}).get("total", 0)
        total_hits = int(total["value"] if isinstance(total, dict) else total)
        aggs = data.get("aggregations") or {}
        return lat_ms, total_hits, aggs


def run_query_phase(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    queries: list[dict],
    iterations: int,
    no_cache: bool,
    timeout: float,
) -> dict:
    out: dict[str, dict] = {}
    with requests.Session() as session:
        for qdef in queries:
            lats: list[float] = []
            errors = 0
            total_hits = 0
            for _ in range(iterations):
                try:
                    lat_ms, hits, aggs = execute_one_query(
                        session, engine, host, namespace, api_key, qdef, no_cache, timeout
                    )
                    lats.append(lat_ms)
                    total_hits = hits
                    for agg_name in qdef.get("expect_aggs", []):
                        if agg_name not in aggs:
                            raise RuntimeError(f"missing expected agg {agg_name!r}")
                except Exception as exc:  # noqa: BLE001
                    errors += 1
                    print(f"ERROR {engine}/{qdef['name']}: {exc}", file=sys.stderr)
            out[qdef["name"]] = {
                "window": qdef["window"],
                "iterations": iterations,
                "errors": errors,
                "total_hits": total_hits,
                "p50_ms": round(percentile(lats, 50), 3) if lats else float("nan"),
                "p90_ms": round(percentile(lats, 90), 3) if lats else float("nan"),
                "p99_ms": round(percentile(lats, 99), 3) if lats else float("nan"),
            }
    return out


def dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for p in path.rglob("*"):
        try:
            if p.is_file():
                total += p.stat().st_size
        except OSError:
            pass
    return total


def fetch_storage_stats(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    timeout: float,
    data_dir: Path | None = None,
) -> dict:
    with requests.Session() as session:
        if engine == "kosha":
            resp = session.get(
                f"{host}/v1/namespaces/{namespace}/stats",
                headers=_kosha_headers(api_key),
                timeout=timeout,
            )
            resp.raise_for_status()
            data = resp.json()
            stored_bytes = int(
                data.get("segment_bytes")
                or data.get("disk_bytes")
                or data.get("index_bytes")
                or 0
            )
            if stored_bytes == 0 and data_dir is not None:
                # Sum segment bytes under tenant/namespace dir (default/<ns> or <ns>).
                ns_dir = data_dir / "default" / namespace
                stored_bytes = dir_size_bytes(ns_dir if ns_dir.exists() else data_dir)
            return {
                "bytes": stored_bytes,
                "segments": data.get("segments"),
                "docs": data.get("documents"),
                "est_monthly_usd": spec.estimate_monthly_storage_cost_usd(engine, stored_bytes),
                "raw": data,
            }
        else:
            resp = session.get(f"{host}/{namespace}/_stats", timeout=timeout)
            resp.raise_for_status()
            prim = resp.json()["indices"][namespace]["primaries"]
            stored_bytes = int(prim.get("store", {}).get("size_in_bytes", 0))
            return {
                "bytes": stored_bytes,
                "segments": prim.get("segments", {}).get("count"),
                "docs": prim.get("docs", {}).get("count"),
                "est_monthly_usd": spec.estimate_monthly_storage_cost_usd(engine, stored_bytes),
            }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--engine", required=True, choices=["kosha", "opensearch", "elasticsearch"])
    ap.add_argument("--host", required=True)
    ap.add_argument("--namespace", default="http-logs")
    ap.add_argument("--api-key", default=None)
    ap.add_argument("--corpus-dir", type=Path, default=None, help="OpenSearch Benchmark http_logs dir")
    ap.add_argument("--docs", type=int, default=100_000, help="doc count (synthetic or cap on corpus)")
    ap.add_argument("--days", type=int, default=30, help="retention window in days (synthetic)")
    ap.add_argument("--seed", type=int, default=701)
    ap.add_argument("--shards", type=int, default=1)
    ap.add_argument("--batch-size", type=int, default=2000)
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--iterations", type=int, default=20, help="measured runs per dashboard query")
    ap.add_argument("--probes", type=int, default=5, help="time-to-searchable probes")
    ap.add_argument("--server-pid", type=int, default=None)
    ap.add_argument("--data-dir", type=Path, default=None, help="local data dir for byte accounting")
    ap.add_argument("--recreate", action="store_true")
    ap.add_argument("--skip-ingest", action="store_true")
    ap.add_argument("--no-cache", action="store_true", default=True)
    ap.add_argument("--timeout", type=float, default=120.0)
    ap.add_argument("--parity-against", type=Path, action="append", default=[])
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args()

    anchor_ms = spec.DEFAULT_ANCHOR_EPOCH_MS
    ingest_report: dict = {}
    if not args.skip_ingest:
        with requests.Session() as session:
            setup_index(
                session, args.engine, args.host, args.namespace, args.api_key, args.shards, args.recreate
            )
        events = (
            spec.iter_corpus_files(args.corpus_dir, max_docs=args.docs)
            if args.corpus_dir
            else spec.generate_synthetic_events(
                docs=args.docs, days=args.days, seed=args.seed, anchor_epoch_ms=anchor_ms
            )
        )
        ingest_report = run_ingest(
            args.engine,
            args.host,
            args.namespace,
            args.api_key,
            events,
            args.batch_size,
            args.concurrency,
            args.timeout,
            args.server_pid,
        )
        if ingest_report.get("max_ts_ms"):
            anchor_ms = ingest_report["max_ts_ms"] + 1

    queries = spec.dashboard_queries(anchor_ms)

    # Cold pass (first execution after flush/refresh) then warm pass.
    cold_results = run_query_phase(
        args.engine, args.host, args.namespace, args.api_key, queries, 1, args.no_cache, args.timeout
    )
    warm_results = run_query_phase(
        args.engine,
        args.host,
        args.namespace,
        args.api_key,
        queries,
        args.iterations,
        args.no_cache,
        args.timeout,
    )

    vis_report = (
        measure_time_to_searchable(
            args.engine, args.host, args.namespace, args.api_key, anchor_ms, args.probes, args.timeout
        )
        if args.probes > 0
        else {}
    )
    storage_report = fetch_storage_stats(
        args.engine, args.host, args.namespace, args.api_key, args.timeout, data_dir=args.data_dir
    )

    report = {
        "schema": 1,
        "engine": args.engine,
        "namespace": args.namespace,
        "anchor_epoch_ms": anchor_ms,
        "days": args.days,
        "ingest": ingest_report,
        "time_to_searchable": vis_report,
        "queries_cold": cold_results,
        "queries_warm": warm_results,
        "queries": warm_results,
        "storage": storage_report,
    }

    reports_by_engine = {args.engine: report}
    for path in args.parity_against:
        other = json.loads(path.read_text())
        reports_by_engine[other["engine"]] = other

    parity_errors = spec.check_hit_parity(reports_by_engine)
    report["parity_errors"] = parity_errors

    print(spec.format_markdown_report(list(reports_by_engine.values())))
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2) + "\n")
        print(f"wrote {args.out}")

    if parity_errors:
        print("PARITY / NON-ZERO GATE FAILED:", file=sys.stderr)
        for err in parity_errors:
            print(f"  - {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
