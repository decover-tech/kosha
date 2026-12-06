#!/usr/bin/env python3
"""Run the #701 http_logs log-analytics benchmark against Kosha, OpenSearch, or Elasticsearch.

Measures all four dimensions required by #701:
  1. Sustained ingest: events/sec, bulk batch p50/p90/p99 latency, server CPU & RSS.
  2. Time until searchable: p50/p90/p99 from write ack to visible in search.
  3. Query latency (p50/p90/p99), cold and warm, across the log dashboard queries
     (15m / 24h / 7d range+term+sort, date_histogram+terms, percentiles, full-text
     match in time window) with strict non-zero + cross-engine hit parity (#83).
  4. Storage footprint (S3 bytes for Kosha vs on-disk bytes for OS/ES, and list-price
     $/GB-month retained).

Example (local smoke / baseline against Kosha):
    python3 scripts/bench/http_logs/run_http_logs.py \\
        --engine kosha --host http://127.0.0.1:8080 --api-key sk-kosha-dev \\
        --namespace http-logs-bench --docs 100000 --days 30 --iterations 15 \\
        --recreate --out /tmp/kosha_http_logs.json
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import requests

# Reuse the repo's canonical percentile & server-stats helpers.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "bm25_scale"))
import bench_internals  # noqa: E402
from query_bench import percentile  # noqa: E402

import http_logs_spec as spec  # noqa: E402

_THREAD_LOCAL = threading.local()


def _thread_session() -> requests.Session:
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
        sess.mount("http://", adapter)
        sess.mount("https://", adapter)
        _THREAD_LOCAL.session = sess
    return sess


def _kosha_headers(api_key: str | None) -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    return headers


class ProcessSampler:
    """Samples instantaneous CPU% and RSS/HWM bytes for a container/process tree.

    On Linux resolves the container's cgroup (`cgroup.procs`) — or falls back to
    recursively walking `/proc/<pid>/task/*/children` — so containers whose PID 1
    is a wrapper like `/bin/tini` (Elasticsearch 9.5.7) still report the true CPU
    and RSS of their child JVM/worker processes. Falls back to `ps` on macOS.
    """

    def __init__(self, pid: int | None) -> None:
        self.pid = pid
        self._prev_ticks: dict[int, int] = {}
        self._prev_time: float | None = None
        self._clk_tck = float(os.sysconf("SC_CLK_TCK")) if hasattr(os, "sysconf") else 100.0
        self._use_proc = bool(pid and Path(f"/proc/{pid}/stat").exists())
        self._cgroup_procs_path = self._find_cgroup_procs(pid) if self._use_proc else None

    @staticmethod
    def _find_cgroup_procs(pid: int | None) -> Path | None:
        if not pid:
            return None
        try:
            for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
                parts = line.split(":", 2)
                if len(parts) == 3 and parts[0] == "0":
                    rel = parts[2].lstrip("/")
                    cand = Path("/sys/fs/cgroup") / rel / "cgroup.procs"
                    if cand.exists():
                        return cand
        except OSError:
            pass
        return None

    def _target_pids(self) -> list[int]:
        if not self.pid:
            return []
        if self._cgroup_procs_path is not None:
            try:
                pids = [int(x) for x in self._cgroup_procs_path.read_text().split() if x.isdigit()]
                if pids:
                    return pids
            except OSError:
                pass
        # Fallback: BFS over /proc/<pid>/task/*/children
        seen: set[int] = set()
        stack = [self.pid]
        while stack:
            cur = stack.pop()
            if cur in seen:
                continue
            seen.add(cur)
            task_dir = Path(f"/proc/{cur}/task")
            try:
                for tid in task_dir.iterdir():
                    cfile = tid / "children"
                    if cfile.exists():
                        for tok in cfile.read_text().split():
                            if tok.isdigit():
                                stack.append(int(tok))
            except OSError:
                pass
        return sorted(seen)

    def sample(self) -> dict[str, float | int | None]:
        if not self.pid:
            return {"cpu_pct": None, "rss_bytes": None, "hwm_bytes": None}
        if self._use_proc:
            return self._sample_proc()
        return self._sample_ps()

    def _sample_proc(self) -> dict[str, float | int | None]:
        now = time.monotonic()
        pids = self._target_pids()
        cur_ticks: dict[int, int] = {}
        rss_total = 0
        hwm_total = 0
        got_rss = False
        for p in pids:
            try:
                stat_text = Path(f"/proc/{p}/stat").read_text()
                fields = stat_text.rsplit(")", 1)[1].split()
                cur_ticks[p] = int(fields[11]) + int(fields[12])
            except (OSError, ValueError, IndexError):
                pass
            try:
                for line in Path(f"/proc/{p}/status").read_text().splitlines():
                    if line.startswith("VmRSS:"):
                        rss_total += int(line.split()[1]) * 1024
                        got_rss = True
                    elif line.startswith("VmHWM:"):
                        hwm_total += int(line.split()[1]) * 1024
            except (OSError, ValueError, IndexError):
                pass

        cpu_pct: float | None = None
        if self._prev_time is not None and cur_ticks:
            dt_s = now - self._prev_time
            if dt_s > 0:
                delta_ticks = 0
                for p, ticks in cur_ticks.items():
                    prev = self._prev_ticks.get(p)
                    if prev is not None and ticks >= prev:
                        delta_ticks += ticks - prev
                cpu_pct = 100.0 * delta_ticks / (self._clk_tck * dt_s)
        self._prev_ticks = cur_ticks
        self._prev_time = now
        return {
            "cpu_pct": cpu_pct,
            "rss_bytes": rss_total if got_rss else None,
            "hwm_bytes": hwm_total if hwm_total > 0 else (rss_total if got_rss else None),
        }

    def _sample_ps(self) -> dict[str, float | int | None]:
        try:
            out = subprocess.check_output(
                ["ps", "-p", str(self.pid), "-o", "%cpu=,rss="],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
            if not out:
                return {"cpu_pct": None, "rss_bytes": None, "hwm_bytes": None}
            parts = out.split()
            rss = int(parts[1]) * 1024
            return {"cpu_pct": float(parts[0]), "rss_bytes": rss, "hwm_bytes": rss}
        except (OSError, subprocess.CalledProcessError, ValueError, IndexError):
            return {"cpu_pct": None, "rss_bytes": None, "hwm_bytes": None}


def sample_process_metrics(pid: int | None) -> dict[str, float | int | None]:
    """Single-shot convenience wrapper used by tests and callers."""
    return ProcessSampler(pid).sample()


def fetch_kosha_global_stats(
    host: str, admin_api_key: str | None, timeout: float
) -> dict | None:
    if not admin_api_key:
        return None
    try:
        resp = requests.get(
            f"{host}/v1/stats",
            headers=_kosha_headers(admin_api_key),
            timeout=timeout,
        )
        if resp.status_code == 200:
            return resp.json()
    except Exception:  # noqa: BLE001
        pass
    return None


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
    *,
    include_lucene_id: bool = False,
    kosha_ingest: str = "bulk",
    max_429_retries: int = 20,
) -> tuple[float, int]:
    """POST one batch of normalized events; retries HTTP 429 backpressure with backoff.

    Returns `(latency_ms, retries_429)`.
    """
    session = _thread_session()
    retries_429 = 0
    use_bulk = engine != "kosha" or kosha_ingest == "bulk"

    if use_bulk:
        payload_bytes = spec.to_lucene_bulk_ndjson(
            events, namespace, include_id=include_lucene_id
        ).encode("utf-8")
        url = f"{host}/_bulk"
        headers = {"Content-Type": "application/x-ndjson"}
        if engine == "kosha" and api_key:
            headers["Authorization"] = f"Bearer {api_key}"
    else:
        payload_bytes = json.dumps(
            {
                "documents": [spec.to_kosha_document(ev) for ev in events],
                "append_only": not include_lucene_id,
            },
            separators=(",", ":"),
        ).encode("utf-8")
        url = f"{host}/v1/namespaces/{namespace}/documents"
        headers = _kosha_headers(api_key)

    t0 = time.perf_counter()
    for attempt in range(max_429_retries + 1):
        resp = session.post(url, data=payload_bytes, headers=headers, timeout=timeout)
        if resp.status_code == 429 and attempt < max_429_retries:
            retries_429 += 1
            retry_after = resp.headers.get("Retry-After")
            try:
                sleep_s = max(0.1, min(float(retry_after), 5.0)) if retry_after else min(0.2 * (1.5**attempt), 3.0)
            except ValueError:
                sleep_s = min(0.2 * (1.5**attempt), 3.0)
            time.sleep(sleep_s)
            continue
        resp.raise_for_status()
        if use_bulk:
            payload = resp.json()
            if payload.get("errors"):
                # Retry bulk-level 429 rejections if all failures are 429.
                failed = []
                for it in payload.get("items", []):
                    body = next(iter(it.values())) if isinstance(it, dict) and it else {}
                    if isinstance(body, dict) and body.get("status", 200) >= 300:
                        failed.append(body)
                if failed and all(it.get("status") == 429 for it in failed) and attempt < max_429_retries:
                    retries_429 += 1
                    time.sleep(min(0.2 * (1.5**attempt), 3.0))
                    continue
                raise RuntimeError(f"bulk had {len(failed)} failures, e.g. {failed[:2]}")
        return (time.perf_counter() - t0) * 1000.0, retries_429

    raise RuntimeError(f"exceeded {max_429_retries} HTTP 429 retries")


def _normalize_raw_batch(raw_batch: list[tuple[int, str]]) -> list[dict]:
    return [spec.normalize_http_log_record(json.loads(line), seq) for seq, line in raw_batch]


def _worker_send_batch(
    args: tuple[str, str, str, str | None, list, bool, float, str],
) -> tuple[float, int, int, int, int]:
    """Top-level picklable worker for ProcessPoolExecutor (eliminates Python GIL bottleneck)."""
    engine, host, namespace, api_key, batch_item, raw_lines, timeout, kosha_ingest = args
    events = _normalize_raw_batch(batch_item) if raw_lines else batch_item
    if not events:
        return 0.0, 0, 0, 0, 0
    b_max = max(ev["_ts_ms"] for ev in events)
    b_min = min(ev["_ts_ms"] for ev in events)
    lat_ms, retries_429 = post_batch(
        engine, host, namespace, api_key, events, timeout, kosha_ingest=kosha_ingest
    )
    return lat_ms, len(events), b_min, b_max, retries_429


def run_ingest(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    batch_iter,
    raw_lines: bool,
    concurrency: int,
    timeout: float,
    server_pid: int | None,
    kosha_ingest: str = "bulk",
) -> dict:
    batch_latencies_ms: list[float] = []
    cpu_samples: list[float] = []
    rss_samples: list[int] = []
    hwm_samples: list[int] = []
    docs_ingested = 0
    total_429 = 0
    max_ts_ms = 0
    min_ts_ms: int | None = None
    stop_sampler = threading.Event()

    sampler_obj = ProcessSampler(server_pid)

    def sampler_loop():
        # Take an initial baseline tick sample before recording CPU deltas.
        sampler_obj.sample()
        while not stop_sampler.wait(0.5):
            m = sampler_obj.sample()
            if m["cpu_pct"] is not None:
                cpu_samples.append(float(m["cpu_pct"]))
            if m["rss_bytes"] is not None:
                rss_samples.append(int(m["rss_bytes"]))
            if m["hwm_bytes"] is not None:
                hwm_samples.append(int(m["hwm_bytes"]))

    sampler_thread = threading.Thread(target=sampler_loop, daemon=True)
    if server_pid:
        sampler_thread.start()

    last_log = time.perf_counter()

    def record_result(res: tuple[float, int, int, int, int]) -> None:
        nonlocal docs_ingested, max_ts_ms, min_ts_ms, total_429, last_log
        lat_ms, count, b_min, b_max, retries_429 = res
        if count <= 0:
            return
        batch_latencies_ms.append(lat_ms)
        docs_ingested += count
        total_429 += retries_429
        if b_max > max_ts_ms:
            max_ts_ms = b_max
        if min_ts_ms is None or b_min < min_ts_ms:
            min_ts_ms = b_min
        now = time.perf_counter()
        if now - last_log >= 15.0:
            elapsed = now - t_start
            print(
                f"  [{engine}] ingested {docs_ingested:,} docs in {elapsed:.1f}s "
                f"({docs_ingested / elapsed:,.0f} ev/s, 429s={total_429})",
                flush=True,
            )
            last_log = now

    t_start = time.perf_counter()
    # Use ProcessPoolExecutor so JSON parsing + payload encoding scale linearly
    # across cores without hitting Python's single-core GIL (~100k docs/sec cap).
    with ProcessPoolExecutor(max_workers=concurrency) as pool:
        futures = []
        for batch in batch_iter:
            futures.append(
                pool.submit(
                    _worker_send_batch,
                    (engine, host, namespace, api_key, batch, raw_lines, timeout, kosha_ingest),
                )
            )
            if len(futures) >= concurrency * 3:
                record_result(futures.pop(0).result())
        for fut in futures:
            record_result(fut.result())

    ingest_secs = time.perf_counter() - t_start
    # Grab one final sample right at the end of ingest.
    if server_pid:
        stop_sampler.set()
        sampler_thread.join(timeout=2)
        final_m = sampler_obj.sample()
        if final_m["rss_bytes"] is not None:
            rss_samples.append(int(final_m["rss_bytes"]))
        if final_m["hwm_bytes"] is not None:
            hwm_samples.append(int(final_m["hwm_bytes"]))

    # Flush / refresh so subsequent query phases see 100% of ingested events and
    # Lucene checkpoints its translog before storage & cold-disk measurement.
    with requests.Session() as session:
        t_flush = time.perf_counter()
        if engine == "kosha":
            session.post(
                f"{host}/v1/namespaces/{namespace}/flush",
                headers=_kosha_headers(api_key),
                json={},
                timeout=1200,
            ).raise_for_status()
        else:
            session.post(f"{host}/{namespace}/_refresh", timeout=600).raise_for_status()
            session.post(f"{host}/{namespace}/_flush", timeout=600).raise_for_status()
        flush_s = time.perf_counter() - t_flush

    total_secs = ingest_secs + flush_s
    print(
        f"  [{engine}] ingest complete: {docs_ingested:,} docs in {ingest_secs:.1f}s "
        f"({docs_ingested / ingest_secs:,.0f} ev/s), flush/refresh={flush_s:.2f}s, "
        f"429s={total_429}",
        flush=True,
    )

    return {
        "docs": docs_ingested,
        "duration_s": round(ingest_secs, 3),
        "flush_or_refresh_s": round(flush_s, 3),
        "events_per_sec": round(docs_ingested / ingest_secs, 2) if ingest_secs > 0 else 0.0,
        "events_per_sec_incl_flush": round(docs_ingested / total_secs, 2) if total_secs > 0 else 0.0,
        "batches": len(batch_latencies_ms),
        "backpressure_429": total_429,
        "batch_p50_ms": round(percentile(batch_latencies_ms, 50), 3),
        "batch_p90_ms": round(percentile(batch_latencies_ms, 90), 3),
        "batch_p99_ms": round(percentile(batch_latencies_ms, 99), 3),
        "writer_cpu_pct_mean": round(sum(cpu_samples) / len(cpu_samples), 2) if cpu_samples else None,
        "writer_cpu_pct_max": round(max(cpu_samples), 2) if cpu_samples else None,
        "writer_rss_bytes_max": max(rss_samples) if rss_samples else None,
        "writer_hwm_bytes": max(hwm_samples) if hwm_samples else None,
        "min_ts_ms": min_ts_ms,
        "max_ts_ms": max_ts_ms,
    }


def _iter_batches(iterable, batch_size: int):
    buf = []
    for item in iterable:
        buf.append(item)
        if len(buf) >= batch_size:
            yield buf
            buf = []
    if buf:
        yield buf


def _run_hook(cmd: str | None, label: str) -> None:
    if not cmd:
        return
    res = subprocess.run(cmd, shell=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"{label} hook failed with exit code {res.returncode}: {cmd}")


def _validate_aggs(aggs: dict, expect_aggs: list[str]) -> None:
    for agg_name in expect_aggs:
        if agg_name not in aggs:
            raise RuntimeError(f"missing expected agg {agg_name!r}")
        val = aggs[agg_name]
        if isinstance(val, dict):
            if "buckets" in val and len(val["buckets"]) == 0:
                raise RuntimeError(f"agg {agg_name!r} returned empty buckets")
            if "values" in val and len(val["values"]) == 0:
                raise RuntimeError(f"agg {agg_name!r} returned empty percentile values")


def execute_one_query(
    session: requests.Session,
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    qdef: dict,
    no_cache: bool,
    timeout: float,
) -> tuple[float, int, dict, dict | None]:
    t0 = time.perf_counter()
    if engine == "kosha":
        body = dict(qdef["kosha"])
        body["timings"] = True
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
        timings = data.get("timings")
        return lat_ms, total_hits, aggs, timings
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
        return lat_ms, total_hits, aggs, None


def _summarize_server_timings(samples: list[dict]) -> dict | None:
    if not samples:
        return None
    hyd = [float(t.get("hydrate_ms", 0.0)) for t in samples]
    sc = [float(t.get("score_ms", 0.0)) for t in samples]
    mat = [float(t.get("materialize_ms", 0.0)) for t in samples]
    tot = [float(t.get("total_ms", 0.0)) for t in samples]
    s3_r = [int(t.get("s3_rounds", 0)) for t in samples]
    s3_b = [int(t.get("s3_bytes", 0)) for t in samples]
    pruned = [int(t["segments_pruned_by_range"]) for t in samples if t.get("segments_pruned_by_range") is not None]
    fc = sum(1 for t in samples if t.get("fully_cached") is True)
    return {
        "total_p50_ms": round(percentile(tot, 50), 3),
        "hydrate_p50_ms": round(percentile(hyd, 50), 3),
        "score_p50_ms": round(percentile(sc, 50), 3),
        "materialize_p50_ms": round(percentile(mat, 50), 3),
        "s3_rounds_mean": round(sum(s3_r) / len(s3_r), 2),
        "s3_bytes_mean": int(round(sum(s3_b) / len(s3_b))),
        "s3_bytes_max": max(s3_b),
        "fully_cached_count": fc,
        "segments_pruned_max": max(pruned) if pruned else 0,
    }


def run_query_phase(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    queries: list[dict],
    iterations: int,
    no_cache: bool,
    timeout: float,
    *,
    per_query_hook: str | None = None,
    phase_name: str = "warm",
) -> dict:
    out: dict[str, dict] = {}
    session = requests.Session()
    try:
        for qdef in queries:
            lats: list[float] = []
            timings_list: list[dict] = []
            errors = 0
            total_hits = 0
            for it in range(iterations):
                if per_query_hook:
                    # Drop session pool before restarting/resetting server so stale
                    # keep-alive sockets are not reused across restarts.
                    session.close()
                    _run_hook(per_query_hook, f"{phase_name}/{qdef['name']}[{it}]")
                    session = requests.Session()
                try:
                    lat_ms, hits, aggs, timings = execute_one_query(
                        session, engine, host, namespace, api_key, qdef, no_cache, timeout
                    )
                    _validate_aggs(aggs, qdef.get("expect_aggs", []))
                    lats.append(lat_ms)
                    total_hits = hits
                    if isinstance(timings, dict):
                        timings_list.append(timings)
                except Exception as exc:  # noqa: BLE001
                    errors += 1
                    print(f"ERROR {engine}/{phase_name}/{qdef['name']}: {exc}", file=sys.stderr)
            entry: dict = {
                "window": qdef["window"],
                "iterations": iterations,
                "errors": errors,
                "total_hits": total_hits,
                "p50_ms": round(percentile(lats, 50), 3) if lats else float("nan"),
                "p90_ms": round(percentile(lats, 90), 3) if lats else float("nan"),
                "p99_ms": round(percentile(lats, 99), 3) if lats else float("nan"),
            }
            tm_summary = _summarize_server_timings(timings_list)
            if tm_summary is not None:
                entry["server_timings"] = tm_summary
            out[qdef["name"]] = entry
            print(
                f"  [{engine}] {phase_name} {qdef['name']:24s} "
                f"p50={entry['p50_ms']:7.2f}ms p90={entry['p90_ms']:7.2f}ms p99={entry['p99_ms']:7.2f}ms "
                f"hits={total_hits:,} errs={errors}",
                flush=True,
            )
    finally:
        session.close()
    return out


def measure_time_to_searchable(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    anchor_epoch_ms: int,
    probes: int,
    timeout: float,
    kosha_ingest: str = "bulk",
) -> dict:
    """Write individual probe events and measure ack -> visible in search latency.

    Runs 1 unmeasured warmup probe first (so post-restart Kosha `prepare_append`
    and connection pools are initialized), then `probes` measured probes. Probe
    timestamps are strictly >= anchor_epoch_ms so they never alter query windows.
    """
    latencies_ms: list[float] = []
    with requests.Session() as session:
        for i in range(-1, probes):
            probe_id = f"probe-{int(time.time() * 1000)}-{i + 1}"
            ts_ms = anchor_epoch_ms + 60_000 + (i + 1)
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
            post_batch(
                engine,
                host,
                namespace,
                api_key,
                [ev],
                max(timeout, 180.0),
                include_lucene_id=True,
                kosha_ingest=kosha_ingest,
            )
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
                    lat_ms = (time.perf_counter() - t_ack) * 1000.0
                    if i >= 0:
                        latencies_ms.append(lat_ms)
                    found = True
                    break
                time.sleep(0.005)
            if not found:
                raise RuntimeError(f"probe {probe_id} never became searchable within 30s")

    return {
        "probes": probes,
        "mode": "strong_inline_tail" if engine == "kosha" else "refresh_interval_1s",
        "p50_ms": round(percentile(latencies_ms, 50), 3),
        "p90_ms": round(percentile(latencies_ms, 90), 3),
        "p99_ms": round(percentile(latencies_ms, 99), 3),
    }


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


def _s3_file_category(basename: str) -> str:
    if basename.startswith("postings-") and basename.endswith(".bin"):
        return "postings-*.bin"
    if basename.startswith("filters-") and basename.endswith(".col"):
        return "filters-*.col"
    if basename in (
        "doc_store.bin",
        "doc_store.offsets",
        "doc_ids.bin",
        "inverted.idx",
        "filters.toc",
        "filters.pack",
        "filters.bin",
        "footer.json",
        "_COMMIT",
    ):
        return basename
    return "other"


def measure_s3_prefix_bytes(bucket: str, prefix: str) -> tuple[int, int, dict[str, int]]:
    """Return `(total_bytes, total_objects, bytes_by_category)` under `s3://{bucket}/{prefix}`."""
    uri = f"s3://{bucket}/{prefix.lstrip('/')}"
    res = subprocess.run(
        ["aws", "s3", "ls", uri, "--recursive", "--summarize"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        return 0, 0, {}
    by_cat: dict[str, int] = {}
    for line in res.stdout.splitlines():
        parts = line.split(None, 3)
        if len(parts) == 4 and parts[2].isdigit():
            sz = int(parts[2])
            cat = _s3_file_category(parts[3].rsplit("/", 1)[-1])
            by_cat[cat] = by_cat.get(cat, 0) + sz
    m_size = re.search(r"Total Size:\s+(\d+)", res.stdout)
    m_objs = re.search(r"Total Objects:\s+(\d+)", res.stdout)
    return (
        int(m_size.group(1)) if m_size else 0,
        int(m_objs.group(1)) if m_objs else 0,
        by_cat,
    )


def fetch_storage_stats(
    engine: str,
    host: str,
    namespace: str,
    api_key: str | None,
    timeout: float,
    data_dir: Path | None = None,
    s3_bucket: str | None = None,
    s3_prefix: str = "segments/",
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

            s3_bytes = 0
            s3_objects = 0
            s3_by_file: dict[str, int] = {}
            if s3_bucket:
                # Check tenant-scoped prefix first, then bare namespace, then whole prefix.
                base = s3_prefix.rstrip("/")
                for cand in (f"{base}/default/{namespace}/", f"{base}/{namespace}/", f"{base}/"):
                    b, objs, cats = measure_s3_prefix_bytes(s3_bucket, cand)
                    if b > 0:
                        s3_bytes, s3_objects, s3_by_file = b, objs, cats
                        break

            local_bytes = 0
            if data_dir is not None:
                ns_dir = data_dir / "default" / namespace
                local_bytes = dir_size_bytes(ns_dir if ns_dir.exists() else data_dir)

            stored_bytes = (
                s3_bytes
                or int(
                    data.get("segment_bytes")
                    or data.get("disk_bytes")
                    or data.get("index_bytes")
                    or 0
                )
                or local_bytes
            )
            return {
                "bytes": stored_bytes,
                "s3_bytes": s3_bytes if s3_bucket else None,
                "s3_objects": s3_objects if s3_bucket else None,
                "s3_by_file": s3_by_file if s3_by_file else None,
                "local_bytes": local_bytes if data_dir is not None else None,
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
            disk_bytes = dir_size_bytes(data_dir) if data_dir is not None else None
            return {
                "bytes": stored_bytes,
                "data_dir_bytes": disk_bytes,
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
    ap.add_argument("--admin-api-key", default=None, help="Kosha admin key for /v1/stats remote_fetches diff")
    ap.add_argument("--corpus-dir", type=Path, default=None, help="OpenSearch Benchmark http_logs dir")
    ap.add_argument("--docs", type=int, default=100_000, help="doc count (0 = all docs in --corpus-dir)")
    ap.add_argument("--days", type=int, default=30, help="retention window in days (synthetic)")
    ap.add_argument("--seed", type=int, default=701)
    ap.add_argument("--shards", type=int, default=1)
    ap.add_argument(
        "--kosha-ingest",
        choices=["bulk", "native"],
        default="bulk",
        help="Kosha ingest API: flat NDJSON /_bulk (default, matching OpenSearch/ES) or native /documents (append_only)",
    )
    ap.add_argument("--batch-size", type=int, default=2000)
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--cold-iterations", type=int, default=1, help="cold runs per dashboard query")
    ap.add_argument("--warmup-iterations", type=int, default=3, help="unmeasured warmup runs before warm phase")
    ap.add_argument("--iterations", type=int, default=20, help="measured warm runs per dashboard query")
    ap.add_argument("--probes", type=int, default=5, help="time-to-searchable probes")
    ap.add_argument("--cold-pre-hook", default=None, help="shell command run once before cold phase")
    ap.add_argument("--cold-hook", default=None, help="shell command run before each cold query execution")
    ap.add_argument("--server-pid", type=int, default=None)
    ap.add_argument("--data-dir", type=Path, default=None, help="local data dir for byte accounting")
    ap.add_argument("--s3-bucket", default=None, help="Kosha S3 segment bucket for authoritative S3 byte count")
    ap.add_argument("--s3-prefix", default="segments/", help="Kosha S3 segment key prefix")
    ap.add_argument("--recreate", action="store_true")
    ap.add_argument("--skip-ingest", action="store_true")
    ap.add_argument("--anchor-epoch-ms", type=int, default=None, help="override anchor timestamp (for --skip-ingest)")
    ap.add_argument("--no-cache", action="store_true", default=True)
    ap.add_argument("--timeout", type=float, default=120.0)
    ap.add_argument("--parity-against", type=Path, action="append", default=[])
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args()

    anchor_ms = args.anchor_epoch_ms or spec.DEFAULT_ANCHOR_EPOCH_MS
    ingest_report: dict = {}
    if not args.skip_ingest:
        with requests.Session() as session:
            setup_index(
                session, args.engine, args.host, args.namespace, args.api_key, args.shards, args.recreate
            )
        if args.corpus_dir:
            max_docs = args.docs if args.docs and args.docs > 0 else None
            batches = _iter_batches(
                spec.iter_corpus_raw_lines(args.corpus_dir, max_docs=max_docs),
                args.batch_size,
            )
            raw_lines = True
        else:
            batches = _iter_batches(
                spec.generate_synthetic_events(
                    docs=args.docs, days=args.days, seed=args.seed, anchor_epoch_ms=anchor_ms
                ),
                args.batch_size,
            )
            raw_lines = False

        ingest_report = run_ingest(
            args.engine,
            args.host,
            args.namespace,
            args.api_key,
            batches,
            raw_lines,
            args.concurrency,
            args.timeout,
            args.server_pid,
            kosha_ingest=args.kosha_ingest,
        )
        if ingest_report.get("max_ts_ms"):
            anchor_ms = ingest_report["max_ts_ms"] + 1

    # Measure storage right after ingest+flush (before cold wipes or probe writes).
    storage_report = fetch_storage_stats(
        args.engine,
        args.host,
        args.namespace,
        args.api_key,
        args.timeout,
        data_dir=args.data_dir,
        s3_bucket=args.s3_bucket,
        s3_prefix=args.s3_prefix,
    )

    queries = spec.dashboard_queries(anchor_ms)

    # Cold phase: optional pre-hook (e.g., Lucene container restart) + per-query cold reset hook.
    if args.cold_pre_hook:
        _run_hook(args.cold_pre_hook, "cold_pre")
    stats_cold_before = (
        fetch_kosha_global_stats(args.host, args.admin_api_key, args.timeout)
        if args.engine == "kosha" and not args.cold_hook
        else None
    )
    cold_results = run_query_phase(
        args.engine,
        args.host,
        args.namespace,
        args.api_key,
        queries,
        args.cold_iterations,
        args.no_cache,
        args.timeout,
        per_query_hook=args.cold_hook,
        phase_name="cold",
    )
    stats_cold_after = (
        fetch_kosha_global_stats(args.host, args.admin_api_key, args.timeout)
        if args.engine == "kosha" and not args.cold_hook
        else None
    )

    # Unmeasured warmup pass before warm measurements (warms segment caches + JVM JIT + OS page cache).
    if args.warmup_iterations > 0:
        print(f"  [{args.engine}] warming up ({args.warmup_iterations} pass(es), unmeasured)...", flush=True)
        with requests.Session() as sess:
            for _ in range(args.warmup_iterations):
                for qdef in queries:
                    execute_one_query(
                        sess, args.engine, args.host, args.namespace, args.api_key, qdef, args.no_cache, args.timeout
                    )

    stats_warm_before = (
        fetch_kosha_global_stats(args.host, args.admin_api_key, args.timeout)
        if args.engine == "kosha"
        else None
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
        phase_name="warm",
    )
    stats_warm_after = (
        fetch_kosha_global_stats(args.host, args.admin_api_key, args.timeout)
        if args.engine == "kosha"
        else None
    )

    vis_report = (
        measure_time_to_searchable(
            args.engine,
            args.host,
            args.namespace,
            args.api_key,
            anchor_ms,
            args.probes,
            args.timeout,
            kosha_ingest=args.kosha_ingest,
        )
        if args.probes > 0
        else {}
    )

    span_days = None
    if ingest_report.get("min_ts_ms") and ingest_report.get("max_ts_ms"):
        span_days = round((ingest_report["max_ts_ms"] - ingest_report["min_ts_ms"]) / 86_400_000.0, 2)

    report = {
        "schema": 2,
        "engine": args.engine,
        "namespace": args.namespace,
        "corpus": str(args.corpus_dir) if args.corpus_dir else "synthetic",
        "anchor_epoch_ms": anchor_ms,
        "days": span_days if span_days is not None else args.days,
        "shards": args.shards,
        "kosha_ingest": args.kosha_ingest if args.engine == "kosha" else None,
        "batch_size": args.batch_size,
        "concurrency": args.concurrency,
        "cold_reset": bool(args.cold_hook or args.cold_pre_hook),
        "ingest": ingest_report,
        "time_to_searchable": vis_report,
        "queries_cold": cold_results,
        "queries_warm": warm_results,
        "queries": warm_results,
        "remote_fetches_cold": bench_internals.remote_fetches(stats_cold_before, stats_cold_after),
        "remote_fetches_warm": bench_internals.remote_fetches(stats_warm_before, stats_warm_after),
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
