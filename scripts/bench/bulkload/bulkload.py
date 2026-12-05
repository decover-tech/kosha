#!/usr/bin/env python3
"""Bulk-load reproduction bench (#785): many writers, one hot namespace, an
S3 WAL with realistic S3 latency, and the default flush and compaction
settings, reporting what a backfill operator sees.

Writers, all unconditional upserts of new ids in --batch-document requests:

  hot      --hot-workers threads on ONE namespace (`hot`), each writing its
           own id range: one large namespace split across workers by id.
  spread   --spread-workers threads over --namespaces other namespaces,
           round-robin: many namespaces in parallel.

A sampler reads, every --sample-every seconds, the ingest pod's /metrics,
the hot namespace's /stats (segment count, flush and publish figures) and,
with --rss-container, the ingest container's memory from `docker stats`.

With --toxiproxy (the fault overlay's API), S3 responses are delayed by
--s3-latency-ms (+/- --s3-jitter-ms) and Postgres by --pg-latency-ms for the
run, and the toxics removed afterwards.

Reported (stdout, and JSON with --out):
  - rows/s over the run and per --window, client write latency p50/p90/p99,
    429s, errors, and the client's own CPU use (so a client-bound run shows)
  - mean server time per write stage (kosha_write_stage_seconds): hydrate,
    lock_wait, wal_append, flush, publish, total
  - WAL group commits: mean records per group and mean persist (PUT) time
  - flushes: segments written, mean documents per segment, mean pass time,
    mean publication time by phase
  - the hot namespace's segments at the end and per 1M rows written to it,
    kosha_namespace_segments_max over time, and peak ingest memory

Optional thresholds (0 = not checked) make it a pass/fail gate:
--min-rows-per-s, --max-p50-ms, --max-segments-per-million. Exit 1 when one
fails.

Usage (see README.md for the stack):

  python3 scripts/bench/bulkload/bulkload.py --duration 300 \\
      --toxiproxy http://localhost:8474 --rss-container kosha-ingest \\
      --out bulkload.json
  python3 scripts/bench/bulkload/bulkload.py --self-test

Python 3.9+, standard library only.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Dict, List, Optional, Tuple

HOT = "hot"
VOCAB = (
    "agreement breach clause contract court damages defendant discovery evidence "
    "exhibit filing hearing indemnity invoice judgment liability motion notice "
    "obligation party payment plaintiff privilege record settlement subpoena "
    "termination testimony transcript warranty witness"
).split()
STAGES = ("hydrate", "lock_wait", "wal_append", "flush", "publish", "total")

# ─── HTTP ───────────────────────────────────────────────────────────────────


def http(method: str, url: str, body: Optional[bytes] = None, key: str = "",
         timeout: float = 120) -> Tuple[Optional[int], bytes]:
    """One request. Status None on a connection error or timeout."""
    req = urllib.request.Request(url, data=body, method=method)
    if key:
        req.add_header("Authorization", "Bearer " + key)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except Exception as e:  # noqa: BLE001 — reported as a connection error
        return None, str(e).encode()


# ─── pure helpers ───────────────────────────────────────────────────────────


def percentile(sorted_values: List[float], p: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, math.ceil(len(sorted_values) * p) - 1))
    return sorted_values[idx]


SAMPLE_RE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)$')
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


def parse_metrics(text: str) -> Dict[Tuple[str, Tuple[Tuple[str, str], ...]], float]:
    """Prometheus text exposition -> {(name, sorted labels): value}."""
    out: Dict[Tuple[str, Tuple[Tuple[str, str], ...]], float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = SAMPLE_RE.match(line.strip())
        if not m:
            continue
        name, raw_labels, raw_value = m.groups()
        labels = tuple(sorted(LABEL_RE.findall(raw_labels or "")))
        try:
            out[(name, labels)] = float(raw_value)
        except ValueError:
            continue
    return out


def metric(m: Dict, name: str, **labels: str) -> float:
    return m.get((name, tuple(sorted(labels.items()))), 0.0)


def delta(after: Dict, before: Dict, name: str, **labels: str) -> float:
    return metric(after, name, **labels) - metric(before, name, **labels)


def mean_ms(after: Dict, before: Dict, family: str, **labels: str) -> Optional[float]:
    """Mean of a histogram's observations between two scrapes, in ms."""
    n = delta(after, before, family + "_count", **labels)
    if n <= 0:
        return None
    return delta(after, before, family + "_sum", **labels) / n * 1e3


def parse_mem(text: str) -> Optional[float]:
    """`docker stats` MemUsage ("1.5GiB / 8GiB") -> GiB used."""
    m = re.match(r"\s*([\d.]+)\s*([KMGT]?i?B)", text)
    if not m:
        return None
    value, unit = float(m.group(1)), m.group(2)
    scale = {"B": 1 / 2**30, "KiB": 1 / 2**20, "kB": 1 / 2**20, "KB": 1 / 2**20,
             "MiB": 1 / 2**10, "MB": 1 / 2**10, "GiB": 1, "GB": 1, "TiB": 2**10, "TB": 2**10}
    return value * scale.get(unit, 1)


def rows_per_window(acks: List[Tuple[float, int]], start: float, window: float) -> List[float]:
    """(time, rows) acknowledgements -> rows/s in each window from `start`."""
    if not acks or window <= 0:
        return []
    buckets: Dict[int, int] = {}
    for t, rows in acks:
        buckets[int((t - start) // window)] = buckets.get(int((t - start) // window), 0) + rows
    last = max(buckets)
    return [buckets.get(i, 0) / window for i in range(last + 1)]


MASK64 = (1 << 64) - 1


def fnv1a64(data: bytes) -> int:
    """64-bit FNV-1a matching `kosha_core::sharding::fnv1a64`."""
    h = 0xCBF29CE484222325
    for b in data:
        h ^= b
        h = (h * 0x00000100000001B3) & MASK64
    return h


def jump_consistent_hash(key: int, buckets: int) -> int:
    """Jump consistent hash matching `kosha_core::sharding::jump_consistent_hash`."""
    if buckets <= 1:
        return 0
    b = -1
    j = 0
    key &= MASK64
    while j < buckets:
        b = j
        key = (key * 2862933555777941757 + 1) & MASK64
        j = int(float(b + 1) * (float(1 << 31) / float((key >> 33) + 1)))
    return b


def shard_for_document(doc_id: str, shards: int) -> int:
    """Shard index in `0..shards` matching `kosha_core::sharding::shard_for_document`."""
    if shards <= 1:
        return 0
    return jump_consistent_hash(fnv1a64(doc_id.encode("utf-8")), shards)


def bm25_topk_parity(
    baseline: List[Tuple[str, float]],
    candidate: List[Tuple[str, float]],
    k: int = 10,
    score_tol: float = 1e-4,
) -> Dict[str, object]:
    """Compare BM25 top-K (doc_id, score) lists against an unsharded baseline."""
    b = baseline[:k]
    c = candidate[:k]
    ids_match = [doc_id for doc_id, _ in b] == [doc_id for doc_id, _ in c]
    max_score_diff = 0.0
    if len(b) == len(c):
        for (_, bs), (_, cs) in zip(b, c):
            max_score_diff = max(max_score_diff, abs(bs - cs))
    else:
        max_score_diff = float("inf")
    return {
        "ids_match": ids_match,
        "max_score_diff": max_score_diff,
        "passed": ids_match and max_score_diff <= score_tol,
    }


def knn_recall_at_k(baseline_ids: List[str], candidate_ids: List[str], k: int = 10) -> float:
    """Recall@K of `candidate_ids` against exact/baseline `baseline_ids`."""
    b = baseline_ids[:k]
    if not b:
        return 1.0
    c = set(candidate_ids[:k])
    return sum(1 for doc_id in b if doc_id in c) / float(len(b))


def evaluate_sharding_gate(
    baseline_rows_per_s: float,
    sharded_rows_per_s: float,
    bm25_checks: List[Dict[str, object]],
    knn_recalls: List[float],
    baseline_query_p90_ms: Optional[float] = None,
    sharded_query_p90_ms: Optional[float] = None,
    min_throughput_ratio: float = 2.5,
    max_recall_drop: float = 0.005,
    max_p90_ratio: float = 1.3,
) -> Dict[str, object]:
    """Sharding v2 P0 gate: >=2.5x throughput, identical BM25 top-10, recall drop <=0.005, p90 <=1.3x."""
    throughput_ratio = (
        sharded_rows_per_s / baseline_rows_per_s if baseline_rows_per_s > 0 else 0.0
    )
    bm25_ok = all(bool(c.get("passed")) for c in bm25_checks)
    mean_recall = sum(knn_recalls) / len(knn_recalls) if knn_recalls else 1.0
    recall_ok = (1.0 - mean_recall) <= max_recall_drop
    p90_ratio = None
    p90_ok = True
    if baseline_query_p90_ms is not None and baseline_query_p90_ms > 0 and sharded_query_p90_ms is not None:
        p90_ratio = sharded_query_p90_ms / baseline_query_p90_ms
        p90_ok = p90_ratio <= max_p90_ratio
    verdicts_map = {
        "throughput_ratio": throughput_ratio >= min_throughput_ratio,
        "bm25_parity": bm25_ok,
        "knn_recall": recall_ok,
        "query_p90_ratio": p90_ok,
    }
    return {
        "throughput_ratio": round(throughput_ratio, 3),
        "mean_knn_recall": round(mean_recall, 5),
        "query_p90_ratio": round(p90_ratio, 3) if p90_ratio is not None else None,
        "verdicts": verdicts_map,
        "passed": all(verdicts_map.values()),
    }


class Corpus:
    """Cheap documents: text from a small vocabulary and a pool of
    pre-encoded unit vectors, so the client is not the bottleneck."""

    def __init__(self, dim: int, pool: int = 64, seed: int = 7, row_bytes: int = 0) -> None:
        rng = random.Random(seed)
        self.vectors = []
        for _ in range(pool if dim > 0 else 0):
            v = [rng.uniform(-1, 1) for _ in range(dim)]
            norm = math.sqrt(sum(x * x for x in v)) or 1.0
            # The API takes a vector field's value as a JSON-encoded string.
            self.vectors.append(json.dumps(json.dumps([round(x / norm, 5) for x in v])))
        vec_bytes = len(self.vectors[0]) + 48 if self.vectors else 0
        # Target ~row_bytes per serialized document when requested (e.g. ~11 KB prod chunk shape).
        overhead_bytes = 128 + vec_bytes
        avg_word_bytes = sum(len(w) + 1 for w in VOCAB) / len(VOCAB)
        words_per_doc = 40
        if row_bytes > overhead_bytes:
            words_per_doc = max(40, int((row_bytes - overhead_bytes) / avg_word_bytes))
        self.texts = [json.dumps(" ".join(rng.choice(VOCAB) for _ in range(words_per_doc)))
                      for _ in range(pool)]

    def body(self, ids: List[str]) -> bytes:
        docs = []
        for n, doc_id in enumerate(ids):
            k = hash(doc_id) % len(self.texts)
            fields = [
                '{"name":"content","field_type":"Text","value":%s}' % self.texts[k],
                '{"name":"doc","field_type":"Keyword","value":%s}' % json.dumps(doc_id[:12]),
            ]
            if self.vectors:
                fields.append('{"name":"emb","field_type":"Vector","value":%s}'
                              % self.vectors[(k + n) % len(self.vectors)])
            docs.append('{"id":%s,"fields":[%s]}' % (json.dumps(doc_id), ",".join(fields)))
        return ('{"documents":[%s]}' % ",".join(docs)).encode()


# ─── toxiproxy ──────────────────────────────────────────────────────────────


def set_latency(api: str, proxy: str, latency_ms: int, jitter_ms: int) -> bool:
    """Replace the bench's latency toxic on `proxy` (downstream: responses)."""
    name = "bulkload_latency"
    http("DELETE", "%s/proxies/%s/toxics/%s" % (api, proxy, name))
    if latency_ms <= 0:
        return True
    body = json.dumps({"name": name, "type": "latency", "stream": "downstream",
                       "attributes": {"latency": latency_ms, "jitter": jitter_ms}}).encode()
    status, raw = http("POST", "%s/proxies/%s/toxics" % (api, proxy), body)
    if status != 200:
        print("WARN: toxiproxy %s latency: %s %s" % (proxy, status, raw[:200]), file=sys.stderr)
        return False
    return True


def clear_latency(api: str) -> None:
    for proxy in ("minio", "postgres"):
        http("DELETE", "%s/proxies/%s/toxics/bulkload_latency" % (api, proxy))


# ─── the run ────────────────────────────────────────────────────────────────


class Run:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.corpus = Corpus(args.dim, row_bytes=getattr(args, "row_bytes", 0))
        self.write_urls = [u.strip().rstrip("/") for u in args.write_url.split(",") if u.strip()]
        self.lock = threading.Lock()
        self.latencies: List[float] = []
        self.acks: List[Tuple[float, int]] = []
        self.hot_rows = 0
        self.rows = 0
        self.rejected = 0
        self.conflicts = 0
        self.errors = 0
        self.last_error = ""
        self.samples: List[Dict] = []
        self.stop = threading.Event()

    def url(self, path: str, idx: int = 0) -> str:
        return self.write_urls[idx % len(self.write_urls)] + path

    def configure_hot_shards(self) -> None:
        shards = getattr(self.args, "shards", 1)
        if shards <= 1:
            return
        create_body = json.dumps({"namespace": HOT}).encode()
        http("POST", self.url("/v1/namespaces"), create_body, self.args.key)
        shard_body = json.dumps({"shards": shards}).encode()
        status, raw = http("POST", self.url("/v1/namespaces/%s/shards" % HOT), shard_body, self.args.key)
        if status != 200:
            raise RuntimeError("POST /v1/namespaces/%s/shards failed: %s %s" % (HOT, status, raw[:200]))

    def writer(self, worker: int, namespaces: List[str], hot: bool) -> None:
        n = 0
        prefix = ("h%02d" if hot else "s%02d") % worker
        while not self.stop.is_set():
            ns = namespaces[n % len(namespaces)]
            ids = ["%s-%09d" % (prefix, n * self.args.batch + i) for i in range(self.args.batch)]
            body = self.corpus.body(ids)
            path = "/v1/namespaces/%s/documents" % ns
            for attempt in range(8):
                started = time.monotonic()
                status, raw = http("POST", self.url(path, worker + n), body, self.args.key)
                elapsed = time.monotonic() - started
                if status == 200:
                    with self.lock:
                        self.latencies.append(elapsed * 1e3)
                        self.acks.append((time.monotonic(), len(ids)))
                        self.rows += len(ids)
                        if hot:
                            self.hot_rows += len(ids)
                    break
                with self.lock:
                    if status == 429:
                        self.rejected += 1
                    elif status == 409 and b"write_conflict" in raw:
                        # Retryable (e.g. a compaction retired a segment the
                        # write read); retried below like a 429.
                        self.conflicts += 1
                    else:
                        self.errors += 1
                        self.last_error = "%s %s" % (status, raw[:200].decode(errors="replace"))
                if self.stop.is_set():
                    return
                time.sleep(min(5.0, 0.2 * 2 ** attempt))
            n += 1

    def sample(self, started: float) -> None:
        text = http("GET", self.url("/metrics"), key=self.args.key, timeout=30)
        stats = http("GET", self.url("/v1/namespaces/%s/stats" % HOT), key=self.args.key, timeout=30)
        entry: Dict = {"t": round(time.monotonic() - started, 1)}
        if text[0] == 200:
            entry["metrics"] = parse_metrics(text[1].decode(errors="replace"))
            entry["segments_max"] = metric(entry["metrics"], "kosha_namespace_segments_max")
        if stats[0] == 200:
            body = json.loads(stats[1] or b"{}")
            entry["hot_segments"] = body.get("segments")
            entry["hot_documents"] = body.get("documents")
            entry["hot_ingest"] = body.get("ingest")
        if self.args.rss_container:
            entry["ingest_gib"] = container_mem(self.args.rss_container)
        with self.lock:
            entry["rows"] = self.rows
            entry["hot_rows"] = self.hot_rows
        self.samples.append(entry)
        print("t=%5.0fs rows=%9d hot_segments=%s segments_max=%s ingest_gib=%s" % (
            entry["t"], entry["rows"], entry.get("hot_segments"),
            int(entry.get("segments_max", 0)), _fmt(entry.get("ingest_gib"))), flush=True)

    def go(self) -> Dict:
        a = self.args
        self.configure_hot_shards()
        spread = ["bulk%03d" % i for i in range(a.namespaces)]
        threads = [threading.Thread(target=self.writer, args=(w, [HOT], True), daemon=True)
                   for w in range(a.hot_workers)]
        threads += [threading.Thread(target=self.writer,
                                     args=(w, spread[w::a.spread_workers] or spread, False),
                                     daemon=True)
                    for w in range(a.spread_workers if spread else 0)]
        started = time.monotonic()
        cpu0 = time.process_time()
        self.sample(started)
        for t in threads:
            t.start()
        deadline = started + a.duration
        while time.monotonic() < deadline:
            time.sleep(min(a.sample_every, max(0.0, deadline - time.monotonic())))
            self.sample(started)
        self.stop.set()
        for t in threads:
            t.join(timeout=150)
        wall = time.monotonic() - started
        self.sample(started)
        return self.report(started, wall, time.process_time() - cpu0)

    def report(self, started: float, wall: float, cpu: float) -> Dict:
        a = self.args
        lat = sorted(self.latencies)
        first = next((s for s in self.samples if "metrics" in s), {}).get("metrics", {})
        last = next((s for s in reversed(self.samples) if "metrics" in s), {}).get("metrics", {})
        groups = delta(last, first, "kosha_wal_groups_total", outcome="ok")
        segments = delta(last, first, "kosha_flushed_segments_total")
        flushed_docs = delta(last, first, "kosha_flushed_documents_total")
        end = self.samples[-1] if self.samples else {}
        hot_segments = end.get("hot_segments") or 0
        mems = [s["ingest_gib"] for s in self.samples if s.get("ingest_gib") is not None]
        report = {
            "config": {k: v for k, v in vars(a).items() if k not in ("key", "self_test")},
            "wall_s": round(wall, 1),
            "rows": self.rows,
            "hot_rows": self.hot_rows,
            "rows_per_s": round(self.rows / wall, 1) if wall else 0,
            "rows_per_s_by_window": [round(r, 1) for r in
                                     rows_per_window(self.acks, started, a.window)],
            "write_ms": {"p50": round(percentile(lat, 0.5), 1),
                         "p90": round(percentile(lat, 0.9), 1),
                         "p99": round(percentile(lat, 0.99), 1),
                         "n": len(lat)},
            "rejected_429": self.rejected,
            "conflicts_409": self.conflicts,
            "errors": self.errors,
            "last_error": self.last_error,
            "client_cpu_cores": round(cpu / wall, 2) if wall else 0,
            "stage_mean_ms": {s: _round(mean_ms(last, first, "kosha_write_stage_seconds", stage=s))
                              for s in STAGES},
            "wal": {
                "groups": int(groups),
                "records_per_group": round(delta(last, first, "kosha_wal_group_records_total")
                                           / groups, 2) if groups else None,
                "mb_per_group": round(delta(last, first, "kosha_wal_group_bytes_total")
                                      / groups / 1e6, 2) if groups else None,
                "persist_mean_ms": _round(mean_ms(last, first, "kosha_wal_group_persist_seconds")),
            },
            "flush": {
                "segments": int(segments),
                "docs_per_segment": round(flushed_docs / segments, 1) if segments else None,
                "pass_mean_ms": _round(mean_ms(last, first, "kosha_flush_pass_seconds")),
                "publish_mean_ms": {p: _round(mean_ms(last, first, "kosha_publish_phase_seconds",
                                                      phase=p)) for p in ("upload", "cas", "total")},
            },
            "hot_namespace": {
                "segments": hot_segments,
                "segments_per_million_rows": round(hot_segments / self.hot_rows * 1e6, 1)
                if self.hot_rows else None,
                "ingest": end.get("hot_ingest"),
            },
            "segments_max_over_time": [(s["t"], int(s.get("segments_max", 0)))
                                       for s in self.samples if "metrics" in s],
            "ingest_gib_peak": round(max(mems), 2) if mems else None,
        }
        report["verdicts"] = verdicts(report, a)
        return report


def verdicts(report: Dict, a: argparse.Namespace) -> Dict[str, bool]:
    out = {}
    if a.min_rows_per_s:
        out["min_rows_per_s"] = report["rows_per_s"] >= a.min_rows_per_s
    if a.max_p50_ms:
        out["max_p50_ms"] = report["write_ms"]["p50"] <= a.max_p50_ms
    if a.max_segments_per_million:
        spm = report["hot_namespace"]["segments_per_million_rows"]
        out["max_segments_per_million"] = spm is not None and spm <= a.max_segments_per_million
    if report["errors"]:
        out["no_errors"] = False
    return out


def container_mem(name: str) -> Optional[float]:
    """Memory of the first running container whose name contains `name`."""
    try:
        out = subprocess.run(["docker", "stats", "--no-stream", "--format",
                              "{{.Name}}\t{{.MemUsage}}"],
                             capture_output=True, text=True, timeout=20).stdout
    except Exception:  # noqa: BLE001 — memory is optional
        return None
    for line in out.splitlines():
        cname, _, usage = line.partition("\t")
        if name in cname:
            return parse_mem(usage)
    return None


def _round(v: Optional[float]) -> Optional[float]:
    return None if v is None else round(v, 1)


def _fmt(v: Optional[float]) -> str:
    return "-" if v is None else "%.2f" % v


def print_report(r: Dict) -> None:
    print("\n=== bulk load: %d rows in %.0f s = %.0f rows/s (hot namespace %d rows) ===" % (
        r["rows"], r["wall_s"], r["rows_per_s"], r["hot_rows"]))
    print("rows/s by %ss window: %s" % (r["config"]["window"], r["rows_per_s_by_window"]))
    w = r["write_ms"]
    print("client write ms: p50 %s  p90 %s  p99 %s  (n=%d)  429s=%d  409 retries=%d  errors=%d  "
          "client cpu=%.2f cores"
          % (w["p50"], w["p90"], w["p99"], w["n"], r["rejected_429"], r["conflicts_409"],
             r["errors"], r["client_cpu_cores"]))
    print("server mean ms per write stage: " + "  ".join(
        "%s=%s" % (k, v) for k, v in r["stage_mean_ms"].items()))
    print("WAL: %(groups)s groups, %(records_per_group)s records/group, "
          "%(mb_per_group)s MB/group, persist %(persist_mean_ms)s ms" % r["wal"])
    f = r["flush"]
    print("flush: %s segments, %s docs/segment, pass %s ms; publish ms %s" % (
        f["segments"], f["docs_per_segment"], f["pass_mean_ms"], f["publish_mean_ms"]))
    h = r["hot_namespace"]
    print("hot namespace: %s segments, %s per 1M rows; segments_max over time: %s" % (
        h["segments"], h["segments_per_million_rows"], r["segments_max_over_time"][-6:]))
    print("ingest memory peak: %s GiB" % _fmt(r["ingest_gib_peak"]))
    if r["verdicts"]:
        print("verdicts: %s" % r["verdicts"])
    if r["last_error"]:
        print("last error: %s" % r["last_error"])


# ─── self-test ──────────────────────────────────────────────────────────────


def self_test() -> int:
    assert percentile([1, 2, 3, 4], 0.5) == 2 and percentile([], 0.5) == 0
    assert percentile([5.0], 0.99) == 5.0
    text = """# HELP x
kosha_wal_groups_total{outcome="ok"} 10
kosha_wal_groups_total{outcome="failed"} 1
kosha_write_stage_seconds_sum{stage="total"} 3.5
kosha_write_stage_seconds_count{stage="total"} 7
kosha_namespace_segments{namespace="t/a b"} 4
kosha_segments 12
"""
    m = parse_metrics(text)
    assert metric(m, "kosha_wal_groups_total", outcome="ok") == 10
    assert metric(m, "kosha_segments") == 12
    assert metric(m, "kosha_namespace_segments", namespace="t/a b") == 4
    before = parse_metrics('kosha_write_stage_seconds_sum{stage="total"} 0.5\n'
                           'kosha_write_stage_seconds_count{stage="total"} 2\n')
    assert abs(mean_ms(m, before, "kosha_write_stage_seconds", stage="total") - 600.0) < 1e-9
    assert mean_ms(m, m, "kosha_write_stage_seconds", stage="total") is None
    assert abs(parse_mem("1.5GiB / 8GiB") - 1.5) < 1e-9
    assert abs(parse_mem("512MiB / 8GiB") - 0.5) < 1e-9
    assert parse_mem("--") is None
    assert rows_per_window([(10.0, 500), (10.5, 500), (12.1, 500)], 10.0, 1.0) == [1000.0, 0.0, 500.0]
    body = json.loads(Corpus(8, pool=4).body(["a", "b"]))
    docs = body["documents"]
    assert [d["id"] for d in docs] == ["a", "b"]
    emb = next(f for f in docs[0]["fields"] if f["name"] == "emb")
    assert len(json.loads(emb["value"])) == 8
    assert all(f["name"] != "emb" for f in json.loads(Corpus(0).body(["x"]))["documents"][0]["fields"])
    # --row-bytes sizing (~11 KB prod chunk target)
    sized = Corpus(256, pool=4, row_bytes=11000).body(["doc-0", "doc-1", "doc-2", "doc-3"])
    per_row = len(sized) / 4.0
    assert 9000 <= per_row <= 13000, f"expected ~11KB/row, got {per_row:.0f}"
    # Routing hash: deterministic, balanced, and jump-consistent on growth (4 -> 8 only moves to >= 4).
    counts = [0] * 8
    for i in range(4000):
        doc_id = f"doc-{i:06d}"
        s4 = shard_for_document(doc_id, 4)
        s8 = shard_for_document(doc_id, 8)
        assert 0 <= s4 < 4 and 0 <= s8 < 8
        assert s8 == s4 or s8 >= 4, (doc_id, s4, s8)
        counts[s8] += 1
    assert min(counts) > 400 and max(counts) < 600, counts
    assert shard_for_document("anything", 1) == 0
    # BM25 parity & kNN recall & sharding gate math
    base_bm25 = [(f"d{i}", 10.0 - i * 0.5) for i in range(10)]
    same_bm25 = [(f"d{i}", 10.0 - i * 0.5 + 1e-6) for i in range(10)]
    diff_bm25 = [(f"d{i}", 10.0 - i * 0.5) for i in reversed(range(10))]
    assert bm25_topk_parity(base_bm25, same_bm25)["passed"] is True
    assert bm25_topk_parity(base_bm25, diff_bm25)["passed"] is False
    assert abs(knn_recall_at_k([f"d{i}" for i in range(10)], [f"d{i}" for i in range(10)]) - 1.0) < 1e-9
    assert abs(knn_recall_at_k([f"d{i}" for i in range(10)], [f"d{i}" for i in range(9)] + ["x"]) - 0.9) < 1e-9
    gate_ok = evaluate_sharding_gate(
        baseline_rows_per_s=2400.0,
        sharded_rows_per_s=7200.0,
        bm25_checks=[bm25_topk_parity(base_bm25, same_bm25)],
        knn_recalls=[1.0, 0.998],
        baseline_query_p90_ms=20.0,
        sharded_query_p90_ms=24.0,
    )
    assert gate_ok["passed"] is True, gate_ok
    gate_bad = evaluate_sharding_gate(
        baseline_rows_per_s=2400.0,
        sharded_rows_per_s=4800.0,
        bm25_checks=[bm25_topk_parity(base_bm25, same_bm25)],
        knn_recalls=[0.95],
        baseline_query_p90_ms=20.0,
        sharded_query_p90_ms=30.0,
    )
    assert gate_bad["passed"] is False
    assert gate_bad["verdicts"] == {
        "throughput_ratio": False,
        "bm25_parity": True,
        "knn_recall": False,
        "query_p90_ratio": False,
    }, gate_bad
    args = argparse.Namespace(min_rows_per_s=100, max_p50_ms=50, max_segments_per_million=0)
    v = verdicts({"rows_per_s": 120, "write_ms": {"p50": 80}, "errors": 0,
                  "hot_namespace": {"segments_per_million_rows": 9}}, args)
    assert v == {"min_rows_per_s": True, "max_p50_ms": False}, v
    print("self-test ok")
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--write-url", default="http://localhost:8080", help="ingest pod URL (or comma-separated list)")
    ap.add_argument("--key", default="sk-kosha-dev", help="API key (dev stack default)")
    ap.add_argument("--shards", type=int, default=1, help="shards for the hot namespace (1..=256)")
    ap.add_argument("--row-bytes", type=int, default=0, help="target serialized bytes per document (e.g. 11000)")
    ap.add_argument("--hot-workers", type=int, default=16)
    ap.add_argument("--spread-workers", type=int, default=12)
    ap.add_argument("--namespaces", type=int, default=12, help="namespaces of the spread writers")
    ap.add_argument("--batch", type=int, default=500, help="documents per request")
    ap.add_argument("--dim", type=int, default=256, help="vector dimension (0 = no vectors)")
    ap.add_argument("--duration", type=float, default=300, help="seconds")
    ap.add_argument("--sample-every", type=float, default=5)
    ap.add_argument("--window", type=float, default=30, help="rows/s window, seconds")
    ap.add_argument("--toxiproxy", default="", help="toxiproxy API, e.g. http://localhost:8474")
    ap.add_argument("--s3-latency-ms", type=int, default=40)
    ap.add_argument("--s3-jitter-ms", type=int, default=10)
    ap.add_argument("--pg-latency-ms", type=int, default=1)
    ap.add_argument("--rss-container", default="", help="docker container name substring")
    ap.add_argument("--out", default="", help="write the JSON report here")
    ap.add_argument("--min-rows-per-s", type=float, default=0)
    ap.add_argument("--max-p50-ms", type=float, default=0)
    ap.add_argument("--max-segments-per-million", type=float, default=0)
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args(argv)
    if args.self_test:
        return self_test()

    if args.toxiproxy:
        set_latency(args.toxiproxy, "minio", args.s3_latency_ms, args.s3_jitter_ms)
        set_latency(args.toxiproxy, "postgres", args.pg_latency_ms, 0)
    try:
        report = Run(args).go()
    finally:
        if args.toxiproxy:
            clear_latency(args.toxiproxy)
    print_report(report)
    if args.out:
        with open(args.out, "w") as f:
            json.dump(report, f, indent=1)
    return 0 if all(report["verdicts"].values()) else 1


if __name__ == "__main__":
    sys.exit(main())
