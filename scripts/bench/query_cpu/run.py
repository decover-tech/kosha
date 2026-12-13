#!/usr/bin/env python3
"""Reproducible local HTTP CPU/query comparison. Requires Python psutil.

Cases JSON: [{"label":"before", "binary":"/absolute/kosha-server", "env":{}}].
The first case prepares a deterministic corpus when --prepare is supplied.
All cases subsequently open the same immutable, flushed corpus. Never point
--data-dir at application data: this harness disables compaction and auth.
"""
import argparse
import concurrent.futures
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import random
import socket
import subprocess
import threading
import time

import psutil


def percentile(values, p):
    values = sorted(values)
    return values[min(len(values) - 1, math.ceil(p * len(values)) - 1)] if values else None


class Client:
    def __init__(self, port):
        self.conn = http.client.HTTPConnection("127.0.0.1", port, timeout=60)

    def request(self, path, body=None):
        payload = None if body is None else json.dumps(body, separators=(",", ":"))
        self.conn.request("GET" if body is None else "POST", path, payload,
                          {"Content-Type": "application/json"})
        response = self.conn.getresponse()
        raw = response.read()
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}: {raw[:300]!r}")
        return json.loads(raw) if raw[:1] in (b"{", b"[") else raw.decode()

    def close(self):
        self.conn.close()


def vector(seed, dims):
    rng = random.Random(seed)
    return [round(rng.uniform(-1, 1), 5) for _ in range(dims)]


def queries(dims):
    shared = {"query_text": "", "max_results": 10, "no_cache": True, "consistency": "eventual"}
    result = {}
    for kind in ("bm25", "filtered", "vector", "hybrid"):
        items = []
        for i in range(8):
            q = dict(shared)
            if kind != "vector":
                q["query_text"] = "contract" if i % 2 == 0 else f"contract warranty topic{i}"
                q["operator"] = "or"
            if kind == "filtered":
                q["filter"] = {"term": {"group": f"g{i % 4}"}}
            if kind in ("vector", "hybrid"):
                q["knn"] = {"field": "embedding", "vector": vector(i + 77, dims),
                            "k": 10, "num_candidates": 100}
            items.append(q)
        result[kind] = items
    return result


def signature(response):
    if len(response["results"]) != 10:
        raise AssertionError("fixture query must return exactly ten hits")
    return {"hits": [(r["doc_id"], round(r["score"], 8)) for r in response["results"]],
            "total_hits": response.get("total_hits")}


def prepare(client, args):
    for ns, segments in (("large", args.segments), ("small", 2)):
        for segment in range(segments):
            docs = []
            for j in range(args.docs_per_segment):
                i = segment * args.docs_per_segment + j
                text = ("contract warranty " * (i % 3 + 1) +
                        f"topic{i % 8} clause{i % 31} " +
                        "agreement obligation remedy " * (i % 7 + 1))
                docs.append({"id": f"{i:08}", "fields": [
                    {"name": "body", "field_type": "Text", "value": text},
                    {"name": "group", "field_type": "Keyword", "value": f"g{i % 4}"},
                    {"name": "embedding", "field_type": "Vector", "value": json.dumps(vector(i, args.dims))},
                ]})
            client.request(f"/v1/namespaces/{ns}/documents", {"documents": docs})
            client.request(f"/v1/namespaces/{ns}/flush", {})
        print(f"prepared {ns}: {segments} segments", flush=True)


def measure(port, proc, workload, concurrency, seconds, expected):
    barrier = threading.Barrier(concurrency + 1)
    deadline = [0.0]
    peak_threads = [proc.num_threads()]
    stop = threading.Event()

    def monitor():
        while not stop.wait(0.05):
            peak_threads[0] = max(peak_threads[0], proc.num_threads())

    def worker(worker_id):
        client = Client(port)
        samples, errors = [], []
        count = 0
        barrier.wait()
        while time.perf_counter() < deadline[0]:
            index = (count + worker_id) % len(workload)
            ns, query = workload[index]
            start = time.perf_counter()
            try:
                answer = client.request(f"/v1/namespaces/{ns}/search", query)
                elapsed = (time.perf_counter() - start) * 1000
                if signature(answer) != expected[index]:
                    raise AssertionError(f"result mismatch for {ns} query {index}")
                samples.append(elapsed)
            except Exception as exc:
                errors.append(str(exc))
            count += 1
        client.close()
        return samples, errors

    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker, i) for i in range(concurrency)]
        timer = threading.Thread(target=monitor, daemon=True)
        timer.start()
        cpu_start = proc.cpu_times()
        client_cpu_start = time.process_time()
        start = time.perf_counter()
        deadline[0] = start + seconds
        barrier.wait()
        results = [f.result() for f in futures]
        elapsed = time.perf_counter() - start
        cpu_end = proc.cpu_times()
        client_cpu = time.process_time() - client_cpu_start
        stop.set()
        timer.join()
    samples = [s for latencies, _ in results for s in latencies]
    errors = [e for _, errors in results for e in errors]
    cpu = cpu_end.user + cpu_end.system - cpu_start.user - cpu_start.system
    return {"concurrency": concurrency, "seconds": elapsed, "completed": len(samples),
            "errors": len(errors), "error_examples": errors[:3],
            "qps": len(samples) / elapsed,
            "cpu_ms_per_query": cpu * 1000 / len(samples) if samples else None,
            "cpu_seconds": cpu, "client_cpu_seconds": client_cpu,
            "p50_ms": percentile(samples, .5), "p95_ms": percentile(samples, .95),
            "p99_ms": percentile(samples, .99), "peak_server_threads": peak_threads[0]}


def run_case(case, args, reference, first):
    # Drop application configuration rather than accidentally connecting to production.
    env = {k: v for k, v in os.environ.items() if not k.startswith("KOSHA_") and
           k not in ("DATABASE_URL", "RAYON_NUM_THREADS")}
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env.update({"KOSHA_DATA_DIR": str(args.data_dir.resolve()), "KOSHA_ROLE": "standalone",
                "KOSHA_AUTH": "disabled", "KOSHA_HTTP_PORT": str(port),
                "KOSHA_COMPACTION_INTERVAL_MS": "0", "KOSHA_FLUSH_MAX_AGE_MS": "0",
                "KOSHA_FLUSH_THRESHOLD": "1000000", "KOSHA_FLUSH_BYTES": "0",
                "KOSHA_RESULT_CACHE_MAX_BYTES": "0", "KOSHA_DEFAULT_TENANT_QPS": "0",
                "KOSHA_DEFAULT_TENANT_CONCURRENT_QUERIES": "0",
                "KOSHA_RECALL_SAMPLE_RATE": "0", "KOSHA_CONSOLE": "off",
                "KOSHA_HTTP_SHUTDOWN_GRACE_SECS": "1"})
    env.update({k: str(v) for k, v in case.get("env", {}).items()})
    log_path = args.output.parent / (case["label"] + ".log")
    with log_path.open("w") as log:
        server = subprocess.Popen([case["binary"]], env=env, stdout=log, stderr=log)
        try:
            for _ in range(600):
                if server.poll() is not None:
                    raise RuntimeError(f"server exited: {log_path}")
                client = Client(port)
                try:
                    client.request("/healthz")
                    break
                except (OSError, RuntimeError):
                    client.close()
                    time.sleep(.1)
            else:
                raise TimeoutError(f"server startup: {log_path}")
            if first and args.prepare:
                prepare(client, args)
            workloads = queries(args.dims)
            output = []
            ready = {}
            for kind in args.workloads.split(","):
                workload = [(ns, q) for ns in ("large", "small") for q in workloads[kind]]
                expected = []
                # Warm every query/namespace, then pin the answer oracle across cases.
                for ns, q in workload:
                    answer = None
                    for _ in range(3):
                        answer = client.request(f"/v1/namespaces/{ns}/search", q)
                    expected.append(signature(answer))
                if kind in reference and reference[kind] != expected:
                    raise AssertionError(f"{case['label']}: baseline answer mismatch for {kind}")
                reference[kind] = expected
                ready[kind] = (workload, expected)
            for kind, (workload, expected) in ready.items():
                for concurrency in args.concurrency:
                    row = measure(port, psutil.Process(server.pid), workload, concurrency,
                                  args.seconds, expected)
                    row.update({"case": case["label"], "workload": kind})
                    output.append(row)
                    print(json.dumps(row), flush=True)
            client.close()
            return output
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--prepare", action="store_true")
    parser.add_argument("--segments", type=int, default=24)
    parser.add_argument("--docs-per-segment", type=int, default=1000)
    parser.add_argument("--dims", type=int, default=32)
    parser.add_argument("--seconds", type=float, default=5)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 4, 16, 32])
    parser.add_argument("--workloads", default="bm25,filtered,vector,hybrid")
    args = parser.parse_args()
    if args.seconds <= 0 or args.repeats < 1 or any(n < 1 for n in args.concurrency):
        parser.error("duration, repeats, and client concurrency must be positive")
    if min(args.segments, args.docs_per_segment, args.dims) < 1:
        parser.error("corpus dimensions and counts must be positive")
    if not set(args.workloads.split(",")) <= set(queries(args.dims)):
        parser.error("unknown workload")
    if args.prepare and args.data_dir.exists() and any(args.data_dir.iterdir()):
        parser.error("--prepare requires a new/empty data directory")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    cases = json.loads(args.cases.read_text())
    if not cases or len({c["label"] for c in cases}) != len(cases):
        parser.error("cases must have distinct labels and include a baseline")
    report = {"machine": platform.platform(), "logical_cpus": os.cpu_count(),
              "cases": cases, "seconds_per_cell": args.seconds,
              "method": "closed-loop HTTP, mixed large/small namespaces, warm cache, result cache disabled",
              "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "corpus": {"large_segments": args.segments, "small_segments": 2,
                         "docs_per_segment": args.docs_per_segment, "dims": args.dims},
              "binary_sha256": {c["label"]: hashlib.sha256(Path(c["binary"]).read_bytes()).hexdigest()
                                for c in cases}, "results": []}
    reference = {}
    for repeat in range(args.repeats):
        # Alternate order to expose drift rather than always favoring the last binary.
        ordered = cases if repeat % 2 == 0 else list(reversed(cases))
        for i, case in enumerate(ordered):
            rows = run_case(case, args, reference, repeat == 0 and i == 0)
            for row in rows:
                row["repeat"] = repeat
            report["results"].extend(rows)
            report["reference"] = reference
            args.output.write_text(json.dumps(report, indent=2) + "\n")
    if any(row["errors"] for row in report["results"]):
        raise SystemExit("FAILED: errors or mismatched results; see report")


if __name__ == "__main__":
    main()
