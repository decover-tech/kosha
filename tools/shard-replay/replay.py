"""Distributed exact lexical replay over trusted, read-only Kosha snapshots."""

import sys, shlex, re, struct
from snapshot import catalog, require, verify
import argparse, hashlib, itertools, json, math, os, select
import subprocess, time
from pathlib import Path
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack


def rendezvous(n, workers):
    # Sort shard-worker edges, then fill equal slots. Topology stays fixed during a run.
    edges = sorted(
        (hashlib.sha256(f"lab/{s}/{w}".encode()).digest(), s, w)
        for s in range(n)
        for w in range(workers)
    )
    owner = {}
    for _, s, w in reversed(edges):
        if s not in owner and list(owner.values()).count(w) < math.ceil(n / workers):
            owner[s] = w
    return owner


class Worker:
    def __init__(self, cmd, snap, *, env=None, stderr=None):
        self.proc = subprocess.Popen(
            cmd,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr,
            bufsize=0,
        )
        try:
            require(
                self.read(time.monotonic() + 3600).get("ready") == snap,
                "wrong worker snapshot",
            )
        except BaseException:
            self.close()
            raise
        os.set_blocking(self.proc.stdin.fileno(), False)
        self.bytes = 0

    def read(self, deadline):
        line = bytearray()
        while True:
            left = deadline - time.monotonic()
            if left <= 0 or not select.select([self.proc.stdout], [], [], left)[0]:
                self.close()
                raise TimeoutError("worker deadline exceeded")
            data = os.read(self.proc.stdout.fileno(), 65536)
            if not data:
                raise BrokenPipeError("worker exited")
            line.extend(data)
            require(len(line) <= 8 * 1024 * 1024, "oversize reply")
            while b"\n" in line:
                pos = line.index(10)
                raw = bytes(line[:pos])
                del line[: pos + 1]
                if raw.startswith(b"@reply "):
                    return json.loads(raw[7:])

    def call(self, request, deadline):
        if self.proc.poll() is not None:
            raise BrokenPipeError()
        buf = memoryview((json.dumps(request) + "\n").encode())
        while buf:
            left = deadline - time.monotonic()
            if left <= 0 or not select.select([], [self.proc.stdin], [], left)[1]:
                self.close()
                raise TimeoutError()
            buf = buf[os.write(self.proc.stdin.fileno(), buf[:4096]) :]
        reply = self.read(deadline)
        if (
            reply.get("op") != request["op"]
            or reply.get("snapshot") != request["snapshot"]
            or reply.get("id") != request["id"]
        ):
            raise ValueError("stale or invalid reply")
        if [r["part"] for r in reply["parts"]] != request["parts"]:
            raise ValueError("missing or duplicate shard")
        self.bytes = reply["bytes"]
        return reply["parts"]

    def close(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait()
        self.proc.stdout.close()
        self.proc.stdin.close()


def reduce_stats(rows):
    result = dict(num_docs=0, total_field_length=0, doc_frequencies={}, fields={})
    for part in rows:
        stats = part["stats"]
        for k in ("num_docs", "total_field_length"):
            result[k] += stats[k]
        for term, v in stats["doc_frequencies"].items():
            d = result["doc_frequencies"]
            d[term] = d.get(term, 0) + v
        for field, vals in stats["fields"].items():
            d = result["fields"].setdefault(field, {})
            for k, v in vals.items():
                d[k] = d.get(k, 0) + v
    return result


def reduce_hits(rows, k):
    for r in rows:
        require(
            type(r["total"]) == int
            and r["total"] >= 0
            and len(r["hits"]) == min(k, r["total"]),
            "incomplete worker hits",
        )
        for doc, bits in r["hits"]:
            require(
                isinstance(doc, str)
                and type(bits) == int
                and 0 <= bits < 0x7FF0000000000000,
                "invalid score or ID",
            )
    # Positive BM25 f64 bit patterns preserve numerical order.
    hits = sorted((h for r in rows for h in r["hits"]), key=lambda x: (-x[1], x[0]))
    if len(set(h[0] for h in hits)) != len(hits):
        raise ValueError("duplicate ID")
    return sum(x["total"] for x in rows), hits[:k]


class Cluster:
    def __init__(self, stack, opts, reference=False):
        self.mode = "single" if reference else "stable"
        self.snap, hashes = catalog(opts.root)
        self.n = len(hashes)
        hosts = ["local"] if reference else opts.hosts
        count = len(hosts)
        require(1 <= count <= self.n, "invalid worker count")
        self.pool = stack.enter_context(ThreadPoolExecutor(max_workers=count))
        self.nodes = {}
        self.owner = rendezvous(self.n, count)
        self.timeout = opts.timeout
        self.backup = {s: (w + 1) % count for s, w in self.owner.items()}
        for i, host in enumerate(hosts):
            assigned = ",".join(
                str(s) for s in range(self.n) if i in (self.owner[s], self.backup[s])
            )
            cmd = [
                "python3",
                str(Path(__file__).resolve()),
                "child",
                str(opts.worker.resolve()),
                str(opts.root.resolve()),
                self.snap,
                assigned,
                "reference" if reference else "serve",
                str(opts.threads * (len(opts.hosts) if reference else 1)),
                str(opts.entries * (len(opts.hosts) if reference else 1)),
            ]
            if host != "local":
                require(
                    re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", host), "use SSH aliases"
                )
                cmd = [
                    "ssh",
                    "-T",
                    "-oBatchMode=yes",
                    "-oStrictHostKeyChecking=yes",
                    "-oConnectTimeout=10",
                    host,
                    shlex.join(cmd),
                ]
            node = Worker(cmd, self.snap)
            stack.callback(node.close)
            self.nodes[i] = node
        self.cache = {}
        self.sequence = itertools.count()
        self.dead = set()
        self.moves = 0

    def dispatch(self, req, op, deadline):
        todo = list(range(self.n)) if self.mode != "single" else [0]
        rows = []
        for attempt in range(2):
            groups = defaultdict(list)
            for s in todo:
                w = self.owner[s]
                if w in self.dead:
                    w = self.backup[s]
                    if w in self.dead:
                        raise RuntimeError("shard unavailable")
                    self.moves += 1
                groups[w].append(s)
            futures = {
                w: self.pool.submit(
                    self.nodes[w].call, dict(req, parts=ss, op=op), deadline
                )
                for w, ss in groups.items()
            }
            todo = []
            for w, f in futures.items():
                try:
                    rows.extend(f.result())
                except (BrokenPipeError, ConnectionError, TimeoutError):
                    self.dead.add(w)
                    todo.extend(groups[w])
            if not todo:
                break
        if todo or time.monotonic() > deadline:
            raise RuntimeError("incomplete search")
        return rows

    def query(self, text, k=10, filter=None):
        require(
            isinstance(text, str)
            and 0 < len(text.strip()) <= 4096
            and type(k) == int
            and 1 <= k <= 1000,
            "invalid text or k",
        )
        require(
            filter is None
            or (
                isinstance(filter, dict)
                and set(filter) == {"term"}
                and isinstance(filter["term"], dict)
                and len(filter["term"]) == 1
                and all(isinstance(v, str) for v in filter["term"].values())
                and len(json.dumps(filter)) <= 4096
            ),
            "only one exact keyword filter supported",
        )
        req = {
            "text": text,
            "filter": filter,
            "k": k,
            "id": next(self.sequence),
            "snapshot": self.snap,
        }
        deadline = time.monotonic() + self.timeout
        if self.mode == "single":
            op = "reference"
        else:
            op = "score"
            key = (self.snap, text, json.dumps(filter, sort_keys=True))
            if key not in self.cache:
                if len(self.cache) >= 256:
                    self.cache.pop(next(iter(self.cache)))
                self.cache[key] = reduce_stats(self.dispatch(req, "stats", deadline))
            req["global"] = self.cache[key]
        rows = self.dispatch(req, op, deadline)
        return (
            reduce_hits(rows, k),
            sum(x["cold"] for x in rows),
            sum(x["cached"] for x in rows),
        )


def child(worker, root, snap, assigned, mode, threads, entries):
    root = Path(root)
    verify(root, snap, [int(x) for x in assigned.split(",")])
    os.environ.update(RAYON_NUM_THREADS=threads, LAB_ENTRIES=entries)
    os.execv(
        worker,
        [
            worker,
            str(root),
            snap,
            str(len(catalog(root)[1])),
            "100",
            mode,
            "1",
            "1",
            assigned,
        ],
    )


def main():
    if sys.argv[1:2] == ["child"]:
        child(*sys.argv[2:])
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("worker", type=Path)
    p.add_argument("root", type=Path)
    p.add_argument("--hosts", nargs="+", default=["local"] * 4)
    p.add_argument("--threads", type=int, default=1)
    p.add_argument("--entries", type=int, default=256)
    p.add_argument("--timeout", type=float, default=30)
    p.add_argument(
        "--check", action="store_true", help="also run local merged reference"
    )
    p.add_argument(
        "--reference", action="store_true", help="run local merged reference only"
    )
    opts = p.parse_args()
    require(
        0 < opts.timeout <= 3600 and 0 < opts.threads <= 128 and opts.entries > 0,
        "invalid limits",
    )
    with ExitStack() as stack:
        cluster = Cluster(stack, opts, opts.reference)
        ref = Cluster(stack, opts, True) if opts.check else None
        if ref:
            require(ref.snap == cluster.snap, "snapshot changed")
        for line in sys.stdin:
            request = json.loads(line)
            require(
                isinstance(request, dict) and set(request) <= {"text", "k", "filter"},
                "unsupported query",
            )
            start = time.perf_counter()
            result, cold, cached = cluster.query(**request)
            ms = (time.perf_counter() - start) * 1000
            if ref:
                require(result == ref.query(**request)[0], "reference mismatch")
            total, hits = result
            print(
                json.dumps(
                    dict(
                        snapshot=cluster.snap,
                        total=total,
                        hits=[
                            dict(
                                id=h, score=struct.unpack(">d", v.to_bytes(8, "big"))[0]
                            )
                            for h, v in hits
                        ],
                        cold=cold,
                        cached=cached,
                        ms=ms,
                        reassignments=cluster.moves,
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    main()
