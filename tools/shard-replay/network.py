"""Fixed ownership, private mTLS streams, exact lexical replay."""

import argparse
import ipaddress
import itertools
import json
import math
import os
import random
import socket
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

from replay import Cluster, Worker, rendezvous, require
from snapshot import catalog, verify

root = Path("view")
owner = rendezvous(8, 4)


def owned(i):
    return [s for s in range(8) if owner[s] == i]


def checked_snapshot(i):
    snap, hashes = catalog(root)
    require(len(hashes) == 8, "expected eight")
    verify(root, snap, owned(i) if i else range(8))
    return snap


def local(i, threads, snap):
    shards = owned(i) if i >= 0 else list(range(8))
    # Keep the total at 28 GiB in the 4 x 2 thread arm and scale to 112 GiB at 4 x 8.
    env = dict(
        os.environ,
        LAB_CACHE_MIB=str(threads * 3584),
        LAB_ENTRIES=str(threads * 128),
        RAYON_NUM_THREADS=str(threads),
    )
    return Worker(
        [
            "./shard_worker",
            str(root),
            snap,
            "8",
            "100",
            "reference" if i < 0 else "serve",
            "1",
            "1",
            ",".join(map(str, shards)),
        ],
        snap,
        env=env,
    )


def tls(i):
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if i else ssl.PROTOCOL_TLS_CLIENT)
    c.minimum_version = ssl.TLSVersion.TLSv1_3
    c.verify_mode = ssl.CERT_REQUIRED
    c.load_verify_locations("keys/ca.crt")
    c.load_cert_chain(f"keys/{i}.crt", f"keys/{i}.key")
    return c


def send(s, obj):
    s.sendall(json.dumps(obj, separators=(",", ":")).encode() + b"\n")


def read(f):
    line = f.readline(8 * 1024 * 1024)
    require(line.endswith(b"\n"), "truncated RPC")
    return json.loads(line)


def serve(i, addr):
    snap = checked_snapshot(i)
    ctx = tls(i)
    with socket.create_server((addr, 18433 + i)) as listener:
        listener.settimeout(1500)
        for threads in [2, 8]:
            raw, _ = listener.accept()
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            raw.settimeout(180)
            with ctx.wrap_socket(raw, server_side=True) as s, s.makefile("rb") as f:
                require(read(f) == [snap, threads, i], "snapshot or topology mismatch")
                w = local(i, threads, snap)
                try:
                    send(s, "ready")
                    while True:
                        req = read(f)
                        if req == "end":
                            break
                        require(
                            req["snapshot"] == snap
                            and req["parts"] == owned(i)
                            and req["op"] in ("stats", "score"),
                            "wrong ownership",
                        )
                        t = time.monotonic()
                        rows = w.call(req, t + 120)
                        send(s, [req["id"], req["op"], rows, time.monotonic() - t])
                finally:
                    w.close()


class Remote:
    def __init__(self, i, host, t, snap):
        ctx = tls(0)
        for attempt in range(61):
            try:
                raw = socket.create_connection((host, 18433 + i), timeout=4)
                break
            except OSError:
                if attempt == 60:
                    raise
                time.sleep(1)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw.settimeout(130)
        self.s = ctx.wrap_socket(raw, server_hostname=f"node{i}")
        self.f = self.s.makefile("rb")
        try:
            send(self.s, [snap, t, i])
            require(read(self.f) == "ready", "worker failed")
        except BaseException:
            self.f.close()
            self.s.close()
            raise
        self.overhead = []

    def call(self, req, deadline):
        started = time.monotonic()
        self.s.settimeout(max(0.001, deadline - started))
        send(self.s, req)
        seq, op, rows, elapsed = read(self.f)
        self.overhead.append((time.monotonic() - started - elapsed) * 1000)
        require(
            seq == req["id"]
            and op == req["op"]
            and [x["part"] for x in rows] == req["parts"],
            "invalid reply",
        )
        return rows

    def close(self):
        try:
            send(self.s, "end")
        except OSError:
            pass
        finally:
            self.f.close()
            self.s.close()


class Arm(Cluster):
    def __init__(self, stack, hosts, t, snap):
        self.snap = snap
        self.n = 8
        self.timeout = 120
        self.sequence = itertools.count()
        self.cache = {}
        self.dead = set()
        self.pool = stack.enter_context(ThreadPoolExecutor(max_workers=4))
        self.mode = "stable" if hosts else "single"
        self.owner = owner if hosts else {s: 0 for s in range(8)}
        # No failover in this benchmark. Never time partial results.
        self.backup = self.owner
        self.moves = 0
        self.nodes = {0: local(0 if hosts else -1, t, snap)}
        stack.callback(self.nodes[0].close)
        for i, host in enumerate(hosts, 1):
            self.nodes[i] = Remote(i, host, t, snap)
            stack.callback(self.nodes[i].close)


def pct(x, p):
    return round(sorted(x)[math.ceil(len(x) * p) - 1], 3)


synthetic_terms = [
    "contract",
    "payment",
    "order",
    "appeal",
    "shared",
    "filing",
    "code7",
    "uncommon",
    "payment agreement",
    "absent",
]

terms = [
    "contract",
    "payment",
    "agreement",
    "invoice",
    "billing records",
    "meeting schedule",
    "project update",
    "records",
    "medical records",
    "payment agreement",
]


def compare(hosts, rounds, queries=terms):
    require(len(queries) == 10, "expected ten terms")
    require(
        len(hosts) == 3 and (len(set(hosts)) == 3 or hosts == ["127.0.0.1"] * 3),
        "need three peers",
    )
    require(1 <= rounds <= 1000, "rounds must be 1..1000")
    snap = checked_snapshot(0)
    expected = {}
    for threads in (2, 8):
        with ExitStack() as stack:
            arms = [Arm(stack, [], 8, snap), Arm(stack, hosts, threads, snap)]
            for phase, count in [
                ("warmup", 1),
                ("repeat", rounds),
                ("uncached_stats", max(2, rounds // 2)),
            ]:
                times = [[], []]
                opens = [0, 0]
                pairs = []
                rng = random.Random(123)
                for r in range(count):
                    order = list(range(10))
                    rng.shuffle(order)
                    for j in order:
                        for a in ((0, 1) if (j + r) % 2 else (1, 0)):
                            if phase == "uncached_stats":
                                arms[a].cache.clear()
                            start = time.monotonic()
                            result, n, _ = arms[a].query(queries[j], 10)
                            times[a].append(1000 * (time.monotonic() - start))
                            opens[a] += n
                            require(
                                expected.setdefault(j, result) == result,
                                "exact parity failed",
                            )
                        pairs.append(
                            [j, round(times[0][-1], 4), round(times[1][-1], 4)]
                        )
                require(
                    sum(v[0] > 0 for v in expected.values()) >= 5,
                    "insufficient matches",
                )
                if phase != "warmup":
                    print(
                        "verified pairs",
                        threads,
                        phase,
                        json.dumps(pairs, separators=(",", ":")),
                        flush=True,
                    )
                print(
                    "PASS",
                    threads,
                    phase,
                    count * 10,
                    "merged/fanout p50 p95 p99 ms",
                    [[pct(x, p) for p in (0.5, 0.95, 0.99)] for x in times],
                    "opens",
                    opens,
                    flush=True,
                )
            print(
                "remote transport p95 ms",
                [pct(w.overhead, 0.95) for i, w in arms[1].nodes.items() if i],
                flush=True,
            )


def private_ip(value):
    addr = ipaddress.IPv4Address(value)
    require(
        addr.is_private
        and not (addr.is_unspecified or addr.is_reserved or addr.is_link_local),
        "use a private IPv4 address",
    )
    return str(addr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "node",
        type=int,
        choices=range(4),
        help="0 coordinates, 1 through 3 serve a fixed pair each",
    )
    parser.add_argument(
        "addresses",
        nargs="+",
        type=private_ip,
        help="peer IPs in node order, or one local bind IP on a peer",
    )
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument(
        "--synthetic", action="store_true", help="use terms from snapshot.py build"
    )
    args = parser.parse_args()
    if args.node:
        require(len(args.addresses) == 1, "specify one bind address")
        serve(args.node, args.addresses[0])
    else:
        compare(
            args.addresses, args.rounds, synthetic_terms if args.synthetic else terms
        )
