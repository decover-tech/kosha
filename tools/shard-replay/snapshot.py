"""Build, seal, verify and compact single-namespace offline snapshots."""

import argparse, hashlib, json, os, re, shutil, subprocess, tempfile
from pathlib import Path


def require(test, message):
    if not test:
        raise ValueError(message)


def part(root, i):
    return root / "lab" / f"_shard-{i:04d}"


def manifest(path):
    m = json.loads((path / "manifest.json").read_bytes())
    require(
        m["segments"]
        and not any(
            m.get(k)
            for k in (
                "deletion_snapshot",
                "deletion_vectors",
                "branch",
                "shards",
                "reindex_pending",
                "segment_footers",
            )
        ),
        "requires independent nonempty shards and materialized inline deletes",
    )
    ids = [e["segment_id"] for e in m["segments"]]
    require(
        len(set(ids)) == len(ids)
        and all(re.fullmatch(r"[a-zA-Z0-9_-]+", s) for s in ids),
        "unsafe or duplicate segment",
    )
    require(set(m.get("tombstones", {})) <= set(ids), "invalid deletes")
    return m


def checksum(path):
    m = manifest(path)
    h = hashlib.sha256()

    def add(f):
        require(f.is_file() and not f.is_symlink(), "regular files only")
        h.update(json.dumps([str(f.relative_to(path)), f.stat().st_size]).encode())
        with f.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                h.update(chunk)

    add(path / "manifest.json")
    for entry in m["segments"]:
        d = path / entry["segment_id"]
        require(not d.is_symlink() and (d / "footer.json").is_file(), "missing segment")
        for f in sorted(d.iterdir()):
            add(f)
    return h.hexdigest()


def catalog(root):
    raw = (root / "snapshot.json").read_bytes()
    hashes = json.loads(raw)
    require(2 <= len(hashes) <= 256, "bad shard count")
    return hashlib.sha256(raw).hexdigest(), hashes


def verify(root, snap, indices):
    actual, hashes = catalog(root)
    require(actual == snap, "stale snapshot")
    for i in indices:
        require(checksum(part(root, i)) == hashes[i], f"corrupt shard {i}")


def export(src, dst, n):
    # A single frozen manifest can also be split by whole segments for reads.
    m = manifest(src)
    require(len(m["segments"]) >= n, "more partitions than segments")
    groups = [[] for _ in range(n)]
    loads = [0] * n
    for e in sorted(m["segments"], key=lambda e: -e["doc_count"]):
        i = min(range(n), key=lambda j: (loads[j], len(groups[j]), j))
        groups[i].append(e)
        loads[i] += e["doc_count"]
    for i, entries in enumerate(groups):
        p = part(dst, i)
        p.mkdir(parents=True)
        sub = dict(m, segments=entries)
        for key in ("tombstones", "footer_crc32"):
            sub[key] = {
                e["segment_id"]: m[key][e["segment_id"]]
                for e in entries
                if e["segment_id"] in m.get(key, {})
            }
        for e in entries:
            s = e["segment_id"]
            shutil.copytree(src / s, p / s)
        (p / "manifest.json").write_text(json.dumps(sub))


def create(a):
    require(not a.dest.exists() and not a.dest.is_symlink(), "new destination required")
    n = a.shards
    if a.action == "compact":
        snap, hashes = catalog(a.source)
        n = len(hashes)
        verify(a.source, snap, range(n))
    require(
        2 <= n <= 256
        and 1 <= a.blocks <= 10000
        and 100 <= a.docs <= 10**7
        and 0 < a.cap <= 5 * 1024**3,
        "invalid limits",
    )
    if a.source:
        require(
            not a.dest.resolve().is_relative_to(a.source.resolve()),
            "destination inside source",
        )
    with tempfile.TemporaryDirectory(dir=a.dest.parent) as td:
        tmp = Path(td) / "data"
        if a.action == "import":
            found = {x.name for x in a.source.glob("_shard-*")}
            require(
                found == {f"_shard-{i:04d}" for i in range(n)},
                "missing or unexpected shard directories",
            )
            for i in range(n):
                path = a.source / f"_shard-{i:04d}"
                checksum(path)
                out = part(tmp, i)
                out.mkdir(parents=True)
                shutil.copy2(path / "manifest.json", out / "manifest.json")
                for e in manifest(path)["segments"]:
                    s = e["segment_id"]
                    shutil.copytree(path / s, out / s)
        elif a.action == "export":
            checksum(a.source)
            export(a.source, tmp, n)
        else:
            if a.action == "compact":
                shutil.copytree(a.source, tmp)
                (tmp / "snapshot.json").unlink()
            subprocess.run(
                [
                    str(a.worker.resolve()),
                    str(tmp),
                    "offline",
                    str(n),
                    str(a.docs),
                    a.action,
                    str(a.blocks),
                    str(a.cap),
                    ",".join(map(str, range(n))),
                ],
                check=True,
            )
        hashes = []
        for i in range(n):
            p = part(tmp, i)
            m = manifest(p)
            # Discard retired inputs only from the temporary copy.
            if a.action == "compact":
                live = {e["segment_id"] for e in m["segments"]}
                for child in p.iterdir():
                    if child.is_dir() and child.name not in live:
                        shutil.rmtree(child)
            hashes.append(checksum(p))
        (tmp / "snapshot.json").write_text(json.dumps(hashes))
        tmp.rename(a.dest)
    print(catalog(a.dest)[0])


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["build", "compact", "export", "import"])
    p.add_argument("worker", type=Path)
    p.add_argument("dest", type=Path)
    p.add_argument("--source", type=Path)
    p.add_argument("--shards", type=int, default=8)
    p.add_argument(
        "--blocks",
        type=int,
        default=4,
        help="segments per shard or maximum target after compaction",
    )
    p.add_argument("--docs", type=int, default=512)
    p.add_argument("--cap", type=int, default=5 * 1024**3)
    a = p.parse_args()
    if a.action != "build" and not a.source:
        p.error("--source required")
    create(a)
