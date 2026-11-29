#!/usr/bin/env python3
"""Self-hosted durability check (#598), run by selfhost_restart.sh.

  selfhost_restart.py write    write documents, a deletion, a schema and a branch
  selfhost_restart.py verify   after a restart, check that all of it is still there

Reads KOSHA_HOST and KOSHA_API_KEY (deploy/selfhost/kosha.env), as every SDK does.
"""
import sys

from kosha_client import F, Kosha

NS = "restart-check"
DOCS = [
    {"id": "1", "title": "breach of contract", "status": "open", "year": 2024},
    {"id": "2", "title": "merger antitrust review", "status": "closed", "year": 2023},
    {"id": "3", "title": "breach of warranty", "status": "open", "year": 2022},
]


def write(kosha: Kosha) -> None:
    ns = kosha.namespace(NS, types={"status": "keyword"})
    ns.create(schema={"fields": {"status": {"type": "keyword", "stored": True, "indexed": True}}})
    ns.upsert(DOCS)
    ns.update([{"id": "1", "year": 2025}])
    ns.delete(["2"])
    ns.flush()
    branch = ns.create_branch(f"{NS}-branch")
    branch.upsert([{"id": "4", "title": "branch only", "status": "open"}])
    branch.flush()
    print("wrote", ns.count()["count"], "documents and a branch")


def verify(kosha: Kosha) -> None:
    ns = kosha.namespace(NS, types={"status": "keyword"})
    failures = []

    def check(what, ok):
        print(("ok   " if ok else "FAIL ") + what)
        if not ok:
            failures.append(what)

    check("documents survive", ns.count()["count"] == 2)
    check("the deletion survives", ns.get("2") is None)
    doc = ns.get("1")
    check("the update survives", doc is not None and doc["year"] == 2025 and doc["title"] == "breach of contract")
    hits = ns.search("breach", filter=F.eq("status", "open"))["hits"]
    check("search and keyword filter work", sorted(h["id"] for h in hits) == ["1", "3"])
    check("the schema survives", "status" in (ns.get_schema().get("schema", {}).get("fields") or {}))
    branch = kosha.namespace(f"{NS}-branch")
    check("the branch survives", branch.get("4") is not None and branch.count()["count"] == 3)
    if failures:
        sys.exit(f"{len(failures)} check(s) failed")


if __name__ == "__main__":
    with Kosha() as k:
        {"write": write, "verify": verify}[sys.argv[1]](k)
