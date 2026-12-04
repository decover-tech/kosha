#!/usr/bin/env python3
"""Replay an application request corpus against OpenSearch and Kosha (#723).

Loads the same documents into both engines, sends every corpus request to
each through stock ``opensearch-py`` (Kosha on its ``/opensearch`` routes)
and compares what an application would see:

* searches: totals and hit ids. Ties are tolerated: hits are compared as a
  set when the page holds every match or is ordered by an explicit sort, and
  a truncated score-ranked page passes at 90% overlap (Lucene's lossy length
  norms reorder near-ties).
* aggregations: buckets (key, doc_count) and metric values.
* scrolls: the ids of every page, in order.
* writes: the response counts, then every document's ``_source``.

Each request is reported ``pass``, ``divergent`` or ``rejected`` (Kosha
refused it). Anything that is not ``pass`` fails the run unless
``accepted.json`` lists the request id with the reason the application owner
accepted, or ``known.json`` lists it as a known gap still to fix (so the job
catches regressions while the gaps are open). Usage:

    python3 scripts/replay/replay.py --opensearch http://localhost:9200 \\
        --spawn target/debug/kosha-server [--corpus captured.jsonl] \\
        [--docs captured-docs.jsonl] [--out replay-report.json]
"""

import argparse
import importlib.util
import json
import math
import os
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

from opensearchpy import OpenSearch, TransportError, helpers

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import corpus as synthetic  # noqa: E402

INDEX = "replay"
IGNORED_AGG_KEYS = {"doc_count_error_upper_bound", "key_as_string", "meta"}


def _load_jsonl(path: str) -> List[Dict]:
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def _close(a: Any, b: Any) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-6)
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_close(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_close(x, y) for x, y in zip(a, b))
    return a == b


def _aggs(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _aggs(v) for k, v in value.items() if k not in IGNORED_AGG_KEYS}
    if isinstance(value, list):
        return [_aggs(v) for v in value]
    return value


class Divergent(Exception):
    pass


def _check(ok: bool, message: str) -> None:
    if not ok:
        raise Divergent(message)


def _ids(response: Dict) -> List[str]:
    return [h["_id"] for h in response["hits"]["hits"]]


def compare_search(body: Dict, params: Dict, os_r: Dict, k_r: Dict) -> str:
    # `track_total_hits: false` leaves the total out.
    os_total = (os_r["hits"].get("total") or {}).get("value")
    k_total = (k_r["hits"].get("total") or {}).get("value")
    _check(os_total == k_total, "total %s, Kosha %s" % (os_total, k_total))
    os_ids, k_ids = _ids(os_r), _ids(k_r)
    if (body or {}).get("sort") or params.get("sort"):
        _check(os_ids == k_ids, "hit order differs: %s vs %s" % (os_ids[:5], k_ids[:5]))
        sources = [(h["_id"], h.get("_source")) for h in os_r["hits"]["hits"]]
        k_sources = [(h["_id"], h.get("_source")) for h in k_r["hits"]["hits"]]
        _check(_close(sources, k_sources), "_source differs")
    elif not os_ids and not k_ids:
        pass
    elif len(os_ids) == os_total:
        _check(set(os_ids) == set(k_ids), "hit sets differ by %d" % len(set(os_ids) ^ set(k_ids)))
    else:
        _check(len(os_ids) == len(k_ids), "%d hits on the page, Kosha %d" % (len(os_ids), len(k_ids)))
        overlap = len(set(os_ids) & set(k_ids)) / max(len(os_ids), 1)
        _check(overlap >= 0.9, "top-%d overlap %.0f%%" % (len(os_ids), overlap * 100))
    if "aggregations" in os_r or "aggregations" in k_r:
        a, b = _aggs(os_r.get("aggregations")), _aggs(k_r.get("aggregations"))
        _check(_close(a, b), "aggregations differ: %s vs %s" % (json.dumps(a)[:300], json.dumps(b)[:300]))
    return "%s hits" % (len(os_ids) if os_total is None else os_total)


def _scroll_pages(client: OpenSearch, body: Dict, params: Dict) -> List[List[str]]:
    page = client.search(index=INDEX, body=body, params=params)
    pages = [_ids(page)]
    scroll_id = page.get("_scroll_id")
    while page["hits"]["hits"]:
        page = client.scroll(body={"scroll_id": scroll_id, "scroll": params["scroll"]})
        scroll_id = page.get("_scroll_id", scroll_id)
        pages.append(_ids(page))
        if page["hits"]["hits"] and pages[-1] == pages[-2]:
            break  # a repeated page would loop forever; the pages then differ
    client.clear_scroll(body={"scroll_id": scroll_id})
    return pages


def _all_sources(client: OpenSearch) -> List[Tuple[str, Any]]:
    client.indices.refresh(index=INDEX)
    out: List[Tuple[str, Any]] = []
    body: Dict[str, Any] = {"query": {"match_all": {}}, "sort": [{"_id": "asc"}], "size": 1000}
    while True:
        hits = client.search(index=INDEX, body=body)["hits"]["hits"]
        out += [(h["_id"], h["_source"]) for h in hits]
        if len(hits) < body["size"]:
            return out
        body["search_after"] = [hits[-1]["_id"]]


WRITE_COUNTS = ("result", "total", "updated", "deleted", "noops", "created")


def _status_class(e: TransportError) -> Any:
    return e.status_code // 100 if isinstance(e.status_code, int) else e.status_code


def run_one(req: Dict, os_c: OpenSearch, k_c: OpenSearch) -> Tuple[str, str]:
    op, body, params = req["op"], req.get("body"), dict(req.get("params") or {})
    # Run captured background tasks inline so counters and document state are final.
    params.pop("wait_for_completion", None)

    actions = set()
    if op == "bulk":
        if isinstance(body, str):
            body = [json.loads(line) for line in body.split("\n") if line.strip()]
        i = 0
        while i < len(body):
            actions.add(i)
            i += 1 if "delete" in body[i] else 2

    def send(c: OpenSearch) -> Any:
        if op == "search":
            return c.search(index=INDEX, body=body, params=params)
        if op == "count":
            return c.count(index=INDEX, body=body, params=params)
        if op == "scroll":
            return _scroll_pages(c, body, params)
        if op == "update":
            return c.update(index=INDEX, id=req["doc_id"], body=body, params={"refresh": "true", **params})
        if op == "bulk":
            # Every action targets the replay index, whatever it was captured against.
            lines = [{k: {f: v for f, v in m.items() if f != "_index"} for k, m in line.items()} if i in actions else line for i, line in enumerate(body)]
            return c.bulk(index=INDEX, body=lines, params={"refresh": "true", **params})
        if op in ("update_by_query", "delete_by_query"):
            return getattr(c, op)(index=INDEX, body=body, params={"refresh": "true", **params})
        raise ValueError("unknown op %r" % op)

    try:
        os_r = send(os_c)
    except TransportError as e:
        os_r = e
    try:
        k_r = send(k_c)
    except TransportError as e:
        if isinstance(os_r, TransportError):
            codes = "%s / %s" % (os_r.status_code, e.status_code)
            if _status_class(os_r) == _status_class(e):
                return "pass", "both refuse (%s)" % codes
            return "divergent", "both refuse with different statuses (%s)" % codes
        return "rejected", "%s: %s" % (e.status_code, json.dumps(e.info)[:300] if e.info else e.error)
    if isinstance(os_r, TransportError):
        return "divergent", "OpenSearch refuses (%s), Kosha answers" % os_r.status_code
    try:
        if op == "search":
            return "pass", compare_search(body, params, os_r, k_r)
        if op == "count":
            _check(os_r["count"] == k_r["count"], "count %s, Kosha %s" % (os_r["count"], k_r["count"]))
            return "pass", "count %d" % os_r["count"]
        if op == "scroll":
            _check(os_r == k_r, "scroll pages differ: %s vs %s" % ([len(p) for p in os_r], [len(p) for p in k_r]))
            return "pass", "%d hits over %d pages" % (sum(map(len, os_r)), len(os_r))
        if op == "bulk":
            a = [(next(iter(i)), next(iter(i.values())).get("status")) for i in os_r["items"]]
            b = [(next(iter(i)), next(iter(i.values())).get("status")) for i in k_r["items"]]
            _check(a == b, "bulk items differ: %s vs %s" % (a, b))
        else:
            a = {k: os_r.get(k) for k in WRITE_COUNTS}
            b = {k: k_r.get(k) for k in WRITE_COUNTS}
            _check(a == b, "response differs: %s vs %s" % (a, b))
        os_docs, k_docs = _all_sources(os_c), _all_sources(k_c)
        diff = [d[0] for d, e in zip(os_docs, k_docs) if not _close(d, e)]
        _check(len(os_docs) == len(k_docs), "%d documents, Kosha %d" % (len(os_docs), len(k_docs)))
        _check(not diff, "documents differ after the write: %s" % diff[:5])
        return "pass", "%d documents match after the write" % len(os_docs)
    except Divergent as e:
        return "divergent", str(e)


def load(client: OpenSearch, docs: List[Dict]) -> None:
    actions = [{"_index": INDEX, "_id": d["_id"], "_source": {k: v for k, v in d.items() if k != "_id"}} for d in docs]
    helpers.bulk(client, actions, refresh=True)


def markdown(results: List[Dict], accepted: Dict[str, str], known: Dict[str, str]) -> str:
    counts = {s: sum(r["status"] == s for r in results) for s in ("pass", "divergent", "rejected")}
    lines = [
        "# OpenSearch replay report",
        "",
        "%(pass)d pass, %(divergent)d divergent, %(rejected)d rejected." % counts,
        "",
        "| Request | Construct | Result | Detail |",
        "| --- | --- | --- | --- |",
    ]
    for r in results:
        status, detail = r["status"], r["detail"]
        if status != "pass" and r["id"] in accepted:
            status, detail = status + " (accepted)", accepted[r["id"]]
        elif status != "pass" and r["id"] in known:
            status, detail = status + " (known gap)", "%s: %s" % (known[r["id"]], detail)
        lines.append("| `%s` | %s | %s | %s |" % (r["id"], r["construct"], status, detail.replace("|", "\\|")))
    return "\n".join(lines) + "\n"


def wait_up(client: OpenSearch, name: str) -> None:
    for _ in range(120):
        try:
            client.info()
            return
        except Exception:
            time.sleep(1)
    sys.exit("%s did not come up" % name)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--opensearch", default="http://localhost:9200")
    p.add_argument("--host", help="a running Kosha server")
    p.add_argument("--spawn", help="start this kosha-server binary instead")
    p.add_argument("--port", type=int, default=18090)
    p.add_argument("--api-key", default=os.environ.get("KOSHA_API_KEY", "sk-replay"))
    p.add_argument("--admin-key", default=os.environ.get("KOSHA_ADMIN_API_KEY", "sk-replay-admin"))
    p.add_argument("--corpus", help="captured requests (JSON lines); default: the synthetic corpus")
    p.add_argument("--docs", help="captured documents (JSON lines, `_id` per line)")
    p.add_argument("--mappings", help="index mappings (JSON); default: the synthetic ones, or dynamic with --docs")
    p.add_argument("--accepted", default=os.path.join(HERE, "accepted.json"))
    p.add_argument("--reset", action="store_true", help="delete an existing replay index first")
    p.add_argument("--known", default=os.path.join(HERE, "known.json"))
    p.add_argument("--out", help="write the JSON report here")
    p.add_argument("--markdown", help="write the Markdown report here")
    args = p.parse_args()
    if bool(args.host) == bool(args.spawn):
        p.error("pass one of --host and --spawn")

    server = None
    host = args.host
    if args.spawn:
        spec = importlib.util.spec_from_file_location("conformance_run", os.path.join(HERE, "..", "conformance", "run.py"))
        conformance = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(conformance)
        server = conformance.Spawned(args.spawn, args.port, args.api_key, args.admin_key, None, False)
        server.start()
        host = "http://127.0.0.1:%d" % args.port
    try:
        os_c = OpenSearch(hosts=[args.opensearch], timeout=60)
        k_c = OpenSearch(hosts=[host], url_prefix="opensearch", http_auth=("kosha", args.api_key), timeout=60)
        wait_up(os_c, "OpenSearch")
        wait_up(k_c, "Kosha")
        if args.mappings:
            mappings = json.load(open(args.mappings))
        else:
            # The synthetic requests need the synthetic mappings.
            mappings = None if args.docs and args.corpus else synthetic.MAPPINGS
        for c in (os_c, k_c):
            if c.indices.exists(index=INDEX):
                if not args.reset:
                    sys.exit("index %r exists; pass --reset to delete it" % INDEX)
                c.indices.delete(index=INDEX)
            c.indices.create(index=INDEX, body={"mappings": mappings} if mappings else None)
        docs = _load_jsonl(args.docs) if args.docs else synthetic.documents()
        load(os_c, docs)
        load(k_c, docs)
        reqs = _load_jsonl(args.corpus) if args.corpus else list(synthetic.requests())
        accepted, known = ({} if not os.path.exists(path) else json.load(open(path)) for path in (args.accepted, args.known))
        results = []
        for req in reqs:
            status, detail = run_one(req, os_c, k_c)
            results.append({"id": req["id"], "construct": req.get("construct", req["op"]), "status": status, "detail": detail})
            print("%-9s %-28s %s" % (status, req["id"], detail))
    finally:
        if server:
            server.cleanup(keep=False)
    report = markdown(results, accepted, known)
    if args.out:
        with open(args.out, "w") as f:
            json.dump(results, f, indent=2)
    if args.markdown:
        with open(args.markdown, "w") as f:
            f.write(report)
    blocking = [r["id"] for r in results if r["status"] != "pass" and r["id"] not in accepted and r["id"] not in known]
    print(report.splitlines()[2])
    fixed = [r["id"] for r in results if r["status"] == "pass" and r["id"] in known]
    if fixed:
        print("known gaps that now pass (remove them from known.json): %s" % ", ".join(fixed))
    if blocking:
        print("not pass and not accepted: %s" % ", ".join(blocking))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
