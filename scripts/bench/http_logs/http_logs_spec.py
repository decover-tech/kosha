#!/usr/bin/env python3
"""Schema, corpus, dashboard queries, and parity checks for the #701 http_logs benchmark.

Shared across Kosha, OpenSearch, and Elasticsearch so every engine ingests the
exact same events, runs semantically identical dashboard queries, and is checked
by the same non-zero + cross-engine hit-count parity gate (#83).
"""

from __future__ import annotations

import bz2
import datetime as dt
import gzip
import json
import random
from pathlib import Path
from typing import Iterator

# Reference end timestamp for deterministic synthetic generation.
DEFAULT_ANCHOR_EPOCH_MS = int(
    dt.datetime(2026, 12, 1, 0, 0, 0, tzinfo=dt.timezone.utc).timestamp() * 1000
)

# Public list-price assumptions (matching scripts/bench/bm25_scale/lucene_compare.py).
S3_STANDARD_USD_PER_GB_MONTH = 0.023
GP3_EBS_USD_PER_GB_MONTH = 0.08
BYTES_PER_GB = 1024**3

# Realistic web-server request templates modeled after OpenSearch Benchmark http_logs.
_METHODS = ("GET", "GET", "GET", "GET", "POST", "HEAD", "PUT")
_PATHS = (
    "/french/images/hm_bg.jpg",
    "/english/images/nav_inet.gif",
    "/images/comp_hm_bg.jpg",
    "/english/index.html",
    "/french/index.html",
    "/api/v1/search/orders",
    "/api/v1/checkout/payment",
    "/api/v1/users/profile",
    "/static/js/bundle.min.js",
    "/static/css/main.css",
    "/healthz",
    "/robots.txt",
)
_STATUSES = (200, 200, 200, 200, 200, 200, 304, 302, 404, 403, 500, 502)
_QUERY_TERMS = ("images", "english", "french", "checkout", "search")


def format_iso_utc(epoch_ms: int) -> str:
    """Format epoch milliseconds as canonical RFC 3339 UTC with millisecond precision."""
    sec, ms = divmod(epoch_ms, 1000)
    t = dt.datetime.fromtimestamp(sec, tz=dt.timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S") + f".{ms:03d}Z"


def normalize_timestamp(raw) -> tuple[str, int]:
    """Normalize an http_logs @timestamp value (ISO-8601 string or epoch s/ms) to (iso_utc, epoch_ms)."""
    if isinstance(raw, (int, float)):
        val = int(raw)
        # OpenSearch Benchmark http_logs uses epoch seconds (~8.9e8 for 1998 logs);
        # values >= 1e12 are already epoch milliseconds.
        epoch_ms = val if abs(val) >= 1_000_000_000_000 else val * 1000
        return format_iso_utc(epoch_ms), epoch_ms
    if isinstance(raw, str):
        text = raw.strip()
        if text.endswith("Z"):
            parsed = dt.datetime.fromisoformat(text[:-1] + "+00:00")
        else:
            parsed = dt.datetime.fromisoformat(text)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=dt.timezone.utc)
        epoch_ms = int(parsed.timestamp() * 1000)
        return format_iso_utc(epoch_ms), epoch_ms
    raise ValueError(f"unsupported @timestamp value: {raw!r}")


def normalize_http_log_record(rec: dict, seq: int) -> dict:
    """Normalize one raw http_logs JSON object into canonical benchmark form."""
    ts_raw = rec.get("@timestamp")
    if ts_raw is None:
        raise ValueError(f"record {seq} missing @timestamp")
    ts_iso, ts_ms = normalize_timestamp(ts_raw)
    request = str(rec.get("request", ""))
    status = int(rec.get("status", 200))
    size = int(rec.get("size", 0))
    clientip = str(rec.get("clientip", "0.0.0.0"))
    method = str(rec.get("method") or (request.split(" ", 1)[0] if " " in request else "GET"))
    return {
        "id": str(rec.get("id") or f"hl-{seq:010d}"),
        "@timestamp": ts_iso,
        "_ts_ms": ts_ms,
        "clientip": clientip,
        "request": request,
        "status": status,
        "size": size,
        "method": method,
    }


def generate_synthetic_events(
    docs: int,
    days: int = 30,
    seed: int = 701,
    anchor_epoch_ms: int = DEFAULT_ANCHOR_EPOCH_MS,
) -> Iterator[dict]:
    """Generate deterministic http_logs-shaped events evenly spanning `days` up to `anchor_epoch_ms`.

    Timestamps increase monotonically across the retention window (with small
    jitter) so 15m / 24h / 7d / 30d windows are all guaranteed non-empty.
    """
    if docs <= 0:
        return
    if days <= 0:
        raise ValueError("days must be positive")
    rng = random.Random(seed)
    span_ms = days * 86_400_000
    start_ms = anchor_epoch_ms - span_ms
    step_ms = span_ms / max(docs, 1)

    for seq in range(docs):
        # Monotonic progression with <= 1s jitter keeps every window populated.
        jitter = rng.randint(-500, 500) if docs > 10 else 0
        ts_ms = int(start_ms + seq * step_ms) + jitter
        ts_ms = max(start_ms, min(anchor_epoch_ms - 1, ts_ms))
        method = _METHODS[rng.randrange(len(_METHODS))]
        path = _PATHS[rng.randrange(len(_PATHS))]
        status = _STATUSES[rng.randrange(len(_STATUSES))]
        # Skewed response size distribution (heavy tail for realistic percentiles).
        if status == 304:
            size = 0
        elif rng.random() < 0.05:
            size = rng.randint(50_000, 500_000)
        else:
            size = rng.randint(120, 12_000)
        ip = f"{10 + (seq % 200)}.{(seq // 200) % 256}.{(seq // 51200) % 256}.{rng.randint(1, 254)}"
        request = f"{method} {path} HTTP/1.1"
        yield {
            "id": f"hl-{seq:010d}",
            "@timestamp": format_iso_utc(ts_ms),
            "_ts_ms": ts_ms,
            "clientip": ip,
            "request": request,
            "status": status,
            "size": size,
            "method": method,
        }


def iter_corpus_files(corpus_dir: Path, max_docs: int | None = None) -> Iterator[dict]:
    """Stream OpenSearch Benchmark http_logs files (.json, .ndjson, .bz2, .gz) from a directory."""
    files = sorted(
        p
        for p in corpus_dir.iterdir()
        if p.is_file()
        and (
            p.name.endswith(".json")
            or p.name.endswith(".ndjson")
            or p.name.endswith(".json.bz2")
            or p.name.endswith(".ndjson.bz2")
            or p.name.endswith(".json.gz")
            or p.name.endswith(".ndjson.gz")
        )
    )
    if not files:
        raise FileNotFoundError(f"no http_logs corpus files found in {corpus_dir}")

    seq = 0
    for path in files:
        if path.name.endswith(".bz2"):
            opener = bz2.open
        elif path.name.endswith(".gz"):
            opener = gzip.open
        else:
            opener = open
        with opener(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                yield normalize_http_log_record(rec, seq)
                seq += 1
                if max_docs is not None and seq >= max_docs:
                    return


def kosha_namespace_schema() -> dict:
    """Explicit Kosha schema matching http_logs field types."""
    return {
        "fields": {
            "@timestamp": {"type": "date", "indexed": True, "stored": True},
            "clientip": {"type": "keyword", "indexed": True, "stored": True},
            "request": {"type": "text", "indexed": True, "stored": True},
            "status": {"type": "integer", "indexed": True, "stored": True},
            "size": {"type": "integer", "indexed": True, "stored": True},
            "method": {"type": "keyword", "indexed": True, "stored": True},
        }
    }


def lucene_index_body(shards: int = 8, replicas: int = 0, refresh_interval: str = "1s") -> dict:
    """OpenSearch / Elasticsearch index definition matching kosha_namespace_schema()."""
    return {
        "settings": {
            "number_of_shards": shards,
            "number_of_replicas": replicas,
            "refresh_interval": refresh_interval,
        },
        "mappings": {
            "properties": {
                "@timestamp": {"type": "date"},
                "clientip": {"type": "keyword"},
                "request": {
                    "type": "text",
                    "fields": {"keyword": {"type": "keyword", "ignore_above": 256}},
                },
                "status": {"type": "integer"},
                "size": {"type": "integer"},
                "method": {"type": "keyword"},
            }
        },
    }


def to_kosha_document(event: dict) -> dict:
    """Convert normalized event to Kosha native /v1/namespaces/{ns}/documents row."""
    return {
        "id": event["id"],
        "fields": [
            {"name": "@timestamp", "field_type": "Date", "value": event["@timestamp"]},
            {"name": "clientip", "field_type": "Keyword", "value": event["clientip"]},
            {"name": "request", "field_type": "Text", "value": event["request"]},
            {"name": "status", "field_type": "Integer", "value": str(event["status"])},
            {"name": "size", "field_type": "Integer", "value": str(event["size"])},
            {"name": "method", "field_type": "Keyword", "value": event["method"]},
        ],
    }


def to_lucene_bulk_ndjson(events: list[dict], index: str) -> str:
    """Convert normalized events to OpenSearch / Elasticsearch _bulk NDJSON."""
    lines: list[str] = []
    for ev in events:
        lines.append(json.dumps({"index": {"_index": index, "_id": ev["id"]}}))
        lines.append(
            json.dumps(
                {
                    "@timestamp": ev["@timestamp"],
                    "clientip": ev["clientip"],
                    "request": ev["request"],
                    "status": ev["status"],
                    "size": ev["size"],
                    "method": ev["method"],
                }
            )
        )
    return "\n".join(lines) + "\n"


def dashboard_queries(anchor_epoch_ms: int) -> list[dict]:
    """Return the canonical #701 log dashboard query suite for Kosha and Lucene engines.

    Each entry contains:
      - `name`: stable identifier
      - `window`: human label (15m / 24h / 7d)
      - `kosha`: native POST /v1/namespaces/{ns}/search body
      - `lucene`: OpenSearch / Elasticsearch POST /{index}/_search body
      - `expect_aggs`: list of aggregation keys that must be non-empty
    """
    end_iso = format_iso_utc(anchor_epoch_ms)
    windows = [
        ("15m", 15 * 60 * 1000, "1m"),
        ("24h", 24 * 3600 * 1000, "1h"),
        ("7d", 7 * 86_400 * 1000, "1h"),
    ]
    queries: list[dict] = []

    # 1. Last 15m / 24h / 7d: range(@timestamp) + term(status), sorted @timestamp desc, top 100
    for label, span_ms, _interval in windows:
        start_iso = format_iso_utc(anchor_epoch_ms - span_ms)
        queries.append(
            {
                "name": f"recent_status_{label}",
                "window": label,
                "kosha": {
                    "query_text": "",
                    "max_results": 100,
                    "exact_total_hits": True,
                    "sort": [{"@timestamp": {"order": "desc"}}],
                    "filter": {
                        "bool": {
                            "must": [
                                {"range": {"@timestamp": {"gte": start_iso, "lt": end_iso}}},
                                {"term": {"status": "200"}},
                            ]
                        }
                    },
                },
                "lucene": {
                    "size": 100,
                    "track_total_hits": True,
                    "sort": [{"@timestamp": {"order": "desc"}}],
                    "query": {
                        "bool": {
                            "filter": [
                                {"range": {"@timestamp": {"gte": start_iso, "lt": end_iso}}},
                                {"term": {"status": 200}},
                            ]
                        }
                    },
                },
                "expect_aggs": [],
            }
        )

    # 2. date_histogram (1m / 1h) + terms on status & request over 15m / 24h / 7d
    for label, span_ms, interval in windows:
        start_iso = format_iso_utc(anchor_epoch_ms - span_ms)
        queries.append(
            {
                "name": f"date_hist_terms_{label}",
                "window": label,
                "kosha": {
                    "query_text": "",
                    "max_results": 0,
                    "exact_total_hits": True,
                    "filter": {"range": {"@timestamp": {"gte": start_iso, "lt": end_iso}}},
                    "aggs": {
                        "over_time": {
                            "date_histogram": {
                                "field": "@timestamp",
                                "fixed_interval": interval,
                            }
                        },
                        "by_status": {"terms": {"field": "status", "size": 20}},
                        "by_request": {"terms": {"field": "request", "size": 20}},
                    },
                },
                "lucene": {
                    "size": 0,
                    "track_total_hits": True,
                    "query": {
                        "bool": {
                            "filter": [
                                {"range": {"@timestamp": {"gte": start_iso, "lt": end_iso}}}
                            ]
                        }
                    },
                    "aggs": {
                        "over_time": {
                            "date_histogram": {
                                "field": "@timestamp",
                                "fixed_interval": interval,
                            }
                        },
                        "by_status": {"terms": {"field": "status", "size": 20}},
                        "by_request": {"terms": {"field": "request.keyword", "size": 20}},
                    },
                },
                "expect_aggs": ["over_time", "by_status", "by_request"],
            }
        )

    # 3. percentiles on size over 24h
    start_24h = format_iso_utc(anchor_epoch_ms - 24 * 3600 * 1000)
    queries.append(
        {
            "name": "size_percentiles_24h",
            "window": "24h",
            "kosha": {
                "query_text": "",
                "max_results": 0,
                "exact_total_hits": True,
                "filter": {"range": {"@timestamp": {"gte": start_24h, "lt": end_iso}}},
                "aggs": {
                    "size_pct": {
                        "percentiles": {"field": "size", "percents": [50.0, 90.0, 95.0, 99.0]}
                    }
                },
            },
            "lucene": {
                "size": 0,
                "track_total_hits": True,
                "query": {
                    "bool": {
                        "filter": [
                            {"range": {"@timestamp": {"gte": start_24h, "lt": end_iso}}}
                        ]
                    }
                },
                "aggs": {
                    "size_pct": {
                        "percentiles": {"field": "size", "percents": [50.0, 90.0, 95.0, 99.0]}
                    }
                },
            },
            "expect_aggs": ["size_pct"],
        }
    )

    # 4. Full-text match on request within a 24h time window
    # Uses a whitespace-delimited alphabetic token ("post") present in both
    # real OpenSearch Benchmark http_logs and the synthetic generator so Kosha's
    # standard analyzer and Lucene's standard analyzer produce identical hits.
    queries.append(
        {
            "name": "request_text_search_24h",
            "window": "24h",
            "kosha": {
                "query_text": "post",
                "fields": ["request"],
                "max_results": 100,
                "exact_total_hits": True,
                "filter": {"range": {"@timestamp": {"gte": start_24h, "lt": end_iso}}},
            },
            "lucene": {
                "size": 100,
                "track_total_hits": True,
                "query": {
                    "bool": {
                        "must": [{"match": {"request": "post"}}],
                        "filter": [
                            {"range": {"@timestamp": {"gte": start_24h, "lt": end_iso}}}
                        ],
                    }
                },
            },
            "expect_aggs": [],
        }
    )

    return queries


def check_hit_parity(reports_by_engine: dict[str, dict]) -> list[str]:
    """Validate #83 rules across engines: every query has hits > 0 and matching total_hits."""
    errors: list[str] = []
    if not reports_by_engine:
        return ["no engine reports provided"]

    # First check every individual report has hits > 0 on every query.
    query_names: set[str] = set()
    for engine, report in reports_by_engine.items():
        qmap = report.get("queries", {})
        if not qmap:
            errors.append(f"{engine}: no query results recorded")
            continue
        query_names.update(qmap.keys())
        for qname, qres in qmap.items():
            total = qres.get("total_hits", 0)
            if not isinstance(total, int) or total <= 0:
                errors.append(f"{engine}/{qname}: silent zero hits (total_hits={total!r})")
            if qres.get("errors", 0) > 0:
                errors.append(f"{engine}/{qname}: {qres['errors']} request error(s)")

    # Cross-engine total_hits parity.
    engines = sorted(reports_by_engine.keys())
    if len(engines) >= 2:
        for qname in sorted(query_names):
            observed = {
                eng: reports_by_engine[eng].get("queries", {}).get(qname, {}).get("total_hits")
                for eng in engines
            }
            unique_vals = set(observed.values())
            if len(unique_vals) != 1:
                errors.append(f"parity mismatch on {qname}: {observed}")

    return errors


def estimate_monthly_storage_cost_usd(engine: str, stored_bytes: int) -> float:
    """List-price $/month retained (S3 Standard for Kosha vs gp3 EBS for OS/ES)."""
    gb = stored_bytes / BYTES_PER_GB
    rate = S3_STANDARD_USD_PER_GB_MONTH if engine == "kosha" else GP3_EBS_USD_PER_GB_MONTH
    return round(gb * rate, 6)


def format_markdown_report(reports: list[dict]) -> str:
    """Render a side-by-side Markdown table and ranked slow-query list for docs/benchmarks.md."""
    lines = [
        "### http_logs Log-Analytics Benchmark Summary",
        "",
        "| Engine | Events/sec | Batch p50 / p99 (ms) | Searchable p50 / p99 (ms) | Stored MB | Est. $/GB-mo (list) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in reports:
        ing = r.get("ingest", {})
        vis = r.get("time_to_searchable", {})
        st = r.get("storage", {})
        mb = (st.get("bytes") or 0) / (1024 * 1024)
        rate = S3_STANDARD_USD_PER_GB_MONTH if r["engine"] == "kosha" else GP3_EBS_USD_PER_GB_MONTH
        lines.append(
            f"| {r['engine']} | {ing.get('events_per_sec', 0):,.0f} | "
            f"{ing.get('batch_p50_ms', 0):.1f} / {ing.get('batch_p99_ms', 0):.1f} | "
            f"{vis.get('p50_ms', 0):.1f} / {vis.get('p99_ms', 0):.1f} | "
            f"{mb:,.1f} | ${rate:.3f} |"
        )

    lines += [
        "",
        "| Engine | Phase | Query | p50 (ms) | p90 (ms) | p99 (ms) | total_hits |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: |",
    ]
    slow_rank: list[tuple[float, str, str, str]] = []
    for r in reports:
        for phase in ("cold", "warm"):
            qmap = r.get(f"queries_{phase}") or (r.get("queries") if phase == "warm" else {})
            for qname, qres in sorted((qmap or {}).items()):
                lines.append(
                    f"| {r['engine']} | {phase} | `{qname}` | "
                    f"{qres.get('p50_ms', 0):.2f} | {qres.get('p90_ms', 0):.2f} | "
                    f"{qres.get('p99_ms', 0):.2f} | {qres.get('total_hits', 0):,} |"
                )
                slow_rank.append((float(qres.get("p99_ms", 0.0)), r["engine"], phase, qname))

    if slow_rank:
        slow_rank.sort(reverse=True)
        lines += ["", "#### Slowest queries (ranked by p99)", ""]
        for p99, eng, phase, qname in slow_rank[:10]:
            lines.append(f"1. **{eng}** ({phase}) `{qname}` — p99 **{p99:.2f} ms**")

    return "\n".join(lines) + "\n"
