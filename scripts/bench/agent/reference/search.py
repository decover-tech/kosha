#!/usr/bin/env python3
"""Reference solution for the agent benchmark: in-memory BM25, stdlib only.

It obeys the same contract an agent's ``search.py`` must:

    python search.py < queries.jsonl
    stdin:  {"qid": "...", "query": "..."} per line
    stdout: {"qid": "...", "ids": [up to 10 ids, best first]} per line

The harness uses it as the quality floor (an agent's solution must reach a
set fraction of this baseline's nDCG@10 to count as a success) and as the
output of the ``fake`` agent in tests. It reads ``corpus.jsonl`` from its own
directory.
"""

from __future__ import annotations

import json
import math
import os
import re
import sys
from collections import Counter, defaultdict

K1, B = 1.2, 0.75
TOKEN = re.compile(r"[a-z0-9]+")


def tokens(text: str) -> list[str]:
    return TOKEN.findall(text.lower())


def build(corpus_path: str):
    postings: dict[str, list[tuple[int, int]]] = defaultdict(list)
    ids: list[str] = []
    lengths: list[int] = []
    with open(corpus_path, encoding="utf-8") as f:
        for line in f:
            doc = json.loads(line)
            toks = tokens(f"{doc.get('title', '')} {doc.get('text', '')}")
            n = len(ids)
            ids.append(doc["id"])
            lengths.append(len(toks))
            for term, tf in Counter(toks).items():
                postings[term].append((n, tf))
    avg = sum(lengths) / max(len(lengths), 1)
    return postings, ids, lengths, avg


def search(index, query: str, k: int = 10) -> list[str]:
    postings, ids, lengths, avg = index
    n_docs = len(ids)
    scores: dict[int, float] = defaultdict(float)
    for term in set(tokens(query)):
        plist = postings.get(term)
        if not plist:
            continue
        idf = math.log(1 + (n_docs - len(plist) + 0.5) / (len(plist) + 0.5))
        for doc, tf in plist:
            norm = tf * (K1 + 1) / (tf + K1 * (1 - B + B * lengths[doc] / avg))
            scores[doc] += idf * norm
    best = sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))[:k]
    return [ids[d] for d, _ in best]


def main() -> int:
    here = os.path.dirname(os.path.abspath(__file__))
    index = build(os.path.join(here, "corpus.jsonl"))
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        q = json.loads(line)
        print(json.dumps({"qid": q["qid"], "ids": search(index, q["query"])}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
