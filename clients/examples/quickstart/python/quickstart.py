"""Kosha quickstart: write ordinary documents, then search them.

    pip install kosha-client
    export KOSHA_HOST=... KOSHA_API_KEY=...
    python quickstart.py
"""
import uuid

from kosha_client import F, Kosha

with Kosha() as kosha:  # reads KOSHA_HOST and KOSHA_API_KEY
    docs = kosha.namespace(f"quickstart-{uuid.uuid4().hex[:8]}", types={"status": "keyword"})
    docs.create()
    docs.upsert([
        {"id": "1", "title": "breach of contract", "status": "open", "year": 2024},
        {"id": "2", "title": "merger antitrust review", "status": "closed", "year": 2023},
    ])

    result = docs.search("breach", filter=F.eq("status", "open"), limit=5)
    for hit in result["hits"]:
        print(hit["id"], round(hit["score"], 3), hit["document"]["title"])
    assert [h["id"] for h in result["hits"]] == ["1"], result
    assert docs.get("2")["year"] == 2023
    print("count:", docs.count()["count"])
    docs.drop()
