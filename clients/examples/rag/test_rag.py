"""End-to-end check of rag.py's pipeline against a running Kosha (KOSHA_HOST, KOSHA_API_KEY)."""
import uuid

from kosha_client import NATURAL_LANGUAGE_SCHEMA, Kosha
from kosha_client.rag import index_chunks

NS = f"rag-test-{uuid.uuid4().hex[:8]}"
HANDBOOK = [
    "Every employee gets 20 vacation days a year.\n\nUnused vacation days carry over to March.",
    "Sick leave is 10 days a year and needs no doctor's note for up to 3 days.",
]
with Kosha() as kosha:
    docs = kosha.namespace(NS)
    docs.create(schema=NATURAL_LANGUAGE_SCHEMA)
    r = index_chunks(docs, "handbook.pdf", pages=HANDBOOK, max_chars=60, overlap=10)
    assert r["chunks"] >= 3 and r["deleted"] == 0, r
    hits = docs.search("how many vacation days do I get?", limit=3)["hits"]
    assert hits and "vacation" in hits[0]["document"]["text"] and hits[0]["document"]["page"] == 1, hits
    assert docs.search("sick leave doctor")["hits"][0]["document"]["page"] == 2

    # re-ingesting a shorter version replaces the old chunks
    r = index_chunks(docs, "handbook.pdf", pages=["Vacation is now 25 days."])
    assert r == {"source": "handbook.pdf", "chunks": 1, "deleted": r["deleted"]} and r["deleted"] >= 2, r
    assert docs.count()["count"] == 1
    assert not docs.search("sick leave")["hits"]
    docs.drop()
print("rag: ok")
