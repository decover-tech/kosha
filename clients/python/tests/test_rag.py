import pytest

from kosha_client import Kosha, KoshaConfigError
from kosha_client.rag import chunk_id, chunk_text, chunks_for, index_chunks

from test_sdk import FakeTransport


def test_chunk_text_packs_paragraphs_with_overlap():
    paras = [f"Paragraph {i} " + "word " * 30 for i in range(6)]
    chunks = chunk_text("\n\n".join(paras), max_chars=400, overlap=60)
    assert all(len(c) <= 400 for c in chunks)
    assert len(chunks) > 1
    joined = " ".join(chunks)
    assert all(f"Paragraph {i}" in joined for i in range(6))
    # the start of each later chunk repeats the end of the one before it
    for prev, nxt in zip(chunks, chunks[1:]):
        assert nxt.split("\n\n")[0] in prev
    assert chunk_text("one\n\ntwo") == ["one\n\ntwo"]
    assert chunk_text("") == []


def test_long_paragraphs_split_at_sentences_then_hard():
    text = "First sentence here. " * 40 + "x" * 900
    chunks = chunk_text(text, max_chars=300, overlap=0)
    assert all(len(c) <= 300 for c in chunks)
    assert "".join(chunks).count("x") == 900
    with pytest.raises(KoshaConfigError):
        chunk_text("a", max_chars=10, overlap=10)


def test_chunks_are_page_aware_with_stable_ids(tmp_path):
    docs = chunks_for("handbook", pages=["vacation is 20 days", "sick leave is 10 days"], metadata={"team": "hr"})
    assert [(d["page"], d["chunk"], d["id"]) for d in docs] == [(1, 0, chunk_id("handbook", 0)), (2, 1, chunk_id("handbook", 1))]
    assert docs[0]["team"] == "hr" and docs[0]["source"] == "handbook"
    assert "page" not in chunks_for("note", "plain text")[0]
    (tmp_path / "a.md").write_text("# Title\n\nbody text")
    assert chunks_for("a.md", path=tmp_path / "a.md")[0]["text"].startswith("# Title")
    with pytest.raises(KoshaConfigError):
        chunks_for("x", "t", pages=["p"])


def test_index_chunks_replaces_a_sources_old_chunks():
    k = Kosha("http://kosha.test", api_key="k")
    k._t = t = FakeTransport({"delete": {"deleted": 2}})
    r = index_chunks(k.namespace("rag"), "doc", "short now")
    assert r == {"source": "doc", "chunks": 1, "deleted": 2}
    (_, path, body), (_, dpath, dbody) = t.calls
    assert path.endswith("/documents") and len(body["documents"]) == 1
    assert {f["name"]: f["field_type"] for f in body["documents"][0]["fields"]}["chunk"] == "Integer"
    assert dpath.endswith("/delete")
    assert dbody["filter"] == {"bool": {"must": [{"term": {"source": "doc"}}, {"range": {"chunk": {"gte": "1"}}}]}}
