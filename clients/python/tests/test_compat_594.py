"""The compatibility adapter reports what it cannot do instead of faking success (#594)."""

import warnings

import pytest

from kosha_client import KoshaClient, KoshaCompatibilityWarning, KoshaConfigError


def client_with(monkeypatch, responder):
    client = KoshaClient(hosts="http://kosha.invalid", max_retries=1)
    calls = []

    def fake_v1(self, method, namespace, action, body=None):  # noqa: ANN001
        calls.append((method, namespace, action, body))
        return responder(method, namespace, action)

    def fake_request(self, method, path, body=None, headers=None):  # noqa: ANN001
        body = dict(body or {})
        ns = body.pop("namespace", None)
        calls.append((method, ns, path, body))
        return responder(method, ns, path)

    monkeypatch.setattr(KoshaClient, "_v1_request", fake_v1)
    monkeypatch.setattr(KoshaClient, "_request", fake_request)
    return client, calls


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.indices.put_mapping(index="docs", body={"properties": {}}),
        lambda c: c.indices.put_settings(
            index="docs", body={"analysis": {"analyzer": {"a": {"tokenizer": "keyword"}}}}
        ),
    ],
)
def test_unsupported_index_ops_warn_and_do_not_acknowledge(monkeypatch, call):
    monkeypatch.delenv("KOSHA_COMPAT_STRICT", raising=False)
    client, calls = client_with(monkeypatch, lambda *a: {})
    with pytest.warns(KoshaCompatibilityWarning):
        out = call(client)
    assert out["acknowledged"] is False
    assert calls == []


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.indices.put_settings(index="docs", body={"refresh_interval": "1s"}),
        lambda c: c.indices.put_settings(index="docs", body={"index": {"knn": True}}),
        lambda c: c.indices.close(index="docs"),
        lambda c: c.indices.open(index="docs"),
    ],
)
def test_settings_and_open_close_are_acknowledged_no_ops(monkeypatch, call):
    monkeypatch.setenv("KOSHA_COMPAT_STRICT", "1")
    client, calls = client_with(monkeypatch, lambda *a: {})
    assert call(client)["acknowledged"] is True
    assert calls == []


def test_strict_mode_raises(monkeypatch):
    monkeypatch.setenv("KOSHA_COMPAT_STRICT", "1")
    client, _ = client_with(monkeypatch, lambda *a: {})
    with pytest.raises(KoshaConfigError):
        client.indices.put_mapping(index="docs", body={"properties": {}})


def test_flush_reaches_the_server(monkeypatch):
    client, calls = client_with(monkeypatch, lambda *a: {})
    client.indices.flush(index="docs")
    assert [(m, ns, a) for m, ns, a, _ in calls] == [("POST", "docs", "flush")]


def test_unstorable_source_value_warns(monkeypatch):
    monkeypatch.delenv("KOSHA_COMPAT_STRICT", raising=False)
    client, calls = client_with(monkeypatch, lambda *a: {"indexed_count": 1})
    with pytest.warns(KoshaCompatibilityWarning, match="bad"):
        client.index(index="docs", id="1", body={"title": "t", "bad": object()})
    sent = [f["name"] for f in calls[-1][3]["documents"][0]["fields"]]
    assert "title" in sent and "bad" not in sent


def test_search_keeps_diagnostics_and_rank_details(monkeypatch):
    wire = {
        "results": [{"doc_id": "1", "score": 1.0, "fields": [], "rank_details": {"lexical_rank": 1}}],
        "total_hits": 1,
        "consistency_fallback": "publication in progress",
        "rerank_degraded": True,
    }
    client, _ = client_with(monkeypatch, lambda *a: wire)
    with warnings.catch_warnings():
        warnings.simplefilter("error", KoshaCompatibilityWarning)
        out = client.search(index="docs", body={"query": {"match_all": {}}})
    assert out["kosha"]["consistency_fallback"] == "publication in progress"
    assert out["kosha"]["rerank_degraded"] is True
    assert out["hits"]["hits"][0]["_rank_details"] == {"lexical_rank": 1}
