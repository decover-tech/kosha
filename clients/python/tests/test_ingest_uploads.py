"""Tests for signed S3 file uploads (#628) and the sandboxed ingest worker (#629)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
import time
from pathlib import Path

import pytest

pytest.importorskip("mcp")

from types import SimpleNamespace  # noqa: E402

from kosha_client import AsyncAgentTools, KoshaClient  # noqa: E402
from kosha_client.ingest import Extracted, MAX_REQUEST_BYTES  # noqa: E402
from kosha_client.ingest_jobs import (  # noqa: E402
    UPLOAD_EXPIRY_SECS,
    IngestJobManager,
    LocalUploadStore,
)
from kosha_client.ingest_worker import IngestWorker, extract_sandboxed  # noqa: E402
from kosha_client.mcp_hosted import GrantRevoked  # noqa: E402
from kosha_client.mcp_server import build_server  # noqa: E402


def make_pdf(pages: list[str], title: str = "") -> bytes:
    """Minimal valid PDF with one line of text per page."""
    import io

    n = len(pages)
    font = 3 + 2 * n
    objs = {
        1: "<< /Type /Catalog /Pages 2 0 R >>",
        2: "<< /Type /Pages /Kids [%s] /Count %d >>"
        % (" ".join(f"{3 + 2 * i} 0 R" for i in range(n)), n),
        font: "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    }
    for i, text in enumerate(pages):
        stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET" if text else ""
        objs[3 + 2 * i] = (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            f"/Resources << /Font << /F1 {font} 0 R >> >> /Contents {4 + 2 * i} 0 R >>"
        )
        objs[4 + 2 * i] = f"<< /Length {len(stream)} >>\nstream\n{stream}\nendstream"
    if title:
        objs[font + 1] = f"<< /Title ({title}) >>"
    out = io.BytesIO()
    out.write(b"%PDF-1.4\n")
    offsets = {}
    for num in sorted(objs):
        offsets[num] = out.tell()
        out.write(f"{num} 0 obj\n{objs[num]}\nendobj\n".encode())
    xref = out.tell()
    size = max(objs) + 1
    out.write(f"xref\n0 {size}\n0000000000 65535 f \n".encode())
    for num in range(1, size):
        out.write(f"{offsets[num]:010d} 00000 n \n".encode())
    info = f" /Info {font + 1} 0 R" if title else ""
    out.write(
        f"trailer\n<< /Size {size} /Root 1 0 R{info} >>\nstartxref\n{xref}\n%%EOF\n".encode()
    )
    return out.getvalue()


class MemoryKoshaTransport:
    """In-memory Kosha transport recording writes, deletes, flushes and known hashes."""

    def __init__(self, api_key: str = "sk-test") -> None:
        self.api_key = api_key
        self.calls: list[tuple[str, str, dict | None]] = []
        self.docs_by_ns: dict[str, dict[str, dict]] = {}
        self.flushed: list[str] = []

    def request(self, method: str, path: str, body=None, headers=None):  # noqa: ANN001
        self.calls.append((method, path, body))
        parts = path.split("?")[0].split("/")
        if method == "GET" and path == "v1/billing":
            return {"tenant": "acme", "plan": "launch", "state": "active"}
        if len(parts) >= 4 and parts[:2] == ["v1", "namespaces"]:
            ns, action = parts[2], parts[3]
            if action == "documents" and method == "POST":
                bucket = self.docs_by_ns.setdefault(ns, {})
                for doc in body["documents"]:
                    bucket[doc["id"]] = doc
                return {"indexed_count": len(body["documents"])}
            if action == "flush" and method == "POST":
                self.flushed.append(ns)
                return {"flushed": True}
            if action == "delete" and method == "POST":
                return {"deleted": 0}
            if action == "search" and method == "POST":
                bucket = self.docs_by_ns.get(ns, {})
                results = []
                for doc in bucket.values():
                    results.append({"doc_id": doc["id"], "score": 1.0, "fields": doc["fields"]})
                return {"results": results, "total_hits": len(results), "total_hits_relation": "eq"}
        return {}


async def _call_tool(server, name: str, args: dict):
    from mcp.shared.memory import create_connected_server_and_client_session

    async with create_connected_server_and_client_session(server._mcp_server) as client:
        r = await client.call_tool(name, args)
    text = r.content[0].text
    structured = r.structuredContent
    if structured is None and not r.isError:
        structured = json.loads(text)
    return r.isError, text, structured


class AsyncView:
    """The in-memory transport as AsyncAgentTools calls it (awaited)."""

    def __init__(self, transport: MemoryKoshaTransport) -> None:
        self.transport = transport

    async def request(self, method: str, path: str, body=None, headers=None):  # noqa: ANN001
        return self.transport.request(method, path, body, headers)


def call_tool(server, name: str, args: dict):
    return asyncio.run(_call_tool(server, name, args))


def make_mcp_with_uploads(store: LocalUploadStore, tenant: str = "acme", max_file_bytes: int = 50 << 20):
    transport = MemoryKoshaTransport()
    tools = AsyncAgentTools(
        SimpleNamespace(_transport=AsyncView(transport)), namespace="contracts"
    )
    manager = IngestJobManager(store, max_file_bytes=max_file_bytes)
    server = build_server(tools, allow_writes=True, ingest_manager=manager, default_tenant=tenant)
    return server, manager, transport


def test_upload_files_returns_signed_urls_and_curl_lines():
    store = LocalUploadStore()
    server, manager, _ = make_mcp_with_uploads(store)

    is_err, _, out = call_tool(
        server,
        "upload_files",
        {
            "index": "contracts",
            "files": [
                {"path": "/contracts/msa.pdf", "size_bytes": 1024, "local_path": "./contracts/msa.pdf"},
                {"path": "/contracts/notes.md", "size_bytes": 256},
            ],
        },
    )
    assert not is_err
    assert out["job_id"].startswith("ing_")
    assert out["index"] == "contracts"
    assert out["status"] == "pending"
    assert out["expires_in_seconds"] == UPLOAD_EXPIRY_SECS
    assert len(out["uploads"]) == 2

    first = out["uploads"][0]
    assert first["path"] == "/contracts/msa.pdf"
    assert first["content_type"] == "application/pdf"
    assert first["size_bytes"] == 1024
    assert f"X-Amz-Expires={UPLOAD_EXPIRY_SECS}" in first["upload_url"]
    assert "Content-Length=1024" in first["upload_url"]
    assert "/uploads/acme/" in first["upload_url"]
    assert "curl -fsSL -X PUT -T ./contracts/msa.pdf" in first["curl"]
    assert "Content-Type: application/pdf" in first["curl"]

    # Queue entry exists and contains no API key.
    q_keys = store.list_keys("ingest/queue/")
    assert len(q_keys) == 1
    job_doc = store.get_json(manager.job_key("acme", out["job_id"]))
    assert job_doc is not None
    assert "api_key" not in json.dumps(job_doc)


def test_upload_files_rejects_bad_paths_types_and_oversized():
    store = LocalUploadStore()
    server, _, _ = make_mcp_with_uploads(store, max_file_bytes=1024)

    # Unsupported extension
    is_err, text, _ = call_tool(
        server, "upload_files", {"files": [{"path": "/a/sheet.xlsx", "size_bytes": 100}]}
    )
    assert is_err and text.startswith("invalid_argument: ") and "unsupported" in text

    # Path traversal
    is_err, text, _ = call_tool(
        server, "upload_files", {"files": [{"path": "/../etc/passwd.txt", "size_bytes": 100}]}
    )
    assert is_err and text.startswith("invalid_argument: ")

    # Oversized file
    is_err, text, _ = call_tool(
        server, "upload_files", {"files": [{"path": "/contracts/huge.pdf", "size_bytes": 2048}]}
    )
    assert is_err and text.startswith("invalid_argument: ") and "limit" in text

    # Duplicate path
    is_err, text, _ = call_tool(
        server,
        "upload_files",
        {"files": [{"path": "/a.pdf", "size_bytes": 10}, {"path": "a.pdf", "size_bytes": 10}]},
    )
    assert is_err and text.startswith("invalid_argument: ") and "duplicate" in text


def test_ingest_status_is_tenant_isolated():
    store = LocalUploadStore()
    server_a, _, _ = make_mcp_with_uploads(store, tenant="tenant-a")
    server_b, _, _ = make_mcp_with_uploads(store, tenant="tenant-b")

    # Override billing tenant response to match each server's tenant
    is_err, _, job = call_tool(
        server_a, "upload_files", {"files": [{"path": "/a.txt", "size_bytes": 12}]}
    )
    assert not is_err

    # tenant-a (from MemoryKoshaTransport's billing="acme") owns it; check direct manager isolation
    manager = IngestJobManager(store)
    status = manager.get_status(tenant="acme", job_id=job["job_id"])
    assert status["status"] == "pending"
    assert status["summary"]["awaiting_upload"] == 1

    with pytest.raises(Exception, match="not found"):
        manager.get_status(tenant="other-tenant", job_id=job["job_id"])

    # Via MCP tool, unknown job_id returns not_found
    is_err, text, _ = call_tool(server_b, "ingest_status", {"job_id": "ing_doesnotexist"})
    assert is_err and text.startswith("not_found: ")


def test_end_to_end_upload_and_sandboxed_worker_ingest_and_cleanup():
    pytest.importorskip("pypdf")
    store = LocalUploadStore()
    manager = IngestJobManager(store)

    pdf_bytes = make_pdf(["Indemnity clause page 1", "Termination terms page 2"], title="MSA")
    txt_bytes = b"Notes on Acme Corp renewal.\n"

    job = manager.create_upload_job(
        tenant="acme",
        index="contracts",
        grant="grant-acme",
        files=[
            {"path": "/contracts/msa.pdf", "size_bytes": len(pdf_bytes)},
            {"path": "/contracts/notes.txt", "size_bytes": len(txt_bytes)},
        ],
    )
    job_doc = store.get_json(manager.job_key("acme", job["job_id"]))
    assert job_doc is not None
    pdf_s3_key = job_doc["files"][0]["s3_key"]
    txt_s3_key = job_doc["files"][1]["s3_key"]

    # Simulate agent running `curl` to upload both files to S3.
    store.put_bytes(pdf_s3_key, pdf_bytes)
    store.put_bytes(txt_s3_key, txt_bytes)

    transports: dict[str, MemoryKoshaTransport] = {}

    def client_for_key(api_key: str) -> KoshaClient:
        tr = transports.setdefault(api_key, MemoryKoshaTransport(api_key))
        c = KoshaClient("http://kosha.test", api_key=api_key)
        c._transport = tr
        return c

    worker = IngestWorker(
        store,
        client_for_key,
        key_resolver=lambda j: f"sk-for-{j['grant']}",
        file_timeout_secs=30.0,
    )
    assert worker.run_once() == 1

    # Uploaded objects were cleaned up from S3 after ingest.
    assert store.head_object(pdf_s3_key) is None
    assert store.head_object(txt_s3_key) is None
    # Queue entry removed once job completed.
    assert store.list_keys("ingest/queue/") == []

    # Status reports both files indexed with page counts.
    status = manager.get_status(tenant="acme", job_id=job["job_id"])
    assert status["status"] == "completed"
    assert status["summary"]["indexed"] == 2
    assert status["summary"]["failed"] == 0
    assert status["files"][0]["status"] == "indexed"
    assert status["files"][0]["page_count"] == 2
    assert status["files"][0]["scanned"] is False

    # Written with tenant's key and flushed.
    tr = transports["sk-for-grant-acme"]
    assert "contracts" in tr.flushed
    assert len(tr.docs_by_ns["contracts"]) == 2

    # Hash-based skip: re-uploading identical PDF skips extraction & marks unchanged.
    job2 = manager.create_upload_job(
        tenant="acme",
        index="contracts",
        grant="grant-acme",
        files=[{"path": "/contracts/msa.pdf", "size_bytes": len(pdf_bytes)}],
    )
    job2_doc = store.get_json(manager.job_key("acme", job2["job_id"]))
    assert job2_doc is not None
    store.put_bytes(job2_doc["files"][0]["s3_key"], pdf_bytes)
    worker.run_once()

    status2 = manager.get_status(tenant="acme", job_id=job2["job_id"])
    assert status2["status"] == "completed"
    assert status2["summary"]["unchanged"] == 1
    assert store.head_object(job2_doc["files"][0]["s3_key"]) is None


def test_malformed_pdf_fails_only_that_file_and_other_jobs_keep_running():
    pytest.importorskip("pypdf")
    store = LocalUploadStore()
    manager = IngestJobManager(store)

    good_pdf = make_pdf(["Valid contract text"])
    bad_pdf = b"%PDF-1.4\nthis is corrupted garbage not a real pdf\x00\xff"
    other_txt = b"Another tenant's document"

    job1 = manager.create_upload_job(
        tenant="acme",
        index="contracts",
        grant="g1",
        files=[
            {"path": "/contracts/corrupt.pdf", "size_bytes": len(bad_pdf)},
            {"path": "/contracts/valid.pdf", "size_bytes": len(good_pdf)},
        ],
    )
    job2 = manager.create_upload_job(
        tenant="beta",
        index="docs",
        grant="g2",
        files=[{"path": "/docs/readme.txt", "size_bytes": len(other_txt)}],
    )

    j1_doc = store.get_json(manager.job_key("acme", job1["job_id"]))
    j2_doc = store.get_json(manager.job_key("beta", job2["job_id"]))
    assert j1_doc is not None and j2_doc is not None
    store.put_bytes(j1_doc["files"][0]["s3_key"], bad_pdf)
    store.put_bytes(j1_doc["files"][1]["s3_key"], good_pdf)
    store.put_bytes(j2_doc["files"][0]["s3_key"], other_txt)

    transports: dict[str, MemoryKoshaTransport] = {}

    def client_for_key(api_key: str) -> KoshaClient:
        tr = transports.setdefault(api_key, MemoryKoshaTransport(api_key))
        c = KoshaClient("http://kosha.test", api_key=api_key)
        c._transport = tr
        return c

    worker = IngestWorker(store, client_for_key, key_resolver=lambda j: f"sk-{j['grant']}")
    assert worker.run_once() == 2

    # Job 1: corrupt.pdf failed, valid.pdf succeeded; both S3 objects cleaned up.
    st1 = manager.get_status(tenant="acme", job_id=job1["job_id"])
    assert st1["status"] == "completed_with_errors"
    assert st1["summary"]["failed"] == 1
    assert st1["summary"]["indexed"] == 1
    assert st1["files"][0]["status"] == "failed"
    assert st1["files"][0]["error"]
    assert st1["files"][1]["status"] == "indexed"
    assert store.head_object(j1_doc["files"][0]["s3_key"]) is None
    assert store.head_object(j1_doc["files"][1]["s3_key"]) is None

    # Job 2 (another tenant) completed cleanly.
    st2 = manager.get_status(tenant="beta", job_id=job2["job_id"])
    assert st2["status"] == "completed"
    assert st2["summary"]["indexed"] == 1
    assert store.head_object(j2_doc["files"][0]["s3_key"]) is None


def test_oversized_upload_and_expired_upload_and_revoked_grant():
    now = [1000.0]
    store = LocalUploadStore(clock=lambda: now[0])
    manager = IngestJobManager(store, max_file_bytes=1024, expiry_secs=900, clock=lambda: now[0])

    # Upload without declared size_bytes, then upload a 2048-byte object (exceeds worker cap).
    job = manager.create_upload_job(
        tenant="acme",
        index="docs",
        grant="g-ok",
        files=[{"path": "/docs/huge.txt"}, {"path": "/docs/never-uploaded.txt"}],
    )
    jdoc = store.get_json(manager.job_key("acme", job["job_id"]))
    assert jdoc is not None
    store.put_bytes(jdoc["files"][0]["s3_key"], b"x" * 2048)

    tr = MemoryKoshaTransport()
    worker = IngestWorker(
        store,
        lambda _k: type("C", (), {"_transport": tr})(),
        key_resolver=lambda _j: "sk",
        max_file_bytes=1024,
        clock=lambda: now[0],
    )
    worker.run_once()
    st = manager.get_status(tenant="acme", job_id=job["job_id"])
    assert st["status"] == "running"
    assert st["files"][0]["status"] == "failed"
    assert "exceeding" in st["files"][0]["error"]
    assert st["files"][1]["status"] == "awaiting_upload"
    # Huge object was still deleted from S3.
    assert store.head_object(jdoc["files"][0]["s3_key"]) is None

    # Advance past 15-minute expiry -> remaining file expires and job finishes.
    now[0] = 2000.0
    worker.run_once()
    st = manager.get_status(tenant="acme", job_id=job["job_id"])
    assert st["status"] == "failed"
    assert st["files"][1]["status"] == "expired"
    assert store.list_keys("ingest/queue/") == []

    # Revoked grant fails cleanly and cleans up the S3 object.
    job_rev = manager.create_upload_job(
        tenant="acme",
        index="docs",
        grant="g-revoked",
        files=[{"path": "/docs/ok.txt", "size_bytes": 5}],
    )
    jrev = store.get_json(manager.job_key("acme", job_rev["job_id"]))
    assert jrev is not None
    store.put_bytes(jrev["files"][0]["s3_key"], b"hello")

    def revoked_resolver(_j):
        raise GrantRevoked("g-revoked")

    worker_rev = IngestWorker(
        store,
        lambda _k: type("C", (), {"_transport": tr})(),
        key_resolver=revoked_resolver,
        clock=lambda: now[0],
    )
    worker_rev.run_once()
    st_rev = manager.get_status(tenant="acme", job_id=job_rev["job_id"])
    assert st_rev["status"] == "failed"
    assert "revoked" in st_rev["files"][0]["error"]
    assert store.head_object(jrev["files"][0]["s3_key"]) is None


def test_per_file_timeout_kills_child_process(monkeypatch):
    import subprocess

    def slow_run(*args, **kwargs):
        raise subprocess.TimeoutExpired(cmd=args[0], timeout=kwargs.get("timeout", 1))

    monkeypatch.setattr(subprocess, "run", slow_run)
    with pytest.raises(Exception, match="timed out"):
        extract_sandboxed("/docs/slow.pdf", b"%PDF-1.4", timeout_secs=0.5)


def test_per_page_and_8mib_write_batches():
    store = LocalUploadStore()
    manager = IngestJobManager(store)
    data = b"page 1\fpage 2\fpage 3"
    job = manager.create_upload_job(
        tenant="acme",
        index="books",
        grant="g1",
        per_page=True,
        files=[{"path": "/books/guide.txt", "size_bytes": len(data)}],
    )
    jdoc = store.get_json(manager.job_key("acme", job["job_id"]))
    assert jdoc is not None
    store.put_bytes(jdoc["files"][0]["s3_key"], data)

    tr = MemoryKoshaTransport()
    # Return a large 3-page Extracted so each page is ~3.5 MiB -> forces >1 8 MiB batch.
    big = "a" * (3_500_000)
    worker = IngestWorker(
        store,
        lambda _k: type("C", (), {"_transport": tr})(),
        key_resolver=lambda _j: "sk",
        extractor=lambda _p, _d: Extracted([big, big, big], "text/plain"),
    )
    worker.run_once()

    doc_writes = [c for c in tr.calls if c[0] == "POST" and c[1].endswith("/documents")]
    assert len(doc_writes) >= 2
    for _, _, body in doc_writes:
        assert len(json.dumps(body["documents"]).encode()) <= MAX_REQUEST_BYTES
    # Page 1 written last across all writes.
    written_ids = [d["id"] for _, _, body in doc_writes for d in body["documents"]]
    assert written_ids[-1].endswith("_p1")
    # Stale page delete was issued for per_page.
    assert any(c[1].endswith("/delete") for c in tr.calls)
