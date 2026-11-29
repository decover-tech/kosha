"""Sandboxed ingest worker for uploaded files (#629).

Runs in its own pod with **no catalog (Postgres) credentials** and **no admin
Kosha key**. Watches queued upload jobs created by ``upload_files`` (#628),
downloads each uploaded file from the per-tenant S3 prefix, parses untrusted
PDF, DOCX, HTML or text in an isolated child subprocess with a per-file
wall-clock timeout and memory cap, and writes the extracted documents to the
tenant's Kosha index using ``kosha_client.ingest`` (hash-based skip, page
splitting, 8 MiB write batches) and the tenant's own API key.

Every uploaded object is deleted from S3 in a ``finally`` block after ingest,
whether it succeeded or failed. A malformed, timed-out, or oversized file fails
that file only; the rest of the job and all other jobs keep running.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

from .ingest import Extracted, _chunks, _known_hashes, build_documents, extract
from .ingest_jobs import (
    DEFAULT_MAX_FILE_BYTES,
    DEFAULT_UPLOAD_PREFIX,
    S3UploadStore,
    UploadStore,
    compute_job_status,
)
from .mcp_hosted import DEFAULT_ISSUER, INTERNAL_TOKEN_ENV, GrantExchange, GrantRevoked
from .native import ns_path

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECS = 2.0
DEFAULT_FILE_TIMEOUT_SECS = 60.0
DEFAULT_FILE_MAX_MEMORY_MB = 512
DEFAULT_QUEUE_LOCK_NOTE = "queue/"


class ExtractionFailed(Exception):
    """Raised when a single untrusted file cannot be safely extracted."""


def extract_sandboxed(
    virtual_path: str,
    data: bytes,
    *,
    timeout_secs: float = DEFAULT_FILE_TIMEOUT_SECS,
    max_memory_mb: int = DEFAULT_FILE_MAX_MEMORY_MB,
) -> Extracted:
    """Parse ``data`` in a short-lived child process with a wall-clock timeout
    and (on Linux) a virtual-memory cap so a malformed or huge file can only
    kill its own child process."""
    with tempfile.TemporaryDirectory(prefix="kosha-ingest-") as tmpdir:
        in_file = Path(tmpdir) / "upload.bin"
        in_file.write_bytes(data)
        cmd = [
            sys.executable,
            "-m",
            "kosha_client.ingest_worker",
            "--extract-file",
            str(in_file),
            "--virtual-path",
            virtual_path,
            "--max-memory-mb",
            str(int(max_memory_mb)),
            "--cpu-limit-secs",
            str(max(1, int(timeout_secs))),
        ]
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                timeout=timeout_secs,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise ExtractionFailed(f"extraction timed out after {timeout_secs:g}s") from None

        if proc.returncode != 0:
            if proc.returncode < 0:
                sig = -proc.returncode
                if sig == signal.SIGKILL:
                    raise ExtractionFailed(
                        f"extraction killed (memory or resource limit exceeded, signal {sig})"
                    )
                raise ExtractionFailed(f"extraction crashed with signal {sig}")
            stderr = proc.stderr.decode("utf-8", errors="replace").strip()
            last_line = stderr.splitlines()[-1] if stderr else f"exit code {proc.returncode}"
            raise ExtractionFailed(last_line)

        try:
            payload = json.loads(proc.stdout.decode("utf-8"))
        except Exception as e:  # noqa: BLE001
            raise ExtractionFailed(f"malformed extractor output: {e}") from None

        return Extracted(
            pages=list(payload["pages"]),
            mime_type=str(payload["mime_type"]),
            title=str(payload.get("title", "")),
            scanned=bool(payload.get("scanned", False)),
        )


def _run_extract_helper(file_path: str, virtual_path: str, max_memory_mb: int, cpu_limit_secs: int) -> int:
    """Child-process entrypoint: apply OS resource limits, extract, print JSON."""
    if sys.platform.startswith("linux"):
        try:
            import resource

            if max_memory_mb > 0:
                mem_bytes = int(max_memory_mb) << 20
                resource.setrlimit(resource.RLIMIT_AS, (mem_bytes, mem_bytes))
            if cpu_limit_secs > 0:
                cpu = int(cpu_limit_secs)
                resource.setrlimit(resource.RLIMIT_CPU, (cpu, cpu + 5))
        except Exception:  # noqa: BLE001 - best-effort if container already enforces cgroups
            pass
    try:
        data = Path(file_path).read_bytes()
        extracted = extract(virtual_path, data)
    except MemoryError:
        sys.stderr.write("MemoryError: file exceeded memory limit\n")
        return 2
    except Exception as e:  # noqa: BLE001
        sys.stderr.write(f"{type(e).__name__}: {e}\n")
        return 1
    json.dump(
        {
            "pages": extracted.pages,
            "mime_type": extracted.mime_type,
            "title": extracted.title,
            "scanned": extracted.scanned,
        },
        sys.stdout,
    )
    return 0


class IngestWorker:
    """Processes queued upload jobs from ``store`` and writes to Kosha with the
    tenant's own API key."""

    def __init__(
        self,
        store: UploadStore,
        client_for_key: Callable[[str], Any],
        *,
        prefix: str = DEFAULT_UPLOAD_PREFIX,
        key_resolver: Callable[[dict[str, Any]], str] | None = None,
        extractor: Callable[[str, bytes], Extracted] | None = None,
        max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
        file_timeout_secs: float = DEFAULT_FILE_TIMEOUT_SECS,
        file_max_memory_mb: int = DEFAULT_FILE_MAX_MEMORY_MB,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.store = store
        self.client_for_key = client_for_key
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""
        self._resolve_key = key_resolver
        self.max_file_bytes = int(max_file_bytes)
        self.file_timeout_secs = float(file_timeout_secs)
        self.file_max_memory_mb = int(file_max_memory_mb)
        self._clock = clock
        self._extractor = extractor or (
            lambda path, data: extract_sandboxed(
                path,
                data,
                timeout_secs=self.file_timeout_secs,
                max_memory_mb=self.file_max_memory_mb,
            )
        )

    def _queue_prefix(self) -> str:
        return f"{self.prefix}queue/"

    def run_once(self) -> int:
        """Scan queued jobs once and process every ready file. Returns the
        number of jobs inspected."""
        queue_keys = self.store.list_keys(self._queue_prefix())
        processed = 0
        for q_key in queue_keys:
            if not q_key.endswith(".json"):
                continue
            entry = self.store.get_json(q_key)
            if not entry:
                continue
            job_key = entry.get("job_key")
            if not job_key:
                self.store.delete_object(q_key)
                continue
            try:
                done = self.process_job(job_key)
                processed += 1
                if done:
                    self.store.delete_object(q_key)
            except Exception:  # noqa: BLE001 - one bad job must not crash the worker
                logger.exception("kosha-ingest-worker: error processing queue entry %s", q_key)
        return processed

    def run_forever(self, poll_interval: float = DEFAULT_POLL_INTERVAL_SECS, stop_event: Any = None) -> None:
        """Poll continuously until ``stop_event`` is set or interrupted."""
        logger.info("kosha-ingest-worker: started (prefix=%s, poll=%.1fs)", self.prefix, poll_interval)
        while stop_event is None or not stop_event.is_set():
            try:
                self.run_once()
            except Exception:  # noqa: BLE001
                logger.exception("kosha-ingest-worker: poll iteration failed")
            time.sleep(poll_interval)

    def process_job(self, job_key: str) -> bool:
        """Process any uploaded files for ``job_key``. Returns ``True`` once
        every file in the job has reached a terminal state."""
        job = self.store.get_json(job_key)
        if job is None:
            return True

        files: list[dict[str, Any]] = list(job.get("files") or [])
        now = self._clock()
        changed = False
        indexed_any = False

        # Resolve tenant credentials lazily (only if at least one file is uploaded).
        client: Any = None
        transport: Any = None

        def ensure_client() -> Any:
            nonlocal client, transport
            if client is not None:
                return transport
            if self._resolve_key is None:
                raise RuntimeError("no tenant key resolver configured for ingest worker")
            api_key = self._resolve_key(job)
            client = self.client_for_key(api_key)
            transport = client._transport
            return transport

        namespace = job["index"]
        per_page = bool(job.get("per_page", False))
        force = bool(job.get("force", False))
        source = str(job.get("source") or "kosha-mcp-upload")

        for entry in files:
            if entry.get("status") != "awaiting_upload":
                continue

            s3_key = entry["s3_key"]
            meta = self.store.head_object(s3_key)
            if meta is None:
                if now > float(entry.get("expires_at") or job.get("expires_at") or 0):
                    entry["status"] = "expired"
                    entry["error"] = "upload URL expired before file was uploaded"
                    changed = True
                continue

            # File is present in S3: mark processing, ingest, and always clean up the object.
            entry["status"] = "processing"
            job["status"] = compute_job_status(files)
            job["updated_at"] = self._clock()
            self.store.put_json(job_key, job)
            changed = True

            try:
                if meta.size_bytes > self.max_file_bytes:
                    raise ExtractionFailed(
                        f"uploaded file is {meta.size_bytes} bytes, exceeding the "
                        f"{self.max_file_bytes}-byte limit"
                    )
                if entry.get("size_bytes") is not None and meta.size_bytes != int(entry["size_bytes"]):
                    raise ExtractionFailed(
                        f"uploaded size {meta.size_bytes} does not match declared {entry['size_bytes']} bytes"
                    )

                data = self.store.get_object_bytes(s3_key, max_bytes=self.max_file_bytes)
                tr = ensure_client()

                # Hash-based skip, reusing kosha_client.ingest._known_hashes.
                path = entry["path"]
                known = {} if force else _known_hashes(tr, namespace, [path], per_page)
                digest = hashlib.sha256(data).hexdigest()
                if known.get(path) == digest:
                    entry["status"] = "unchanged"
                    entry.pop("error", None)
                else:
                    extracted = self._extractor(path, data)
                    docs = build_documents(path, extracted, data, meta.last_modified, source, per_page)
                    # Page 1 carries the hash a later run trusts, so write it last.
                    docs.sort(key=lambda d: d["id"].endswith("_p1"))
                    for chunk in _chunks(docs):
                        tr.request("POST", ns_path(namespace, "documents"), {"documents": chunk})
                    if per_page:
                        tr.request(
                            "POST",
                            ns_path(namespace, "delete"),
                            {
                                "filter": {
                                    "bool": {
                                        "must": [
                                            {"exists": {"field": "content_sha256"}},
                                            {"exists": {"field": "page"}},
                                            {"term": {"path": path}},
                                            {"range": {"page": {"gt": str(len(extracted.pages))}}},
                                        ]
                                    }
                                }
                            },
                        )
                    entry["status"] = "indexed"
                    entry["page_count"] = len(extracted.pages)
                    entry["scanned"] = extracted.scanned
                    entry.pop("error", None)
                    indexed_any = True
            except GrantRevoked:
                entry["status"] = "failed"
                entry["error"] = "authorization grant was revoked before ingest completed"
            except ExtractionFailed as e:
                entry["status"] = "failed"
                entry["error"] = str(e)
            except Exception as e:  # noqa: BLE001 - isolate failure to this file only
                entry["status"] = "failed"
                entry["error"] = f"{type(e).__name__}: {e}"
            finally:
                # Always remove the untrusted uploaded object from S3 after ingest.
                try:
                    self.store.delete_object(s3_key)
                except Exception:  # noqa: BLE001
                    logger.warning("kosha-ingest-worker: failed to delete uploaded object %s", s3_key)

            job["status"] = compute_job_status(files)
            job["updated_at"] = self._clock()
            self.store.put_json(job_key, job)

        if indexed_any and transport is not None:
            try:
                transport.request("POST", ns_path(namespace, "flush"), {})
            except Exception as e:  # noqa: BLE001
                logger.warning("kosha-ingest-worker: flush failed for %s: %s", namespace, e)

        final_status = compute_job_status(files)
        if changed or job.get("status") != final_status:
            job["status"] = final_status
            job["updated_at"] = self._clock()
            self.store.put_json(job_key, job)

        return final_status in ("completed", "completed_with_errors", "failed")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="kosha-ingest-worker", description=__doc__.splitlines()[0])
    # Internal child-process extraction mode (invoked by extract_sandboxed).
    parser.add_argument("--extract-file", help=argparse.SUPPRESS)
    parser.add_argument("--virtual-path", help=argparse.SUPPRESS)
    parser.add_argument("--cpu-limit-secs", type=int, default=int(DEFAULT_FILE_TIMEOUT_SECS), help=argparse.SUPPRESS)

    parser.add_argument(
        "--upload-bucket",
        default=os.environ.get("KOSHA_UPLOAD_BUCKET"),
        help="S3 bucket holding uploaded files and ingest jobs (KOSHA_UPLOAD_BUCKET)",
    )
    parser.add_argument(
        "--upload-prefix",
        default=os.environ.get("KOSHA_UPLOAD_PREFIX", DEFAULT_UPLOAD_PREFIX),
        help="key prefix inside --upload-bucket (KOSHA_UPLOAD_PREFIX, default ingest/)",
    )
    parser.add_argument(
        "--upload-region",
        default=os.environ.get("KOSHA_UPLOAD_REGION") or os.environ.get("AWS_REGION"),
        help="AWS region for --upload-bucket (KOSHA_UPLOAD_REGION / AWS_REGION)",
    )
    parser.add_argument(
        "--upload-endpoint-url",
        default=os.environ.get("KOSHA_UPLOAD_ENDPOINT_URL"),
        help="custom S3 endpoint URL (KOSHA_UPLOAD_ENDPOINT_URL)",
    )
    parser.add_argument(
        "--kosha-host",
        default=os.environ.get("KOSHA_HOST"),
        help="Kosha API base URL (KOSHA_HOST)",
    )
    parser.add_argument(
        "--issuer",
        default=os.environ.get("KOSHA_MCP_ISSUER", DEFAULT_ISSUER),
        help="OAuth issuer used to build default grant-exchange URL (KOSHA_MCP_ISSUER)",
    )
    parser.add_argument(
        "--grant-exchange-url",
        default=os.environ.get("KOSHA_MCP_GRANT_EXCHANGE_URL"),
        help="account service endpoint that swaps a grant for a tenant API key "
        "(KOSHA_MCP_GRANT_EXCHANGE_URL)",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=float(os.environ.get("KOSHA_INGEST_POLL_INTERVAL_SECS", str(DEFAULT_POLL_INTERVAL_SECS))),
        help="seconds between queue polls (KOSHA_INGEST_POLL_INTERVAL_SECS)",
    )
    parser.add_argument(
        "--file-timeout",
        type=float,
        default=float(os.environ.get("KOSHA_INGEST_FILE_TIMEOUT_SECS", str(DEFAULT_FILE_TIMEOUT_SECS))),
        help="per-file extraction timeout in seconds (KOSHA_INGEST_FILE_TIMEOUT_SECS)",
    )
    parser.add_argument(
        "--max-file-bytes",
        type=int,
        default=int(os.environ.get("KOSHA_INGEST_MAX_FILE_BYTES", str(DEFAULT_MAX_FILE_BYTES))),
        help="maximum accepted upload size in bytes (KOSHA_INGEST_MAX_FILE_BYTES)",
    )
    parser.add_argument(
        "--max-memory-mb",
        type=int,
        default=int(os.environ.get("KOSHA_INGEST_FILE_MAX_MEMORY_MB", str(DEFAULT_FILE_MAX_MEMORY_MB))),
        help="per-file subprocess virtual memory limit in MiB on Linux (KOSHA_INGEST_FILE_MAX_MEMORY_MB)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="process queued jobs once and exit",
    )
    args = parser.parse_args(argv)

    if args.extract_file:
        if not args.virtual_path:
            parser.error("--extract-file requires --virtual-path")
        return _run_extract_helper(
            args.extract_file, args.virtual_path, args.max_memory_mb, args.cpu_limit_secs
        )

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if not args.upload_bucket:
        parser.error("--upload-bucket (or KOSHA_UPLOAD_BUCKET) is required")
    if not args.kosha_host:
        parser.error("--kosha-host (or KOSHA_HOST) is required")

    internal_token = os.environ.get(INTERNAL_TOKEN_ENV)
    static_api_key = os.environ.get("KOSHA_API_KEY")
    exchange: GrantExchange | None = None
    if internal_token:
        exchange_url = args.grant_exchange_url or args.issuer.rstrip("/") + "/internal/mcp/grant-key"
        exchange = GrantExchange(exchange_url, internal_token)
    elif not static_api_key:
        parser.error(f"set {INTERNAL_TOKEN_ENV} (hosted mode) or KOSHA_API_KEY (single-tenant mode)")

    def resolve_key(job: dict[str, Any]) -> str:
        grant = job.get("grant")
        if grant and exchange is not None:
            return exchange.key_for(str(grant))["api_key"]
        if static_api_key:
            return static_api_key
        raise GrantRevoked(str(grant or ""))

    from .client import KoshaClient

    store = S3UploadStore(
        args.upload_bucket,
        region=args.upload_region,
        endpoint_url=args.upload_endpoint_url,
    )
    worker = IngestWorker(
        store,
        lambda api_key: KoshaClient(args.kosha_host, api_key=api_key),
        prefix=args.upload_prefix,
        key_resolver=resolve_key,
        max_file_bytes=args.max_file_bytes,
        file_timeout_secs=args.file_timeout,
        file_max_memory_mb=args.max_memory_mb,
    )
    if args.once:
        worker.run_once()
        return 0
    worker.run_forever(poll_interval=args.poll_interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
