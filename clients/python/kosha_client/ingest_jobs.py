"""Signed S3 upload jobs and status tracking for hosted ``kosha-mcp`` (#628).

Agents call ``upload_files`` to obtain short-lived (15-minute), size-capped
presigned S3 PUT URLs and ready-to-run ``curl`` commands. Uploaded objects
land under a per-tenant prefix (``<prefix>uploads/<tenant>/<job_id>/...``)
and enqueue an ingest job (``<prefix>queue/<job_id>.json``) that the
sandboxed ``kosha-ingest-worker`` (#629) processes using ``kosha_client.ingest``.
``ingest_status`` reads ``<prefix>jobs/<tenant>/<job_id>.json`` and reports
per-file progress and errors.

No Kosha API key is ever written to S3: in hosted OAuth mode the job carries
only the caller's OAuth ``grant`` id, which the worker swaps for the tenant
key on demand via the account service's grant exchange.
"""

from __future__ import annotations

import datetime as _dt
import json
import os
import re
import shlex
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Protocol

from .ingest import MIME_TYPES
from .native import KoshaConfigError

UPLOAD_EXPIRY_SECS = 900  # 15 minutes
DEFAULT_MAX_FILE_BYTES = 50 << 20  # 50 MiB per file
DEFAULT_MAX_JOB_BYTES = 500 << 20  # 500 MiB total per job
DEFAULT_MAX_FILES_PER_JOB = 100
DEFAULT_UPLOAD_PREFIX = "ingest/"
DEFAULT_UPLOAD_SOURCE = "kosha-mcp-upload"

TERMINAL_FILE_STATUSES = frozenset({"indexed", "unchanged", "failed", "expired"})
TERMINAL_JOB_STATUSES = frozenset({"completed", "completed_with_errors", "failed"})

_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


class JobNotFoundError(Exception):
    """Raised when a job id does not exist for the requesting tenant."""


@dataclass(frozen=True)
class ObjectMeta:
    size_bytes: int
    last_modified: float


class UploadStore(Protocol):
    """Minimal object-store contract shared by ``IngestJobManager`` and ``IngestWorker``."""

    def presign_put(
        self,
        key: str,
        *,
        content_type: str,
        expires_in: int = UPLOAD_EXPIRY_SECS,
        content_length: int | None = None,
    ) -> str: ...

    def put_json(self, key: str, payload: dict[str, Any]) -> None: ...

    def get_json(self, key: str) -> dict[str, Any] | None: ...

    def head_object(self, key: str) -> ObjectMeta | None: ...

    def get_object_bytes(self, key: str, max_bytes: int) -> bytes: ...

    def delete_object(self, key: str) -> None: ...

    def list_keys(self, prefix: str) -> list[str]: ...

    def enqueue_notification(self, payload: dict[str, Any]) -> None: ...


class S3UploadStore:
    """AWS S3 (and optional SQS) implementation of ``UploadStore``."""

    def __init__(
        self,
        bucket: str,
        *,
        region: str | None = None,
        endpoint_url: str | None = None,
        sqs_queue_url: str | None = None,
        s3_client: Any = None,
        sqs_client: Any = None,
    ) -> None:
        if not bucket:
            raise KoshaConfigError("S3UploadStore requires a non-empty bucket name")
        self.bucket = bucket
        self.region = region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"
        self.endpoint_url = endpoint_url
        self.sqs_queue_url = sqs_queue_url
        if s3_client is None:
            import boto3
            from botocore.config import Config

            s3_client = boto3.client(
                "s3",
                region_name=self.region,
                endpoint_url=endpoint_url,
                config=Config(signature_version="s3v4"),
            )
        self._s3 = s3_client
        if sqs_client is None and sqs_queue_url:
            import boto3

            sqs_client = boto3.client("sqs", region_name=self.region, endpoint_url=endpoint_url)
        self._sqs = sqs_client

    def presign_put(
        self,
        key: str,
        *,
        content_type: str,
        expires_in: int = UPLOAD_EXPIRY_SECS,
        content_length: int | None = None,
    ) -> str:
        params: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": key,
            "ContentType": content_type,
        }
        if content_length is not None:
            params["ContentLength"] = int(content_length)
        return self._s3.generate_presigned_url(
            ClientMethod="put_object",
            Params=params,
            ExpiresIn=int(expires_in),
            HttpMethod="PUT",
        )

    def put_json(self, key: str, payload: dict[str, Any]) -> None:
        self._s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json",
        )

    def get_json(self, key: str) -> dict[str, Any] | None:
        try:
            resp = self._s3.get_object(Bucket=self.bucket, Key=key)
        except Exception as e:  # noqa: BLE001
            if _is_s3_not_found(e):
                return None
            raise
        raw = resp["Body"].read()
        return json.loads(raw.decode("utf-8"))

    def head_object(self, key: str) -> ObjectMeta | None:
        try:
            resp = self._s3.head_object(Bucket=self.bucket, Key=key)
        except Exception as e:  # noqa: BLE001
            if _is_s3_not_found(e):
                return None
            raise
        lm = resp.get("LastModified")
        ts = lm.timestamp() if hasattr(lm, "timestamp") else time.time()
        return ObjectMeta(size_bytes=int(resp.get("ContentLength", 0)), last_modified=ts)

    def get_object_bytes(self, key: str, max_bytes: int) -> bytes:
        resp = self._s3.get_object(Bucket=self.bucket, Key=key)
        body = resp["Body"]
        chunks: list[bytes] = []
        total = 0
        try:
            while True:
                chunk = body.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise ValueError(f"uploaded object exceeds max size of {max_bytes} bytes")
                chunks.append(chunk)
        finally:
            if hasattr(body, "close"):
                body.close()
        return b"".join(chunks)

    def delete_object(self, key: str) -> None:
        try:
            self._s3.delete_object(Bucket=self.bucket, Key=key)
        except Exception as e:  # noqa: BLE001
            if not _is_s3_not_found(e):
                raise

    def list_keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        token: str | None = None
        while True:
            kwargs: dict[str, Any] = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self._s3.list_objects_v2(**kwargs)
            for item in resp.get("Contents") or []:
                keys.append(item["Key"])
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
        return sorted(keys)

    def enqueue_notification(self, payload: dict[str, Any]) -> None:
        if self._sqs is not None and self.sqs_queue_url:
            self._sqs.send_message(
                QueueUrl=self.sqs_queue_url,
                MessageBody=json.dumps(payload, separators=(",", ":")),
            )


class LocalUploadStore:
    """In-memory (or local directory) ``UploadStore`` for tests and local dev."""

    def __init__(
        self,
        root: str | os.PathLike | None = None,
        *,
        base_url: str = "https://uploads.kosha.test",
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._root = Path(root) if root is not None else None
        self._base_url = base_url.rstrip("/")
        self._clock = clock
        self._lock = threading.Lock()
        self._objects: dict[str, tuple[bytes, float]] = {}
        self.presigned_calls: list[dict[str, Any]] = []
        self.notifications: list[dict[str, Any]] = []

    def presign_put(
        self,
        key: str,
        *,
        content_type: str,
        expires_in: int = UPLOAD_EXPIRY_SECS,
        content_length: int | None = None,
    ) -> str:
        self.presigned_calls.append(
            {
                "key": key,
                "content_type": content_type,
                "expires_in": expires_in,
                "content_length": content_length,
            }
        )
        qs = f"X-Amz-Expires={int(expires_in)}&Content-Type={content_type}"
        if content_length is not None:
            qs += f"&Content-Length={int(content_length)}"
        return f"{self._base_url}/{key}?{qs}"

    def put_bytes(self, key: str, data: bytes) -> None:
        now = self._clock()
        if self._root is not None:
            target = self._root / key
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            return
        with self._lock:
            self._objects[key] = (bytes(data), now)

    def put_json(self, key: str, payload: dict[str, Any]) -> None:
        self.put_bytes(key, json.dumps(payload, separators=(",", ":")).encode("utf-8"))

    def get_json(self, key: str) -> dict[str, Any] | None:
        meta = self.head_object(key)
        if meta is None:
            return None
        raw = self.get_object_bytes(key, max_bytes=max(meta.size_bytes, 1))
        return json.loads(raw.decode("utf-8"))

    def head_object(self, key: str) -> ObjectMeta | None:
        if self._root is not None:
            target = self._root / key
            if not target.is_file():
                return None
            st = target.stat()
            return ObjectMeta(size_bytes=st.st_size, last_modified=st.st_mtime)
        with self._lock:
            hit = self._objects.get(key)
            if hit is None:
                return None
            return ObjectMeta(size_bytes=len(hit[0]), last_modified=hit[1])

    def get_object_bytes(self, key: str, max_bytes: int) -> bytes:
        if self._root is not None:
            target = self._root / key
            data = target.read_bytes()
        else:
            with self._lock:
                hit = self._objects.get(key)
                if hit is None:
                    raise FileNotFoundError(key)
                data = hit[0]
        if len(data) > max_bytes:
            raise ValueError(f"uploaded object exceeds max size of {max_bytes} bytes")
        return data

    def delete_object(self, key: str) -> None:
        if self._root is not None:
            target = self._root / key
            if target.exists():
                target.unlink()
            return
        with self._lock:
            self._objects.pop(key, None)

    def list_keys(self, prefix: str) -> list[str]:
        if self._root is not None:
            if not self._root.exists():
                return []
            out = []
            for p in self._root.rglob("*"):
                if p.is_file():
                    rel = p.relative_to(self._root).as_posix()
                    if rel.startswith(prefix):
                        out.append(rel)
            return sorted(out)
        with self._lock:
            return sorted(k for k in self._objects if k.startswith(prefix))

    def enqueue_notification(self, payload: dict[str, Any]) -> None:
        self.notifications.append(payload)


def _is_s3_not_found(err: Exception) -> bool:
    resp = getattr(err, "response", None)
    if isinstance(resp, dict):
        code = str((resp.get("Error") or {}).get("Code") or "")
        status = int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0)
        if code in ("404", "NoSuchKey", "NotFound") or status == 404:
            return True
    return False


def safe_tenant_prefix(tenant: str) -> str:
    """Sanitize a tenant identifier for use as an S3 key path segment."""
    if not isinstance(tenant, str) or not tenant.strip():
        raise KoshaConfigError("tenant identifier is required for file uploads")
    cleaned = _SAFE_SEGMENT_RE.sub("_", tenant.strip()).strip("._")
    if not cleaned:
        raise KoshaConfigError(f"invalid tenant identifier: {tenant!r}")
    return cleaned


def normalize_upload_path(raw: str) -> str:
    """Normalize a target Kosha document path, rejecting traversal or empty names."""
    if not isinstance(raw, str) or not raw.strip() or "\x00" in raw:
        raise KoshaConfigError(f"invalid file path: {raw!r}")
    parts = [p for p in raw.replace("\\", "/").split("/") if p]
    if not parts or any(p in (".", "..") for p in parts):
        raise KoshaConfigError(f"invalid file path (must not contain '.' or '..'): {raw!r}")
    return str(PurePosixPath("/") / PurePosixPath(*parts))


def _iso_utc(ts: float) -> str:
    return _dt.datetime.fromtimestamp(ts, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _safe_filename(path: str) -> str:
    name = PurePosixPath(path).name
    cleaned = _SAFE_SEGMENT_RE.sub("_", name)
    return cleaned or "file"


def summarize_job(job: dict[str, Any]) -> dict[str, Any]:
    """Build the public ``ingest_status`` response for a job record."""
    files_out: list[dict[str, Any]] = []
    counts = {
        "total": 0,
        "awaiting_upload": 0,
        "processing": 0,
        "indexed": 0,
        "unchanged": 0,
        "failed": 0,
        "expired": 0,
    }
    for entry in job.get("files") or []:
        st = entry.get("status", "awaiting_upload")
        counts["total"] += 1
        if st in counts:
            counts[st] += 1
        item: dict[str, Any] = {"path": entry["path"], "status": st}
        if entry.get("page_count") is not None:
            item["page_count"] = entry["page_count"]
        if entry.get("scanned") is not None:
            item["scanned"] = entry["scanned"]
        if entry.get("error"):
            item["error"] = entry["error"]
        files_out.append(item)
    return {
        "job_id": job["job_id"],
        "index": job["index"],
        "status": job.get("status", "pending"),
        "created_at": _iso_utc(float(job["created_at"])),
        "updated_at": _iso_utc(float(job["updated_at"])),
        "summary": counts,
        "files": files_out,
    }


def compute_job_status(files: list[dict[str, Any]]) -> str:
    """Derive overall job status from per-file statuses."""
    statuses = [f.get("status", "awaiting_upload") for f in files]
    if not statuses:
        return "completed"
    if all(s in TERMINAL_FILE_STATUSES for s in statuses):
        ok = sum(1 for s in statuses if s in ("indexed", "unchanged"))
        bad = sum(1 for s in statuses if s in ("failed", "expired"))
        if bad == 0:
            return "completed"
        if ok == 0:
            return "failed"
        return "completed_with_errors"
    if any(s != "awaiting_upload" for s in statuses):
        return "running"
    return "pending"


class IngestJobManager:
    """Creates signed upload jobs and reads per-tenant ingest status."""

    def __init__(
        self,
        store: UploadStore,
        *,
        prefix: str = DEFAULT_UPLOAD_PREFIX,
        expiry_secs: int = UPLOAD_EXPIRY_SECS,
        max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
        max_job_bytes: int = DEFAULT_MAX_JOB_BYTES,
        max_files_per_job: int = DEFAULT_MAX_FILES_PER_JOB,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.store = store
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""
        self.expiry_secs = int(expiry_secs)
        self.max_file_bytes = int(max_file_bytes)
        self.max_job_bytes = int(max_job_bytes)
        self.max_files_per_job = int(max_files_per_job)
        self._clock = clock

    def job_key(self, tenant: str, job_id: str) -> str:
        safe_job = _SAFE_SEGMENT_RE.sub("", job_id)
        if not safe_job or safe_job != job_id:
            raise KoshaConfigError(f"invalid job_id: {job_id!r}")
        return f"{self.prefix}jobs/{safe_tenant_prefix(tenant)}/{safe_job}.json"

    def queue_key(self, job_id: str) -> str:
        return f"{self.prefix}queue/{job_id}.json"

    def upload_key(self, tenant: str, job_id: str, idx: int, path: str) -> str:
        return f"{self.prefix}uploads/{safe_tenant_prefix(tenant)}/{job_id}/{idx:04d}/{_safe_filename(path)}"

    def create_upload_job(
        self,
        *,
        tenant: str,
        index: str,
        files: list[dict[str, Any] | str],
        grant: str | None = None,
        per_page: bool = False,
        force: bool = False,
        source: str = DEFAULT_UPLOAD_SOURCE,
    ) -> dict[str, Any]:
        """Validate ``files``, mint 15-minute signed PUT URLs under the
        tenant's prefix, persist the job manifest, and enqueue it."""
        if not isinstance(index, str) or not index.strip():
            raise KoshaConfigError("upload_files: `index` must be a non-empty string")
        if not isinstance(files, list) or not files:
            raise KoshaConfigError("upload_files: `files` must be a non-empty list")
        if len(files) > self.max_files_per_job:
            raise KoshaConfigError(
                f"upload_files: at most {self.max_files_per_job} files per job (got {len(files)})"
            )

        safe_tenant = safe_tenant_prefix(tenant)
        now = self._clock()
        expires_at = now + self.expiry_secs
        job_id = "ing_" + uuid.uuid4().hex[:16]

        seen_paths: set[str] = set()
        total_bytes = 0
        job_files: list[dict[str, Any]] = []
        uploads_out: list[dict[str, Any]] = []

        for idx, raw_item in enumerate(files):
            if isinstance(raw_item, str):
                raw_path = raw_item
                local_path = raw_item
                size_bytes = None
            elif isinstance(raw_item, dict):
                raw_path = raw_item.get("path", "")
                local_path = raw_item.get("local_path") or raw_path.lstrip("/")
                size_bytes = raw_item.get("size_bytes")
            else:
                raise KoshaConfigError(
                    'upload_files: each file must be a path string or {"path": ..., "size_bytes": ...}'
                )

            norm_path = normalize_upload_path(raw_path)
            if norm_path in seen_paths:
                raise KoshaConfigError(f"upload_files: duplicate path {norm_path!r}")
            seen_paths.add(norm_path)

            suffix = PurePosixPath(norm_path).suffix.lower()
            mime = MIME_TYPES.get(suffix)
            if mime is None:
                supported = ", ".join(sorted(MIME_TYPES))
                raise KoshaConfigError(
                    f"upload_files: unsupported file type {suffix or norm_path!r} (supported: {supported})"
                )

            if size_bytes is not None:
                if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes <= 0:
                    raise KoshaConfigError(f"upload_files: size_bytes for {norm_path!r} must be a positive integer")
                if size_bytes > self.max_file_bytes:
                    raise KoshaConfigError(
                        f"upload_files: {norm_path!r} is {size_bytes} bytes, exceeding the "
                        f"{self.max_file_bytes}-byte per-file limit"
                    )
                total_bytes += size_bytes
                if total_bytes > self.max_job_bytes:
                    raise KoshaConfigError(
                        f"upload_files: total upload size exceeds the {self.max_job_bytes}-byte job limit"
                    )

            s3_key = self.upload_key(safe_tenant, job_id, idx, norm_path)
            url = self.store.presign_put(
                s3_key,
                content_type=mime,
                expires_in=self.expiry_secs,
                content_length=size_bytes,
            )
            curl_cmd = (
                f"curl -fsSL -X PUT -T {shlex.quote(str(local_path))} "
                f"-H {shlex.quote(f'Content-Type: {mime}')} {shlex.quote(url)}"
            )
            job_files.append(
                {
                    "path": norm_path,
                    "s3_key": s3_key,
                    "content_type": mime,
                    "size_bytes": size_bytes,
                    "status": "awaiting_upload",
                    "expires_at": expires_at,
                }
            )
            upload_entry: dict[str, Any] = {
                "path": norm_path,
                "content_type": mime,
                "upload_url": url,
                "curl": curl_cmd,
                "expires_at": _iso_utc(expires_at),
            }
            if size_bytes is not None:
                upload_entry["size_bytes"] = size_bytes
            uploads_out.append(upload_entry)

        j_key = self.job_key(safe_tenant, job_id)
        job_doc: dict[str, Any] = {
            "job_id": job_id,
            "tenant": safe_tenant,
            "grant": grant,
            "index": index.strip(),
            "per_page": bool(per_page),
            "force": bool(force),
            "source": source or DEFAULT_UPLOAD_SOURCE,
            "status": "pending",
            "created_at": now,
            "updated_at": now,
            "expires_at": expires_at,
            "files": job_files,
        }
        self.store.put_json(j_key, job_doc)
        queue_entry = {"job_id": job_id, "tenant": safe_tenant, "job_key": j_key, "enqueued_at": now}
        self.store.put_json(self.queue_key(job_id), queue_entry)
        self.store.enqueue_notification(queue_entry)

        return {
            "job_id": job_id,
            "index": job_doc["index"],
            "status": "pending",
            "expires_in_seconds": self.expiry_secs,
            "max_file_bytes": self.max_file_bytes,
            "uploads": uploads_out,
        }

    def get_status(self, *, tenant: str, job_id: str) -> dict[str, Any]:
        """Return per-file progress and errors for ``job_id`` scoped to ``tenant``."""
        if not isinstance(job_id, str) or not job_id.strip():
            raise KoshaConfigError("ingest_status: `job_id` must be a non-empty string")
        j_key = self.job_key(tenant, job_id.strip())
        job = self.store.get_json(j_key)
        if job is None:
            raise JobNotFoundError(f"ingest job {job_id!r} not found")
        return summarize_job(job)
