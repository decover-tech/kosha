"""Chunking for retrieval-augmented generation (#696).

``chunk_text`` packs paragraphs into chunks of at most ``max_chars`` with
``overlap`` characters carried over; ``chunks_for`` turns a source (its text,
its pages, or a file) into documents with stable ids; ``index_chunks``
writes them and deletes the source's chunks a shorter re-ingest left behind::

    from kosha_client import Kosha
    from kosha_client.rag import index_chunks

    docs = Kosha().namespace("rag")
    index_chunks(docs, "handbook.pdf", path="handbook.pdf")   # page-aware
    hits = docs.search("how many vacation days?", operator="or", limit=5)["hits"]
"""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Sequence
from typing import Any

from .native import KoshaConfigError

__all__ = ["chunk_text", "chunks_for", "index_chunks", "chunk_id"]

_PARAGRAPH = re.compile(r"\n\s*\n")
_SENTENCE = re.compile(r"(?<=[.!?])\s+")


def chunk_text(text: str, max_chars: int = 1500, overlap: int = 200) -> list[str]:
    """Pack ``text``'s paragraphs into chunks of at most ``max_chars``.

    Paragraphs (blank-line separated) are kept whole when they fit; a longer
    one is split at sentence ends, then at ``max_chars``. Each chunk after the
    first starts with up to ``overlap`` characters from the end of the one
    before it, cut at a word boundary, so a fact spanning a boundary is in
    one chunk."""
    if max_chars < 1 or not 0 <= overlap < max_chars:
        raise KoshaConfigError("chunk_text needs max_chars >= 1 and 0 <= overlap < max_chars")
    pieces: list[str] = []
    for para in _PARAGRAPH.split(text):
        para = " ".join(para.split())
        if not para:
            continue
        if len(para) <= max_chars:
            pieces.append(para)
            continue
        for sentence in _SENTENCE.split(para):
            while len(sentence) > max_chars:
                pieces.append(sentence[:max_chars])
                sentence = sentence[max_chars:]
            if sentence:
                pieces.append(sentence)
    chunks: list[str] = []
    current = ""
    for piece in pieces:
        sep = "\n\n" if current else ""
        if current and len(current) + len(sep) + len(piece) > max_chars:
            chunks.append(current)
            current = _tail(current, overlap, max_chars - len(piece) - 2)
            sep = "\n\n" if current else ""
        current += sep + piece
    if current:
        chunks.append(current)
    return chunks


def _tail(text: str, overlap: int, room: int) -> str:
    n = min(overlap, room)
    if n <= 0:
        return ""
    tail = text[-n:]
    cut = tail.find(" ")
    return tail[cut + 1 :] if 0 <= cut < len(tail) - 1 else tail


def chunk_id(source: str, n: int) -> str:
    """The stable id of ``source``'s ``n``-th chunk (0-based)."""
    return f"c_{hashlib.sha256(source.encode()).hexdigest()[:24]}_{n}"


def chunks_for(
    source: str,
    text: str | None = None,
    *,
    pages: Sequence[str] | None = None,
    path: str | os.PathLike | None = None,
    max_chars: int = 1500,
    overlap: int = 200,
    metadata: dict | None = None,
) -> list[dict]:
    """The chunk documents of one source: exactly one of ``text``, ``pages``
    (one string per page) or ``path`` (a PDF, DOCX, HTML, Markdown or text
    file; needs ``kosha-client[ingest]`` for PDF and DOCX).

    Each document is ``{"id", "source", "chunk", "text"}`` plus ``page`` (1-based)
    when the source has pages, plus ``metadata``. Pages are chunked
    separately, so every chunk cites one page."""
    if sum(x is not None for x in (text, pages, path)) != 1:
        raise KoshaConfigError("chunks_for needs exactly one of text=, pages= or path=")
    paged = pages is not None
    if path is not None:
        from .ingest import extract

        pages = extract(path).pages
        paged = len(pages) > 1 or str(path).lower().endswith((".pdf", ".docx"))
    page_texts = list(pages) if pages is not None else [text or ""]
    docs: list[dict] = []
    for page_no, page_text in enumerate(page_texts, start=1):
        for chunk in chunk_text(page_text, max_chars, overlap):
            doc = {**(metadata or {}), "id": chunk_id(source, len(docs)), "source": source, "chunk": len(docs), "text": chunk}
            if paged:
                doc["page"] = page_no
            docs.append(doc)
    return docs


def index_chunks(namespace: Any, source: str, text: str | None = None, **options: Any) -> dict:
    """Chunk one source (see ``chunks_for``) and write it to ``namespace`` (a
    ``Kosha`` ``Namespace``). Re-indexing a source replaces its chunks: ids
    are stable, and chunks past the new count are deleted.

    Returns ``{"source", "chunks", "deleted"}``."""
    docs = chunks_for(source, text, **options)
    if docs:
        namespace.with_options(types={"source": "keyword", "chunk": "integer", "page": "integer"}).upsert(docs)
    stale = namespace.delete_where({"bool": {"must": [{"term": {"source": source}}, {"range": {"chunk": {"gte": str(len(docs))}}}]}})
    return {"source": source, "chunks": len(docs), "deleted": stale.get("deleted", 0)}
