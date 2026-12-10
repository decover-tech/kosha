// Paragraph-aware chunking for RAG on Kosha (matches clients/python/kosha_client/rag.py).
import { createHash } from "node:crypto";
import { KoshaConfigError } from "./errors.js";
import { F } from "./filters.js";
import type { Namespace } from "./sdk.js";

export interface ChunkOptions {
  /** Maximum characters per chunk (default: 1500). */
  maxChars?: number;
  /** Overlapping characters carried from the previous chunk (default: 200). */
  overlap?: number;
}

export interface ChunksForOptions extends ChunkOptions {
  text?: string;
  pages?: readonly string[];
  metadata?: Record<string, unknown>;
}

export interface ChunkDocument {
  id: string;
  source: string;
  chunk: number;
  text: string;
  page?: number;
  [key: string]: unknown;
}

export interface IndexChunksResult {
  source: string;
  chunks: number;
  deleted: number;
}

const PARAGRAPH_RE = /\n\s*\n/;
const SENTENCE_RE = /(?<=[.!?])\s+/;

function tail(text: string, overlap: number, room: number): string {
  const n = Math.min(overlap, room);
  if (n <= 0) return "";
  const slice = text.slice(-n);
  const cut = slice.indexOf(" ");
  return cut >= 0 && cut < slice.length - 1 ? slice.slice(cut + 1) : slice;
}

/**
 * Packs paragraphs of `text` into chunks of at most `maxChars` characters,
 * carrying up to `overlap` trailing characters (cut at a word boundary) into
 * the next chunk so facts spanning boundaries stay intact.
 */
export function chunkText(text: string, opts: ChunkOptions = {}): string[] {
  const maxChars = opts.maxChars ?? 1500;
  const overlap = opts.overlap ?? 200;
  if (!Number.isInteger(maxChars) || maxChars < 1 || !Number.isInteger(overlap) || overlap < 0 || overlap >= maxChars) {
    throw new KoshaConfigError("chunkText needs integer maxChars >= 1 and 0 <= overlap < maxChars");
  }
  const pieces: string[] = [];
  for (const rawPara of text.split(PARAGRAPH_RE)) {
    const para = rawPara.trim().replace(/\s+/g, " ");
    if (!para) continue;
    if (para.length <= maxChars) {
      pieces.push(para);
      continue;
    }
    for (let sentence of para.split(SENTENCE_RE)) {
      while (sentence.length > maxChars) {
        pieces.push(sentence.slice(0, maxChars));
        sentence = sentence.slice(maxChars);
      }
      if (sentence) pieces.push(sentence);
    }
  }
  const chunks: string[] = [];
  let current = "";
  for (const piece of pieces) {
    let sep = current ? "\n\n" : "";
    if (current && current.length + sep.length + piece.length > maxChars) {
      chunks.push(current);
      current = tail(current, overlap, maxChars - piece.length - 2);
      sep = current ? "\n\n" : "";
    }
    current += sep + piece;
  }
  if (current) chunks.push(current);
  return chunks;
}

/** Stable document id for the `n`-th chunk (0-based) of `source`. */
export function chunkId(source: string, n: number): string {
  const digest = createHash("sha256").update(source, "utf8").digest("hex").slice(0, 24);
  return `c_${digest}_${n}`;
}

/**
 * Builds ordinary chunk documents for one source (either `text` or `pages`).
 * Pages are chunked separately so each chunk cites its 1-based `page`.
 */
export function chunksFor(source: string, opts: ChunksForOptions): ChunkDocument[] {
  if (!source) throw new KoshaConfigError("chunksFor needs a non-empty source identifier");
  const hasText = opts.text !== undefined;
  const hasPages = opts.pages !== undefined;
  if (hasText === hasPages) {
    throw new KoshaConfigError("chunksFor needs exactly one of text or pages");
  }
  const pageTexts = hasPages ? [...opts.pages!] : [opts.text!];
  const docs: ChunkDocument[] = [];
  for (let idx = 0; idx < pageTexts.length; idx++) {
    const pageNo = idx + 1;
    for (const chunk of chunkText(pageTexts[idx]!, opts)) {
      const doc: ChunkDocument = {
        ...(opts.metadata ?? {}),
        id: chunkId(source, docs.length),
        source,
        chunk: docs.length,
        text: chunk,
        ...(hasPages ? { page: pageNo } : {}),
      };
      docs.push(doc);
    }
  }
  return docs;
}

/**
 * Chunks `source` and upserts it into `namespace` via the public SDK contract.
 * Re-indexing replaces existing chunks by stable id and deletes stale chunks
 * past the new chunk count.
 */
export async function indexChunks(
  namespace: Namespace,
  source: string,
  opts: ChunksForOptions,
): Promise<IndexChunksResult> {
  const docs = chunksFor(source, opts);
  const typed = namespace.withOptions({ types: { source: "keyword", chunk: "integer", page: "integer" } });
  if (docs.length > 0) {
    await typed.upsert(docs);
  }
  const stale = await typed.deleteWhere(
    F.allOf(F.eq("source", source), F.range("chunk", { gte: docs.length })),
  );
  return { source, chunks: docs.length, deleted: stale.deleted };
}
