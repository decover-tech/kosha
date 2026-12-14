# syntax=docker/dockerfile:1

# cargo-chef splits dependency compilation from app compilation so GHA/buildx
# layer cache stays hot across source-only changes.

# ---------- Planner (recipe) ----------
FROM lukemathwalker/cargo-chef:0.1.77-rust-1.97.1-slim-bookworm AS chef
WORKDIR /app

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# ---------- Build ----------
FROM chef AS builder

# `make` builds jemalloc, the server's global allocator (tikv-jemalloc-sys).
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler make \
    && rm -rf /var/lib/apt/lists/*

# Optional RUSTFLAGS for experiments (e.g. --build-arg
# KOSHA_RUSTFLAGS="-C target-cpu=x86-64-v3"); the benchmark workflow sets it
# from its rustflags input. Empty (the default) leaves RUSTFLAGS unset, so
# the build is the same as without the arg. Applied to the dependency cook
# too, so the cooked layer matches the final build flags.
ARG KOSHA_RUSTFLAGS=""

COPY --from=planner /app/recipe.json recipe.json
RUN if [ -n "$KOSHA_RUSTFLAGS" ]; then export RUSTFLAGS="$KOSHA_RUSTFLAGS"; fi \
    && for attempt in 1 2 3; do \
        cargo chef cook --release --locked --recipe-path recipe.json \
            --package kosha-server --features migrate,onnx,cjk && break; \
        [ "$attempt" -lt 3 ] || exit 1; \
        echo "cargo chef cook failed (attempt $attempt); retrying in $((attempt * 10))s..." >&2; \
        sleep $((attempt * 10)); \
    done

COPY . .
RUN if [ -n "$KOSHA_RUSTFLAGS" ]; then export RUSTFLAGS="$KOSHA_RUSTFLAGS"; fi \
    && cargo build --release --locked --package kosha-server --features migrate,onnx,cjk

# ---------- Embedding models (#691, #950) ----------
# Bundled ONNX sentence-embedding models, pinned by revision and checksum.
# Served by the onnx provider when KOSHA_EMBEDDING_PROVIDERS includes onnx;
# inert otherwise. Both graphs output per-token vectors, hence "pooling": "mean".
# - all-MiniLM-L6-v2 (Apache-2.0): English, 384 dims.
# - multilingual-e5-small (MIT): 100+ languages (incl. Sinhala & Tamil), 384 dims,
#   expects "query: " / "passage: " prefixes via query_prefix / document_prefix.
FROM debian:bookworm-slim AS model
ARG MINILM_REV=1110a243fdf4706b3f48f1d95db1a4f5529b4d41
ARG E5_SMALL_REV=614241f622f53c4eeff9890bdc4f31cfecc418b3
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /models/all-minilm-l6-v2 && cd /models/all-minilm-l6-v2 \
    && base="https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/$MINILM_REV" \
    && curl -fsSL --retry 3 -o model.onnx "$base/onnx/model.onnx" \
    && curl -fsSL --retry 3 -o tokenizer.json "$base/tokenizer.json" \
    && printf '%s  %s\n' \
        6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452 model.onnx \
        be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037 tokenizer.json \
        | sha256sum -c -
RUN mkdir -p /models/multilingual-e5-small && cd /models/multilingual-e5-small \
    && base="https://huggingface.co/intfloat/multilingual-e5-small/resolve/$E5_SMALL_REV" \
    && curl -fsSL --retry 3 -o model.onnx "$base/onnx/model.onnx" \
    && curl -fsSL --retry 3 -o tokenizer.json "$base/onnx/tokenizer.json" \
    && printf '%s  %s\n' \
        ca456c06b3a9505ddfd9131408916dd79290368331e7d76bb621f1cba6bc8665 model.onnx \
        0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39 tokenizer.json \
        | sha256sum -c -

# ---------- Runtime ----------
FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 kosha \
    # Pre-create the default KOSHA_DATA_DIR owned by the runtime user: a
    # named volume mounted here (docker-compose.yml) copies this ownership,
    # whereas a missing dir makes Docker create the volume root-owned and
    # the first flush fails with EACCES.
    && mkdir -p /var/lib/kosha/data \
    && chown -R kosha /var/lib/kosha

# Copy the rarely-changing model weights before the binary so code-only
# commits reuse the cached /models layer across builds, pushes, and rollouts.
COPY --from=model /models /models
COPY --from=builder /app/target/release/kosha-server /usr/local/bin/kosha-server

USER kosha
# 8080 = HTTP/JSON, 50051 = gRPC.
EXPOSE 8080 50051
ENTRYPOINT ["kosha-server"]
