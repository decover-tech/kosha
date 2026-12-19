# syntax=docker/dockerfile:1
# Build from the repository root. Private snapshots never enter this image.
FROM rust:1.97.1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
RUN cargo build --locked --release -p kosha-query --features shard-replay --example shard_worker

FROM python:3.12-slim-bookworm
WORKDIR /replay
COPY --from=build /src/target/release/examples/shard_worker /replay/shard_worker
COPY tools/shard-replay/packed.py tools/shard-replay/replay.py tools/shard-replay/snapshot.py \
     tools/shard-replay/packed-cases.jsonl tools/shard-replay/test_packed.py ./
USER 65532:65532
RUN python3 -B test_packed.py /replay/shard_worker
ENTRYPOINT ["python3", "-B", "/replay/packed.py", "/replay/shard_worker"]
