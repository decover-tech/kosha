# Preserving vector scores while improving SIMD code generation

The default f32 dot product, squared Euclidean distance and i8 posting scorer all accumulate eight independent lanes. Each reduces the lanes in the same pairwise order, adds the scalar tail and, for i8, applies the document scale last. Keeping this order protects close rankings and the error bounds used for pruning.

The shared `point::reduce8` helper stays out of line on x86-64. This gives LLVM a loop that consumes consecutive elements without trying to group lanes for the final reduction at each iteration. Other architectures inline the original arithmetic. The default build keeps its CPU baseline. There is no query quantization, new unsafe code, runtime switch or change to stored vectors.

## What was verified

Cross-compiling the release library with Rust 1.97.1 for Linux x86-64 produced the following instructions in the main accumulation loops. Compiler changes can affect this result.

| Build | Before | After |
| --- | --- | --- |
| Generic x86-64 | Input shuffles and 128-bit accumulators | Contiguous 128-bit accumulators |
| x86-64-v3 | 128-bit accumulation even in the AVX2 build | 256-bit `vaddps` and `vmulps` for all three kernels, with `vpmovsxbd` for signed bytes |

These observations establish instruction selection only. Timings on the deployment CPU are still needed. A call per vector can cost more than the removed shuffles at small dimensions.

## Reproduce

Run the same benchmark harness against both library revisions on the same idle host. The `posting_scores` group uses 256 cached entries at 64, 384, 1024, 1536 and 3072 dimensions. Quantization happens outside the measured loop. Copy the updated benchmark file to the baseline checkout for the comparison.

```sh
cargo test --locked --release -p kosha-vector-spfresh --lib posting_kernels_preserve_score_bits
cargo bench --locked -p kosha-vector-spfresh --bench distance_kernels -- posting_scores
cargo rustc --locked --release -p kosha-vector-spfresh --lib --target x86_64-unknown-linux-gnu -- --emit=asm
```

On an x86-64-v3 capable host, repeat the comparisons with the same compiler and these flags.

```sh
export RUSTFLAGS="-C target-cpu=x86-64-v3"
cargo test --locked --release -p kosha-vector-spfresh --lib posting_kernels_preserve_score_bits
cargo bench --locked -p kosha-vector-spfresh --bench distance_kernels -- posting_scores
cargo rustc --locked --release -p kosha-vector-spfresh --lib --target x86_64-unknown-linux-gnu -- --emit=asm
```

Inspect the newest `target/x86_64-unknown-linux-gnu/release/deps/kosha_vector_spfresh-*.s` file for `dot_i8`, `dot` and `l2_squared`. Compare latency within each CPU target to isolate the code change. Then replay filtered queries with identical probe budgets and warm decoded postings, bypass result reuse, and compare ordered IDs, scores, exact reads, CPU time and wall-clock p50/p95. The kernel benchmark excludes filters, candidate selection, metadata and network costs.
