# Packed resident index experiment

The [experiment](../crates/kosha-vector-spfresh/src/rabitq/packed) runs
under `cfg(test)` in the vector crate. It measures one immutable segment
with a shared centroid, normalized 1,536-dimensional vectors and top 60
cosine retrieval. The server, segment format and default estimator are
unchanged.

**Use the transposed layout only as a candidate for broad scans.** On this
fixture it won for 6,804 eligible rows. With 815 eligible rows the row-wise
four-bit scorer won. Every nonempty tile evaluates 32 lanes, even when
only one lane can contribute a result.

## Reproduce

```sh
cargo test --locked --release -p kosha-vector-spfresh --lib rabitq::packed
cargo test --locked --release -p kosha-vector-spfresh --lib \
  rabitq::packed::experiment::resident_pipeline -- \
  --exact --ignored --nocapture --test-threads=1
```

Run the ignored test alone. It checks that the process-wide allocation
counter stays flat from filtering through result projection. Index
construction, query rotation and preparation, scratch provisioning, and
the benchmark's bookkeeping can allocate. The total timer includes
query preparation through result projection. It excludes the index build,
scratch provisioning, network, storage and serialization.

The default arm64 build uses NEON. On a compatible x86-64 machine, prefix
the command with `RUSTFLAGS="-C target-cpu=native"` to enable SSSE3 byte
shuffles and BMI2 extraction where available. The choice is made at build
time. Compare against a build without BMI2 on CPUs with slow PEXT.
Generic builds have a portable mask extraction loop and `wide` provides
a fallback for shuffles.

## What gets measured

1. Build three term columns from sorted Kosha `ScoringPosting` entries.
   Each 128-document range independently chooses empty, sparse local
   byte offsets with u32 frequencies, or four 128-bit frequency planes.
   The planes occupy one aligned 64-byte block. Values 15 and above use
   a separate u32 array indexed by the rank of the overflow bit. Directory
   entries and overflow storage are extra.
2. Intersect two terms, exclude a third, then apply permission and deletion
   masks. A word of vector-presence bits and its prefix count map document
   positions to packed rows. The supplied presence flag controls storage.
   A real vector equal to the unit-axis placeholder remains searchable.
3. Encode the same rows with Kosha's RaBitQ encoder in row order and in
   32-lane tiles. The production Popcount4 query planes supply the nibble
   tables and scaling constants. The tables occupy 8 KiB for 2,048 padded
   dimensions, compared with 256 KiB for the float LUT. Two bytes of code
   contribute at most 240 per lane before widening to u16. The full sum
   is at most 30,720. Only eligible lanes reach the candidate buffer.
4. Select 512 candidates and rescore their original vectors. The optional
   progressive variant reads the high nibbles of the int8 column for 512
   rows, reconstructs the full signed int8 values for 256, then reads 96
   float32 originals. Project ID, year and exact term frequency for the
   final winners. Exhaustive search scores every eligible original.

All five paths share the packed filter, row mapping, selection and result
projection. A separate filter timing compares against a three-cursor merge
over predecoded postings driven by vector-bearing documents. Both paths
must produce identical eligibility words. A second reference computes
top 60 independently from the sorted postings and regenerated originals
in the correctness test.

## Local results

Apple M3 Pro, macOS arm64, rustc 1.97.1, release defaults, one thread.
Five runs used the same synthetic data and query seeds. Each used four
warmups followed by 100 measured queries per scope, rotating method order.
Each latency entry is the median of the five corresponding run statistics.
Recall is mean top-60 set overlap with exhaustive float32 scoring.
Worst is the lowest number of correct IDs for an individual query.

| Eligible | Method | Prepare p50 µs | Filter + score p50 µs | Total p50 µs | Total p95 µs | Recall@60 | Worst |
|---:|---|---:|---:|---:|---:|---:|---:|
| 6,804 | Row float LUT | 122 | 1,016 | 1,464 | 3,375 | 98.20% | 50 |
| 6,804 | Row Popcount4 | 20 | 307 | 580 | 1,403 | 98.03% | 49 |
| 6,804 | Packed four-bit | 22 | 103 | 348 | 896 | 98.03% | 49 |
| 6,804 | Packed progressive | 22 | 101 | 425 | 1,005 | 97.83% | 47 |
| 6,804 | Exhaustive | 0 | 1,697 | 1,713 | 4,736 | 100% | 60 |
| 815 | Row float LUT | 119 | 133 | 429 | 799 | 99.95% | 59 |
| 815 | Row Popcount4 | 19 | 48 | 211 | 338 | 99.95% | 59 |
| 815 | Packed four-bit | 21 | 87 | 260 | 547 | 99.95% | 59 |
| 815 | Packed progressive | 21 | 87 | 358 | 593 | 99.38% | 58 |
| 815 | Exhaustive | 0 | 275 | 279 | 497 | 100% | 60 |

The broad packed total ranged from 330 to 383 µs across runs. Its 4.21×
gain over the float LUT includes changing estimators. Holding the estimator
fixed, it was 1.67× faster than row Popcount4 on broad queries and took
23% longer on narrow ones. The packed and row Popcount4 paths returned
identical ordered IDs for every measured query. Progressive refinement
cost more and reduced recall at these budgets.

The 65,573 documents have 9,368 real vectors. Filtering alone took
10.0 vs 91.3 µs for the broad scope and 7.5 vs 60.8 µs for the narrow
scope (packed vs decoded merge). The three term columns used 196,721
logical bytes including the directory and overflow, versus 955,888 bytes
of decoded scoring entries. This comparison excludes vector mapping,
allocator slack, positions and on-disk compression. Transposed codes and
population counts took 2,419,008 bytes. Each real row also needs 6,144
bytes of originals and, for progressive refinement, 1,536 bytes of int8
data plus a scale. The harness retains both code layouts for comparison.

## Scope

This isolates arithmetic and memory layout. It uses synthetic vectors,
fixed term distributions, prebuilt permission masks and a bounded
candidate policy. The same query seeds repeat across runs, so five runs
measure timing variability rather than five independent recall samples.
A deployment decision needs real segment distributions, a memory budget,
multi-segment merging and recall at matched retrieval quality. No
production traffic or customer data is needed to run the experiment.
