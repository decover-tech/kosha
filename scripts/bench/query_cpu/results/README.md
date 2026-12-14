# Local before/after observations

**Contended host: not an isolated capacity benchmark.** During the final run, other Python processes competed for CPU and a diagnostic snapshot showed 84.1% memory utilization. Throughput differed substantially from earlier exploratory runs. These observations do not establish production gains or pass a performance acceptance gate. Repeat on an idle/dedicated host before relying on the percentages.

Baseline: #1005 merge `42ee8dc3`. After: this PR, including admission before worker lanes. Release/default features, Rust 1.97.1, macOS 26.5.2 ARM64, 11 logical CPUs. Three repeats, 3 seconds per cell, alternating case order. See [protocol](../README.md) and [raw data](local-2026-12-13.json).

241,655 completed queries; zero errors or result mismatches. Values are medians of three runs; brackets show the min–max CPU/query range. p99 is a median of per-run percentiles, not a pooled percentile. CPU is server process CPU ms per successful query. Changes are after / before − 1.

| Workload | Clients | CPU ms before [range] | CPU ms after [range] | CPU change | QPS before → after | p99 ms before → after |
|---|---:|---:|---:|---:|---:|---:|
| bm25 | 1 | 2.43 [2.31–2.50] | 1.99 [1.91–2.07] | -18.1% | 146 → 300 | 30.65 → 16.24 |
| bm25 | 4 | 2.15 [2.02–2.15] | 1.71 [1.69–1.74] | -20.4% | 640 → 822 | 31.26 → 17.76 |
| bm25 | 16 | 2.45 [2.43–2.47] | 1.70 [1.68–1.77] | -30.5% | 1369 → 1367 | 71.85 → 59.62 |
| bm25 | 32 | 2.49 [2.22–2.49] | 1.67 [1.65–1.79] | -33.1% | 1679 → 1382 | 154.10 → 76.99 |
| filtered | 1 | 2.41 [2.35–2.43] | 2.07 [2.05–2.09] | -14.0% | 230 → 305 | 24.83 → 12.48 |
| filtered | 4 | 2.14 [2.11–2.26] | 1.68 [1.67–1.71] | -21.6% | 630 → 848 | 34.85 → 15.75 |
| filtered | 16 | 2.44 [2.38–2.46] | 1.73 [1.71–1.78] | -29.3% | 1380 → 1374 | 72.31 → 64.96 |
| filtered | 32 | 2.42 [2.35–2.46] | 1.68 [1.64–1.70] | -30.4% | 1595 → 1421 | 161.18 → 69.77 |
| vector | 1 | 2.35 [2.31–2.40] | 1.94 [1.91–2.05] | -17.2% | 158 → 304 | 51.24 → 14.56 |
| vector | 4 | 2.17 [2.01–2.24] | 1.69 [1.61–1.77] | -22.1% | 575 → 959 | 44.87 → 15.22 |
| vector | 16 | 2.56 [2.49–2.60] | 1.82 [1.64–1.89] | -29.0% | 1395 → 1293 | 84.54 → 68.48 |
| vector | 32 | 2.51 [2.50–2.60] | 1.76 [1.58–1.93] | -30.0% | 895 → 1267 | 378.37 → 99.21 |
| hybrid | 1 | 3.07 [3.01–3.15] | 2.79 [2.69–2.80] | -8.9% | 135 → 220 | 45.61 → 19.20 |
| hybrid | 4 | 2.75 [2.69–2.85] | 2.38 [2.29–2.56] | -13.5% | 406 → 540 | 88.06 → 24.78 |
| hybrid | 16 | 3.04 [2.94–3.10] | 2.26 [2.23–2.35] | -25.8% | 574 → 971 | 311.09 → 77.83 |
| hybrid | 32 | 2.95 [2.93–2.95] | 2.23 [2.21–2.25] | -24.4% | 651 → 1012 | 943.05 → 96.85 |

Observed median CPU/query is 9–33% lower across these cells, but external load prevents attributing that percentage confidently to the code alone. Throughput is mixed: BM25/filtered at 32 clients falls 18%/11%, and vector at 16 clients falls 7%; other cells increase. p99 falls in this run, but neither those gains nor the earlier exploratory latency regressions should be generalized from a busy laptop.

The changes preserve explicit scheduling overrides. The new defaults favor bounded CPU execution, and need workload-specific rollout validation. This report measures the combined change, not individual optimization contributions. No cold S3, larger vector dimensions, or multi-tenant load was measured. A dedicated-host rerun should use longer cells, control background work, and report repeat dispersion alongside CPU/query, throughput, latency, and errors.
