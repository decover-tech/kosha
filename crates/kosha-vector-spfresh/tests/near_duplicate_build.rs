//! Regression tests for #452: an index build (and a runtime insert) over
//! clumps of near-identical vectors must terminate.
//!
//! With such a clump in one oversized posting, a split "succeeds" but
//! Reassign moves both halves back together (every member is nearest the
//! same centroid by a rounding error). `ClusterIndex::rebalance` then split
//! the same posting forever, adding an empty posting per pass; on the 10M
//! MS MARCO build one segment never sealed.

use kosha_vector_spfresh::{mean_vector, ClusterIndex, ClusterIndexConfig, PostingSnapshot};
use std::sync::mpsc;
use std::time::Duration;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn f(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn unit(mut v: Vec<f32>) -> Vec<f32> {
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-12);
    for x in &mut v {
        *x /= n;
    }
    v
}

/// Clumps of up to 700 vectors around random centres, each clump with its
/// own spread from exact duplicates (0) to loose (0.1), shuffled.
fn clumped_corpus(seed: u64, dim: usize, n: usize) -> Vec<(u32, Vec<f32>)> {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut out: Vec<Vec<f32>> = Vec::new();
    let kind = seed % 4;
    while out.len() < n {
        let c: Vec<f32> = unit((0..dim).map(|_| r.f()).collect());
        let size = match kind {
            0 => 1,
            _ => 1 + r.below(700) as usize,
        };
        let sigma = match r.below(5) {
            0 => 0.0,
            1 => 1e-7,
            2 => 1e-5,
            3 => 1e-3,
            _ => 1e-1,
        };
        for _ in 0..size {
            if out.len() >= n {
                break;
            }
            let v: Vec<f32> = c.iter().map(|x| x + sigma * r.f()).collect();
            out.push(if kind == 3 { v } else { unit(v) });
        }
    }
    for i in (1..out.len()).rev() {
        let j = r.below(i as u64 + 1) as usize;
        out.swap(i, j);
    }
    out.into_iter()
        .enumerate()
        .map(|(i, v)| (i as u32, v))
        .collect()
}

/// Runs `work` on its own thread and fails if it has not returned in
/// `secs` seconds (a hang cannot be asserted on from inside it).
fn within<T: Send + 'static>(
    secs: u64,
    what: &str,
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(work());
    });
    rx.recv_timeout(Duration::from_secs(secs))
        .unwrap_or_else(|_| panic!("{what} did not finish in {secs}s"))
}

#[test]
fn build_over_near_duplicate_clumps_terminates_and_keeps_every_vector() {
    // Seeds 31, 81 and 86 never finished before the fix; the rest cover the
    // other corpus kinds.
    let (dim, n) = (24, 6000);
    for seed in [31u64, 81, 86, 0, 1, 2, 3] {
        let vectors = clumped_corpus(seed, dim, n);
        let index = within(120, &format!("build of seed {seed}"), move || {
            ClusterIndex::build(&vectors, ClusterIndexConfig::new(dim)).unwrap()
        });
        let snapshot = index.snapshot();
        let mut ids: Vec<u32> = snapshot
            .iter()
            .flat_map(|p| p.entries.iter().map(|(id, _)| *id))
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, (0..n as u32).collect::<Vec<_>>(), "seed {seed}");
        // The split loop used to add one empty posting per pass.
        assert!(
            snapshot.iter().all(|p| !p.entries.is_empty()),
            "seed {seed}: an empty posting survived the build"
        );
        assert!(
            snapshot.len() <= n,
            "seed {seed}: {} postings for {n} vectors",
            snapshot.len()
        );
    }
}

#[test]
fn inserting_a_near_duplicate_clump_terminates() {
    // The runtime path splits through Reassign's cascade, not through
    // `rebalance`. It was not affected by #452; this pins that a clump of
    // near-identical inserts neither hangs nor trips `MAX_CASCADE_DEPTH`.
    let dim = 24;
    let index = within(120, "inserts", move || {
        let mut r = Rng(0xC0FF_EE11);
        let seedlings: Vec<(u32, Vec<f32>)> = (0..400u32)
            .map(|i| (i, unit((0..dim).map(|_| r.f()).collect())))
            .collect();
        let mut index = ClusterIndex::build(&seedlings, ClusterIndexConfig::new(dim)).unwrap();
        let centre: Vec<f32> = unit((0..dim).map(|_| r.f()).collect());
        for (i, sigma) in [0.0f32, 1e-7, 1e-5].into_iter().enumerate() {
            for j in 0..600u32 {
                let v: Vec<f32> = centre.iter().map(|x| x + sigma * r.f()).collect();
                index.insert(1000 + i as u32 * 1000 + j, unit(v)).unwrap();
            }
        }
        index
    });
    let live: usize = index.snapshot().iter().map(|p| p.entries.len()).sum();
    assert_eq!(live, 400 + 3 * 600);
}

/// Wider sweep of the same generator, for hunting further cases:
/// `SEEDS=400 cargo test --release -p kosha-vector-spfresh --test
/// near_duplicate_build -- --ignored`.
#[test]
#[ignore = "fuzz sweep; minutes in debug"]
fn build_terminates_across_a_seed_sweep() {
    let seeds: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let (dim, n) = (24, 6000);
    for seed in 0..seeds {
        let vectors = clumped_corpus(seed, dim, n);
        let index = within(60, &format!("build of seed {seed}"), move || {
            ClusterIndex::build(&vectors, ClusterIndexConfig::new(dim)).unwrap()
        });
        let live: usize = index.snapshot().iter().map(|p| p.entries.len()).sum();
        assert_eq!(live, n, "seed {seed}");
    }
}

/// Prod regression: >99% identical placeholder vectors `[1, 0, …, 0]` mixed with
/// `1 <= k < min_posting_size` real vectors used to cause `rebalance()` to
/// thrash for all 16 rounds — merging the `k` real vectors into a placeholder
/// posting tilted its centroid, Reassign evacuated all placeholders into a
/// neighbor (snowballing them into oversized clumps), leaving the target still
/// undersized so the loop chain-reacted across every posting.
#[test]
fn build_with_placeholders_and_few_real_vectors_stays_balanced_and_searchable() {
    let dim = 64;
    let total = 4_000usize;
    let mut placeholder = vec![0.0f32; dim];
    placeholder[0] = 1.0;

    for real_count in [1usize, 3, 12, 15, 16] {
        let mut r = Rng(0xBAD5_EED0 + real_count as u64);
        let mut vectors: Vec<(u32, Vec<f32>)> = Vec::with_capacity(total);
        let mut reals: Vec<(u32, Vec<f32>)> = Vec::with_capacity(real_count);
        for i in 0..total {
            if i < real_count {
                let mut raw: Vec<f32> = (0..dim).map(|_| r.f()).collect();
                raw[0] = 0.0; // orthogonal to placeholder
                let v = unit(raw);
                reals.push((i as u32, v.clone()));
                vectors.push((i as u32, v));
            } else {
                vectors.push((i as u32, placeholder.clone()));
            }
        }
        // Interleave deterministically so real vectors land across bisection leaves.
        for i in (1..vectors.len()).rev() {
            let j = r.below(i as u64 + 1) as usize;
            vectors.swap(i, j);
        }

        let cfg = ClusterIndexConfig::new(dim);
        let max_cap = cfg.max_posting_size;
        let index = within(
            30,
            &format!("build with {real_count} real vectors"),
            move || ClusterIndex::build(&vectors, cfg).unwrap(),
        );

        let snap = index.snapshot();
        let live: usize = snap.iter().map(|p| p.entries.len()).sum();
        assert_eq!(live, total, "real_count={real_count}");
        assert!(
            snap.iter().all(|p| !p.entries.is_empty()),
            "real_count={real_count}: empty posting survived"
        );
        // Must not snowball placeholder postings into oversized clumps.
        let max_size = snap.iter().map(|p| p.entries.len()).max().unwrap_or(0);
        assert!(
            max_size <= max_cap,
            "real_count={real_count}: max posting size {max_size} exceeded cap {max_cap}"
        );
        // Every real vector must remain searchable with its own re-centered
        // centroid (recall would collapse if the unmergeable posting kept a
        // placeholder-skewed centroid).
        for (id, q) in &reals {
            let top = index.search(q, 1).unwrap();
            assert_eq!(
                top.first().map(|(found, _)| *found),
                Some(*id),
                "real_count={real_count}: real vector {id} not top-1"
            );
        }
    }
}

/// Same placeholder + `< min_posting_size` real-vector failure on the LIRE
/// compaction path (`from_postings` + `rebalance`): must converge in a handful
/// of splits/merges without snowballing placeholder postings or leaving any
/// oversized posting.
#[test]
fn rebalance_after_compaction_with_placeholders_and_few_real_vectors_does_not_thrash() {
    let dim = 64;
    let cfg = ClusterIndexConfig::new(dim);
    let mut placeholder = vec![0.0f32; dim];
    placeholder[0] = 1.0;

    let mut r = Rng(0xC049_AC71);
    let real_count = 12usize; // < min_posting_size (16)
    let mut reals: Vec<(u32, Vec<f32>)> = Vec::with_capacity(real_count);
    for i in 0..real_count {
        let mut raw: Vec<f32> = (0..dim).map(|_| r.f()).collect();
        raw[0] = 0.0;
        reals.push((i as u32, unit(raw)));
    }
    let real_centroid = mean_vector(reals.iter().map(|(_, v)| v.as_slice()), dim);

    let mut snapshots = Vec::new();
    snapshots.push(PostingSnapshot {
        centroid: real_centroid,
        entries: reals.clone(),
        radius: 0.0,
    });
    // 40 placeholder postings of 200 each (oversized, simulating post-absorb).
    let mut next_id = real_count as u32;
    for _ in 0..40 {
        let mut entries = Vec::with_capacity(200);
        for _ in 0..200 {
            entries.push((next_id, placeholder.clone()));
            next_id += 1;
        }
        snapshots.push(PostingSnapshot {
            centroid: placeholder.clone(),
            entries,
            radius: 0.0,
        });
    }

    let mut index = ClusterIndex::from_postings(snapshots, cfg.clone()).unwrap();
    let stats = index.rebalance();
    // 40 postings of 200 need ~40 splits (1 per oversized posting) plus at
    // most a couple after the single rejected merge — never hundreds.
    assert!(
        stats.postings_merged <= 4,
        "unexpected merge thrashing: {stats:?}"
    );
    assert!(
        stats.postings_split <= 80,
        "unexpected split thrashing: {stats:?}"
    );
    assert_eq!(stats.postings_left_oversized, 0, "{stats:?}");
    assert_eq!(stats.postings_left_undersized, 1, "{stats:?}");

    for (id, q) in &reals {
        let top = index.search(q, 1).unwrap();
        assert_eq!(top.first().map(|(found, _)| *found), Some(*id));
    }
}

/// Guarding against unmergeable ping-pong must not stop legitimate chains of
/// small postings from combining until they reach `min_posting_size`.
#[test]
fn rebalance_still_combines_multiple_small_real_postings() {
    let dim = 16;
    let cfg = ClusterIndexConfig::new(dim); // min_posting_size = 16
    let mut r = Rng(0x511A_1100);
    let base: Vec<f32> = unit((0..dim).map(|_| r.f()).collect());
    let mut snapshots = Vec::new();
    let mut next_id = 0u32;
    // Four undersized postings of 6 nearby vectors each (total 24 >= 16), plus
    // a normal posting far away so `active > 1` throughout.
    for _ in 0..4 {
        let mut entries = Vec::with_capacity(6);
        for _ in 0..6 {
            let v = unit(base.iter().map(|x| x + 0.05 * r.f()).collect());
            entries.push((next_id, v));
            next_id += 1;
        }
        let centroid = mean_vector(entries.iter().map(|(_, v)| v.as_slice()), dim);
        snapshots.push(PostingSnapshot {
            centroid,
            entries,
            radius: 0.0,
        });
    }
    let far_base: Vec<f32> = base.iter().map(|x| -x).collect();
    let mut far_entries = Vec::with_capacity(40);
    for _ in 0..40 {
        let v = unit(far_base.iter().map(|x| x + 0.05 * r.f()).collect());
        far_entries.push((next_id, v));
        next_id += 1;
    }
    let far_centroid = mean_vector(far_entries.iter().map(|(_, v)| v.as_slice()), dim);
    snapshots.push(PostingSnapshot {
        centroid: far_centroid,
        entries: far_entries,
        radius: 0.0,
    });

    let mut index = ClusterIndex::from_postings(snapshots, cfg.clone()).unwrap();
    let stats = index.rebalance();
    assert_eq!(stats.postings_left_undersized, 0, "{stats:?}");
    assert_eq!(stats.postings_left_oversized, 0, "{stats:?}");
    assert!(
        index
            .posting_sizes()
            .into_iter()
            .all(|s| s >= cfg.min_posting_size && s <= cfg.max_posting_size),
        "sizes: {:?}",
        index.posting_sizes()
    );
}
