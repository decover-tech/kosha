use super::*;
use crate::{normalize_in_place, DeterministicRng, RaBitQEstimator};
use kosha_segment::ScoringPosting;
use std::alloc::System;
use std::hint::black_box;
use std::time::Instant;

// Sample only in the isolated, ignored benchmark. Concurrent tests share
// process-wide counters and would invalidate the zero-allocation check.
#[global_allocator]
static ALLOC: cap::Cap<System> = cap::Cap::new(System, usize::MAX);

fn point(seed: u64) -> [f32; DIM] {
    let mut rng = DeterministicRng::new(seed);
    let mut v = std::array::from_fn(|_| rng.next_f32_range(-1., 1.));
    // A mixture of clustered and unclustered directions.
    if !seed.is_multiple_of(5) {
        v[rng.next_usize(64)] += 16.;
    }
    normalize_in_place(&mut v);
    v
}

struct Fixture {
    index: Index,
    rows: RowCodes,
    permissions: [Vec<u128>; 2],
    postings: [Vec<ScoringPosting>; 3],
}

impl Fixture {
    fn new(n: usize) -> Self {
        let mut rng = DeterministicRng::new(7543);
        let mut postings: [Vec<ScoringPosting>; 3] = std::array::from_fn(|_| Vec::new());
        let mut deleted = vec![0u128; n.div_ceil(128)];
        let mut permissions = [deleted.clone(), deleted.clone()];
        let mut has = vec![false; n];
        for (i, present) in has.iter_mut().enumerate() {
            *present = i.is_multiple_of(7);
            let bit = 1u128 << (i % 128);
            if rng.next_usize(97) == 0 {
                deleted[i / 128] |= bit;
            }
            if rng.next_usize(16) != 0 {
                permissions[0][i / 128] |= bit;
                if rng.next_usize(8) == 0 {
                    permissions[1][i / 128] |= bit;
                }
            }
            let prevalence = if (i / 128).is_multiple_of(19) {
                [4, 90, 0]
            } else {
                [95, 89, 3]
            };
            for (list, percent) in postings.iter_mut().zip(prevalence) {
                if rng.next_usize(100) < percent {
                    list.push(ScoringPosting {
                        doc_id: i as u32,
                        term_frequency: 1 + rng.next_usize(18) as u32,
                    });
                }
            }
        }
        let terms = postings.each_ref().map(|list| Term::build(n, list));
        let (index, rows) = Index::build(
            Mapping::new(&has),
            terms,
            deleted,
            (0..n).map(|i| 7_000_000 + i as u64).collect(),
            (0..n).map(|i| 1990 + (i % 30) as u16).collect(),
            |d| point(u64::from(d)),
        );
        Self {
            index,
            rows,
            permissions,
            postings,
        }
    }

    // A second filter path for the benchmark. Advance three cursors over
    // already decoded Kosha postings, using vector order as the driver.
    fn merge(&self, allowed: &[u128], lanes: &mut [u32]) {
        fn contains(list: &mut &[ScoringPosting], doc: u32) -> bool {
            while list.first().is_some_and(|p| p.doc_id < doc) {
                *list = &list[1..];
            }
            list.first().is_some_and(|p| p.doc_id == doc)
        }
        let [mut a, mut b, mut c] = self.postings.each_ref().map(Vec::as_slice);
        lanes.fill(0);
        for (row, &doc) in self.index.mapping.docs.iter().enumerate() {
            let i = doc as usize;
            let visible = allowed[i / 128] & !self.index.deleted[i / 128];
            if visible & (1 << (i % 128)) != 0
                && contains(&mut a, doc)
                && contains(&mut b, doc)
                && !contains(&mut c, doc)
            {
                lanes[row / 32] |= 1 << (row % 32);
            }
        }
    }

    // Independent reference over sorted, already decoded entries. No bit planes,
    // vector rank, scratch candidate reuse or approximate scoring.
    fn reference(&self, q: &[f32], allowed: &[u128]) -> Vec<Hit> {
        let [a, b, c] = &self.postings;
        let mut hits = Vec::new();
        let has = |list: &[ScoringPosting], d| list.binary_search_by_key(&d, |p| p.doc_id).is_ok();
        for p in a {
            let d = p.doc_id;
            let i = d as usize;
            if !i.is_multiple_of(7)
                || !has(b, d)
                || has(c, d)
                || (allowed[i / 128] & !self.index.deleted[i / 128]) & (1u128 << (i % 128)) == 0
            {
                continue;
            }
            hits.push(Hit {
                id: 7_000_000 + u64::from(d),
                year: 1990 + (i % 30) as u16,
                frequency: p.term_frequency,
                score: dot(q, &point(u64::from(d))),
            });
        }
        hits.sort_unstable_by(|x, y| y.score.total_cmp(&x.score).then(x.id.cmp(&y.id)));
        hits.truncate(K);
        hits
    }
}

#[test]
fn mixed_terms_projection_and_visibility() {
    let fixture = Fixture::new(9011);
    let index = &fixture.index;
    let query = point(123456);
    let pop = RaBitQQuery::with_estimator(
        &RaBitQRotation::new(DIM),
        &query,
        RaBitQEstimator::Popcount4,
    );
    let tables = Tables::new(&pop);
    let mut work = Scratch::new(index.original.len());
    let mut other = Scratch::new(index.original.len());
    let empty = vec![0; fixture.permissions[0].len()];
    let mut one = empty.clone();
    let winner = fixture.reference(&query, &fixture.permissions[0])[0].id as usize - 7_000_000;
    one[winner / 128] = 1 << (winner % 128);
    for allowed in [
        &fixture.permissions[0],
        &fixture.permissions[1],
        &one,
        &empty,
    ] {
        let truth = fixture.reference(&query, allowed);
        index.screen(&query, allowed, Screen::Exhaustive, &mut work);
        fixture.merge(allowed, &mut other.lanes);
        assert_eq!(work.lanes, other.lanes);
        index.finish(&query, Screen::Exhaustive, false, &mut work);
        assert_eq!(work.hits, truth);
        for progressive in [false, true] {
            let packed = Screen::Packed(&tables);
            let baseline = Screen::Rows(&pop, &fixture.rows);
            index.screen(&query, allowed, packed, &mut work);
            index.screen(&query, allowed, baseline, &mut other);
            assert_eq!(work.candidates.len(), other.candidates.len());
            for (x, y) in work.candidates.iter().zip(&other.candidates) {
                assert_eq!((x.row, x.score.to_bits()), (y.row, y.score.to_bits()));
            }
            index.finish(&query, packed, progressive, &mut work);
            index.finish(&query, baseline, progressive, &mut other);
            assert_eq!(work.hits, other.hits);
            if truth.len() < K {
                assert_eq!(work.hits, truth);
            }
        }
    }
}

#[test]
fn refinement_recovers_signed_codes_and_genuine_axis_vectors() {
    let mut v = [0.; DIM];
    v[0] = 1.;
    let terms = std::array::from_fn(|_| Term::default());
    let (index, _) = Index::build(
        Mapping::new(&[false, true, false]),
        terms,
        vec![0],
        vec![0, 1, 2],
        vec![0; 3],
        |d| {
            assert_eq!(d, 1);
            v
        },
    );
    assert_eq!(index.original, [v]);
    assert_eq!(index.metadata[0].residual_norm, 0.);
    let mut precision = Precision::default();
    let mut expected = Vec::new();
    let mut got = [0; DIM];
    for i in 0..17 {
        precision.push(&point(i), &mut expected);
        precision.restore::<true>(i as usize, &mut got);
        assert_eq!(got.as_slice(), expected);
    }
}

#[derive(Default)]
struct Measurements {
    times: Vec<(u64, u64, u64)>,
    hits: Vec<usize>,
}

impl Measurements {
    fn print(&self, scope: &str, name: &str) {
        let percentile = |column: fn(&(u64, u64, u64)) -> u64, p: usize| {
            let mut data: Vec<_> = self.times.iter().map(column).collect();
            data.sort_unstable();
            data[(data.len() * p).div_ceil(100) - 1]
        };
        let mean = self.hits.iter().sum::<usize>() as f64 / (self.hits.len() * K) as f64;
        println!(
            "{scope},{name},{},{},{},{},{mean:.5},{}",
            percentile(|t| t.0, 50),
            percentile(|t| t.1, 50),
            percentile(|t| t.2, 50),
            percentile(|t| t.2, 95),
            self.hits.iter().min().unwrap()
        );
    }
}

#[test]
#[ignore = "release benchmark, run alone with --test-threads=1 --nocapture"]
fn resident_pipeline() {
    const N: usize = 65_573;
    let start = Instant::now();
    let fixture = Fixture::new(N);
    let index = &fixture.index;
    let rows = index.original.len();
    let term_bytes = index.terms.iter().map(Term::payload).sum::<usize>();
    let posting_bytes = fixture
        .postings
        .iter()
        .map(|p| p.len() * size_of::<ScoringPosting>())
        .sum::<usize>();
    println!("docs={N} vectors={rows} build_ms={} terms={term_bytes} decoded_postings={posting_bytes} tile_bytes={}",start.elapsed().as_millis(),index.tiles.len()*size_of::<Tile>());
    let rot = RaBitQRotation::new(DIM);
    let mut work = Scratch::new(rows);
    let names = ["float_lut", "popcount4", "packed", "progressive", "exact"];
    println!("scope,method,prepare_p50_us,filter_score_p50_us,total_p50_us,total_p95_us,recall_60,worst_hits");
    for (scope, allowed) in ["broad", "narrow"].into_iter().zip(&fixture.permissions) {
        let mut stats: [Measurements; 5] = std::array::from_fn(|_| Measurements::default());
        index
            .mapping
            .filter(&index.terms, allowed, &index.deleted, &mut work.lanes);
        let count = work.lanes.iter().map(|b| b.count_ones()).sum::<u32>();
        let mut scratch = vec![0; work.lanes.len()];
        let mut elapsed = [Vec::new(), Vec::new()];
        for j in 0..104 {
            for offset in 0..2 {
                let m = (j + offset) % 2;
                let start = Instant::now();
                if m == 0 {
                    fixture.merge(black_box(allowed), &mut scratch);
                } else {
                    index.mapping.filter(
                        &index.terms,
                        black_box(allowed),
                        &index.deleted,
                        &mut scratch,
                    );
                }
                let ns = start.elapsed().as_nanos();
                assert_eq!(scratch, work.lanes);
                if j >= 4 {
                    elapsed[m].push(ns);
                }
            }
        }
        for times in &mut elapsed {
            times.sort_unstable();
        }
        println!(
            "{scope} eligible={count} merge_p50_ns={} packed_filter_p50_ns={}",
            elapsed[0][49], elapsed[1][49]
        );
        assert!(count as usize > K);
        for j in 0..104 {
            let q = point(100_000 + j as u64);
            let mut answers: [Vec<u64>; 5] = std::array::from_fn(|_| Vec::new());
            for offset in 0..5 {
                let m = (j + offset) % 5;
                let start = Instant::now();
                let (prepared, tables);
                let method = match m {
                    0 | 1 => {
                        prepared = RaBitQQuery::with_estimator(
                            &rot,
                            &q,
                            if m == 0 {
                                RaBitQEstimator::Lut
                            } else {
                                RaBitQEstimator::Popcount4
                            },
                        );
                        Screen::Rows(&prepared, &fixture.rows)
                    }
                    2 | 3 => {
                        prepared =
                            RaBitQQuery::with_estimator(&rot, &q, RaBitQEstimator::Popcount4);
                        tables = Tables::new(&prepared);
                        Screen::Packed(&tables)
                    }
                    _ => Screen::Exhaustive,
                };
                let before = ALLOC.total_allocated();
                let ready = Instant::now();
                index.screen(black_box(&q), allowed, method, &mut work);
                let screened = Instant::now();
                index.finish(&q, method, m == 3, &mut work);
                let end = Instant::now();
                assert_eq!(
                    ALLOC.total_allocated(),
                    before,
                    "allocation in {scope} {}",
                    names[m]
                );
                assert_eq!(work.hits.len(), K);
                answers[m] = black_box(&work.hits).iter().map(|h| h.id).collect();
                if j >= 4 {
                    let micros = |a: Instant, b: Instant| (b - a).as_micros() as u64;
                    stats[m].times.push((
                        micros(start, ready),
                        micros(ready, screened),
                        micros(start, end),
                    ));
                }
            }
            assert_eq!(answers[1], answers[2]);
            if j >= 4 {
                for (m, hits) in answers.iter().enumerate() {
                    stats[m]
                        .hits
                        .push(hits.iter().filter(|id| answers[4].contains(id)).count());
                }
            }
        }
        for (s, name) in stats.iter().zip(names) {
            s.print(scope, name);
        }
    }
}
