//! Phase F selector tests: triggers, runs-merge, fan-in and job bounds,
//! tiering, the small-namespace rule, the cold clock, and the never-stall
//! property at prod limits.

use super::*;
use crate::compaction::{needs_compaction, select_merge_inputs, CompactOptions};
use crate::layout_compaction::LayoutPolicy;
use std::collections::HashMap;

/// A segment: `level = Some((level, lo, hi))` (epoch 0), `bytes`, arrival.
fn seg(
    id: &str,
    level: Option<(u8, u8, u8)>,
    bytes: u64,
    arrival: Option<[u64; 2]>,
) -> ManifestEntry {
    let mut e = ManifestEntry::new(SegmentId(id.into()), bytes.min(u32::MAX as u64) as u32);
    e.size_bytes = Some(bytes);
    e.arrival = arrival;
    e.level = level.map(|(l, lo, hi)| kosha_core::layout::LevelTag {
        epoch: 0,
        level: l,
        lo: vec![lo],
        hi: vec![hi],
    });
    e
}

fn flush(id: &str, v: u64, lo: u8, hi: u8, bytes: u64) -> ManifestEntry {
    seg(id, Some((0, lo, hi)), bytes, Some([v, v]))
}

fn clustered(segments: Vec<ManifestEntry>) -> Manifest {
    Manifest {
        segments,
        version: 1000,
        schema: Some(kosha_core::NamespaceSchema {
            layout: Some(kosha_core::LayoutConfig {
                key: vec!["k".into()],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Bulk mode, segment cap `cap`, θ `theta`, everything flushed before
/// `cold_before` cold, unknown scratch (no job bound) unless `scratch`.
fn opts(cap: u64, theta: u64, cold_before: Option<u64>, scratch: Option<u64>) -> CompactOptions {
    let mut layout = LayoutPolicy::bulk_on();
    layout.bulk.size_trigger_bytes = theta;
    layout.bulk.cold_before_version = cold_before;
    layout.scratch_bytes = scratch;
    CompactOptions::tiered(CompactionPolicy {
        max_mergeable_docs: 0,
        max_segments_per_merge: 32,
        min_mergeable_segments: 2,
        trigger_mergeable_segments: 8,
        max_merged_segment_bytes: cap,
        tombstone_ratio_bp: None,
        layout,
    })
}

fn plan_of(m: &Manifest, o: &CompactOptions) -> Option<MergePlan> {
    let sizes: HashMap<SegmentId, u64> = m
        .segments
        .iter()
        .map(|e| (e.segment_id.clone(), e.size_bytes.unwrap()))
        .collect();
    select_merge_inputs(m, o, |_| true, |id| sizes.get(id).copied())
}

fn ids(p: &MergePlan) -> Vec<&str> {
    let mut v: Vec<&str> = p.inputs.iter().map(|e| e.segment_id.0.as_str()).collect();
    v.sort();
    v
}

fn what(p: &MergePlan) -> (PlanKind, u8, BulkKind, BulkTrigger) {
    let l = p.layout.as_ref().unwrap();
    let b = l.bulk.as_ref().unwrap();
    (l.kind, l.target_level, b.kind, b.trigger)
}

/// Five overlapping flush runs of 20 bytes (100 unsorted bytes, one key
/// range) next to a 200-byte generation, so the namespace is not "small"
/// at cap 100.
fn five_runs() -> Vec<ManifestEntry> {
    let mut v: Vec<ManifestEntry> = (0..5u64)
        .map(|i| flush(&format!("f{i}"), 10 + i, 0, 200, 20))
        .collect();
    v.push(seg("g1", Some((1, 0, 100)), 100, None));
    v.push(seg("g2", Some((1, 101, 255)), 100, None));
    v
}

#[test]
fn size_trigger_sorts_a_key_range_once_it_reaches_theta() {
    let m = clustered(five_runs());
    // 100 unsorted bytes < θ 101, nothing cold, 5 runs < the tier fan-in.
    assert!(plan_of(&m, &opts(100, 101, None, None)).is_none());
    assert!(!needs_compaction(&m, &opts(100, 101, None, None).policy));
    // θ 100: one bulk of every run into a new generation (level 1 is
    // taken over the whole range, so level 2).
    let p = plan_of(&m, &opts(100, 100, None, None)).unwrap();
    assert_eq!(
        what(&p),
        (PlanKind::Merge, 2, BulkKind::Bulk, BulkTrigger::Size)
    );
    assert_eq!(ids(&p), ["f0", "f1", "f2", "f3", "f4"]);
    let b = p.layout.as_ref().unwrap().bulk.as_ref().unwrap();
    assert_eq!(
        (b.unsorted_bytes, b.range_unsorted_bytes, b.generations),
        (100, 100, 1)
    );
    assert_eq!(
        p.layout.as_ref().unwrap().target_bytes,
        100,
        "outputs at the segment cap"
    );
}

#[test]
fn cold_trigger_sorts_a_key_range_with_no_recent_flush() {
    let m = clustered(five_runs());
    // Newest flush arrived under version 14.
    for (cold_before, planned) in [(None, false), (Some(14), false), (Some(15), true)] {
        let p = plan_of(&m, &opts(100, u64::MAX, cold_before, None));
        assert_eq!(p.is_some(), planned, "cold_before {cold_before:?}");
        if let Some(p) = p {
            assert_eq!(
                what(&p),
                (PlanKind::Merge, 2, BulkKind::Bulk, BulkTrigger::Cold)
            );
        }
    }
}

/// Per key range: a cold range is sorted while a hot one waits, and two
/// disjoint ranges share one generation level (keys that follow arrival
/// are sorted once and never revisited).
#[test]
fn cold_is_per_key_range_and_disjoint_ranges_share_a_level() {
    let mut segs = vec![
        flush("a1", 3, 0, 40, 30),
        flush("a2", 4, 20, 60, 30),
        flush("b1", 8, 100, 140, 30),
        flush("b2", 9, 120, 160, 30),
    ];
    segs.push(seg("big", Some((1, 200, 255)), 200, None));
    let m = clustered(segs.clone());
    let p = plan_of(&m, &opts(100, u64::MAX, Some(5), None)).unwrap();
    assert_eq!(ids(&p), ["a1", "a2"], "only the cold range");
    // Level 1 holds nothing over [0, 60]: the output joins it.
    assert_eq!(
        what(&p),
        (PlanKind::Merge, 1, BulkKind::Bulk, BulkTrigger::Cold)
    );
    let b = p.layout.as_ref().unwrap().bulk.as_ref().unwrap();
    assert_eq!((b.unsorted_bytes, b.range_unsorted_bytes), (120, 60));
    // After it, the other range goes cold and lands in level 1 too.
    segs.retain(|e| !e.segment_id.0.starts_with('a'));
    segs.push(seg("sa", Some((1, 0, 60)), 60, Some([3, 4])));
    let m = clustered(segs);
    let p = plan_of(&m, &opts(100, u64::MAX, Some(10), None)).unwrap();
    assert_eq!(ids(&p), ["b1", "b2"]);
    assert_eq!(what(&p).1, 1);
}

#[test]
fn a_single_run_range_moves_without_a_rewrite() {
    let m = clustered(vec![
        flush("f", 3, 10, 20, 50),
        seg("g", Some((1, 30, 255)), 300, None),
    ]);
    let p = plan_of(&m, &opts(100, u64::MAX, Some(4), None)).unwrap();
    assert_eq!(
        what(&p),
        (PlanKind::Move, 1, BulkKind::Move, BulkTrigger::Cold)
    );
    assert_eq!(ids(&p), ["f"]);
}

#[test]
fn runs_merge_merges_the_four_smallest_generations() {
    let sizes = [50u64, 10, 20, 30, 40];
    let segs: Vec<ManifestEntry> = sizes
        .iter()
        .enumerate()
        .map(|(i, b)| {
            seg(
                &format!("g{}", i + 1),
                Some((i as u8 + 1, 0, 255)),
                *b,
                None,
            )
        })
        .collect();
    let m = clustered(segs.clone());
    let p = plan_of(&m, &opts(60, u64::MAX, None, None)).unwrap();
    assert_eq!(
        what(&p),
        (
            PlanKind::Merge,
            2,
            BulkKind::RunsMerge,
            BulkTrigger::RunsCount
        )
    );
    assert_eq!(ids(&p), ["g2", "g3", "g4", "g5"]);
    // Job bound 70 (scratch 140, 1 job): the 4 smallest (100 bytes) do
    // not fit; the 3 smallest (60) do.
    let p = plan_of(&m, &opts(60, u64::MAX, None, Some(140))).unwrap();
    assert_eq!(ids(&p), ["g2", "g3", "g4"]);
    // Job bound 25: not even two fit; generations wait (no stall of
    // level 0, which is empty here).
    assert!(plan_of(&m, &opts(60, u64::MAX, None, Some(50))).is_none());
    // Four generations: nothing to do.
    let m = clustered(segs[..4].to_vec());
    assert!(plan_of(&m, &opts(30, u64::MAX, None, None)).is_none());
}

/// Phase H: a runs-merge over the job bound runs as bounded key-range
/// units. Level 1 is large (4 x 100 bytes); levels 2-5 are small (4 x 10),
/// all four quarters of the key space, so every key has depth 5. Job bound
/// 70 (scratch 140, 1 job). Each unit: whole segments, <= 70 bytes, target
/// level 2 (the lowest of the 4 smallest), never the large level; units
/// continue until depth <= 4 everywhere, levels stay disjoint after each.
#[test]
fn runs_merge_runs_in_bounded_key_range_units() {
    let mut w = World::new(1);
    for level in 1..=5u8 {
        let n = if level == 1 { 100 } else { 10 };
        for q in 0..4u64 {
            let ks: Vec<u64> = (0..n).map(|i| q * 1000 + i * (999 / n)).collect();
            w.add(ks, Some(level), None);
        }
    }
    let large: Vec<SegmentId> =
        w.m.segments
            .iter()
            .filter(|e| e.level.as_ref().unwrap().level == 1)
            .map(|e| e.segment_id.clone())
            .collect();
    let o = opts(100, u64::MAX, None, Some(140));
    assert_eq!(w.deep_keys(70).0, 5);
    let mut units = 0;
    while let Some(p) = w.plan(&o) {
        assert_eq!(
            what(&p),
            (
                PlanKind::Merge,
                2,
                BulkKind::RunsMerge,
                BulkTrigger::RunsCount
            )
        );
        assert!(p.inputs.iter().all(|e| !large.contains(&e.segment_id)));
        let read = w.apply(&p);
        assert!(read <= 70, "unit read {read}");
        w.assert_levels_disjoint();
        units += 1;
        assert!(units < 50);
    }
    assert!(units >= 2, "160 bytes in units of <= 70: {units}");
    assert!(w.deep_keys(70).0 <= RUNS_MERGE);
    // The large level is untouched; the small ones drained into level 2
    // (a remainder of one may stay where depth is already <= 4).
    let counts = w.level_counts();
    assert_eq!(counts[&1], 4);
    assert!(counts.keys().all(|l| [1, 2, 3, 4, 5].contains(l)));
    assert!(counts.len() <= 3, "{counts:?}");
}

/// Phase H: the T-closure. A wide segment of a higher level pulls in every
/// segment of the target level it overlaps (else an output would overlap
/// one); if one of those is not readable now, that set waits.
#[test]
fn runs_merge_unit_takes_every_target_segment_it_overlaps() {
    let mut segs = vec![
        seg("t1", Some((2, 0, 63)), 10, None),
        seg("t2", Some((2, 64, 127)), 10, None),
        seg("t3", Some((2, 128, 191)), 10, None),
        seg("t4", Some((2, 192, 255)), 10, None),
        seg("wide", Some((3, 0, 150)), 10, None),
        seg("n4", Some((4, 0, 40)), 10, None),
        seg("n5", Some((5, 0, 40)), 10, None),
        seg("big", Some((1, 0, 255)), 500, None),
    ];
    let m = clustered(segs.clone());
    let p = plan_of(&m, &opts(100, u64::MAX, None, None)).unwrap();
    assert_eq!(what(&p).1, 2);
    // Seeds t1, wide, n4, n5; wide spans [0, 150]: t2 and t3 too. Growth
    // then adds t4 (all of level 2-5 fit, no job bound).
    assert_eq!(ids(&p), ["n4", "n5", "t1", "t2", "t3", "t4", "wide"]);
    // Job bound 30: adding level 2 to the 3 smallest ({3, 4, 5}) needs
    // t1-t3 + wide + n4 + n5 = 60; {3, 4, 5} alone (target 3, the wide
    // segment's own level: its closure is itself) fits.
    let p = plan_of(&m, &opts(100, u64::MAX, None, Some(60))).unwrap();
    assert_eq!(ids(&p), ["n4", "n5", "wide"]);
    assert_eq!(what(&p).1, 3);
    // t2 not readable: a set with target 2 spanning it waits; {3, 4, 5}
    // does not reach level 2 (job bound 500 keeps "big" out).
    let sizes: HashMap<SegmentId, u64> = m
        .segments
        .iter()
        .map(|e| (e.segment_id.clone(), e.size_bytes.unwrap()))
        .collect();
    let p = select_merge_inputs(
        &m,
        &opts(100, u64::MAX, None, Some(1000)),
        |id| id.0 != "t2",
        |id| sizes.get(id).copied(),
    )
    .unwrap();
    assert_eq!(ids(&p), ["n4", "n5", "wide"]);
    // Disjoint generations add no opens: no runs-merge.
    segs = (1..=6u8)
        .map(|l| seg(&format!("d{l}"), Some((l, l * 20, l * 20 + 10)), 10, None))
        .collect();
    segs.push(seg("big", Some((7, 0, 255)), 500, None));
    assert!(plan_of(&clustered(segs), &opts(100, u64::MAX, None, None)).is_none());
}

/// Review S1: levels rank by all their bytes, not the readable ones. A
/// large level (4 x 100) of which only the segment at k0 is local would
/// rank smallest by readable bytes (100 < 160) and be rewritten piece by
/// piece; ranked by its real 400 it is left out and level 2 is the target.
#[test]
fn runs_merge_ranks_levels_by_all_their_bytes_not_the_local_ones() {
    let mut segs = Vec::new();
    for (l, b) in [(1u8, 100u64), (2, 40), (3, 40), (4, 40), (5, 40)] {
        for q in 0..4u8 {
            segs.push(seg(
                &format!("l{l}q{q}"),
                Some((l, q * 64, q * 64 + 63)),
                b,
                None,
            ));
        }
    }
    let m = clustered(segs);
    let sizes: HashMap<SegmentId, u64> = m
        .segments
        .iter()
        .map(|e| (e.segment_id.clone(), e.size_bytes.unwrap()))
        .collect();
    let local = |id: &SegmentId| !id.0.starts_with("l1") || id.0 == "l1q0";
    let p = select_merge_inputs(&m, &opts(100, u64::MAX, None, Some(1000)), local, |id| {
        sizes.get(id).copied()
    })
    .unwrap();
    assert_eq!(what(&p).1, 2, "{:?}", ids(&p));
    assert!(
        ids(&p).iter().all(|id| !id.starts_with("l1")),
        "{:?}",
        ids(&p)
    );
}

#[test]
fn fan_in_cap_bounds_a_bulk() {
    // 200 tier outputs (not single flushes, so no tier job), one range.
    let segs: Vec<ManifestEntry> = (0..200u64)
        .map(|i| {
            seg(
                &format!("r{i:03}"),
                Some((0, 0, 255)),
                10,
                Some([2 * i, 2 * i + 1]),
            )
        })
        .collect();
    let m = clustered(segs);
    // `max_segments_per_merge` governs below MAX_FAN_IN: 32 (the default).
    let o = opts(100, u64::MAX, Some(u64::MAX), None);
    assert_eq!(o.policy.max_segments_per_merge, 32);
    let p = plan_of(&m, &o).unwrap();
    assert_eq!(p.inputs.len(), 32);
    assert!(p.inputs.iter().all(|e| e.segment_id.0.as_str() < "r032"));
    // 128 (prod): the oldest 128.
    let mut o = opts(100, u64::MAX, Some(u64::MAX), None);
    o.policy.max_segments_per_merge = 128;
    let p = plan_of(&m, &o).unwrap();
    assert_eq!(p.inputs.len(), MAX_FAN_IN);
    assert_eq!(p.inputs[0].segment_id.0, "r000");
    assert!(p.inputs.iter().all(|e| e.segment_id.0.as_str() < "r128"));
    // Above MAX_FAN_IN the ceiling holds.
    o.policy.max_segments_per_merge = 1000;
    assert_eq!(plan_of(&m, &o).unwrap().inputs.len(), MAX_FAN_IN);
    // The tier fan-in follows a lower knob too.
    o.policy.max_segments_per_merge = 8;
    assert_eq!(BulkShape::of(&o.policy).tier_fan_in, 8);
}

/// Two key ranges that share exactly one key are one range (inclusive
/// bounds): sorting them apart would put both outputs in one generation
/// overlapping on that key.
#[test]
fn ranges_sharing_one_boundary_key_are_one_range() {
    let m = clustered(vec![
        flush("a1", 3, 0, 10, 40),
        flush("a2", 4, 0, 10, 40),
        flush("b1", 5, 10, 20, 40),
        seg("g", Some((1, 100, 255)), 300, None),
    ]);
    let p = plan_of(&m, &opts(100, u64::MAX, Some(10), None)).unwrap();
    assert_eq!(ids(&p), ["a1", "a2", "b1"]);
    assert_eq!(
        p.layout
            .as_ref()
            .unwrap()
            .bulk
            .as_ref()
            .unwrap()
            .range_unsorted_bytes,
        120
    );
    let g = gauges_of(&m);
    assert_eq!(g.ranges, 1);
    // One key apart (10 vs 11): two ranges.
    let m = clustered(vec![
        flush("a1", 3, 0, 10, 40),
        flush("b1", 5, 11, 20, 40),
        seg("g", Some((1, 100, 255)), 300, None),
    ]);
    assert_eq!(gauges_of(&m).ranges, 2);
}

/// Reviewer probe (S2): a new version every second, cold 600 s. The clock
/// must keep advancing at any observation rate: at 3,000 s the boundary is
/// ~2,400, never later than the thinning error and never early.
#[test]
fn cold_clock_advances_at_any_observation_rate() {
    let t0 = Instant::now();
    let cold = Duration::from_secs(600);
    for step_ms in [1000u64, 100, 10] {
        let mut c = ColdClock::default();
        let mut last = None;
        let n = 3_000_000 / step_ms;
        for i in 0..=n {
            // version = elapsed ms, so "seen at least 600 s ago" = <= now - 600,000.
            last = c.observe(i * step_ms, t0 + Duration::from_millis(i * step_ms), cold);
            assert!(c.len() <= CLOCK_MAX_ENTRIES + 1);
        }
        let v = last.expect("cold after 3,000 s");
        assert!(v <= 2_400_000, "early: {v} (step {step_ms} ms)");
        // Spacing after thinning <= 2 x cold / CLOCK_MAX_ENTRIES (~4.7 s).
        assert!(
            v >= 2_400_000 - 10_000,
            "frozen/late: {v} (step {step_ms} ms)"
        );
    }
}

#[test]
fn job_bound_splits_a_bulk_and_an_oversized_run_moves() {
    let segs: Vec<ManifestEntry> = (0..6u64)
        .map(|i| {
            seg(
                &format!("r{i}"),
                Some((0, 0, 255)),
                40,
                Some([2 * i, 2 * i + 1]),
            )
        })
        .collect();
    let m = clustered(segs.clone());
    // scratch 200, 1 job: job_max 100; the 240-byte range is due on θ
    // 200, and its job takes the oldest two runs (80 bytes).
    let o = opts(100, 200, None, Some(200));
    let shape = BulkShape::of(&o.policy);
    assert_eq!((shape.job_max, shape.size_trigger), (100, 200));
    assert!(plan_of(&m, &opts(100, 241, None, Some(200))).is_none());
    let p = plan_of(&m, &o).unwrap();
    assert_eq!(
        what(&p),
        (PlanKind::Merge, 1, BulkKind::Bulk, BulkTrigger::Size)
    );
    assert_eq!(ids(&p), ["r0", "r1"]);
    // A run over the bound on its own: moved (reads nothing).
    let mut segs = segs;
    segs.insert(0, seg("huge", Some((0, 0, 255)), 500, Some([0, 0])));
    let m = clustered(segs);
    let p = plan_of(&m, &o).unwrap();
    assert_eq!(
        what(&p),
        (PlanKind::Move, 1, BulkKind::Move, BulkTrigger::Size)
    );
    assert_eq!(ids(&p), ["huge"]);
}

#[test]
fn tier_merges_the_oldest_single_flush_runs_once() {
    let mut segs: Vec<ManifestEntry> = (0..40u64)
        .map(|i| flush(&format!("f{i:02}"), 100 + i, 0, 255, 1))
        .collect();
    // A tier output (spans versions): never a tier input again.
    segs.push(seg("t", Some((0, 0, 255)), 32, Some([1, 50])));
    segs.push(seg("g", Some((1, 0, 255)), 1000, None));
    let m = clustered(segs);
    let p = plan_of(&m, &opts(100, u64::MAX, None, None)).unwrap();
    assert_eq!(
        what(&p),
        (PlanKind::Merge, 0, BulkKind::Tier, BulkTrigger::TierCount)
    );
    let got = ids(&p);
    assert_eq!(got.len(), TIER_FAN_IN);
    assert_eq!(got[0], "f00");
    assert_eq!(got[TIER_FAN_IN - 1], "f31");
    // 31 flush runs: nothing.
    let m = clustered(
        (0..31u64)
            .map(|i| flush(&format!("f{i:02}"), i, 0, 255, 1))
            .chain([seg("g", Some((1, 0, 255)), 1000, None)])
            .collect(),
    );
    assert!(plan_of(&m, &opts(100, u64::MAX, None, None)).is_none());
}

/// D10: below 2 x the segment cap nothing is bulk-sorted; level 0 merges
/// under main's tiered rule (trigger 8) and stays sorted level-0 runs.
#[test]
fn small_namespace_stays_on_mains_tiered_rule() {
    let segs: Vec<ManifestEntry> = (0..8u64)
        .map(|i| flush(&format!("f{i}"), i, 0, 255, 10))
        .collect();
    let m = clustered(segs);
    // 80 bytes < 2 x 100: cold everywhere, still no bulk.
    let p = plan_of(&m, &opts(100, 1, Some(u64::MAX), None)).unwrap();
    let (kind, level, bk, trig) = what(&p);
    assert_eq!(
        (kind, level, bk, trig),
        (
            PlanKind::Merge,
            0,
            BulkKind::Tier,
            BulkTrigger::SmallNamespace
        )
    );
    assert_eq!(p.inputs.len(), 8);
    // 7 runs: under main's trigger, nothing.
    let m = clustered(
        (0..7u64)
            .map(|i| flush(&format!("f{i}"), i, 0, 255, 10))
            .collect(),
    );
    assert!(plan_of(&m, &opts(100, 1, Some(u64::MAX), None)).is_none());
}

#[test]
fn legacy_segments_are_sorted_into_a_new_generation() {
    let mut segs = five_runs();
    segs.push(seg("old1", None, 30, None));
    segs.push(seg("old2", None, 30, None));
    let m = clustered(segs);
    let p = plan_of(&m, &opts(100, u64::MAX, None, None)).unwrap();
    assert_eq!(
        what(&p),
        (PlanKind::Merge, 2, BulkKind::Rewrite, BulkTrigger::Legacy)
    );
    assert_eq!(ids(&p), ["old1", "old2"]);
}

#[test]
fn mode_parses_and_levelled_selector_is_untouched() {
    use crate::layout_compaction::{parse_layout_mode, LayoutMode};
    assert_eq!(parse_layout_mode("bulk"), Some(LayoutMode::Bulk));
    assert_eq!(parse_layout_mode(" BULK "), Some(LayoutMode::Bulk));
    assert_eq!(parse_layout_mode("on"), Some(LayoutMode::Levelled));
    assert_eq!(parse_layout_mode("1"), Some(LayoutMode::Levelled));
    assert_eq!(parse_layout_mode(""), None);
    assert_eq!(parse_layout_mode("off"), None);
    // The same manifest under the levelled switch never yields a bulk plan.
    let m = clustered(five_runs());
    let mut o = opts(100, 100, Some(u64::MAX), None);
    o.policy.layout.mode = LayoutMode::Levelled;
    assert!(plan_of(&m, &o)
        .and_then(|p| p.layout)
        .is_none_or(|l| l.bulk.is_none()));
    // Switch off: main's selector (no layout on the plan).
    let mut o = opts(100, 100, Some(u64::MAX), None);
    o.policy.layout.enabled = false;
    let p = plan_of(&m, &o);
    assert!(p.is_none_or(|p| p.layout.is_none()));
    // layout.disabled: main's selector too.
    let mut m = m;
    m.schema.as_mut().unwrap().layout.as_mut().unwrap().disabled = true;
    let p = plan_of(&m, &opts(100, 100, Some(u64::MAX), None));
    assert!(p.is_none_or(|p| p.layout.is_none()));
}

#[test]
fn cold_clock_dates_versions_and_stays_bounded() {
    let t0 = Instant::now();
    let cold = Duration::from_secs(600);
    let mut c = ColdClock::default();
    // Seen at 0 s with version 10: nothing cold until 600 s.
    assert_eq!(c.observe(10, t0, cold), None);
    assert_eq!(c.observe(12, t0 + Duration::from_secs(300), cold), None);
    // At 600 s every flush under version < 10 is cold.
    assert_eq!(c.observe(12, t0 + Duration::from_secs(600), cold), Some(10));
    // At 900 s version 12 (seen at 300 s) is the boundary.
    assert_eq!(c.observe(15, t0 + Duration::from_secs(900), cold), Some(12));
    // A namespace recreated (version went back): start over.
    assert_eq!(c.observe(3, t0 + Duration::from_secs(901), cold), None);
    assert_eq!(c.len(), 1);
    // Many observations inside the window stay bounded.
    let mut c = ColdClock::default();
    for i in 0..10_000u64 {
        c.observe(i, t0 + Duration::from_millis(i), cold);
    }
    assert!(c.len() <= CLOCK_MAX_ENTRIES + 1, "{}", c.len());
    // The oldest entry survived the trimming: cold arrives on time.
    assert_eq!(
        c.observe(10_000, t0 + Duration::from_secs(600), cold),
        Some(0)
    );
}

#[test]
fn gauges_report_unsorted_bytes_ranges_and_levels() {
    let mut segs = vec![
        flush("a1", 3, 0, 40, 30),
        flush("a2", 4, 20, 60, 30),
        flush("b1", 8, 100, 140, 30),
    ];
    segs.push(seg("g", Some((1, 0, 255)), 200, None));
    segs.push(seg("h", Some((3, 0, 255)), 200, None));
    let g = gauges_of(&clustered(segs));
    assert_eq!(g.unsorted_bytes, 90);
    assert_eq!(g.max_range_unsorted_bytes, 60);
    assert_eq!(g.ranges, 2);
    assert_eq!(g.generations, 2);
    assert_eq!(
        g.segments_per_level.into_iter().collect::<Vec<_>>(),
        [(0, 3), (1, 1), (3, 1)]
    );
}

// ─── Never-stall property at prod limits ─────────────────────────────────

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// A namespace of keyed segments the tests can plan and apply.
pub(crate) struct World {
    pub m: Manifest,
    pub keys: HashMap<SegmentId, Vec<u64>>,
    next_id: u64,
    pub bpd: u64,
}

impl World {
    pub fn new(bpd: u64) -> Self {
        let mut m = clustered(Vec::new());
        m.version = 1;
        Self {
            m,
            keys: HashMap::new(),
            next_id: 0,
            bpd,
        }
    }

    pub fn add(&mut self, ks: Vec<u64>, level: Option<u8>, arrival: Option<[u64; 2]>) {
        self.next_id += 1;
        let id = SegmentId(format!("s{:08}", self.next_id));
        let mut e = ManifestEntry::new(id.clone(), ks.len() as u32);
        e.size_bytes = Some(ks.len() as u64 * self.bpd);
        e.arrival = arrival;
        e.level = level.map(|l| kosha_core::layout::LevelTag {
            epoch: 0,
            level: l,
            lo: ks[0].to_be_bytes().to_vec(),
            hi: ks[ks.len() - 1].to_be_bytes().to_vec(),
        });
        self.m.segments.push(e);
        self.keys.insert(id, ks);
    }

    pub fn flush(&mut self, ks: Vec<u64>) {
        let v = self.m.version;
        self.m.version += 1;
        self.add(ks, Some(0), Some([v, v]));
    }

    pub fn plan(&self, opts: &CompactOptions) -> Option<MergePlan> {
        let sizes: HashMap<&SegmentId, u64> = self
            .m
            .segments
            .iter()
            .map(|e| (&e.segment_id, e.size_bytes.unwrap()))
            .collect();
        crate::compaction::plan_merge_group(&self.m, opts, |id| sizes.get(id).copied())
    }

    /// Apply `plan` like the clustered kernel; returns the bytes read.
    pub fn apply(&mut self, plan: &MergePlan) -> u64 {
        let ids = plan.input_ids();
        self.m.version += 1;
        let l = plan.layout.as_ref().expect("bulk plans carry a layout");
        if l.kind == PlanKind::Move {
            for e in self
                .m
                .segments
                .iter_mut()
                .filter(|e| ids.contains(&e.segment_id))
            {
                e.level.as_mut().unwrap().level = l.target_level;
            }
            return 0;
        }
        let arrival = crate::layout_compaction::merged_arrival(&plan.inputs);
        let mut all: Vec<u64> = ids
            .iter()
            .flat_map(|id| self.keys.remove(id).unwrap())
            .collect();
        self.m.segments.retain(|e| !ids.contains(&e.segment_id));
        let bytes = all.len() as u64 * self.bpd;
        all.sort_unstable();
        let per = (l.target_bytes / self.bpd).max(1) as usize;
        for chunk in all.chunks(per) {
            self.add(chunk.to_vec(), Some(l.target_level), arrival);
        }
        bytes
    }

    pub fn level_counts(&self) -> BTreeMap<u8, usize> {
        let mut c = BTreeMap::new();
        for e in &self.m.segments {
            *c.entry(e.level.as_ref().unwrap().level).or_default() += 1;
        }
        c
    }

    /// Per level >= 1: `(lo, hi, bytes)` of each segment.
    fn ranges(&self) -> BTreeMap<u8, Vec<(u64, u64, u64)>> {
        let mut by: BTreeMap<u8, Vec<(u64, u64, u64)>> = BTreeMap::new();
        for e in &self.m.segments {
            let l = e.level.as_ref().unwrap().level;
            let ks = &self.keys[&e.segment_id];
            if l >= 1 {
                by.entry(l)
                    .or_default()
                    .push((ks[0], ks[ks.len() - 1], e.size_bytes.unwrap()));
            }
        }
        by
    }

    /// Every key deeper than [`RUNS_MERGE`] (depth = generations a point
    /// lookup there opens), each with whether some pair of levels covering
    /// it could merge in one job of `job_max`: both covering segments plus
    /// every segment of the lower level overlapping their span (the minimal
    /// phase H unit, computed here independently of the selector; it
    /// ignores the fan-in cap, which no prod-shaped pair reaches), and the
    /// maximum depth.
    pub fn deep_keys(&self, job_max: u64) -> (usize, Vec<(u64, usize, bool)>) {
        let by = self.ranges();
        let mut max = 0;
        let mut deep = Vec::new();
        let mut keys: Vec<u64> = by.values().flatten().map(|(lo, _, _)| *lo).collect();
        keys.sort_unstable();
        keys.dedup();
        for k in keys {
            let seeds: Vec<(u8, (u64, u64, u64))> = by
                .iter()
                .filter_map(|(l, v)| {
                    v.iter()
                        .find(|(lo, hi, _)| *lo <= k && k <= *hi)
                        .map(|s| (*l, *s))
                })
                .collect();
            max = max.max(seeds.len());
            if seeds.len() <= RUNS_MERGE {
                continue;
            }
            let mut fits = false;
            for (i, (la, sa)) in seeds.iter().enumerate() {
                for (lb, sb) in &seeds[i + 1..] {
                    let (lo, hi) = (sa.0.min(sb.0), sa.1.max(sb.1));
                    let target = (*la).min(*lb);
                    let other = if target == *la { sb } else { sa };
                    let closure: u64 = by[&target]
                        .iter()
                        .filter(|(a, b, _)| *a <= hi && lo <= *b)
                        .map(|(_, _, b)| *b)
                        .sum();
                    fits |= closure + other.2 <= job_max;
                }
            }
            deep.push((k, seeds.len(), fits));
        }
        (max, deep)
    }

    /// Every level >= 1 non-overlapping.
    pub fn assert_levels_disjoint(&self) {
        let mut by: BTreeMap<u8, Vec<(u64, u64)>> = BTreeMap::new();
        for (id, ks) in &self.keys {
            let e = self
                .m
                .segments
                .iter()
                .find(|e| &e.segment_id == id)
                .unwrap();
            let l = e.level.as_ref().unwrap().level;
            if l >= 1 {
                by.entry(l).or_default().push((ks[0], ks[ks.len() - 1]));
            }
        }
        for (l, mut v) in by {
            v.sort_unstable();
            for w in v.windows(2) {
                assert!(w[0].1 < w[1].0, "level {l} overlaps: {:?} {:?}", w[0], w[1]);
            }
        }
    }
}

/// Never stall, at prod limits: 20 GB scratch, 1/2/4 jobs (job_max 10 /
/// 5 / 2.5 GB), 5 GiB cap, θ 50 GB; random level-0
/// runs (flushes and tier outputs, whole range or part of it, 25 MB to
/// 7 GB, some over job_max) and 0-8 generations of key-partitioned
/// segments; everything cold or nothing cold. Planning and applying until
/// no plan is left must terminate, never run a merge over job_max or the
/// fan-in cap, keep every generation non-overlapping after every plan,
/// and end with level 0 drained below the triggers (empty when cold).
#[test]
fn random_bulk_states_at_prod_limits_always_settle() {
    random_bulk_states_settle(None);
}

/// The same with streamed inputs (phase G): job bound θ (50 GB) instead of
/// scratch / (2 x jobs); a runs-merge over θ waits, every range still
/// drains.
#[test]
fn random_bulk_states_with_streamed_inputs_at_prod_limits_always_settle() {
    random_bulk_states_settle(Some(crate::stream_merge::streamed_job_bytes(
        std::time::Duration::from_secs(24 * 3600),
    )));
}

fn random_bulk_states_settle(streamed: Option<u64>) {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let bpd = 25_000_000u64;
    let (mut cases, mut plans_max, mut gens_waiting) = (0, 0, 0);
    for _case in 0..300 {
        let conc = [1usize, 2, 4][(rng.next() % 3) as usize];
        let cold = rng.next().is_multiple_of(2);
        let mut layout = LayoutPolicy::bulk_on();
        layout.scratch_bytes = Some(20_000_000_000);
        layout.concurrency = conc;
        layout.bulk.size_trigger_bytes = DEFAULT_SIZE_TRIGGER_BYTES;
        layout.bulk.cold_before_version = cold.then_some(u64::MAX);
        layout.bulk.streamed_job_bytes = streamed;
        let policy = CompactionPolicy {
            max_mergeable_docs: 0,
            max_segments_per_merge: 128,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 8,
            max_merged_segment_bytes: 5 << 30,
            tombstone_ratio_bp: None,
            layout,
        };
        let opts = CompactOptions::tiered(policy.clone());
        let shape = BulkShape::of(&policy);
        if streamed.is_some() {
            // θ when one 5 GiB output + 768 MiB of windows fit a job's
            // share of scratch (1 or 2 jobs); else the phase-1 bound.
            let fits = 20_000_000_000 / conc as u64 >= (5u64 << 30) + (768 << 20);
            let want = if fits {
                DEFAULT_SIZE_TRIGGER_BYTES
            } else {
                shape.hydrated_max
            };
            assert_eq!(shape.job_max, want, "{conc} jobs");
        }
        let mut w = World::new(bpd);
        let seg_keys = |rng: &mut Rng, lo: u64, hi: u64| {
            let bytes = 25_000_000 + rng.next() % 7_000_000_000;
            let n = (bytes / bpd).max(1);
            let mut ks: Vec<u64> = (0..n).map(|_| lo + rng.next() % (hi - lo)).collect();
            ks.sort_unstable();
            ks
        };
        for level in 1..=(rng.next() % 9) as u8 {
            let n = 1 + rng.next() % 8;
            let mut cuts: Vec<u64> = (0..n - 1).map(|_| rng.next()).collect();
            cuts.sort_unstable();
            cuts.dedup();
            let mut bounds = vec![0u64];
            bounds.extend(cuts);
            bounds.push(u64::MAX);
            for pair in bounds.windows(2) {
                if pair[1] > pair[0] + 1 {
                    let ks = seg_keys(&mut rng, pair[0], pair[1]);
                    w.add(ks, Some(level), None);
                }
            }
        }
        for _ in 0..rng.next() % 80 {
            let (lo, hi) = if rng.next().is_multiple_of(2) {
                (0, u64::MAX)
            } else {
                let a = rng.next() / 2;
                (a, a + rng.next() / 2 + 2)
            };
            let ks = seg_keys(&mut rng, lo, hi);
            if rng.next().is_multiple_of(3) {
                let v = w.m.version;
                w.m.version += 2;
                w.add(ks, Some(0), Some([v, v + 1]));
            } else {
                w.flush(ks);
            }
        }
        let mut plans = 0;
        while let Some(plan) = w.plan(&opts) {
            let l = plan.layout.as_ref().unwrap();
            let kind = l.bulk.as_ref().unwrap().kind;
            let read = w.apply(&plan);
            if kind != BulkKind::Move {
                assert!(
                    read <= shape.job_max,
                    "{kind:?} read {read} > {}",
                    shape.job_max
                );
                assert!(plan.inputs.len() <= shape.fan_in);
            }
            w.assert_levels_disjoint();
            plans += 1;
            assert!(plans < 20_000, "no end: {plans} plans");
        }
        assert!(!needs_compaction(&w.m, &policy));
        let counts = w.level_counts();
        let l0 = counts.get(&0).copied().unwrap_or(0);
        let levels_full = counts.keys().filter(|l| **l >= 1).count() == u8::MAX as usize;
        let total: u64 = w.m.segments.iter().map(|e| e.size_bytes.unwrap()).sum();
        let small = total < 2 * shape.s_cap;
        if small {
            // D10: main's tiered rule, level 0 under its trigger.
            assert!(l0 < 8, "small namespace: {l0} runs");
        } else if cold && !levels_full {
            assert_eq!(l0, 0, "cold level 0 not drained (conc {conc})");
        } else if cold {
            assert!(l0 < 8, "{l0} runs with every level taken");
        } else {
            let g = gauges_of(&w.m);
            assert!(g.max_range_unsorted_bytes < shape.size_trigger, "{g:?}");
            let flushes =
                w.m.segments
                    .iter()
                    .filter(|e| e.level.as_ref().unwrap().level == 0 && is_flush_run(e))
                    .count();
            assert!(flushes < shape.tier_fan_in, "{flushes} flush runs left");
        }
        // Phase H: at rest a point lookup opens at most RUNS_MERGE
        // generations, unless no unit fits one job at each such key.
        let (_, deep) = w.deep_keys(shape.job_max);
        for (key, depth, fits) in &deep {
            assert!(!fits, "depth {depth} at {key} with a unit that fits");
            // With the streamed bound θ every deep key gets a unit: only
            // the phase-1 bound (4 jobs here) leaves generations waiting.
            assert!(
                !shape.streamed,
                "streamed (job_max {}): depth {depth} at {key}",
                shape.job_max
            );
        }
        if !deep.is_empty() {
            gens_waiting += 1;
        }
        cases += 1;
        plans_max = plans_max.max(plans);
    }
    println!(
        "{cases} random bulk states settled; most plans {plans_max}; \
         {gens_waiting} ended deeper than {RUNS_MERGE} with no unit that fits one job"
    );
}
