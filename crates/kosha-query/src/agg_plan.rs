//! Filter-only aggregation planning over immutable columnar segments.
//!
//! Values shared by siblings live for one candidate set. Large terms
//! aggregations carry compact (row, ordinal) pairs to the namespace merge,
//! where global counts determine which keys need their children evaluated.

use super::*;

#[derive(Clone, Hash, Eq, PartialEq)]
enum Key {
    Numeric(String),
    Distinct(String, usize),
    Counts(String),
}

// Never cache hit sources, readers, query scores or a final estimate.
// A cache entry holds a mergeable partial scoped to the exact live bitmap.
#[derive(Clone)]
enum Partial {
    Numeric(MetricPartial),
    Distinct(hll::CardinalityState),
    Counts(Vec<(String, usize)>),
}

impl Partial {
    fn state(self) -> AggregationState {
        let mut state = AggregationState::default();
        match self {
            Self::Numeric(m) => state.metric = m,
            Self::Distinct(c) => state.cardinality = Some(c),
            Self::Counts(v) => state.buckets = v.into_iter().map(|(k, n)| (vec![k], n)).collect(),
        }
        state
    }
}

#[derive(Default)]
pub(super) struct SegmentCache {
    live: Option<Arc<DocSet>>,
    entries: HashMap<Key, Partial>,
    used: usize,
    charged: usize,
}

impl SegmentCache {
    fn lookup(&self, live: &Arc<DocSet>, key: &Key) -> Option<Partial> {
        if self.live.as_ref()? != live {
            return None;
        }
        self.entries.get(key).cloned()
    }

    fn remember(
        &mut self,
        reader: &TrackedSegment,
        live: &Arc<DocSet>,
        key: Key,
        state: &AggregationState,
    ) {
        // A small fraction of an open reader, never more than 64 KiB.
        // Include conservative allowances for map entries and tree nodes.
        let budget = (reader.bytes.load(Ordering::Relaxed) as usize / 32).min(64 * 1024);
        let bitmap = (live.universe() as usize).div_ceil(64) * 8 + 128;
        if bitmap >= budget {
            return;
        }
        let same = self.live.as_ref() == Some(live);
        if same && self.entries.contains_key(&key) {
            return;
        }
        let used = if same { self.used } else { bitmap };
        let field = match &key {
            Key::Numeric(f) | Key::Distinct(f, _) | Key::Counts(f) => f,
        };
        let mut cost = 768 + field.len();
        let partial = match &key {
            Key::Numeric(_) => Partial::Numeric(state.metric.clone()),
            Key::Distinct(..) => {
                let Some(c) = state.cardinality.as_ref() else {
                    return;
                };
                match c {
                    hll::CardinalityState::Packed { .. } => return,
                    hll::CardinalityState::Hll(h) => cost += std::mem::size_of_val(&**h),
                    hll::CardinalityState::Exact { set, .. } => {
                        if set.len() > budget / 128 {
                            return;
                        }
                        cost += set.iter().map(|s| 128 + s.len()).sum::<usize>();
                    }
                }
                if used + cost > budget {
                    return;
                }
                Partial::Distinct(c.clone())
            }
            Key::Counts(_) => {
                if state.buckets.len() > budget / 64 {
                    return;
                }
                cost += state.buckets.keys().map(|k| 64 + k[0].len()).sum::<usize>();
                if used + cost > budget {
                    return;
                }
                Partial::Counts(
                    state
                        .buckets
                        .iter()
                        .map(|(k, n)| (k[0].clone(), *n))
                        .collect(),
                )
            }
        };
        if used + cost > budget {
            return;
        }
        if !same {
            self.entries = HashMap::new();
            self.live = Some(Arc::clone(live));
        }
        self.used = used + cost;
        // Keep the high-water charge until eviction, as with lazy columns.
        if self.used > self.charged {
            reader.charge_growth((self.used - self.charged) as u64);
            self.charged = self.used;
        }
        self.entries.insert(key, partial);
    }
}

fn cache_key(agg: &Aggregation) -> Option<Key> {
    match agg {
        Aggregation::Cardinality { cardinality: c } => {
            Some(Key::Distinct(c.field.clone(), c.precision_threshold))
        }
        Aggregation::Terms { terms, aggs: None } if terms.missing.is_none() => {
            Some(Key::Counts(terms.field.clone()))
        }
        _ => {
            // Min, max, avg, sum and stats all collect the same partial.
            let (kind, field) = agg.metric()?;
            (!matches!(kind, MetricKind::Percentiles | MetricKind::ValueCount))
                .then(|| Key::Numeric(field.to_owned()))
        }
    }
}

pub(super) fn collect(
    reader: &Arc<TrackedSegment>,
    live: &Arc<DocSet>,
    wanted: &[u32],
    aggs: &HashMap<String, Aggregation>,
    replay_budget: &AtomicUsize,
    pack: bool,
) -> Result<HashMap<String, AggregationState>, KoshaError> {
    let src = AggSource::Columns(reader);
    let ctx = AggCtx {
        segment: Some(reader),
        ..Default::default()
    };
    let mut columns = DistinctColumns {
        pack,
        ..Default::default()
    };
    let mut metrics: HashMap<&str, MetricPartial> = HashMap::new();
    let mut result = HashMap::with_capacity(aggs.len());
    // Process nested siblings last so reverse_nested can reuse the root
    // columns regardless of HashMap iteration order.
    let nested = |(_, a): &(&String, &Aggregation)| matches!(a, Aggregation::Nested { .. });
    for (name, agg) in aggs
        .iter()
        .filter(|row| !nested(row))
        .chain(aggs.iter().filter(nested))
    {
        let key = cache_key(agg).filter(|k| !pack || !matches!(k, Key::Distinct(..)));
        let cached = key
            .as_ref()
            .and_then(|k| reader.agg_cache.lock().unwrap().lookup(live, k));
        if let Some(hit) = cached {
            result.insert(name.clone(), hit.state());
            continue;
        }
        let state = match agg {
            Aggregation::Terms {
                terms,
                aggs: Some(children),
            } => {
                let values = source_values(src, &terms.field, wanted)?;
                // A small dictionary or a large requested window is cheaper
                // in one pass. Replay only non-ordering, per-key children.
                if terms.missing.is_none()
                    && terms.order.is_none()
                    && values.names.len() > terms.size.saturating_mul(2).max(64)
                    && (!pack || values.names.len() > 256)
                    && !children.is_empty()
                    && children.values().all(|a| {
                        matches!(
                            a,
                            Aggregation::TopHits { .. } | Aggregation::Cardinality { .. }
                        )
                    })
                {
                    defer(reader, values, wanted, live, replay_budget)
                } else {
                    aggregate_values(src, wanted, agg, &ctx, vec![values], &mut columns)?
                }
            }
            Aggregation::Cardinality { cardinality: c } if aggs.len() > 1 => {
                let column = distinct_column(&mut columns, src, &c.field, wanted)?;
                let card = column.all(c.precision_threshold);
                AggregationState {
                    cardinality: Some(card),
                    ..Default::default()
                }
            }
            _ if matches!(key, Some(Key::Numeric(_))) => {
                let (kind, field) = agg.metric().unwrap();
                let metric = match metrics.entry(field) {
                    std::collections::hash_map::Entry::Occupied(e) => e.get().clone(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let mut m = MetricPartial::default();
                        visit_metric_values(src, field, kind, wanted, |_, sample| {
                            m.observe(kind, sample)
                        })?;
                        e.insert(m).clone()
                    }
                };
                AggregationState {
                    metric,
                    ..Default::default()
                }
            }
            _ => aggregate_with_columns(src, wanted, agg, &ctx, &mut columns)?,
        };
        if let Some(k) = key {
            reader
                .agg_cache
                .lock()
                .unwrap()
                .remember(reader, live, k, &state);
        }
        result.insert(name.clone(), state);
    }
    Ok(result)
}

// Across all segments and siblings of one search. After this much scratch
// space, keep only the exact match mask and re-read the immutable column.
// The global bucket count map is still proportional to distinct keys.
pub(super) const REPLAY_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct DeferredTerms {
    reader: Arc<TrackedSegment>,
    input: Replay,
}

#[derive(Clone)]
enum Replay {
    Prepared(SourceValues),
    Recompute(Arc<DocSet>),
}

fn defer(
    reader: &Arc<TrackedSegment>,
    mut values: SourceValues,
    wanted: &[u32],
    live: &Arc<DocSet>,
    replay_budget: &AtomicUsize,
) -> AggregationState {
    let mut counts = vec![0usize; values.names.len()];
    for (wi, id) in &mut values.pairs {
        *wi = wanted[*wi as usize];
        counts[*id as usize] += 1;
    }
    let bytes = values.pairs.capacity() * std::mem::size_of::<(u32, u32)>()
        + values.names.capacity() * std::mem::size_of::<String>()
        + values.names.iter().map(String::capacity).sum::<usize>();
    let prepared = replay_budget
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
            left.checked_sub(bytes)
        })
        .is_ok();
    let buckets = values
        .names
        .iter()
        .zip(counts)
        .filter(|(_, n)| *n > 0)
        .map(|(key, n)| (vec![key.clone()], n))
        .collect();
    AggregationState {
        buckets,
        deferred: vec![DeferredTerms {
            reader: reader.clone(),
            input: if prepared {
                Replay::Prepared(values)
            } else {
                Replay::Recompute(live.clone())
            },
        }],
        ..Default::default()
    }
}

/// Select by exact global count descending, then by key ascending. Retain
/// all counts in the state for sum_other_doc_count and external mergers.
pub(super) fn winners<'a>(
    state: &'a AggregationState,
    terms: &kosha_core::AggTerms,
) -> Vec<(&'a [String], usize)> {
    let mut keys: Vec<_> = state
        .buckets
        .iter()
        .filter(|(_, n)| **n >= terms.min_doc_count.unwrap_or(1))
        .map(|(k, n)| (k.as_slice(), *n))
        .collect();
    let cmp =
        |a: &(&[String], usize), b: &(&[String], usize)| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0));
    if keys.len() > terms.size {
        keys.select_nth_unstable_by(terms.size, cmp);
        keys.truncate(terms.size);
    }
    keys.sort_unstable_by(cmp);
    keys
}

impl DeferredTerms {
    fn replay(
        self,
        agg: &Aggregation,
        keep: Option<&HashSet<&str>>,
    ) -> Result<AggregationState, KoshaError> {
        let values = match self.input {
            Replay::Prepared(values) => values,
            Replay::Recompute(live) => {
                let Aggregation::Terms { terms, .. } = agg else {
                    unreachable!()
                };
                let wanted: Vec<_> = live.iter().collect();
                let mut values =
                    source_values(AggSource::Columns(&self.reader), &terms.field, &wanted)?;
                for (wi, _) in &mut values.pairs {
                    *wi = wanted[*wi as usize];
                }
                values
            }
        };
        let mut names = Vec::new();
        let remap: Vec<_> = values
            .names
            .into_iter()
            .map(|name| {
                if keep.is_some_and(|k| !k.contains(name.as_str())) {
                    return u32::MAX;
                }
                let new_id = names.len() as u32;
                names.push(name);
                new_id
            })
            .collect();
        if names.is_empty() {
            return Ok(AggregationState::default());
        }
        // Restrict ordinals as well as rows. A recipient list can hold a
        // retained address alongside many addresses that lost the cut.
        let mut wanted = Vec::new();
        let mut pairs = values.pairs;
        pairs.retain_mut(|(seq, id)| {
            *id = remap[*id as usize];
            if *id == u32::MAX {
                return false;
            }
            if wanted.last() != Some(seq) {
                wanted.push(*seq);
            }
            *seq = (wanted.len() - 1) as u32;
            true
        });
        let ctx = AggCtx {
            segment: Some(&self.reader),
            ..Default::default()
        };
        let mut out = aggregate_values(
            AggSource::Columns(&self.reader),
            &wanted,
            agg,
            &ctx,
            vec![SourceValues { names, pairs }],
            &mut DistinctColumns::default(),
        )?;
        out.buckets.clear(); // pass one already counted them
        Ok(out)
    }
}

pub(super) fn resolve(
    query: &SearchQuery,
    states: &mut HashMap<String, AggregationState>,
    partial: bool,
    permit: Option<&AdmissionPermit>,
) -> Result<(), KoshaError> {
    for (name, state) in states {
        if state.deferred.is_empty() {
            continue;
        }
        let agg = &query.aggs[name];
        let Aggregation::Terms { terms, .. } = agg else {
            unreachable!()
        };
        let pending = std::mem::take(&mut state.deferred);
        let keep = (!partial).then(|| {
            winners(state, terms)
                .into_iter()
                .map(|(k, _)| k[0].as_str())
                .collect::<HashSet<_>>()
        });
        let replayed = pending
            .into_par_iter()
            .map(|d| {
                if let Some(p) = permit {
                    p.check_deadline("aggregation replay")?;
                }
                d.replay(agg, keep.as_ref())
            })
            .try_reduce(AggregationState::default, |mut a, b| {
                a.merge(b);
                Ok(a)
            })?;
        state.merge(replayed);
    }
    Ok(())
}
