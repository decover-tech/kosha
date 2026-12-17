//! One mergeable overview per immutable reader. A manifest change does
//! not invalidate unchanged segments. Deletes and DLS are part of the
//! exact live mask, including when two masks have the same cardinality.
//! Keep untrimmed buckets: a local runner-up can win the global reduction.

use super::*;

type States = HashMap<String, AggregationState>;
const MAX_SEGMENT_BYTES: u64 = 8 << 20;
const MAX_TOTAL_BYTES: u64 = 512 << 20;

/// Only filter-only overviews with grouped document counts. In particular
/// never retain root top hits (they can own the reader), scores or replay.
pub(super) fn key(q: &SearchQuery) -> Option<Arc<str>> {
    if q.max_results != 0
        || q.filter.is_none()
        || q.knn.is_some()
        || q.has_lexical_query()
        || q.aggs.len() < 2
        || !q
            .aggs
            .values()
            .any(|a| matches!(a, Aggregation::Cardinality { .. }))
        || !q
            .aggs
            .values()
            .any(|a| matches!(a, Aggregation::Terms { aggs: Some(_), .. }))
        || !q.aggs.values().all(|a| supported(a, false))
    {
        return None;
    }
    let mut value = serde_json::to_value(&q.aggs).ok()?;
    value.sort_all_objects();
    let key = serde_json::to_string(&value).ok()?;
    (key.len() <= 16384).then(|| key.into())
}

fn supported(a: &Aggregation, nested: bool) -> bool {
    let (children, nested) = match a {
        Aggregation::Cardinality { .. } | Aggregation::Min { .. } | Aggregation::Max { .. } => {
            return true
        }
        Aggregation::Terms { terms, aggs }
            if terms.missing.is_none() && terms.order.is_none() && terms.size <= 256 =>
        {
            (aggs, nested)
        }
        Aggregation::Filter { aggs, .. } if !nested => (aggs, false),
        Aggregation::Nested { aggs, .. } if !nested => (aggs, true),
        Aggregation::ReverseNested { aggs, .. } if nested => (aggs, false),
        Aggregation::TopHits { top_hits } => {
            return nested
                && top_hits.size <= 2
                && top_hits.from == 0
                && (!top_hits.source.enabled || !top_hits.source.includes.is_empty())
        }
        _ => return false,
    };
    children
        .iter()
        .flat_map(|m| m.values())
        .all(|child| supported(child, nested))
}

// Remember only the filter and aggregation definition. Background work
// goes through the same hydration, admission and aggregation code as a read.
#[derive(Default)]
pub(super) struct Recipes(Mutex<HashMap<String, Arc<SearchQuery>>>);

impl Recipes {
    pub(super) fn remember(&self, ns: &NamespaceId, q: &SearchQuery) {
        let mut recipes = self.0.lock().unwrap();
        if !recipes.contains_key(&ns.0) && recipes.len() >= 128 {
            if let Some(old) = recipes.keys().next().cloned() {
                recipes.remove(&old);
            }
        }
        let mut request: SearchQuery =
            serde_json::from_value(serde_json::json!({"query_text":"","max_results":0})).unwrap();
        request.filter.clone_from(&q.filter);
        request.aggs.clone_from(&q.aggs);
        recipes.insert(ns.0.clone(), Arc::new(request));
    }

    pub(super) fn forget(&self, matches: impl Fn(&str) -> bool) {
        self.0.lock().unwrap().retain(|ns, _| !matches(ns));
    }
}

impl Searcher {
    /// Last eligible overview for the rewarmer. Execute only for changed
    /// segments; no output from this internal request is served to clients.
    pub fn aggregation_warm_query(&self, ns: &NamespaceId) -> Option<Arc<SearchQuery>> {
        self.agg_recipes.0.lock().unwrap().get(&ns.0).cloned()
    }
}

struct Snapshot {
    spec: Arc<str>,
    live: Arc<DocSet>,
    states: States,
}

#[derive(Default)]
struct Slot {
    building: bool,
    snapshot: Option<Snapshot>,
    charged: u64,
}

#[derive(Default)]
pub(super) struct Cache {
    slot: Mutex<Slot>,
    ready: Condvar,
}

impl Cache {
    pub(super) fn release(&mut self, ledger: &MemoryLedger) {
        let slot = self.slot.get_mut().unwrap_or_else(|e| e.into_inner());
        ledger
            .summary_bytes
            .fetch_sub(slot.charged, Ordering::Relaxed);
    }
}

// Wake waiters even if reading a missing column or parsing Bates fails.
struct Builder<'a>(&'a Cache);

impl Drop for Builder<'_> {
    fn drop(&mut self) {
        self.0
            .slot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .building = false;
        self.0.ready.notify_all();
    }
}

impl Slot {
    fn reserve(&mut self, reader: &TrackedSegment, size: u64) -> bool {
        if size > MAX_SEGMENT_BYTES {
            return false;
        }
        let growth = size.saturating_sub(self.charged);
        if growth == 0 {
            return true;
        }
        let limit = MAX_TOTAL_BYTES.min(reader.ledger.max_live_bytes / 8);
        if reader
            .ledger
            .summary_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(growth).filter(|&total| total <= limit)
            })
            .is_err()
        {
            return false;
        }
        // Charge high water until the reader is evicted, like lazy columns.
        reader.charge_growth(growth);
        self.charged = size;
        true
    }
}

pub(super) fn collect(
    reader: &Arc<TrackedSegment>,
    live: &Arc<DocSet>,
    key: &Arc<str>,
    q: &SearchQuery,
    budget: &AtomicUsize,
    stats: &OpenStatsCollector,
    permit: &AdmissionPermit,
) -> Result<States, KoshaError> {
    // A per-reader single builder. Waiters retain their own deadline and
    // can still read the previous snapshot while its replacement builds.
    let cache = &reader.summary;
    let mut slot = cache.slot.lock().unwrap();
    loop {
        permit.check_deadline("waiting for a segment aggregation summary")?;
        if let Some(s) = &slot.snapshot {
            if s.spec == *key && s.live == *live {
                stats.summary_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(s.states.clone());
            }
        }
        if !slot.building {
            break;
        }
        slot = if let Some((start, limit)) = permit.deadline {
            cache
                .ready
                .wait_timeout(slot, limit.saturating_sub(start.elapsed()))
                .unwrap()
                .0
        } else {
            cache.ready.wait(slot).unwrap()
        };
    }
    slot.building = true;
    drop(slot);
    let _builder = Builder(cache);
    let wanted: Vec<_> = live.iter().collect();
    let states = if reader.has_filter_columns() {
        agg_plan::collect(reader, live, &wanted, &q.aggs, budget, true)?
    } else {
        // Preserve legacy filters.bin semantics. Its store is already resident.
        let store = reader.filter_store_for(&q.filter_column_fields())?;
        let ctx = AggCtx {
            segment: Some(reader),
            ..Default::default()
        };
        q.aggs
            .iter()
            .map(|(name, agg)| {
                Ok((
                    name.clone(),
                    aggregate_matches(AggSource::Rows(&store), &wanted, agg, &ctx)?,
                ))
            })
            .collect::<Result<_, KoshaError>>()?
    };
    let base = 512 + key.len() + (live.universe() as usize).div_ceil(64) * 8;
    let bytes = tree_bytes(&states, &mut HashSet::new());
    let mut slot = cache.slot.lock().unwrap();
    if bytes.is_some_and(|n| slot.reserve(reader, (base + n) as u64)) {
        slot.snapshot = Some(Snapshot {
            spec: key.clone(),
            live: live.clone(),
            states: states.clone(),
        });
        stats.summary_builds.fetch_add(1, Ordering::Relaxed);
    } else {
        stats.summary_bypasses.fetch_add(1, Ordering::Relaxed);
    }
    Ok(states)
}

// Conservative retained heap estimate including map/node overhead. Reject
// incomplete states before cloning: a deferred pass owns a reader Arc.
fn tree_bytes(states: &States, seen: &mut HashSet<usize>) -> Option<usize> {
    let mut bytes = 128 + states.capacity() * 1024;
    let key_bytes = |k: &[String]| 256 + k.iter().map(|s| s.len() + 64).sum::<usize>();
    for (name, s) in states {
        if !s.deferred.is_empty() || s.histogram_params.is_some() || s.metric.quantiles.is_some() {
            return None;
        }
        bytes += name.len();
        for card in s.cardinality.iter().chain(&s.metric.cardinality) {
            bytes += card.summary_bytes(seen);
        }
        for key in s.buckets.keys() {
            bytes += key_bytes(key);
        }
        for (key, metrics) in &s.sub {
            bytes += key_bytes(key) + metrics.capacity() * 384;
            for (name, m) in metrics {
                if m.quantiles.is_some() {
                    return None;
                }
                bytes += name.len();
                if let Some(c) = &m.cardinality {
                    bytes += c.summary_bytes(seen);
                }
            }
        }
        for (k, children) in &s.sub_aggs {
            bytes += key_bytes(k) + tree_bytes(children, seen)?;
        }
        if let Some(n) = &s.nested {
            bytes += tree_bytes(&n.subs, seen)?;
        }
        if let Some(r) = &s.reverse {
            bytes += tree_bytes(&r.subs, seen)?;
        }
        if let Some(hits) = &s.top_hits {
            bytes += hits.summary_bytes()?;
        }
        if bytes > MAX_SEGMENT_BYTES as usize {
            return None;
        }
    }
    Some(bytes)
}
