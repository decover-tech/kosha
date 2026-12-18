//! The `top_hits` aggregation: the best documents of each bucket by a
//! sort, with their `_source`.
//!
//! Query then fetch, as in OpenSearch. While a segment aggregates, each
//! bucket keeps its best `from + size` rows by their sort keys, read from
//! the filter columns (a root document's id comes from `doc_meta`; no
//! document is read). The per-segment partials merge exactly: the best
//! `from + size` of the union are the best of each segment's best. Only
//! then are the winners' stored documents fetched, through the page
//! materializer (so a cold segment reads ranged spans, not whole files),
//! and only for the hits the finished response still holds: a bucket that
//! `terms.size` or `composite.size` cuts never fetches anything. Inside
//! `nested` a hit's `_source` is its element, already in hand.
//!
//! Order: the `sort` keys (default `_score` descending), then index order
//! within a segment and `_id` across segments. A field with several
//! values sorts by its smallest ascending and its largest descending;
//! documents without one go last unless `missing: "_first"`.

use super::*;

/// One hit of a `top_hits` partial.
#[derive(Clone)]
pub(crate) struct TopHit {
    keys: Vec<SortValue>,
    id: String,
    score: Option<f64>,
    /// Inside `nested`: the element's path and position.
    nested: Option<(String, u32)>,
    source: HitSource,
}

#[derive(Clone)]
enum HitSource {
    /// A root document to fetch: its segment and seq.
    Stored(Arc<TrackedSegment>, u32),
    /// Waiting in a [`FetchPlan`] under this index.
    Pending(usize),
    /// Fetched (or an element), filtered; `None` for `_source: false`.
    Ready(Option<serde_json::Map<String, serde_json::Value>>),
}

/// A bucket's `top_hits` partial: the best `window` hits seen so far.
#[derive(Clone)]
pub(crate) struct TopHitsPartial {
    order: Arc<Vec<kosha_core::TopHitsSort>>,
    window: usize,
    /// Rows in the bucket (documents, or elements inside `nested`).
    total: usize,
    max_score: Option<f64>,
    hits: Vec<TopHit>,
}

fn compare_one(x: &SortValue, y: &SortValue, spec: &kosha_core::TopHitsSort) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (x, y) {
        (SortValue::Missing, SortValue::Missing) => Ordering::Equal,
        (SortValue::Missing, _) => {
            if spec.missing_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, SortValue::Missing) => {
            if spec.missing_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        _ if spec.descending => y.compare(x),
        _ => x.compare(y),
    }
}

fn compare_keys(
    a: &[SortValue],
    b: &[SortValue],
    order: &[kosha_core::TopHitsSort],
) -> std::cmp::Ordering {
    for ((x, y), spec) in a.iter().zip(b).zip(order) {
        let ord = compare_one(x, y, spec);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

fn compare_hits(a: &TopHit, b: &TopHit, order: &[kosha_core::TopHitsSort]) -> std::cmp::Ordering {
    compare_keys(&a.keys, &b.keys, order)
        .then_with(|| a.id.cmp(&b.id))
        .then_with(|| {
            a.nested
                .as_ref()
                .map(|n| n.1)
                .cmp(&b.nested.as_ref().map(|n| n.1))
        })
}

impl TopHitsPartial {
    pub(crate) fn merge(&mut self, other: TopHitsPartial) {
        self.total += other.total;
        self.max_score = match (self.max_score, other.max_score) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        self.hits.extend(other.hits);
        let order = Arc::clone(&self.order);
        self.hits.sort_by(|a, b| compare_hits(a, b, &order));
        self.hits.truncate(self.window);
    }
}

/// The effective sort: the request's, or by score.
fn effective_order(spec: &kosha_core::AggTopHits) -> Vec<kosha_core::TopHitsSort> {
    if spec.sort.is_empty() {
        vec![kosha_core::TopHitsSort {
            field: "_score".into(),
            descending: true,
            missing_first: false,
            unmapped_type: None,
        }]
    } else {
        spec.sort.clone()
    }
}

/// Visit values without constructing a column for a single min/max hit.
fn visit_sort_values(
    src: AggSource<'_>,
    field: &str,
    wanted: &[u32],
    mut offer: impl FnMut(usize, SortValue),
) -> Result<(), KoshaError> {
    use kosha_core::FilterColumnKind;
    use kosha_segment::filter_columns::FilterColumn;
    use kosha_segment::filter_eval::resolve_column;
    let text = |wi: usize, v: &str, offer: &mut dyn FnMut(usize, SortValue)| {
        match v
            .starts_with('[')
            .then(|| kosha_core::list_elements(v))
            .flatten()
        {
            // An empty list is no value.
            Some(elements) => elements
                .into_iter()
                .for_each(|e| offer(wi, SortValue::Text(e))),
            None => offer(wi, SortValue::Text(v.to_string())),
        }
    };
    match src {
        AggSource::Rows(store) => {
            if let Some(rows) = kosha_core::lookup_field(&store.string_fields, field) {
                for_each_wanted_entry_by(
                    rows,
                    |e| e.0,
                    wanted,
                    |wi, i| text(wi, &rows[i].1, &mut offer),
                );
            }
            if let Some(rows) = kosha_core::lookup_field(&store.integer_fields, field) {
                for_each_wanted_entry_by(
                    rows,
                    |e| e.0,
                    wanted,
                    |wi, i| offer(wi, SortValue::Number(rows[i].1 as f64)),
                );
            }
            if let Some(rows) = kosha_core::lookup_field(&store.float_fields, field) {
                for_each_wanted_entry_by(
                    rows,
                    |e| e.0,
                    wanted,
                    |wi, i| offer(wi, SortValue::Number(rows[i].1)),
                );
            }
        }
        AggSource::Columns(reader) => {
            for kind in [
                FilterColumnKind::String,
                FilterColumnKind::Integer,
                FilterColumnKind::Float,
            ] {
                let Some(column) = resolve_column(reader, field, kind)? else {
                    continue;
                };
                match column.as_ref() {
                    FilterColumn::String(c) => {
                        let ords = c.ords();
                        for_each_wanted_entry(c.docs(), wanted, |wi, i| {
                            text(wi, c.term(ords.get(i)), &mut offer)
                        });
                    }
                    FilterColumn::Integer(c) => {
                        let values = c.values();
                        for_each_wanted_entry(c.docs(), wanted, |wi, i| {
                            offer(wi, SortValue::Number(values[i] as f64))
                        });
                    }
                    FilterColumn::Float(c) => {
                        let values = c.values();
                        for_each_wanted_entry(c.docs(), wanted, |wi, i| {
                            offer(wi, SortValue::Number(values[i]))
                        });
                    }
                }
            }
        }
    }
    Ok(())
}

/// Keep the worst retained row at the top. A shared nested element may
/// represent several roots with different scores.
struct Pick<'a> {
    order: &'a [kosha_core::TopHitsSort],
    keys: Vec<SortValue>,
    wi: usize,
    root: u32,
}
impl Ord for Pick<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        compare_keys(&self.keys, &other.keys, self.order)
            .then_with(|| (self.wi, self.root).cmp(&(other.wi, other.root)))
    }
}
impl PartialOrd for Pick<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Pick<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Pick<'_> {}

fn pick_rows<'a>(
    order: &'a [kosha_core::TopHitsSort],
    window: usize,
    src: AggSource<'_>,
    wanted: &[u32],
    ctx: &AggCtx<'_>,
    scores: Option<&DocScores>,
) -> Result<Vec<Pick<'a>>, KoshaError> {
    if window == 0 || wanted.is_empty() {
        return Ok(Vec::new());
    }
    let roots = |wi: usize| -> &[u32] {
        match ctx.nested {
            Some(link) => &link.roots[link.group[wanted[wi] as usize] as usize],
            None => &wanted[wi..=wi],
        }
    };
    // Unscored hits in index order need only the first window of rows.
    if scores.is_none() && order.iter().all(|s| s.field == "_score") {
        let mut out = Vec::new();
        for wi in 0..wanted.len() {
            for &root in roots(wi) {
                out.push(Pick {
                    order,
                    keys: vec![SortValue::Number(0.0); order.len()],
                    wi,
                    root,
                });
                if out.len() == window {
                    return Ok(out);
                }
            }
        }
        return Ok(out);
    }
    // With missing last, the best value over all entries also wins over
    // the per-row extrema, including rows with more than one value.
    if let [sort] = order {
        if window == 1 && !sort.missing_first && !matches!(sort.field.as_str(), "_score" | "_doc") {
            let mut best = (0, SortValue::Missing);
            visit_sort_values(src, &sort.field, wanted, |wi, v| {
                if compare_one(&v, &best.1, sort)
                    .then_with(|| wi.cmp(&best.0))
                    .is_lt()
                {
                    best = (wi, v);
                }
            })?;
            return Ok(vec![Pick {
                order,
                keys: vec![best.1],
                wi: best.0,
                root: roots(best.0)[0],
            }]);
        }
    }
    let mut columns = Vec::with_capacity(order.len());
    for sort in order {
        let mut column = Vec::new();
        if !matches!(sort.field.as_str(), "_score" | "_doc") {
            column.resize(wanted.len(), SortValue::Missing);
            visit_sort_values(src, &sort.field, wanted, |wi, v| {
                let old = &mut column[wi];
                if matches!(old, SortValue::Missing) || compare_one(&v, old, sort).is_lt() {
                    *old = v;
                }
            })?;
        }
        columns.push(column);
    }
    let mut heap = std::collections::BinaryHeap::with_capacity(window);
    let mut keys = Vec::with_capacity(order.len());
    for (wi, &seq) in wanted.iter().enumerate() {
        for &root in roots(wi) {
            keys.clear();
            for (sort, col) in order.iter().zip(&columns) {
                keys.push(match sort.field.as_str() {
                    "_score" => {
                        SortValue::Number(scores.and_then(|s| s.get(&root).copied()).unwrap_or(0.0))
                    }
                    "_doc" => SortValue::Number(seq as f64),
                    _ => col[wi].clone(),
                });
            }
            let mut pick = Pick {
                order,
                keys,
                wi,
                root,
            };
            if heap.len() < window {
                heap.push(pick);
                keys = Vec::with_capacity(order.len());
            } else {
                if pick < *heap.peek().unwrap() {
                    std::mem::swap(&mut *heap.peek_mut().unwrap(), &mut pick);
                }
                keys = pick.keys;
            }
        }
    }
    Ok(heap.into_sorted_vec())
}

/// The id of root document `seq` of `segment`.
fn root_id(segment: Option<&Arc<TrackedSegment>>, seq: u32) -> Result<String, KoshaError> {
    segment
        .and_then(|s| s.doc_meta(seq).map(|m| m.doc_id.to_string()))
        .ok_or_else(|| {
            KoshaError::CorruptSegment(format!(
                "top_hits: no document id for row {seq} (doc store offsets unreadable)"
            ))
        })
}

/// One segment's `top_hits` partial over rows `wanted`.
pub(crate) fn aggregate_top_hits(
    src: AggSource<'_>,
    wanted: &[u32],
    spec: &kosha_core::AggTopHits,
    ctx: &AggCtx<'_>,
) -> Result<AggregationState, KoshaError> {
    let order = Arc::new(effective_order(spec));
    let window = spec.window();
    let by_score = spec.by_score();
    let total = if ctx.nested.is_some() {
        wanted.iter().map(|&r| ctx.weight(r)).sum()
    } else {
        wanted.len()
    };
    let root_ctx = ctx.nested.map_or(*ctx, |link| link.root_ctx);
    let picked = pick_rows(&order, window, src, wanted, ctx, root_ctx.scores)?;
    let mut hits = Vec::with_capacity(picked.len());
    for Pick { wi, root, keys, .. } in picked {
        let score = by_score.then(|| {
            root_ctx
                .scores
                .and_then(|s| s.get(&root).copied())
                .unwrap_or(0.0)
        });
        let (nested, source) = match ctx.nested {
            None => {
                let segment = ctx.segment.ok_or_else(|| {
                    KoshaError::InvalidQuery("top_hits needs the segment's documents".into())
                })?;
                (None, HitSource::Stored(Arc::clone(segment), root))
            }
            Some(link) => {
                let row = wanted[wi] as usize;
                let source = spec.source.apply_at(
                    link.source[row].as_object().cloned().unwrap_or_default(),
                    link.path,
                );
                (
                    Some((link.path.to_string(), link.offset[row])),
                    HitSource::Ready(source),
                )
            }
        };
        hits.push(TopHit {
            keys,
            id: root_id(root_ctx.segment, root)?,
            score,
            nested,
            source,
        });
    }
    let max_score = by_score
        .then(|| {
            hits.iter()
                .filter_map(|h| h.score)
                .fold(f64::NEG_INFINITY, f64::max)
        })
        .filter(|m| m.is_finite());
    Ok(AggregationState {
        top_hits: Some(Box::new(TopHitsPartial {
            order,
            window,
            total,
            max_score,
            hits,
        })),
        ..Default::default()
    })
}

/// The marker a pending hit's `_source` renders as until it is fetched.
const PENDING_KEY: &str = "\u{0}top_hits_pending";

/// The response of a `top_hits` aggregation.
pub(crate) fn render(
    spec: &kosha_core::AggTopHits,
    partial: Option<&TopHitsPartial>,
) -> serde_json::Value {
    let (total, max_score, hits) = match partial {
        Some(p) => (p.total, p.max_score, &p.hits[..]),
        None => (0, None, &[][..]),
    };
    let rendered: Vec<serde_json::Value> = hits
        .iter()
        .skip(spec.from)
        .take(spec.size)
        .map(|hit| {
            let mut out = serde_json::Map::new();
            out.insert("_id".into(), hit.id.clone().into());
            if let Some((field, offset)) = &hit.nested {
                out.insert(
                    "_nested".into(),
                    serde_json::json!({"field": field, "offset": offset}),
                );
            }
            out.insert("_score".into(), serde_json::json!(hit.score));
            match &hit.source {
                HitSource::Ready(Some(source)) => {
                    out.insert("_source".into(), serde_json::Value::Object(source.clone()));
                }
                HitSource::Ready(None) => {}
                HitSource::Pending(index) => {
                    out.insert("_source".into(), serde_json::json!({ PENDING_KEY: index }));
                }
                HitSource::Stored(..) => {
                    // `plan_fetches` turns every stored hit into a pending
                    // one before anything renders.
                    debug_assert!(false, "top_hits hit rendered before its fetch was planned");
                }
            }
            if !spec.sort.is_empty() {
                out.insert(
                    "sort".into(),
                    serde_json::Value::Array(hit.keys.iter().map(SortValue::to_json).collect()),
                );
            }
            serde_json::Value::Object(out)
        })
        .collect();
    serde_json::json!({"hits": {
        "total": {"value": total, "relation": "eq"},
        "max_score": max_score,
        "hits": rendered,
    }})
}

/// A hit whose `_source` is still to read.
pub(crate) struct PendingHit {
    pub(crate) segment: Arc<TrackedSegment>,
    pub(crate) seq: u32,
    pub(crate) id: String,
    pub(crate) score: Option<f64>,
    /// What of the document its `_source` keeps.
    pub(crate) filter: Arc<kosha_core::SourceFilter>,
}

/// The stored documents `top_hits` partials still have to fetch.
#[derive(Default)]
pub(crate) struct FetchPlan {
    /// Per pending hit: its segment, seq, id and score, and the filter its
    /// `_source` goes through (`None`: `_source: false`).
    pub(crate) pending: Vec<PendingHit>,
}

impl FetchPlan {
    pub(crate) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Top-level fields worth fetching for the hits at `indices`: `None`
    /// for every stored field (a pattern or a whole `_source`).
    pub(crate) fn fields_for(&self, indices: &[usize]) -> Option<Vec<String>> {
        let mut out: Vec<String> = Vec::new();
        for &i in indices {
            let filter = &self.pending[i].filter;
            if filter.includes.is_empty() || filter.includes.iter().any(|p| p.contains('*')) {
                return None;
            }
            for include in &filter.includes {
                let top = include.split('.').next().unwrap_or(include).to_string();
                if !out.contains(&top) {
                    out.push(top);
                }
            }
        }
        Some(out)
    }
}

/// Visit every `top_hits` partial of `states` (and their buckets'
/// sub-aggregations) with its specification.
fn for_each_top_hits(
    aggs: &HashMap<String, Aggregation>,
    states: &mut HashMap<String, AggregationState>,
    f: &mut dyn FnMut(&kosha_core::AggTopHits, &mut TopHitsPartial),
) {
    for (name, agg) in aggs {
        if let Some(state) = states.get_mut(name) {
            visit_state(agg, state, f);
        }
    }
}

fn visit_state(
    agg: &Aggregation,
    state: &mut AggregationState,
    f: &mut dyn FnMut(&kosha_core::AggTopHits, &mut TopHitsPartial),
) {
    if let (Aggregation::TopHits { top_hits }, Some(partial)) = (agg, state.top_hits.as_deref_mut())
    {
        f(top_hits, partial);
        return;
    }
    let Some(subs) = agg.sub_aggregations() else {
        return;
    };
    let mut visit_map = |map: &mut HashMap<String, AggregationState>| {
        for (name, sub) in subs {
            if let Some(s) = map.get_mut(name) {
                visit_state(sub, s, f);
            }
        }
    };
    for map in state.sub_aggs.values_mut() {
        visit_map(map);
    }
    for map in state.histogram_sub_aggs.values_mut() {
        visit_map(map);
    }
    if let Some(nested) = state.nested.as_deref_mut() {
        visit_map(&mut nested.subs);
    }
    if let Some(reverse) = state.reverse.as_deref_mut() {
        visit_map(&mut reverse.subs);
    }
}

/// Number every stored hit of `states` into a [`FetchPlan`], leaving a
/// pending marker in its place. No I/O.
pub(crate) fn plan_fetches(
    aggs: &HashMap<String, Aggregation>,
    states: &mut HashMap<String, AggregationState>,
) -> FetchPlan {
    let mut plan = FetchPlan::default();
    for_each_top_hits(aggs, states, &mut |spec, partial| {
        let filter = Arc::new(spec.source.clone());
        for hit in &mut partial.hits {
            if let HitSource::Stored(segment, seq) = &hit.source {
                if !spec.source.enabled {
                    hit.source = HitSource::Ready(None);
                    continue;
                }
                plan.pending.push(PendingHit {
                    segment: Arc::clone(segment),
                    seq: *seq,
                    id: hit.id.clone(),
                    score: hit.score,
                    filter: Arc::clone(&filter),
                });
                hit.source = HitSource::Pending(plan.pending.len() - 1);
            }
        }
    });
    plan
}

/// The pending indices a finished response still references.
pub(crate) fn referenced(value: &serde_json::Value, out: &mut Vec<usize>) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(i) = map.get(PENDING_KEY).and_then(serde_json::Value::as_u64) {
                if map.len() == 1 {
                    out.push(i as usize);
                    return;
                }
            }
            map.values().for_each(|v| referenced(v, out));
        }
        serde_json::Value::Array(items) => items.iter().for_each(|v| referenced(v, out)),
        _ => {}
    }
}

/// Replace each pending marker of `value` with its fetched `_source`.
pub(crate) fn patch(
    value: &mut serde_json::Value,
    fetched: &HashMap<usize, serde_json::Map<String, serde_json::Value>>,
) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                if key == "_source" {
                    if let Some(i) = child.get(PENDING_KEY).and_then(serde_json::Value::as_u64) {
                        *child = serde_json::Value::Object(
                            fetched.get(&(i as usize)).cloned().unwrap_or_default(),
                        );
                        continue;
                    }
                }
                patch(child, fetched);
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(|v| patch(v, fetched)),
        _ => {}
    }
}

/// Every pending hit of `states` made ready from `fetched` (raw partials
/// handed to a caller that merges several searches' partials).
pub(crate) fn fill(
    aggs: &HashMap<String, Aggregation>,
    states: &mut HashMap<String, AggregationState>,
    fetched: &HashMap<usize, serde_json::Map<String, serde_json::Value>>,
) {
    for_each_top_hits(aggs, states, &mut |_, partial| {
        for hit in &mut partial.hits {
            if let HitSource::Pending(i) = hit.source {
                hit.source = HitSource::Ready(Some(fetched.get(&i).cloned().unwrap_or_default()));
            }
        }
    });
}

/// A stored document's `_source`: each field as the type it was indexed
/// from (lists and objects stored as JSON come back as JSON).
pub(crate) fn source_of(
    fields: &[kosha_core::Field],
) -> serde_json::Map<String, serde_json::Value> {
    use kosha_core::FieldType;
    let mut out = serde_json::Map::new();
    for field in fields {
        let text = field.value.as_str();
        let value = match field.field_type {
            FieldType::Integer => text
                .trim()
                .parse::<i64>()
                .map(serde_json::Value::from)
                .unwrap_or_else(|_| text.into()),
            FieldType::Float => text
                .trim()
                .parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map(serde_json::Value::Number)
                .unwrap_or_else(|| text.into()),
            FieldType::Boolean => serde_json::Value::Bool(text == "true"),
            FieldType::Keyword if text.starts_with('[') || text.starts_with('{') => {
                serde_json::from_str(text).unwrap_or_else(|_| text.into())
            }
            FieldType::Vector | FieldType::SparseVector => {
                serde_json::from_str(text).unwrap_or_else(|_| text.into())
            }
            _ => text.into(),
        };
        match out.get_mut(&field.name) {
            None => {
                out.insert(field.name.clone(), value);
            }
            Some(serde_json::Value::Array(items)) => items.push(value),
            Some(existing) => {
                let first = existing.take();
                *existing = serde_json::Value::Array(vec![first, value]);
            }
        }
    }
    out
}

impl TopHitsPartial {
    /// Summary slots can hold projected nested edges, never reader handles
    /// or pending fetch references. Account for JSON nodes as well as text.
    pub(super) fn summary_bytes(&self) -> Option<usize> {
        fn value_bytes(v: &serde_json::Value) -> usize {
            256 + match v {
                serde_json::Value::String(s) => s.len(),
                serde_json::Value::Array(a) => a.iter().map(value_bytes).sum(),
                serde_json::Value::Object(o) => {
                    o.iter().map(|(k, v)| k.len() + value_bytes(v)).sum()
                }
                _ => 0,
            }
        }
        let mut bytes = 256
            + self
                .order
                .iter()
                .map(|k| 128 + k.field.len() + k.unmapped_type.as_ref().map_or(0, String::len))
                .sum::<usize>();
        for hit in &self.hits {
            let HitSource::Ready(source) = &hit.source else {
                return None;
            };
            bytes += 512 + hit.id.len() + hit.nested.as_ref().map_or(0, |(s, _)| s.len());
            for key in &hit.keys {
                bytes += 64
                    + if let SortValue::Text(s) = key {
                        s.len()
                    } else {
                        0
                    };
            }
            for (k, v) in source.iter().flatten() {
                bytes += k.len() + value_bytes(v);
            }
        }
        Some(bytes)
    }
}
