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

/// Per row of `wanted`, the value of `field` it sorts by: its smallest
/// (ascending) or largest (descending) value, or `Missing`.
fn field_sort_values(
    src: AggSource<'_>,
    field: &str,
    wanted: &[u32],
    descending: bool,
) -> Result<Vec<SortValue>, KoshaError> {
    use kosha_core::FilterColumnKind;
    use kosha_segment::filter_columns::FilterColumn;
    use kosha_segment::filter_eval::resolve_column;
    let mut out = vec![SortValue::Missing; wanted.len()];
    let mut offer = |wi: usize, value: SortValue| {
        let slot = &mut out[wi];
        let better = match &*slot {
            SortValue::Missing => true,
            current => {
                let ord = value.compare(current);
                if descending {
                    ord == std::cmp::Ordering::Greater
                } else {
                    ord == std::cmp::Ordering::Less
                }
            }
        };
        if better {
            *slot = value;
        }
    };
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
    Ok(out)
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
    let total: usize = wanted.iter().map(|&r| ctx.weight(r)).sum();
    // A row's score: a root document's, or its root's inside `nested`
    // (the first root a shared element row stands for). A filter-only
    // search scores nothing: every document scores 0, as in OpenSearch's
    // filter context.
    let score_of = |row: u32| -> f64 {
        let (scores, seq) = match ctx.nested {
            Some(link) => (
                link.root_ctx.scores,
                link.roots[link.group[row as usize] as usize][0],
            ),
            None => (ctx.scores, row),
        };
        scores.and_then(|s| s.get(&seq).copied()).unwrap_or(0.0)
    };
    let mut columns: Vec<Vec<SortValue>> = Vec::with_capacity(order.len());
    for sort in order.iter() {
        columns.push(match sort.field.as_str() {
            "_score" => wanted
                .iter()
                .map(|&r| SortValue::Number(score_of(r)))
                .collect(),
            "_doc" => wanted
                .iter()
                .map(|&r| SortValue::Number(r as f64))
                .collect(),
            field => field_sort_values(src, field, wanted, sort.descending)?,
        });
    }
    let keys_of = |wi: usize| -> Vec<SortValue> { columns.iter().map(|c| c[wi].clone()).collect() };
    // Rows in result order within the segment: keys, then index order.
    let mut picked: Vec<usize> = (0..wanted.len()).collect();
    let cmp = |a: &usize, b: &usize| {
        for (column, spec) in columns.iter().zip(order.iter()) {
            let ord = compare_one(&column[*a], &column[*b], spec);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        a.cmp(b)
    };
    // By score with nothing scored: every row ties, so index order.
    let unscored = match ctx.nested {
        Some(link) => link.root_ctx.scores.is_none(),
        None => ctx.scores.is_none(),
    };
    let constant_order = unscored && order.iter().all(|s| s.field == "_score");
    if !constant_order && window < picked.len() && window > 0 {
        picked.select_nth_unstable_by(window - 1, cmp);
        picked.truncate(window);
    }
    if !constant_order {
        picked.sort_by(cmp);
    }
    let mut hits = Vec::with_capacity(window.min(wanted.len()));
    'rows: for wi in picked {
        if hits.len() >= window {
            break;
        }
        let row = wanted[wi];
        let keys = keys_of(wi);
        match ctx.nested {
            None => {
                let score = by_score.then(|| score_of(row));
                let segment = ctx.segment.ok_or_else(|| {
                    KoshaError::InvalidQuery("top_hits needs the segment's documents".into())
                })?;
                hits.push(TopHit {
                    keys,
                    id: root_id(Some(segment), row)?,
                    score,
                    nested: None,
                    source: HitSource::Stored(Arc::clone(segment), row),
                });
            }
            Some(link) => {
                // A shared element row stands for the element in each of
                // its roots, in index order.
                let source = spec.source.apply_at(
                    link.source[row as usize]
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    link.path,
                );
                for &root in &link.roots[link.group[row as usize] as usize] {
                    if hits.len() >= window {
                        break 'rows;
                    }
                    let score = by_score.then(|| {
                        link.root_ctx
                            .scores
                            .and_then(|s| s.get(&root).copied())
                            .unwrap_or(0.0)
                    });
                    hits.push(TopHit {
                        keys: keys.clone(),
                        id: root_id(link.root_ctx.segment, root)?,
                        score,
                        nested: Some((link.path.to_string(), link.offset[row as usize])),
                        source: HitSource::Ready(source.clone()),
                    });
                }
            }
        }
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
