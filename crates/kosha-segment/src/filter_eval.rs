//! Filter evaluation straight from the columnar filter index (#244).
//!
//! [`kosha_core::evaluate_filter`] answers a clause by scanning every
//! `(doc_seq, value)` pair of the fields it names in a [`FilterStore`]. On
//! a columnar segment the same answer comes from the column structures:
//!
//! - `term` / `terms` on a string column: a binary search of the sorted
//!   dictionary, then that term's roaring bitmap. A list value (JSON text
//!   such as `["a","b"]`) also matches per element, through the column's
//!   [`ListIndex`](crate::filter_columns::ListIndex).
//! - `term` / `terms` on a numeric column: the zone maps rule out blocks
//!   whose `[min, max]` holds none of the wanted values; only the other
//!   blocks are scanned.
//! - `range` on a numeric column: the zone maps rule out blocks outside
//!   the range, take blocks entirely inside it without a scan (integers),
//!   and scan only the blocks that straddle a bound.
//! - `range` on a string column: the dictionary's ordinal range, then
//!   either those terms' bitmaps or one pass over the ordinals when the
//!   range spans many terms.
//! - `exists`: the presence bitmap (less documents whose only values are
//!   empty lists).
//! - `bool`: set algebra over the results; `must_not` subtracts from the
//!   all-documents set.
//!
//! The result is the segment's [`DocSet`], the same type the legacy path
//! builds, so callers (the scoring loops' pre-filter, delete-by-query, a
//! later filtered vector probe) do not care which format answered.
//!
//! Every rule mirrors `kosha_core::docset` exactly, field-name resolution
//! (`x.keyword` falls back to `x`) and the per-kind precedence included,
//! so the two formats return identical sets. The differential tests in
//! this crate and in kosha-query hold them to that.

use std::collections::HashSet;
use std::sync::Arc;

use kosha_core::{BoolFilter, DocSet, FilterClause, FilterColumnKind, KoshaError, RangeBound};

use crate::filter_columns::{ColumnValue, FilterColumn, NumericColumn, StringColumn, ZONE_BLOCK};

/// Where the evaluator gets columns from. `Ok(None)` means the segment has
/// no such column, so it holds no values. A column the segment has but
/// whose file is not local must be an error, never `Ok(None)`: read as
/// "no values" it silently drops the segment's matches.
pub trait ColumnSource {
    fn column(
        &self,
        name: &str,
        kind: FilterColumnKind,
    ) -> Result<Option<Arc<FilterColumn>>, KoshaError>;
}

/// `field`'s column of `kind`, or its base name's (`x.keyword` -> `x`) when
/// the exact name has none — `kosha_core::lookup_field` over columns.
pub fn resolve_column(
    source: &dyn ColumnSource,
    field: &str,
    kind: FilterColumnKind,
) -> Result<Option<Arc<FilterColumn>>, KoshaError> {
    if let Some(column) = source.column(field, kind)? {
        return Ok(Some(column));
    }
    let base = kosha_core::base_field_name(field);
    if base.len() == field.len() {
        return Ok(None);
    }
    source.column(base, kind)
}

fn string_column(
    source: &dyn ColumnSource,
    field: &str,
) -> Result<Option<Arc<FilterColumn>>, KoshaError> {
    resolve_column(source, field, FilterColumnKind::String)
}

/// The documents of a `doc_count`-document segment that pass `clause`.
/// Reject a `prefix` on a numeric field anywhere in `clause`, as
/// `kosha_core::check_filter` does for `filters.bin` segments, even where
/// evaluation would short-circuit past it (an empty `must`). Reads only
/// the columns `prefix` clauses name.
pub fn check_filter_columns(
    clause: &FilterClause,
    source: &dyn ColumnSource,
) -> Result<(), KoshaError> {
    match clause {
        FilterClause::Prefix { prefix } => {
            if string_column(source, &prefix.field)?.is_some() {
                return Ok(());
            }
            for kind in [FilterColumnKind::Integer, FilterColumnKind::Float] {
                if resolve_column(source, &prefix.field, kind)?.is_some() {
                    return Err(KoshaError::InvalidQuery(
                        kosha_core::docset::prefix_on_numeric_error(&prefix.field),
                    ));
                }
            }
            Ok(())
        }
        FilterClause::Glob { glob } => {
            if string_column(source, &glob.field)?.is_some() {
                return Ok(());
            }
            for kind in [FilterColumnKind::Integer, FilterColumnKind::Float] {
                if resolve_column(source, &glob.field, kind)?.is_some() {
                    return Err(KoshaError::InvalidQuery(
                        kosha_core::docset::glob_on_numeric_error(&glob.field),
                    ));
                }
            }
            Ok(())
        }
        FilterClause::Regex {
            regex: kosha_core::RegexFilter(glob),
        } => {
            if string_column(source, &glob.field)?.is_some() {
                return Ok(());
            }
            for kind in [FilterColumnKind::Integer, FilterColumnKind::Float] {
                if resolve_column(source, &glob.field, kind)?.is_some() {
                    return Err(KoshaError::InvalidQuery(
                        kosha_core::docset::regex_on_numeric_error(&glob.field),
                    ));
                }
            }
            Ok(())
        }
        FilterClause::Bool { bool: b } => b
            .must
            .iter()
            .chain(&b.must_not)
            .chain(&b.should)
            .try_for_each(|child| check_filter_columns(child, source)),
        FilterClause::Nested { nested } => {
            if !kosha_core::nested::has_pattern_clause(&nested.query) {
                return Ok(());
            }
            let mut columns = Vec::new();
            for (container, rest) in kosha_core::nested::container_splits(&nested.path) {
                if let Some(column) = source.column(container, FilterColumnKind::String)? {
                    columns.push((rest, column));
                }
            }
            let mut containers = Vec::new();
            for (rest, column) in &columns {
                if let FilterColumn::String(c) = &**column {
                    containers.extend((0..c.term_count() as u32).map(|ord| (*rest, c.term(ord))));
                }
            }
            kosha_core::nested::check_nested(nested, &containers).map_err(KoshaError::InvalidQuery)
        }
        _ => Ok(()),
    }
}

pub fn evaluate_filter_columns(
    clause: &FilterClause,
    source: &dyn ColumnSource,
    doc_count: u32,
) -> Result<DocSet, KoshaError> {
    Ok(match clause {
        FilterClause::Term { term } => {
            // Several fields in one `term` object are alternatives (OR).
            let mut set = DocSet::empty(doc_count);
            for (field, value) in term {
                mark_equal(&mut set, source, field, std::slice::from_ref(value))?;
            }
            set
        }
        FilterClause::Terms { terms } => {
            let mut set = DocSet::empty(doc_count);
            for (field, values) in terms {
                mark_equal(&mut set, source, field, values)?;
            }
            set
        }
        FilterClause::Range { range } => {
            let mut set = DocSet::empty(doc_count);
            for (field, bound) in range {
                mark_in_range(&mut set, source, field, bound)?;
            }
            set
        }
        FilterClause::Bool { bool: b } => evaluate_bool(b, source, doc_count)?,
        FilterClause::Prefix { prefix } => {
            // `kosha_core::docset`'s rule over the dictionary: each distinct
            // term is tested once (list terms on their elements) and its
            // documents taken from the term's bitmap. A numeric field is a
            // client error, as `kosha_core::check_filter` reports it.
            // Case-sensitive non-empty prefixes narrow directly via the sorted
            // dictionary ordinal range (and separately scan JSON list entries),
            // matching `mark_globbed` (#987).
            let mut set = DocSet::empty(doc_count);
            match string_column(source, &prefix.field)? {
                Some(column) => {
                    if let FilterColumn::String(c) = &*column {
                        if !prefix.case_insensitive && !prefix.value.is_empty() {
                            let literal = prefix.value.as_str();
                            for ord in c.ordinal_range(Some((literal, true)), None) {
                                let term = c.term(ord);
                                if !term.starts_with(literal) {
                                    break;
                                }
                                if kosha_core::docset::prefix_matches(prefix, term) {
                                    c.for_each_doc(ord, |doc| set.insert(doc));
                                }
                            }
                            for &ord in &c.list_index().lists {
                                if kosha_core::docset::prefix_matches(prefix, c.term(ord)) {
                                    c.for_each_doc(ord, |doc| set.insert(doc));
                                }
                            }
                        } else {
                            for ord in 0..c.term_count() as u32 {
                                if kosha_core::docset::prefix_matches(prefix, c.term(ord)) {
                                    c.for_each_doc(ord, |doc| set.insert(doc));
                                }
                            }
                        }
                    }
                }
                None => {
                    for kind in [FilterColumnKind::Integer, FilterColumnKind::Float] {
                        if resolve_column(source, &prefix.field, kind)?.is_some() {
                            return Err(KoshaError::InvalidQuery(
                                kosha_core::docset::prefix_on_numeric_error(&prefix.field),
                            ));
                        }
                    }
                }
            }
            set
        }
        FilterClause::Glob { glob } => {
            let mut set = DocSet::empty(doc_count);
            match string_column(source, &glob.field)? {
                Some(column) => {
                    if let FilterColumn::String(c) = &*column {
                        mark_globbed(&mut set, c, glob);
                    }
                }
                None => {
                    for kind in [FilterColumnKind::Integer, FilterColumnKind::Float] {
                        if resolve_column(source, &glob.field, kind)?.is_some() {
                            return Err(KoshaError::InvalidQuery(
                                kosha_core::docset::glob_on_numeric_error(&glob.field),
                            ));
                        }
                    }
                }
            }
            set
        }
        FilterClause::Regex {
            regex: kosha_core::RegexFilter(glob),
        } => {
            let mut set = DocSet::empty(doc_count);
            match string_column(source, &glob.field)? {
                Some(column) => {
                    if let FilterColumn::String(c) = &*column {
                        mark_globbed(&mut set, c, glob);
                    }
                }
                None => {
                    for kind in [FilterColumnKind::Integer, FilterColumnKind::Float] {
                        if resolve_column(source, &glob.field, kind)?.is_some() {
                            return Err(KoshaError::InvalidQuery(
                                kosha_core::docset::regex_on_numeric_error(&glob.field),
                            ));
                        }
                    }
                }
            }
            set
        }
        FilterClause::MatchAll { .. } => DocSet::full(doc_count),
        FilterClause::Nested { nested } => {
            // Each distinct container value is parsed and tested once; its
            // documents come from the term's bitmap.
            let mut set = DocSet::empty(doc_count);
            for (container, rest) in kosha_core::nested::container_splits(&nested.path) {
                let Some(column) = source.column(container, FilterColumnKind::String)? else {
                    continue;
                };
                if let FilterColumn::String(c) = &*column {
                    for ord in 0..c.term_count() as u32 {
                        if kosha_core::nested::container_matches(
                            c.term(ord),
                            rest,
                            &nested.path,
                            &nested.query,
                        ) {
                            c.for_each_doc(ord, |doc| set.insert(doc));
                        }
                    }
                }
            }
            set
        }
        // `SegmentReader::evaluate_filter` answers these from postings and
        // never hands them to the column evaluator.
        FilterClause::ContainsTokens { .. }
        | FilterClause::ContainsTokenSequence { .. }
        | FilterClause::Spans { .. }
        | FilterClause::Ids { .. } => {
            return Err(KoshaError::InvalidQuery(
                kosha_core::docset::TOKEN_CLAUSE_NEEDS_POSTINGS.to_string(),
            ))
        }
        FilterClause::Exists { exists } => {
            let mut set = DocSet::empty(doc_count);
            let field = exists.field.as_str();
            if let Some(column) = string_column(source, field)? {
                if let FilterColumn::String(c) = &*column {
                    mark_string_exists(&mut set, c);
                }
            }
            for kind in [FilterColumnKind::Integer, FilterColumnKind::Float] {
                if let Some(column) = resolve_column(source, field, kind)? {
                    set.insert_bitmap(column.present());
                }
            }
            set
        }
        FilterClause::GeoDistance { geo_distance: geo } => {
            let mut set = DocSet::empty(doc_count);
            if let Some(column) = string_column(source, &geo.field)? {
                if let FilterColumn::String(c) = &*column {
                    mark_geo_distance(&mut set, c, geo);
                }
            }
            set
        }
        FilterClause::GeoBoundingBox {
            geo_bounding_box: bbox,
        } => {
            let mut set = DocSet::empty(doc_count);
            if let Some(column) = string_column(source, &bbox.field)? {
                if let FilterColumn::String(c) = &*column {
                    mark_geo_bounding_box(&mut set, c, bbox);
                }
            }
            set
        }
        FilterClause::GeoPolygon { geo_polygon: poly } => {
            let mut set = DocSet::empty(doc_count);
            if let Some(column) = string_column(source, &poly.field)? {
                if let FilterColumn::String(c) = &*column {
                    mark_geo_polygon(&mut set, c, poly);
                }
            }
            set
        }
    })
}

/// An empty list is "no value", as in OpenSearch.
fn mark_globbed(set: &mut DocSet, column: &StringColumn, glob: &kosha_core::GlobFilter) {
    let _ = mark_globbed_counted(set, column, glob);
}

/// Like [`mark_globbed`], returning the number of distinct dictionary entries
/// inspected (scalar prefix-narrowed range plus `[`-prefixed JSON list range).
pub fn mark_globbed_counted(
    set: &mut DocSet,
    column: &StringColumn,
    glob: &kosha_core::GlobFilter,
) -> usize {
    let literal = glob.literal_prefix();
    let mut inspected = 0usize;
    let range = if literal.is_empty() {
        0..column.term_count() as u32
    } else {
        column.ordinal_range(Some((literal, true)), None)
    };
    for ord in range {
        let term = column.term(ord);
        if !term.starts_with(literal) {
            break;
        }
        inspected += 1;
        if kosha_core::docset::glob_matches(glob, term) {
            column.for_each_doc(ord, |doc| set.insert(doc));
        }
    }
    if !literal.is_empty() && !literal.starts_with('[') {
        // List terms are stored as JSON arrays `[...]` sorted in the `'['`
        // prefix range; scanning only that contiguous range avoids forcing a
        // full-dictionary `list_index()` pass on a cold high-cardinality column.
        for ord in column.json_list_ordinal_range() {
            let term = column.term(ord);
            inspected += 1;
            if kosha_core::docset::glob_matches(glob, term) {
                column.for_each_doc(ord, |doc| set.insert(doc));
            }
        }
    }
    inspected
}

fn mark_string_exists(set: &mut DocSet, column: &StringColumn) {
    let empty = &column.list_index().empty;
    if empty.is_empty() {
        set.insert_bitmap(column.present());
        return;
    }
    column.for_each_entry(|doc, ord| {
        if empty.binary_search(&ord).is_err() {
            set.insert(doc);
        }
    });
}

/// `kosha_core::docset::mark_equal` over columns: the string column if
/// the field has one, else the integer column, else the float column.
fn mark_equal(
    set: &mut DocSet,
    source: &dyn ColumnSource,
    field: &str,
    values: &[String],
) -> Result<(), KoshaError> {
    if let Some(column) = string_column(source, field)? {
        if let FilterColumn::String(c) = &*column {
            let mut ords: Vec<u32> = Vec::new();
            let lists = c.list_index();
            for value in values {
                ords.extend(c.ordinal(value));
                if let Some(list_ords) = lists.elements.get(value.as_str()) {
                    ords.extend_from_slice(list_ords);
                }
            }
            ords.sort_unstable();
            ords.dedup();
            for ord in ords {
                c.for_each_doc(ord, |doc| set.insert(doc));
            }
        }
    } else if let Some(column) = resolve_column(source, field, FilterColumnKind::Integer)? {
        if let FilterColumn::Integer(c) = &*column {
            let wanted: HashSet<i64> = values
                .iter()
                .filter_map(|v| v.trim().parse().ok())
                .collect();
            if !wanted.is_empty() {
                mark_numeric(
                    set,
                    c,
                    |lo, hi| wanted.iter().any(|w| lo <= *w && *w <= hi),
                    |v| wanted.contains(&v),
                );
            }
        }
    } else if let Some(column) = resolve_column(source, field, FilterColumnKind::Float)? {
        if let FilterColumn::Float(c) = &*column {
            let wanted: Vec<f64> = values
                .iter()
                .filter_map(|v| v.trim().parse().ok())
                .collect();
            if !wanted.is_empty() {
                mark_numeric(
                    set,
                    c,
                    // An all-NaN block has NaN bounds and is skipped; NaN
                    // never equals anything, so nothing is lost.
                    |lo, hi| wanted.iter().any(|w| lo <= *w && *w <= hi),
                    |v| wanted.contains(&v),
                );
            }
        }
    }
    Ok(())
}

/// Scan the blocks of `column` that `block_may_match(min, max)` keeps,
/// marking entries that pass `matches`.
fn mark_numeric<T: ColumnValue>(
    set: &mut DocSet,
    column: &NumericColumn<T>,
    block_may_match: impl Fn(T, T) -> bool,
    matches: impl Fn(T) -> bool,
) {
    let (docs, values) = (column.docs(), column.values());
    for (block, &(lo, hi)) in column.zones().iter().enumerate() {
        if !block_may_match(lo, hi) {
            continue;
        }
        let start = block * ZONE_BLOCK;
        let end = (start + ZONE_BLOCK).min(values.len());
        docs.for_each_in(start..end, |i, doc| {
            if matches(values[i]) {
                set.insert(doc);
            }
        });
    }
}

/// `kosha_core::docset::mark_in_range` over columns: integer, else float,
/// else string. A bound that does not parse as the column's type is
/// ignored, as it always has been.
fn mark_in_range(
    set: &mut DocSet,
    source: &dyn ColumnSource,
    field: &str,
    bound: &RangeBound,
) -> Result<(), KoshaError> {
    if let Some(column) = resolve_column(source, field, FilterColumnKind::Integer)? {
        if let FilterColumn::Integer(c) = &*column {
            mark_integer_range(set, c, bound);
        }
    } else if let Some(column) = resolve_column(source, field, FilterColumnKind::Float)? {
        if let FilterColumn::Float(c) = &*column {
            mark_float_range(set, c, bound);
        }
    } else if let Some(column) = string_column(source, field)? {
        if let FilterColumn::String(c) = &*column {
            mark_string_range(set, c, bound);
        }
    }
    Ok(())
}

fn mark_integer_range(set: &mut DocSet, column: &NumericColumn<i64>, bound: &RangeBound) {
    let parse = |s: &Option<String>| s.as_ref().and_then(|s| s.trim().parse::<i64>().ok());
    // Fold the four bounds into one inclusive `[lo, hi]`.
    let mut lo = i64::MIN;
    let mut hi = i64::MAX;
    if let Some(b) = parse(&bound.gte) {
        lo = lo.max(b);
    }
    if let Some(b) = parse(&bound.gt) {
        match b.checked_add(1) {
            Some(b) => lo = lo.max(b),
            None => return, // `> i64::MAX`: nothing
        }
    }
    if let Some(b) = parse(&bound.lte) {
        hi = hi.min(b);
    }
    if let Some(b) = parse(&bound.lt) {
        match b.checked_sub(1) {
            Some(b) => hi = hi.min(b),
            None => return, // `< i64::MIN`: nothing
        }
    }
    if lo > hi {
        return;
    }
    let (docs, values) = (column.docs(), column.values());
    for (block, &(zmin, zmax)) in column.zones().iter().enumerate() {
        if zmax < lo || zmin > hi {
            continue;
        }
        let start = block * ZONE_BLOCK;
        let end = (start + ZONE_BLOCK).min(values.len());
        if lo <= zmin && zmax <= hi {
            // The whole block is inside the range: no value comparisons.
            docs.for_each_in(start..end, |_, doc| set.insert(doc));
            continue;
        }
        docs.for_each_in(start..end, |i, doc| {
            let v = values[i];
            if lo <= v && v <= hi {
                set.insert(doc);
            }
        });
    }
}

fn mark_float_range(set: &mut DocSet, column: &NumericColumn<f64>, bound: &RangeBound) {
    let parse = |s: &Option<String>| s.as_ref().and_then(|s| s.trim().parse::<f64>().ok());
    let (gte, gt, lte, lt) = (
        parse(&bound.gte),
        parse(&bound.gt),
        parse(&bound.lte),
        parse(&bound.lt),
    );
    let matches = |v: f64| {
        gte.is_none_or(|b| v >= b)
            && gt.is_none_or(|b| v > b)
            && lte.is_none_or(|b| v <= b)
            && lt.is_none_or(|b| v < b)
    };
    // A block can be skipped only when its (NaN-free) bounds prove no
    // value passes. NaN zone bounds compare false, so such blocks are kept
    // and scanned, which is always correct. Blocks are never taken whole:
    // a zone ignores NaN, and NaN fails every bound.
    let block_may_match = |zmin: f64, zmax: f64| {
        !(gte.is_some_and(|b| zmax < b)
            || gt.is_some_and(|b| zmax <= b)
            || lte.is_some_and(|b| zmin > b)
            || lt.is_some_and(|b| zmin >= b))
    };
    mark_numeric(set, column, block_may_match, matches);
}

/// Above this many terms in a string range, one pass over the per-entry
/// ordinals beats decoding a bitmap per term.
const RANGE_BITMAP_TERMS: u32 = 64;

fn mark_string_range(set: &mut DocSet, column: &StringColumn, bound: &RangeBound) {
    // Each bound narrows the ordinal range independently (byte order is
    // the dictionary's order and `str`'s), then they intersect.
    let mut range = 0..column.term_count() as u32;
    let mut narrow = |r: std::ops::Range<u32>| {
        range = range.start.max(r.start)..range.end.min(r.end);
    };
    if let Some(b) = bound.gte.as_deref() {
        narrow(column.ordinal_range(Some((b, true)), None));
    }
    if let Some(b) = bound.gt.as_deref() {
        narrow(column.ordinal_range(Some((b, false)), None));
    }
    if let Some(b) = bound.lte.as_deref() {
        narrow(column.ordinal_range(None, Some((b, true))));
    }
    if let Some(b) = bound.lt.as_deref() {
        narrow(column.ordinal_range(None, Some((b, false))));
    }
    let lists = column.list_index();
    if !lists.lists.is_empty() || !lists.empty.is_empty() {
        // A list term is in range when any of its elements is (#206), as
        // in `kosha_core::docset::mark_in_range`; its own JSON text is not
        // compared, also for a nested container with no plain element.
        let list_ords: HashSet<u32> = lists
            .lists
            .iter()
            .chain(&lists.empty)
            .copied()
            .filter(|ord| column.term(*ord).starts_with('['))
            .collect();
        let mut ords: Vec<u32> = Vec::new();
        if range.end.saturating_sub(range.start) <= RANGE_BITMAP_TERMS {
            ords.extend(range.clone().filter(|ord| !list_ords.contains(ord)));
        } else if range.start < range.end {
            // As below: one pass over the entries beats a bitmap per term.
            column.for_each_entry(|doc, ord| {
                if range.contains(&ord) && !list_ords.contains(&ord) {
                    set.insert(doc);
                }
            });
        }
        for (element, list) in &lists.elements {
            if in_range_str(element, bound) {
                ords.extend_from_slice(list);
            }
        }
        ords.sort_unstable();
        ords.dedup();
        for ord in ords {
            column.for_each_doc(ord, |doc| set.insert(doc));
        }
        return;
    }
    if range.start >= range.end {
        return;
    }
    if range.end - range.start <= RANGE_BITMAP_TERMS {
        for ord in range {
            column.for_each_doc(ord, |doc| set.insert(doc));
        }
    } else {
        column.for_each_entry(|doc, ord| {
            if range.contains(&ord) {
                set.insert(doc);
            }
        });
    }
}

/// `kosha_core::docset`'s string range test, on one value.
fn in_range_str(value: &str, bound: &RangeBound) -> bool {
    bound.gte.as_deref().is_none_or(|b| value >= b)
        && bound.gt.as_deref().is_none_or(|b| value > b)
        && bound.lte.as_deref().is_none_or(|b| value <= b)
        && bound.lt.as_deref().is_none_or(|b| value < b)
}

fn mark_geo_bounding_box(
    set: &mut DocSet,
    column: &StringColumn,
    bbox: &kosha_core::GeoBoundingBoxFilter,
) {
    let idx = column.geo_index();
    if idx.lats.is_empty() {
        return;
    }
    let lo = idx.lats.partition_point(|&lat| lat < bbox.bottom);
    let hi = idx.lats.partition_point(|&lat| lat <= bbox.top);
    if lo >= hi {
        return;
    }
    let first_block = lo / ZONE_BLOCK;
    let last_block = (hi - 1) / ZONE_BLOCK;
    let left = bbox.left;
    let right = bbox.right;
    let crosses = left > right;
    for block in first_block..=last_block {
        let (zmin, zmax) = idx.lon_zones[block];
        let start = lo.max(block * ZONE_BLOCK);
        let end = hi.min((block + 1) * ZONE_BLOCK);
        if !crosses {
            if zmax < left || zmin > right {
                continue;
            }
            if left <= zmin && zmax <= right {
                for &doc in &idx.docs[start..end] {
                    set.insert(doc);
                }
                continue;
            }
            for i in start..end {
                let lon = idx.lons[i];
                if lon >= left && lon <= right {
                    set.insert(idx.docs[i]);
                }
            }
        } else {
            if zmax < left && zmin > right {
                continue;
            }
            if zmin >= left || zmax <= right {
                for &doc in &idx.docs[start..end] {
                    set.insert(doc);
                }
                continue;
            }
            for i in start..end {
                let lon = idx.lons[i];
                if lon >= left || lon <= right {
                    set.insert(idx.docs[i]);
                }
            }
        }
    }
}

fn mark_geo_polygon(set: &mut DocSet, column: &StringColumn, poly: &kosha_core::GeoPolygonFilter) {
    let idx = column.geo_index();
    if idx.lats.is_empty() {
        return;
    }
    let lo = idx.lats.partition_point(|&lat| lat < poly.min_lat);
    let hi = idx.lats.partition_point(|&lat| lat <= poly.max_lat);
    if lo >= hi {
        return;
    }
    let first_block = lo / ZONE_BLOCK;
    let last_block = (hi - 1) / ZONE_BLOCK;
    for block in first_block..=last_block {
        let (zmin, zmax) = idx.lon_zones[block];
        if let Some((left, right)) = poly.lon_bounds {
            let disjoint = if left <= right {
                zmax < left || zmin > right
            } else {
                zmax < left && zmin > right
            };
            if disjoint {
                continue;
            }
        }
        let start = lo.max(block * ZONE_BLOCK);
        let end = hi.min((block + 1) * ZONE_BLOCK);
        for i in start..end {
            if poly.contains(idx.lats[i], idx.lons[i]) {
                set.insert(idx.docs[i]);
            }
        }
    }
}

fn mark_geo_distance(set: &mut DocSet, column: &StringColumn, geo: &kosha_core::GeoDistanceFilter) {
    let idx = column.geo_index();
    if idx.lats.is_empty() {
        return;
    }
    let dlat = (geo.distance / kosha_core::rank::EARTH_RADIUS_M).to_degrees() + 1e-6;
    let lat_lo = (geo.lat - dlat).max(-90.0);
    let lat_hi = (geo.lat + dlat).min(90.0);
    let lo = idx.lats.partition_point(|&lat| lat < lat_lo);
    let hi = idx.lats.partition_point(|&lat| lat <= lat_hi);
    for i in lo..hi {
        if kosha_core::rank::haversine_meters(geo.lat, geo.lon, idx.lats[i], idx.lons[i])
            <= geo.distance
        {
            set.insert(idx.docs[i]);
        }
    }
}

/// `must` narrows, `must_not` subtracts, and a non-empty `should` requires
/// at least `max(1, minimum_should_match)` of its clauses — exactly
/// `kosha_core::docset::evaluate_bool`.
fn evaluate_bool(
    b: &BoolFilter,
    source: &dyn ColumnSource,
    doc_count: u32,
) -> Result<DocSet, KoshaError> {
    let mut set = DocSet::full(doc_count);
    for clause in &b.must {
        set.intersect_with(&evaluate_filter_columns(clause, source, doc_count)?);
        if set.is_empty() {
            return Ok(set);
        }
    }
    for clause in &b.must_not {
        set.subtract(&evaluate_filter_columns(clause, source, doc_count)?);
    }
    if !b.should.is_empty() {
        let need = b.minimum_should_match.max(1);
        if need == 1 {
            let mut any = DocSet::empty(doc_count);
            for clause in &b.should {
                any.union_with(&evaluate_filter_columns(clause, source, doc_count)?);
            }
            set.intersect_with(&any);
        } else {
            let mut matched = vec![0u32; doc_count as usize];
            for clause in &b.should {
                for doc_seq in evaluate_filter_columns(clause, source, doc_count)?.iter() {
                    matched[doc_seq as usize] += 1;
                }
            }
            let mut enough = DocSet::empty(doc_count);
            for (doc_seq, count) in matched.into_iter().enumerate() {
                if count as usize >= need {
                    enough.insert(doc_seq as u32);
                }
            }
            set.intersect_with(&enough);
        }
    }
    Ok(set)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SegmentReader, SegmentWriter};
    use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
    use std::path::{Path, PathBuf};

    const DOCS: u32 = 10_000;

    fn temp_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-feval-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// A corpus over several zone-map blocks with every case the rules
    /// distinguish: list values (with empty and odd lists), multi-valued
    /// fields, a field with two kinds, sparse and near-unique fields,
    /// NaN/inf/-0.0 floats and i64 extremes.
    fn corpus() -> Vec<(DocumentId, Vec<Field>)> {
        let tags = [
            r#"["urgent","sealed"]"#,
            r#"["draft"]"#,
            "[]",
            "urgent",
            " []",
            "[null]",
            "[1, true]",
            r#"["a", "urgent"]"#,
        ];
        (0..DOCS)
            .map(|i| {
                let mut fields = vec![
                    Field::text("t", format!("word {i}")),
                    Field::keyword("matterId", format!("m{}", i % 7)),
                    Field::keyword("id", format!("id-{i:05}")),
                    Field::integer("seq", i as i64),
                    Field::integer("page", (i % 400) as i64),
                    Field::boolean("inScope", i % 3 != 0),
                    Field::date_val(
                        "createdAt",
                        format!("2024-{:02}-{:02}", i % 12 + 1, i % 28 + 1),
                    ),
                ];
                let conf = match i {
                    _ if i % 97 == 0 => f64::NAN,
                    _ if i % 89 == 0 => f64::INFINITY,
                    _ if i % 83 == 0 => f64::NEG_INFINITY,
                    _ if i % 79 == 0 => -0.0,
                    _ => (i % 100) as f64 / 100.0,
                };
                fields.push(Field::float_val("conf", conf));
                if i % 8 != 7 {
                    fields.push(Field::keyword("tags", tags[(i % 8) as usize]));
                }
                if i % 11 == 0 {
                    fields.push(Field::keyword("matterId", "extra"));
                    fields.push(Field::integer("page", 9_000));
                }
                if i % 500 == 0 {
                    fields.push(Field::keyword("sparse", "rare"));
                }
                // A sparse single-valued numeric column over two zone
                // blocks (entries are the presence bitmap, OS3).
                if i % 3 != 0 {
                    fields.push(Field::integer("sparseNum", (i % 50) as i64));
                    fields.push(Field::float_val("sparseF", (i % 37) as f64 / 3.0));
                }
                if i == 4321 {
                    fields.push(Field::integer("extreme", i64::MAX));
                } else if i == 1234 {
                    fields.push(Field::integer("extreme", i64::MIN));
                }
                // A nested container (list of objects) beside plain values.
                match i % 5 {
                    0 => fields.push(Field::keyword("authors", r#"[{"name":"Ada"}]"#)),
                    1 => fields.push(Field::keyword("authors", format!("Bob{i}"))),
                    _ => {}
                }
                // A high-cardinality column holding a few lists.
                if i % 1000 == 0 {
                    fields.push(Field::keyword("codes", format!(r#"["c-{:05}"]"#, i + 3)));
                } else {
                    fields.push(Field::keyword("codes", format!("c-{i:05}")));
                }
                if i % 5 == 0 {
                    fields.push(Field::integer("mixed", (i % 13) as i64));
                } else {
                    fields.push(Field::keyword("mixed", format!("k{}", i % 13)));
                }
                (DocumentId(format!("d{i}")), fields)
            })
            .collect()
    }

    fn build(dir: &Path, version: u32, docs: &[(DocumentId, Vec<Field>)]) -> SegmentReader {
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf())
            .with_filters_write_version(version);
        for (id, fields) in docs {
            w.add_document(id.clone(), fields.clone());
        }
        w.finalize(Bm25Params::default()).unwrap();
        SegmentReader::open(dir.to_path_buf()).unwrap()
    }

    fn clauses() -> Vec<serde_json::Value> {
        use serde_json::json;
        vec![
            json!({"term": {"matterId": "m3"}}),
            json!({"term": {"matterId.keyword": "extra"}}),
            json!({"term": {"matterId.raw": "nope"}}),
            json!({"terms": {"matterId": ["m1", "m2", "zz", "extra"]}}),
            json!({"term": {"id": "id-00042"}}),
            json!({"terms": {"id": ["id-00001", "id-09999", "id-10000"]}}),
            json!({"term": {"tags": "urgent"}}),
            json!({"term": {"tags.keyword": "sealed"}}),
            json!({"terms": {"tags": ["draft", "a", "1", "true"]}}),
            json!({"term": {"tags": "[]"}}),
            json!({"term": {"tags": "null"}}),
            json!({"exists": {"field": "tags"}}),
            json!({"exists": {"field": "tags.keyword"}}),
            json!({"exists": {"field": "page"}}),
            json!({"exists": {"field": "conf"}}),
            json!({"exists": {"field": "mixed"}}),
            json!({"exists": {"field": "nope"}}),
            json!({"term": {"page": "7"}}),
            json!({"term": {"page": " 9000 "}}),
            json!({"terms": {"page": ["1", "399", "x", "7.5"]}}),
            json!({"term": {"page": "seven"}}),
            json!({"term": {"conf": "0.5"}}),
            json!({"term": {"conf": "0"}}),
            json!({"term": {"conf": "-0"}}),
            json!({"term": {"conf": "NaN"}}),
            json!({"term": {"conf": "inf"}}),
            json!({"term": {"inScope": "true"}}),
            json!({"term": {"mixed": "3"}}),
            json!({"term": {"mixed": "k3"}}),
            json!({"range": {"mixed": {"gte": "5"}}}),
            json!({"range": {"seq": {"gte": "100", "lt": "8200"}}}),
            json!({"range": {"seq": {"gt": "4095", "lte": "4096"}}}),
            json!({"range": {"seq": {"gt": "9999"}}}),
            json!({"range": {"seq": {"lt": "0"}}}),
            json!({"range": {"seq": {}}}),
            json!({"range": {"seq": {"gte": "7.5"}}}),
            json!({"range": {"seq.keyword": {"lte": "17"}}}),
            json!({"range": {"page": {"gte": "390", "lte": "9000"}}}),
            json!({"range": {"sparseNum": {"gte": "10", "lt": "20"}}}),
            json!({"range": {"sparseNum": {"lte": "49"}}}),
            json!({"range": {"sparseNum": {"gt": "48"}}}),
            json!({"range": {"sparseF": {"gte": "2.5", "lt": "7"}}}),
            json!({"term": {"sparseNum": "7"}}),
            json!({"exists": {"field": "sparseNum"}}),
            json!({"bool": {"must_not": [{"range": {"sparseNum": {"lt": "25"}}}]}}),
            json!({"range": {"extreme": {"gt": "9223372036854775807"}}}),
            json!({"range": {"extreme": {"lt": "-9223372036854775808"}}}),
            json!({"range": {"extreme": {"gte": "0"}}}),
            json!({"range": {"conf": {"gte": "0.25", "lt": "0.5"}}}),
            json!({"range": {"conf": {"gt": "0.98"}}}),
            json!({"range": {"conf": {"lte": "-1"}}}),
            json!({"range": {"conf": {"gte": "NaN"}}}),
            json!({"range": {"conf": {}}}),
            json!({"range": {"conf": {"gte": "x"}}}),
            json!({"range": {"createdAt": {"gte": "2024-03-01", "lt": "2024-05-01"}}}),
            json!({"range": {"id": {"gte": "id-00100", "lte": "id-00130"}}}),
            json!({"range": {"id": {"gt": "id-00100"}}}),
            json!({"range": {"id": {"gt": "z"}}}),
            json!({"range": {"matterId": {"gte": "m2", "lt": "m5"}}}),
            json!({"range": {"tags": {"gte": "[", "lt": "\\"}}}),
            json!({"range": {"authors": {"gte": "A", "lt": "z"}}}),
            json!({"range": {"authors": {"gte": "[", "lt": "\\"}}}),
            json!({"range": {"codes": {"gte": "c-00100", "lt": "c-09000"}}}),
            json!({"range": {"codes": {"gte": "[", "lte": "c-00010"}}}),
            json!({"glob": {"id": "id-0004?"}}),
            json!({"glob": {"id": "id-000[1-3]*"}}),
            json!({"glob": {"id": "*-0009{1,8}"}}),
            json!({"glob": {"matterId": "m[!2]"}}),
            json!({"glob": {"matterId": {"value": "M*", "case_insensitive": true}}}),
            json!({"regex": {"id": "^id-000[1-3]"}}),
            json!({"regex": {"id": "9$"}}),
            json!({"regex": {"id": "^id-(0004|0007)"}}),
            json!({"regex": {"matterId": {"value": "^M[13]$", "case_insensitive": true}}}),
            json!({"regex": {"matterId": "^m.?$"}}),
            json!({"glob": {"matterId": "M*"}}),
            json!({"glob": {"tags": "ur*"}}),
            json!({"glob": {"tags": "\\[*"}}),
            json!({"glob": {"tags": "**"}}),
            json!({"glob": {"codes": "c-0001*"}}),
            json!({"glob": {"authors": "*a*"}}),
            json!({"glob": {"nope": "*"}}),
            json!({"bool": {"must_not": [{"glob": {"id": "id-00*"}}]}}),
            json!({"match_all": {}}),
            json!({"bool": {}}),
            json!({"bool": {"must": [{"term": {"matterId": "m1"}}, {"range": {"page": {"lt": "50"}}}]}}),
            json!({"bool": {"must_not": [{"term": {"inScope": "true"}}]}}),
            json!({"bool": {"must_not": [{"exists": {"field": "sparse"}}]}}),
            json!({"bool": {"should": [{"term": {"matterId": "m1"}}, {"term": {"tags": "draft"}}]}}),
            json!({"bool": {"should": [{"term": {"matterId": "m1"}}, {"term": {"tags": "draft"}},
                                       {"range": {"seq": {"lt": "3000"}}}],
                            "minimum_should_match": 2}}),
            json!({"bool": {"filter": [{"bool": {"should": [{"term": {"sparse": "rare"}},
                                                            {"term": {"id": "id-00003"}}]}}],
                            "must_not": [{"range": {"seq": {"gte": "9000"}}}]}}),
            json!({"bool": {"must": [{"term": {"matterId": "nope"}}],
                            "should": [{"term": {"matterId": "m1"}}]}}),
            json!({"term": {"matterId": "m1", "tags": "draft"}}),
        ]
    }

    #[test]
    fn columnar_evaluation_matches_the_row_scan_for_every_clause() {
        let dir = temp_dir("diff");
        let docs = corpus();
        let legacy = build(&dir.join("v1"), 1, &docs);
        let columnar = build(&dir.join("v2"), 2, &docs);
        assert!(!legacy.has_filter_columns() && columnar.has_filter_columns());
        for json in clauses() {
            let clause: FilterClause = serde_json::from_value(json.clone()).unwrap();
            let want = legacy.evaluate_filter(&clause).unwrap();
            let got = columnar.evaluate_filter(&clause).unwrap();
            assert_eq!(
                got.iter().collect::<Vec<_>>(),
                want.iter().collect::<Vec<_>>(),
                "clause {json}"
            );
            // And the row scan over the columnar segment's own store.
            let rows = kosha_core::evaluate_filter(
                &clause,
                &columnar.try_filter_store().unwrap(),
                columnar.doc_count(),
            );
            assert_eq!(got, rows, "clause {json} (rows of the v2 segment)");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exists_matches_indexed_values_and_must_not_matches_the_complement() {
        use serde_json::json;

        let dir = temp_dir("exists");
        let docs = [
            (
                DocumentId("present".into()),
                vec![
                    Field::text("body", ""),
                    Field::keyword("tag", ""),
                    Field::integer("page", 0),
                    Field::float_val("confidence", 0.0),
                    Field::boolean("active", false),
                    Field::date_val("sentAt", "2026-01-01"),
                    Field::geo_point("location", 0.0, 0.0),
                ],
            ),
            (
                DocumentId("missing".into()),
                vec![Field::keyword("other", "value")],
            ),
            (
                DocumentId("empty_list".into()),
                vec![Field::keyword("tag", "[]")],
            ),
        ];
        for version in [1, 2] {
            let reader = build(&dir.join(format!("v{version}")), version, &docs);
            let matches = |filter| {
                let clause = serde_json::from_value(filter).unwrap();
                reader
                    .evaluate_filter(&clause)
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>()
            };
            for field in [
                "body",
                "tag",
                "page",
                "confidence",
                "active",
                "sentAt",
                "location",
            ] {
                let exists = json!({"exists": {"field": field}});
                assert_eq!(matches(exists.clone()), [0], "v{version}, {field}");
                assert_eq!(
                    matches(json!({"bool": {"must_not": [exists]}})),
                    [1, 2],
                    "v{version}, {field}"
                );
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn clauses_select_documents() {
        // Guard against a vacuous differential test: the corpus must make
        // the interesting clauses non-trivial.
        let dir = temp_dir("nontrivial");
        let columnar = build(&dir, 2, &corpus());
        let count = |json: serde_json::Value| {
            let clause: FilterClause = serde_json::from_value(json).unwrap();
            columnar.evaluate_filter(&clause).unwrap().count()
        };
        use serde_json::json;
        assert_eq!(count(json!({"term": {"id": "id-00042"}})), 1);
        assert_eq!(
            count(json!({"range": {"seq": {"gte": "100", "lt": "8200"}}})),
            8100
        );
        assert_eq!(
            count(json!({"range": {"seq": {"gt": "4095", "lte": "4096"}}})),
            1
        );
        // "urgent" plain and inside a list (docs i%8==7 carry no tags, so
        // the third spelling never lands).
        assert_eq!(count(json!({"term": {"tags": "urgent"}})), 2 * 1250);
        assert_eq!(count(json!({"term": {"tags": "true"}})), 1250);
        // `[]`, ` []` and `[null]` are not values; docs i%8==7 have none.
        assert_eq!(count(json!({"exists": {"field": "tags"}})), 4 * 1250);
        assert_eq!(count(json!({"range": {"extreme": {"gte": "0"}}})), 1);
        // Only the plain "Bob…" values: a nested container's own JSON text
        // is never compared, as in `kosha_core::evaluate_filter`.
        assert_eq!(
            count(json!({"range": {"authors": {"gte": "A", "lt": "z"}}})),
            2000
        );
        // Plain c-00100..c-08999 minus the 8 lists among them, plus the
        // lists whose element (i + 3) is in range: i = 1000..8000.
        assert_eq!(
            count(json!({"range": {"codes": {"gte": "c-00100", "lt": "c-09000"}}})),
            8900 - 8 + 8
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Issue #194: the columnar `exists` agrees with the row scan on the
    /// edge values: `""` is present, `[]` / `[null]` / an absent field are
    /// not.
    #[test]
    fn exists_edge_values_agree_across_formats() {
        let dir = temp_dir("exists-edges");
        let values: [Option<&str>; 6] = [
            Some(""),
            Some("x"),
            Some("[]"),
            Some("[null]"),
            None,
            Some(""),
        ];
        let docs: Vec<(DocumentId, Vec<Field>)> = values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let mut fields = vec![Field::text("t", format!("word {i}"))];
                if let Some(v) = v {
                    fields.push(Field::keyword("code", *v));
                }
                (DocumentId(format!("d{i}")), fields)
            })
            .collect();
        let legacy = build(&dir.join("v1"), 1, &docs);
        let columnar = build(&dir.join("v2"), 2, &docs);
        for (json, want) in [
            (
                serde_json::json!({"exists": {"field": "code"}}),
                vec![0, 1, 5],
            ),
            (
                serde_json::json!({"bool": {"must_not": [{"exists": {"field": "code"}}]}}),
                vec![2, 3, 4],
            ),
        ] {
            let clause: FilterClause = serde_json::from_value(json.clone()).unwrap();
            for (name, segment) in [("v1", &legacy), ("v2", &columnar)] {
                let got: Vec<u32> = segment.evaluate_filter(&clause).unwrap().iter().collect();
                assert_eq!(got, want, "{name}: {json}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_and_damaged_columns() {
        let dir = temp_dir("missing");
        let columnar = build(&dir, 2, &corpus());
        let footer = columnar.footer().clone();
        let meta = footer
            .filter_columns
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.name == "matterId")
            .unwrap()
            .clone();
        let path = dir.join(meta.file_name());
        let bytes = std::fs::read(&path).unwrap();
        let clause: FilterClause =
            serde_json::from_value(serde_json::json!({"term": {"matterId": "m1"}})).unwrap();

        // Not local: an error (never "matches nothing"), and not cached.
        std::fs::remove_file(&path).unwrap();
        let fresh = SegmentReader::open(dir.clone()).unwrap();
        assert!(matches!(
            fresh.evaluate_filter(&clause),
            Err(KoshaError::NotFound(_))
        ));
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(fresh.evaluate_filter(&clause).unwrap().count(), 1429);

        // Damaged: fails closed.
        std::fs::write(&path, &bytes[..bytes.len() - 3]).unwrap();
        let fresh = SegmentReader::open(dir.clone()).unwrap();
        assert!(matches!(
            fresh.evaluate_filter(&clause),
            Err(KoshaError::CorruptSegment(_))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn list_index_and_ordinal_ranges() {
        let entries: Vec<(u32, String)> = [
            r#"["a","b"]"#,
            "[]",
            " [\"x\"]",
            "[null]",
            "a",
            "b",
            r#"["b"]"#,
        ]
        .iter()
        .enumerate()
        .map(|(i, v)| (i as u32, v.to_string()))
        .collect();
        let c = StringColumn::from_entries(&entries).unwrap();
        let index = c.list_index();
        let terms = |ords: &[u32]| ords.iter().map(|o| c.term(*o)).collect::<Vec<_>>();
        assert_eq!(
            terms(&index.elements["b"]),
            vec![r#"["a","b"]"#, r#"["b"]"#]
        );
        assert_eq!(terms(&index.elements["a"]), vec![r#"["a","b"]"#]);
        // Leading space: not matched per element, but its emptiness counts.
        assert!(!index.elements.contains_key("x"));
        assert_eq!(terms(&index.empty), vec!["[]", "[null]"]);

        let all = c.term_count() as u32;
        assert_eq!(c.ordinal_range(None, None), 0..all);
        let r = c.ordinal_range(Some(("a", true)), Some(("b", true)));
        assert_eq!(terms(&r.collect::<Vec<_>>()), vec!["a", "b"]);
        let r = c.ordinal_range(Some(("a", false)), Some(("b", false)));
        assert!(r.is_empty());
        let r = c.ordinal_range(Some(("zz", true)), Some(("a", true)));
        assert!(r.is_empty());
        let mut docs = Vec::new();
        c.for_each_doc(c.ordinal("a").unwrap(), |d| docs.push(d));
        assert_eq!(docs, vec![4]);
    }

    #[test]
    fn geo_filters_match_between_columnar_and_filter_store_and_emit_geo_bounds() {
        let dir_v1 = temp_dir("geo-v1");
        let dir_v2 = temp_dir("geo-v2");
        let points: Vec<(f64, f64)> = (0..5_000)
            .map(|i| {
                let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
                let lat = -85.0 + (h % 17_000) as f64 / 100.0;
                let lon = -180.0 + ((h / 17_000) % 36_000) as f64 / 100.0;
                (lat, lon)
            })
            .collect();

        for (dir, ver) in [(&dir_v1, 1u32), (&dir_v2, 2u32)] {
            let mut w = SegmentWriter::new(SegmentId("s0".into()), dir.clone())
                .with_filters_write_version(ver);
            for (i, &(lat, lon)) in points.iter().enumerate() {
                let mut fields = vec![Field::text("t", "x"), Field::geo_point("loc", lat, lon)];
                // Multi-valued GeoPoint on every 10th doc.
                if i % 10 == 0 {
                    fields.push(Field::geo_point("loc", 48.8566, 2.3522));
                }
                w.add_document(DocumentId(format!("d{i}")), fields);
            }
            w.finalize(Bm25Params::default()).unwrap();
        }

        let r1 = SegmentReader::open(dir_v1.clone()).unwrap();
        let r2 = SegmentReader::open(dir_v2.clone()).unwrap();
        // Verify columnar footer carries exact geo_bounds.
        let cols = r2.footer().filter_columns.as_ref().unwrap();
        let loc_meta = cols
            .iter()
            .find(|c| c.name == "loc" && c.kind == FilterColumnKind::String)
            .unwrap();
        let [min_lat, max_lat, min_lon, max_lon] = loc_meta.stats.geo_bounds.unwrap();
        assert!(min_lat >= -85.0 && max_lat <= 85.0);
        assert!(min_lon >= -180.0 && max_lon <= 180.0);

        let clauses = [
            serde_json::json!({"geo_bounding_box": {"loc": {"top_left": {"lat": 50.0, "lon": -10.0}, "bottom_right": {"lat": 35.0, "lon": 15.0}}}}),
            serde_json::json!({"geo_bounding_box": {"loc": {"top": 20.0, "left": 170.0, "bottom": -20.0, "right": -170.0}}}),
            serde_json::json!({"geo_polygon": {"loc": {"points": [{"lat": 0.0, "lon": 0.0}, {"lat": 0.0, "lon": 30.0}, {"lat": 15.0, "lon": 30.0}, {"lat": 15.0, "lon": 15.0}, {"lat": 30.0, "lon": 15.0}, {"lat": 30.0, "lon": 0.0}]}}}),
            serde_json::json!({"geo_polygon": {"loc": {"type": "Polygon", "coordinates": [[[175.0, -20.0], [-175.0, -20.0], [-175.0, 20.0], [175.0, 20.0], [175.0, -20.0]]]}}}),
            serde_json::json!({"geo_distance": {"distance": "500km", "loc": {"lat": 48.8566, "lon": 2.3522}}}),
        ];
        for raw in clauses {
            let clause: FilterClause = serde_json::from_value(raw.clone()).unwrap();
            let s1 = r1.evaluate_filter(&clause).unwrap();
            let s2 = r2.evaluate_filter(&clause).unwrap();
            assert_eq!(s1, s2, "v1 vs v2 mismatch for {raw}");
            assert!(s2.count() > 0, "expected non-empty matches for {raw}");
        }
        let _ = std::fs::remove_dir_all(&dir_v1);
        let _ = std::fs::remove_dir_all(&dir_v2);
    }

    #[test]
    fn regex_literal_prefix_narrowing_is_counted_and_matches_brute_force_on_columnar() {
        // 1. Counted dictionary scan narrowing on a 10,000-distinct-value column.
        let entries: Vec<(u32, String)> = (0..10_000u32)
            .map(|i| {
                let dir = match i % 100 {
                    0 => "src/api",
                    1 => "src/core",
                    _ => "pkg/other",
                };
                (i, format!("{dir}/mod_{i:05}.rs"))
            })
            .collect();
        let col = StringColumn::from_entries(&entries).unwrap();
        assert_eq!(col.term_count(), 10_000);

        let prefixed = kosha_core::GlobFilter::regex("path", r"^src/api/.*\.rs$", false).unwrap();
        assert_eq!(prefixed.literal_prefix(), "src/api/");
        let mut prefixed_set = DocSet::empty(10_000);
        let inspected_prefixed = mark_globbed_counted(&mut prefixed_set, &col, &prefixed);
        assert_eq!(prefixed_set.count(), 100);
        assert_eq!(
            inspected_prefixed, 100,
            "prefix scan should inspect only the 100 matching-prefix entries, not all 10,000"
        );

        let unprefixed = kosha_core::GlobFilter::regex("path", r"src/api/.*\.rs$", false).unwrap();
        assert_eq!(unprefixed.literal_prefix(), "");
        let mut unprefixed_set = DocSet::empty(10_000);
        let inspected_unprefixed = mark_globbed_counted(&mut unprefixed_set, &col, &unprefixed);
        assert_eq!(prefixed_set, unprefixed_set);
        assert_eq!(inspected_unprefixed, 10_000);

        // 2. Randomized property test on v2 + v3 columnar segments (scalars + JSON lists)
        //    verifying exact agreement with brute-force regex over stored values.
        let mut state = 0x517c_c1b7_u32;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state
        };
        let alphabet = ['a', 'b', 'c', 'A', '/', '.', 'é'];
        let mut scalar_vals = Vec::with_capacity(500);
        let mut list_vals: Vec<Vec<String>> = Vec::with_capacity(500);
        for _ in 0..500 {
            let len = next() % 7;
            let s: String = (0..len)
                .map(|_| alphabet[(next() % alphabet.len() as u32) as usize])
                .collect();
            scalar_vals.push(s);
            let n = (next() % 3) as usize;
            let elems: Vec<String> = (0..n)
                .map(|_| {
                    let l = 1 + (next() % 5);
                    (0..l)
                        .map(|_| alphabet[(next() % alphabet.len() as u32) as usize])
                        .collect()
                })
                .collect();
            list_vals.push(elems);
        }

        for ver in [2u32, 3u32] {
            let dir = temp_dir(&format!("regex-prop-v{ver}"));
            let mut w = SegmentWriter::new(SegmentId("s0".into()), dir.clone())
                .with_filters_write_version(ver);
            for i in 0..500 {
                let mut fields = vec![
                    Field::text("t", "x"),
                    Field::keyword("path", scalar_vals[i].clone()),
                ];
                if !list_vals[i].is_empty() {
                    fields.push(Field::keyword(
                        "tags",
                        serde_json::to_string(&list_vals[i]).unwrap(),
                    ));
                }
                w.add_document(DocumentId(format!("d{i}")), fields);
            }
            w.finalize(Bm25Params::default()).unwrap();
            let reader = SegmentReader::open(dir.clone()).unwrap();

            for (pattern, ci) in [
                ("^a", false),
                (r"^a/(b|c)", false),
                (r"\.a$", false),
                ("a|é", false),
                ("^A.*", true),
                ("CAFÉ|é", true),
                ("^[ab]+/", false),
                ("^$", false),
            ] {
                let re = kosha_core::GlobFilter::regex("path", pattern, ci).unwrap();
                let scalar_clause = FilterClause::Regex {
                    regex: kosha_core::RegexFilter(re.clone()),
                };
                let want_scalar: Vec<u32> = scalar_vals
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| re.is_match(v))
                    .map(|(i, _)| i as u32)
                    .collect();
                let got_scalar: Vec<u32> = reader
                    .evaluate_filter(&scalar_clause)
                    .unwrap()
                    .iter()
                    .collect();
                assert_eq!(
                    got_scalar, want_scalar,
                    "v{ver} scalar mismatch for {pattern:?} ci={ci}"
                );

                let list_clause = FilterClause::Regex {
                    regex: kosha_core::RegexFilter(
                        kosha_core::GlobFilter::regex("tags", pattern, ci).unwrap(),
                    ),
                };
                let want_list: Vec<u32> = list_vals
                    .iter()
                    .enumerate()
                    .filter(|(_, elems)| elems.iter().any(|e| re.is_match(e)))
                    .map(|(i, _)| i as u32)
                    .collect();
                let got_list: Vec<u32> = reader
                    .evaluate_filter(&list_clause)
                    .unwrap()
                    .iter()
                    .collect();
                assert_eq!(
                    got_list, want_list,
                    "v{ver} list mismatch for {pattern:?} ci={ci}"
                );
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
