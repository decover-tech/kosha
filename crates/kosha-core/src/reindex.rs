//! Fields whose indexing was turned on after some segments were written.
//!
//! A store-only field (`indexed: false`, #727) is kept in the doc store with
//! no postings, filter column, bloom entry or vector index. Turning indexing
//! on is an online schema change ([`crate::schema_evolution`]): segments
//! written from then on index the field, but a segment written before holds
//! no column for it. Without more bookkeeping a filter, sort or aggregation
//! on the field would quietly skip every document in those segments. For
//! example, a JSON container stored store-only and later flipped to indexed
//! so `nested` aggregations can read it would report counts from new
//! segments alone.
//!
//! So the manifest lists, per such field, the segments that still lack it:
//! [`Manifest::reindex_pending`]. The list is exact or larger, never smaller:
//!
//! - When a schema change enables indexing of a field on a namespace that
//!   holds segments, every listed segment with documents is added
//!   ([`Manifest::mark_reindex_pending`]). Footers written before this
//!   bookkeeping existed do not say what they indexed, so every one of them
//!   is assumed not to.
//! - A segment published later records in its footer the fields it stored
//!   without indexing ([`crate::Footer::unindexed_fields`]). A flush or
//!   compaction that started before the change and publishes after it is
//!   added for those fields ([`Manifest::note_segment_indexing`]).
//! - A segment leaves the list when it leaves the manifest (rewritten by
//!   compaction, or dropped), and a field leaves it when the schema makes
//!   it store-only again ([`Manifest::retain_listed_reindex_pending`]).
//!
//! Searches and deletes that name such a field are refused while any of its
//! segments is pending ([`crate::KoshaError::ReindexPending`], HTTP 409
//! `field_reindex_pending`), rather than answering from part of the data.
//! Compaction rewrites pending segments first, re-deriving every column
//! from the stored documents under the current schema.
//!
//! The list is persisted with the manifest. A binary that does not know it
//! would drop it on its next publish, so a manifest that carries one also
//! requires [`REINDEX_PENDING_READER_VERSION`]: older binaries refuse to
//! read it instead. Enable indexing on a field only once every pod runs a
//! binary at that reader version.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::analysis::{is_store_only_path, NamespaceSchema};
use crate::{Manifest, SegmentId};

/// The [`Manifest::min_reader_version`] a manifest with a non-empty
/// [`Manifest::reindex_pending`] requires.
pub const REINDEX_PENDING_READER_VERSION: u32 = 2;

/// Field → segments that hold the field's values without indexing them.
pub type ReindexPending = BTreeMap<String, BTreeSet<SegmentId>>;

/// The store-only fields of `schema` (empty for `None`, or for a schema
/// that does not honour `indexed: false`).
pub fn store_only_fields(schema: Option<&NamespaceSchema>) -> BTreeSet<String> {
    schema.map_or_else(BTreeSet::new, |schema| {
        schema
            .fields
            .keys()
            .filter(|name| schema.store_only(name))
            .cloned()
            .collect()
    })
}

/// The fields `old` stored without indexing that `new` indexes: set back to
/// indexed, or removed from the schema (a field it does not list is indexed).
pub fn indexing_enabled(old: Option<&NamespaceSchema>, new: &NamespaceSchema) -> BTreeSet<String> {
    let still = store_only_fields(Some(new));
    store_only_fields(old)
        .into_iter()
        .filter(|field| !is_store_only_path(&still, field))
        .collect()
}

/// Whether a query naming `path` reads the field `field`: the field itself,
/// its `.keyword` / `.raw` view, or a dotted path inside it (a nested
/// container's leaf).
fn names_field(path: &str, field: &str) -> bool {
    let base = crate::base_field_name(path);
    path == field
        || base == field
        || base
            .strip_prefix(field)
            .is_some_and(|rest| rest.starts_with('.'))
}

impl Manifest {
    /// Record that every segment this manifest lists with documents holds
    /// `fields` without indexing them (indexing was just enabled for them).
    pub fn mark_reindex_pending(&mut self, fields: &BTreeSet<String>) {
        for field in fields {
            let ids: Vec<SegmentId> = self
                .segments
                .iter()
                .filter(|entry| entry.doc_count > 0)
                .map(|entry| entry.segment_id.clone())
                .collect();
            if !ids.is_empty() {
                self.reindex_pending
                    .entry(field.clone())
                    .or_default()
                    .extend(ids);
            }
        }
        self.sync_reindex_reader_version();
    }

    /// A segment this binary just wrote and is publishing, which stored the
    /// fields `unindexed` without indexing them (its footer's
    /// [`crate::Footer::unindexed_fields`]): pending for each one the
    /// schema now indexes. Nothing changes when it was written under the
    /// current schema.
    pub fn note_segment_indexing(&mut self, segment: &SegmentId, unindexed: &BTreeSet<String>) {
        if unindexed.is_empty() {
            return;
        }
        let now = store_only_fields(self.schema.as_ref());
        let mut changed = false;
        for field in unindexed {
            if !is_store_only_path(&now, field) {
                changed |= self
                    .reindex_pending
                    .entry(field.clone())
                    .or_default()
                    .insert(segment.clone());
            }
        }
        if changed {
            self.sync_reindex_reader_version();
        }
    }

    /// Drop pending segments this manifest no longer lists, fields the
    /// schema stores without indexing again (nothing to rewrite for them:
    /// queries on a store-only field are refused anyway) and empty entries.
    pub fn retain_listed_reindex_pending(&mut self) {
        if !self.reindex_pending.is_empty() {
            let listed: HashSet<&SegmentId> = self
                .segments
                .iter()
                .map(|entry| &entry.segment_id)
                .collect();
            let store_only = store_only_fields(self.schema.as_ref());
            self.reindex_pending.retain(|field, ids| {
                ids.retain(|id| listed.contains(id));
                !ids.is_empty() && !is_store_only_path(&store_only, field)
            });
        }
        self.sync_reindex_reader_version();
    }

    /// Add `other`'s pending segments (a manifest being merged with this
    /// one: a rebase, or the shards of a sharded namespace), then
    /// [`Self::retain_listed_reindex_pending`]. A segment is pending if
    /// either side says so; one rewritten on either side is no longer
    /// listed and drops out.
    pub fn merge_reindex_pending_from(&mut self, other: &Manifest) {
        for (field, ids) in &other.reindex_pending {
            self.reindex_pending
                .entry(field.clone())
                .or_default()
                .extend(ids.iter().cloned());
        }
        self.retain_listed_reindex_pending();
    }

    /// The pending field a query naming `path` reads, and how many listed
    /// segments still lack it; `None` when every segment indexes it.
    pub fn reindex_pending_for(&self, path: &str) -> Option<(&str, usize)> {
        if self.reindex_pending.is_empty() {
            return None;
        }
        self.reindex_pending
            .iter()
            .filter(|(field, _)| names_field(path, field))
            .map(|(field, ids)| (field.as_str(), self.count_listed(ids)))
            .find(|(_, count)| *count > 0)
    }

    /// Every listed segment pending for some field.
    pub fn reindex_pending_segments(&self) -> HashSet<&SegmentId> {
        if self.reindex_pending.is_empty() {
            return HashSet::new();
        }
        let pending: HashSet<&SegmentId> = self.reindex_pending.values().flatten().collect();
        self.segments
            .iter()
            .map(|entry| &entry.segment_id)
            .filter(|id| pending.contains(id))
            .collect()
    }

    /// Listed pending segments per field (fields with none left out).
    pub fn reindex_pending_counts(&self) -> BTreeMap<String, usize> {
        self.reindex_pending
            .iter()
            .map(|(field, ids)| (field.clone(), self.count_listed(ids)))
            .filter(|(_, count)| *count > 0)
            .collect()
    }

    fn count_listed(&self, ids: &BTreeSet<SegmentId>) -> usize {
        self.segments
            .iter()
            .filter(|entry| ids.contains(&entry.segment_id))
            .count()
    }

    /// Require [`REINDEX_PENDING_READER_VERSION`] exactly while a pending
    /// list is carried. Nothing else sets a reader version above 1, so the
    /// requirement is lowered again once the list is empty.
    fn sync_reindex_reader_version(&mut self) {
        if self.reindex_pending.is_empty() {
            if self.min_reader_version == Some(REINDEX_PENDING_READER_VERSION) {
                self.min_reader_version = None;
            }
        } else if self
            .min_reader_version
            .is_none_or(|v| v < REINDEX_PENDING_READER_VERSION)
        {
            self.min_reader_version = Some(REINDEX_PENDING_READER_VERSION);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::FieldSchema;
    use crate::ManifestEntry;

    fn schema(store_only: &[&str], indexed: &[&str]) -> NamespaceSchema {
        let mut schema = NamespaceSchema {
            honours_indexed: true,
            ..Default::default()
        };
        for name in store_only {
            schema.fields.insert(
                name.to_string(),
                FieldSchema {
                    indexed: Some(false),
                    ..Default::default()
                },
            );
        }
        for name in indexed {
            schema.fields.insert(
                name.to_string(),
                FieldSchema {
                    indexed: Some(true),
                    ..Default::default()
                },
            );
        }
        schema
    }

    fn manifest(segments: &[(&str, u32)], schema: NamespaceSchema) -> Manifest {
        let mut m = Manifest::empty(1);
        m.segments = segments
            .iter()
            .map(|(id, docs)| ManifestEntry::new(SegmentId(id.to_string()), *docs))
            .collect();
        m.schema = Some(schema);
        m
    }

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn indexing_enabled_lists_fields_flipped_or_removed() {
        let old = schema(&["bates", "secret", "kept"], &[]);
        let new = schema(&["kept"], &["bates"]);
        assert_eq!(
            indexing_enabled(Some(&old), &new),
            set(&["bates", "secret"])
        );
        assert!(indexing_enabled(None, &new).is_empty());
        // A schema that does not honour `indexed` stores nothing store-only.
        let mut legacy = old.clone();
        legacy.honours_indexed = false;
        assert!(indexing_enabled(Some(&legacy), &new).is_empty());
        // Still store-only through a container path: not enabled.
        let container = schema(&["meta"], &[]);
        assert!(indexing_enabled(Some(&schema(&["meta.a"], &[])), &container).is_empty());
    }

    #[test]
    fn mark_pending_lists_every_segment_with_documents_and_requires_v2() {
        let mut m = manifest(&[("a", 3), ("b", 0), ("c", 1)], schema(&[], &["bates"]));
        m.mark_reindex_pending(&set(&["bates"]));
        let ids: Vec<&str> = m.reindex_pending["bates"]
            .iter()
            .map(|s| s.0.as_str())
            .collect();
        assert_eq!(ids, ["a", "c"]);
        assert_eq!(m.min_reader_version, Some(REINDEX_PENDING_READER_VERSION));
        assert_eq!(m.reindex_pending_for("bates"), Some(("bates", 2)));
        assert_eq!(m.reindex_pending_for("bates.prefix"), Some(("bates", 2)));
        assert_eq!(m.reindex_pending_for("bates.keyword"), Some(("bates", 2)));
        assert_eq!(m.reindex_pending_for("batesX"), None);
        assert_eq!(
            m.reindex_pending_counts(),
            BTreeMap::from([("bates".into(), 2)])
        );
    }

    /// A pending field read only inside a `filter` aggregation's clause or
    /// as a `top_hits` sort key still refuses the search.
    #[test]
    fn filter_and_top_hits_aggregations_read_pending_fields() {
        let mut m = manifest(&[("a", 3)], schema(&[], &["bates", "rank"]));
        m.mark_reindex_pending(&set(&["bates", "rank"]));
        let query = |aggs: serde_json::Value| -> crate::SearchQuery {
            serde_json::from_value(serde_json::json!({"query_text": "", "aggs": aggs})).unwrap()
        };
        let pending = |q: crate::SearchQuery| match q.check_reindex_pending(&m) {
            Err(crate::KoshaError::ReindexPending { field, .. }) => Some(field),
            Err(other) => panic!("{other}"),
            Ok(()) => None,
        };
        assert_eq!(
            pending(query(serde_json::json!({"f": {"filter": {"nested": {
                "path": "bates", "query": {"term": {"bates.prefix": "ABC"}}}}}}))),
            Some("bates".to_string())
        );
        assert_eq!(
            pending(query(serde_json::json!({"t": {"terms": {"field": "other"},
                "aggs": {"h": {"top_hits": {"sort": [{"rank": "desc"}]}}}}}))),
            Some("rank".to_string())
        );
        assert_eq!(
            pending(query(
                serde_json::json!({"h": {"top_hits": {"sort": ["_score"]}}})
            )),
            None
        );
    }

    #[test]
    fn segments_leave_when_unlisted_and_fields_when_store_only_again() {
        let mut m = manifest(&[("a", 3), ("c", 1)], schema(&[], &["bates", "tags"]));
        m.mark_reindex_pending(&set(&["bates", "tags"]));
        m.segments.retain(|e| e.segment_id.0 != "a");
        m.retain_listed_reindex_pending();
        assert_eq!(m.reindex_pending_for("bates"), Some(("bates", 1)));
        // `tags` goes back to store-only: nothing to rewrite for it.
        m.schema = Some(schema(&["tags"], &["bates"]));
        m.retain_listed_reindex_pending();
        assert!(!m.reindex_pending.contains_key("tags"));
        m.segments.clear();
        m.retain_listed_reindex_pending();
        assert!(m.reindex_pending.is_empty());
        assert_eq!(m.min_reader_version, None, "requirement lowered once empty");
    }

    #[test]
    fn a_segment_written_under_an_older_schema_is_noted() {
        let mut m = manifest(&[("late", 2)], schema(&["kept"], &["bates"]));
        let late = SegmentId("late".into());
        // Written while `bates` and `kept` were store-only: only `bates`,
        // which the schema now indexes, is pending.
        m.note_segment_indexing(&late, &set(&["bates", "kept"]));
        assert_eq!(
            m.reindex_pending_counts(),
            BTreeMap::from([("bates".into(), 1)])
        );
        let mut fresh = manifest(&[("new", 2)], schema(&["kept"], &["bates"]));
        fresh.note_segment_indexing(&SegmentId("new".into()), &set(&["kept"]));
        assert!(fresh.reindex_pending.is_empty());
        assert_eq!(fresh.min_reader_version, None);
    }

    #[test]
    fn merge_unions_and_prunes() {
        let mut local = manifest(&[("a", 1), ("b", 1)], schema(&[], &["f"]));
        local
            .reindex_pending
            .insert("f".into(), [SegmentId("a".into())].into());
        let mut remote = manifest(&[("b", 1), ("gone", 1)], schema(&[], &["f"]));
        remote.reindex_pending.insert(
            "f".into(),
            [SegmentId("b".into()), SegmentId("gone".into())].into(),
        );
        local.merge_reindex_pending_from(&remote);
        let ids: Vec<&str> = local.reindex_pending["f"]
            .iter()
            .map(|s| s.0.as_str())
            .collect();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(local.reindex_pending_segments().len(), 2);
    }

    #[test]
    fn manifest_serde_is_backward_compatible() {
        // Old manifests have no list: it defaults to empty and is omitted.
        let old = r#"{"version": 3, "segments": [{"segment_id": "a", "doc_count": 1}]}"#;
        let parsed: Manifest = serde_json::from_str(old).unwrap();
        assert!(parsed.reindex_pending.is_empty());
        let json = serde_json::to_string(&parsed).unwrap();
        assert!(!json.contains("reindex_pending"), "{json}");
        // Round trip of a populated list, with its reader requirement.
        let mut m = manifest(&[("a", 1)], schema(&[], &["f"]));
        m.mark_reindex_pending(&set(&["f"]));
        let json = serde_json::to_string(&m).unwrap();
        assert!(json.contains(r#""reindex_pending":{"f":["a"]}"#), "{json}");
        let back: Manifest = serde_json::from_str(&json).unwrap();
        assert_eq!(back.reindex_pending, m.reindex_pending);
        assert_eq!(
            back.min_reader_version,
            Some(REINDEX_PENDING_READER_VERSION)
        );
        // A binary at reader version 1 would refuse it.
        const { assert!(REINDEX_PENDING_READER_VERSION <= crate::MANIFEST_READER_VERSION) };
    }
}
