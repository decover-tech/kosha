//! Guarded i8 placeholder pruning for the split-chunks mirror. A quantized
//! unit vector alone is never evidence that a document lacks an embedding.
use super::*;
use roaring::RoaringBitmap;

const MARKER: &str = "__hasVector";

#[derive(Clone, Debug)]
pub(super) struct Evidence {
    segment_id: SegmentId,
    meta: VectorFieldMeta,
    excluded: RoaringBitmap,
}

impl Evidence {
    pub(super) fn load(
        dir: &Path,
        footer: &Footer,
        meta: &VectorFieldMeta,
        version: u32,
        postings: &[VectorPostingIndex],
    ) -> Result<Option<Self>, KoshaError> {
        if !footer.doc_vectors
            || is_raw_metric_vector_index_version(version)
                != (meta.distance_metric != DistanceMetric::Cosine)
        {
            return Err(KoshaError::CorruptSegment(
                "inconsistent i8 column metadata".into(),
            ));
        }
        // No holes or overlaps. A dropped range would silently delete rows.
        let width = vector_entry_size(meta.dim, version) as u64;
        let mut next = VECTOR_IDX_HEADER_LEN as u64;
        for p in postings {
            if p.offset != next
                || !u64::from(p.length).is_multiple_of(width)
                || !p.radius.is_finite()
                || p.radius < 0.0
                || !p.centroid.iter().all(|v| v.is_finite())
            {
                return Err(KoshaError::CorruptSegment("invalid i8 posting".into()));
            }
            next = next
                .checked_add(u64::from(p.length))
                .ok_or_else(|| KoshaError::CorruptSegment("i8 posting range overflow".into()))?;
        }
        if (next - VECTOR_IDX_HEADER_LEN as u64) / width != u64::from(meta.count) {
            return Err(KoshaError::CorruptSegment(
                "i8 posting count mismatch".into(),
            ));
        }

        let filters =
            SegmentReader::lazy_filters(dir, footer).store_for(Some(&[MARKER.into()].into()))?;
        let Some(rows) = filters.string_fields.get(MARKER) else {
            return Ok(None);
        };
        if filters.integer_fields.contains_key(MARKER) || filters.float_fields.contains_key(MARKER)
        {
            return Ok(None);
        }
        let mut excluded = RoaringBitmap::new();
        let mut veto = RoaringBitmap::new();
        for (id, value) in rows {
            if *id >= footer.doc_count {
                return Err(KoshaError::CorruptSegment("invalid marker doc_seq".into()));
            }
            if value == "false" {
                excluded.insert(*id);
            } else {
                veto.insert(*id);
            }
        }
        excluded -= veto;
        excluded -= &footer.pruned_i8_placeholders;
        Ok((!excluded.is_empty()).then(|| Self {
            segment_id: footer.segment_id.clone(),
            meta: meta.clone(),
            excluded,
        }))
    }

    pub(super) fn apply(
        &self,
        dir: &Path,
        mut footer: Footer,
        plan: &PlaceholderPrunePlan,
        fetch: impl Fn(u64, u64) -> Result<Vec<u8>, KoshaError>,
    ) -> Result<PrunePlaceholderResult, KoshaError> {
        let idx = kosha_core::vector_idx_file(plan.new_slot);
        let offsets_file = kosha_core::vector_offsets_file(plan.new_slot);
        let fields = footer
            .vector_fields
            .as_mut()
            .ok_or_else(|| KoshaError::InvalidQuery("missing vector fields".into()))?;
        if footer.segment_id != self.segment_id
            || !fields.contains(&self.meta)
            || fields.iter().any(|m| m.slot >= plan.new_slot)
            || self.meta.name != plan.field
            || plan.dim != self.meta.dim
            || !is_i8_vector_index_version(plan.version)
        {
            return Err(KoshaError::InvalidQuery("stale i8 pruning plan".into()));
        }
        let mut offsets = vector_file_header(VECTOR_OFFSETS_MAGIC, plan.version, plan.dim, 0);
        let mut seen = RoaringBitmap::new();
        let mut kept = 0u32;
        let mut lists = 0u32;
        let width = vector_entry_size(plan.dim, plan.version);
        let header = vector_file_header(VECTOR_MAGIC, plan.version, plan.dim, self.meta.count);
        // Read sequential windows, even on S3. A large segment must never
        // require staging its entire source and destination indexes in RAM.
        let windows = span_cache::coalesce_capped(plan.candidate_ranges.clone(), 0, 8 << 20);
        let mut postings = plan.candidates.iter().filter(|p| p.length > 0).peekable();
        kosha_core::atomic_write_with(&dir.join(&idx), |tmp| {
            let mut out = std::io::BufWriter::new(fs::File::create(tmp)?);
            out.write_all(&header)?;
            for (start, end) in windows {
                let buf = fetch(start, end).map_err(std::io::Error::other)?;
                if buf.len() as u64 != end - start || (start == 0 && !buf.starts_with(&header)) {
                    return Err(std::io::Error::other("short or mismatched i8 index"));
                }
                while let Some(p) = postings.next_if(|p| p.offset < end) {
                    let lo = (p.offset - start) as usize;
                    let bytes = buf
                        .get(lo..lo + p.length as usize)
                        .ok_or_else(|| std::io::Error::other("truncated i8 posting"))?;
                    let pure = is_e1_placeholder(&p.centroid) && p.radius <= 1e-6;
                    let before = kept;
                    for entry in bytes.chunks_exact(width) {
                        let id = u32::from_le_bytes(entry[..4].try_into().unwrap());
                        if id >= footer.doc_count
                            || !seen.insert(id)
                            || footer.pruned_i8_placeholders.contains(id)
                        {
                            return Err(std::io::Error::other("invalid i8 doc_seq"));
                        }
                        if pure && self.excluded.contains(id) && encoded_e1(entry, plan.version) {
                            footer.pruned_i8_placeholders.insert(id);
                            continue;
                        }
                        out.write_all(entry)?;
                        kept += 1;
                    }
                    if kept == before {
                        continue;
                    }
                    // Retain the old center and full radius. A subset still
                    // satisfies its original bound. Never requantize survivors.
                    let offset = VECTOR_IDX_HEADER_LEN as u64 + u64::from(before) * width as u64;
                    let length = (kept - before) * width as u32;
                    for x in &p.centroid {
                        offsets.extend_from_slice(&x.to_le_bytes());
                    }
                    offsets.extend_from_slice(&offset.to_le_bytes());
                    offsets.extend_from_slice(&length.to_le_bytes());
                    offsets.extend_from_slice(&p.radius.to_le_bytes());
                    for x in p.radius_quantiles.iter().flatten() {
                        offsets.extend_from_slice(&x.to_le_bytes());
                    }
                    lists += 1;
                }
            }
            if postings.next().is_some() {
                return Err(std::io::Error::other("incomplete i8 read"));
            }
            out.seek(SeekFrom::Start(0))?;
            out.write_all(&vector_file_header(
                VECTOR_MAGIC,
                plan.version,
                plan.dim,
                kept,
            ))?;
            out.into_inner().map_err(|e| e.into_error())?.sync_all()
        })?;

        let mut result = PrunePlaceholderResult {
            old_vectors: self.meta.count,
            kept_vectors: kept,
            old_postings: plan.total_postings,
            kept_postings: lists as usize,
            new_slot: None,
            written_files: Vec::new(),
        };
        if kept == self.meta.count || kept == 0 {
            fs::remove_file(dir.join(&idx))?;
            if kept == self.meta.count {
                return Ok(result);
            }
            fields.retain(|m| m.name != plan.field);
        } else {
            offsets[12..16].copy_from_slice(&lists.to_le_bytes());
            atomic_write(&dir.join(&offsets_file), &offsets)?;
            let meta = fields.iter_mut().find(|m| m.name == plan.field).unwrap();
            meta.slot = plan.new_slot;
            meta.count = kept;
            meta.knn_segment_centroid = None;
            meta.radius_reference = None;
            result.new_slot = Some(plan.new_slot);
            result.written_files.extend([idx, offsets_file]);
        }
        atomic_write(
            &dir.join("footer.json"),
            &serde_json::to_vec_pretty(&footer)?,
        )?;
        result.written_files.push("footer.json".into());
        Ok(result)
    }
}

fn encoded_e1(entry: &[u8], version: u32) -> bool {
    if entry[4..8] != (1.0_f32 / 127.0).to_le_bytes() {
        return false;
    }
    let codes = if version == RAW_I8_QUANTILE_VECTOR_INDEX_VERSION {
        if entry[8..12] != 1.0_f32.to_le_bytes() {
            return false;
        }
        &entry[12..]
    } else {
        &entry[8..]
    };
    codes[0] == 127 && codes[1..].iter().all(|&c| c == 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(markers: &[&[&str]], version: u32, filters: u32) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let mut w = SegmentWriter::new(SegmentId("prune".into()), dir.path().to_owned())
            .with_filters_write_version(filters)
            .with_vector_store_mode(VectorStoreMode::Sidecar)
            .with_vector_quantization(VectorQuantizationConfig::all(VectorQuantization::I8));
        for (i, flags) in markers.iter().enumerate() {
            let mut fields = vec![Field::vector("vector", e1())];
            fields.extend(flags.iter().map(|flag| Field {
                name: MARKER.into(),
                field_type: FieldType::Boolean,
                value: flag.to_string(),
            }));
            w.add_document(DocumentId(format!("d{i}")), fields);
        }
        TEST_VECTOR_WRITE_VERSION.with(|v| v.set(Some(version)));
        w.finalize(Bm25Params::default()).unwrap();
        TEST_VECTOR_WRITE_VERSION.with(|v| v.set(None));
        dir
    }

    fn e1() -> Vec<f32> {
        vec![1., 0., 0., 0., 0., 0., 0., 0.]
    }

    fn plan(dir: &Path) -> PlaceholderPrunePlan {
        SegmentReader::plan_prune_placeholder_vectors(dir, "vector", false)
            .unwrap()
            .unwrap()
    }

    fn apply(dir: &Path, plan: &PlaceholderPrunePlan, idx: &[u8]) -> PrunePlaceholderResult {
        SegmentReader::apply_prune_placeholder_vectors(dir, plan, |s, e| {
            Ok(idx[s as usize..e as usize].to_vec())
        })
        .unwrap()
    }

    #[test]
    fn preserves_real_e1_and_unknown_rows_and_skips_pruned_exact_candidates() {
        for (version, filters) in [(4, 1), (4, 2), (5, 3)] {
            let tmp = write(
                &[&["true"], &["false"], &[], &["false", "true"], &["false"]],
                version,
                filters,
            );
            let dir = tmp.path();
            let before = plan(dir);
            let old = fs::read(dir.join("vector.idx")).unwrap();
            let result = apply(dir, &before, &old);
            assert_eq!(result.kept_vectors, 3);
            assert_eq!(
                result.written_files,
                ["vector.1.idx", "vector.1.offsets", "footer.json"]
            );
            assert_eq!(fs::read(dir.join("vector.idx")).unwrap(), old);
            let footer = SegmentReader::read_footer(dir).unwrap();
            assert_eq!(
                footer.pruned_i8_placeholders.iter().collect::<Vec<_>>(),
                [1, 4]
            );
            let meta = &footer.vector_fields.as_ref().unwrap()[0];
            assert_eq!(meta.quantization, VectorQuantization::I8);
            let new = fs::read(dir.join(meta.idx_file())).unwrap();
            assert_eq!(parse_vector_idx_header(&new), Some((8, 3, before.version)));
            let expected: Vec<_> = old[16..]
                .chunks_exact(vector_entry_size(8, before.version))
                .filter(|row| !matches!(row[0], 1 | 4))
                .flatten()
                .copied()
                .collect();
            assert_eq!(&new[16..], expected);
            let reader = SegmentReader::open(dir.into()).unwrap();
            let exact = reader
                .knn_exact_filtered("vector", &e1(), 5, &[0, 1, 2, 3, 4])
                .unwrap()
                .unwrap();
            assert_eq!(exact.vectors_scored, 3);
            assert_eq!(
                exact.hits.iter().map(|h| h.0).collect::<Vec<_>>(),
                [0, 2, 3]
            );
            // A repeat ignores already-pruned markers without scanning.
            assert!(
                SegmentReader::plan_prune_placeholder_vectors(dir, "vector", false)
                    .unwrap()
                    .is_none()
            );
            assert!(!dir.join("vector.2.idx").exists());
            assert!(SegmentReader::apply_prune_placeholder_vectors(
                dir,
                &before,
                |_, _| unreachable!()
            )
            .is_err());
        }
    }

    #[test]
    fn never_prunes_without_false_marker_even_with_force() {
        for flags in [&[][..], &["true"], &["false", "true"]] {
            let tmp = write(&[flags], 4, 2);
            assert!(
                SegmentReader::plan_prune_placeholder_vectors(tmp.path(), "vector", true)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn pure_lists_require_matching_codes_and_valid_headers() {
        let tmp = write(&[&["false"], &["false"]], 4, 2);
        let dir = tmp.path();
        let before = plan(dir);
        let original = fs::read(dir.join("footer.json")).unwrap();
        let old = fs::read(dir.join("vector.idx")).unwrap();
        let mut bad = old.clone();
        bad[12] = 1;
        for bytes in [bad, old[..old.len() - 1].to_vec()] {
            assert!(
                SegmentReader::apply_prune_placeholder_vectors(dir, &before, |_, _| Ok(
                    bytes.clone()
                ))
                .is_err()
            );
            assert_eq!(fs::read(dir.join("footer.json")).unwrap(), original);
        }
        let mut mismatch = old.clone();
        for row in mismatch[16..].chunks_exact_mut(vector_entry_size(8, before.version)) {
            row[9] = 1;
        }
        assert!(apply(dir, &before, &mismatch).written_files.is_empty());
        assert_eq!(fs::read(dir.join("footer.json")).unwrap(), original);
        let done = apply(dir, &before, &old);
        assert_eq!(done.kept_vectors, 0);
        assert_eq!(done.written_files, ["footer.json"]);
        let footer = SegmentReader::read_footer(dir).unwrap();
        assert!(footer.vector_fields.unwrap().is_empty());
        assert_eq!(footer.pruned_i8_placeholders.len(), 2);
    }
}
