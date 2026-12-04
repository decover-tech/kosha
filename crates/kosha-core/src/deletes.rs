//! Immutable, content-addressed per-segment deletion bitmaps.
use crate::{KoshaError, Manifest, NamespaceId, SegmentId};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionVector {
    pub generation: String,
    pub count: u64,
    /// Namespace whose storage prefix holds the bitmap, when it is not the
    /// namespace whose manifest lists it: a branch (#208) inherits its
    /// parent's bitmaps by reference instead of copying them. `None` (every
    /// manifest written before branching existed) means the listing
    /// namespace itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<NamespaceId>,
}
impl DeletionVector {
    /// Logical storage path of this bitmap, for the manifest of `ns`.
    pub fn path(&self, ns: &NamespaceId, segment: &SegmentId) -> Result<String, KoshaError> {
        if self.generation.len() != 64 || !self.generation.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid("invalid deletion generation"));
        }
        let home = self.namespace.as_ref().unwrap_or(ns);
        Ok(format!(
            "{}/{}/deletes-{}.roaring",
            home.0, segment.0, self.generation
        ))
    }

    /// Whether the bitmap lives in another namespace's prefix (inherited
    /// from a branch parent), so the listing namespace must not write,
    /// upload or delete it.
    pub fn is_inherited(&self, ns: &NamespaceId) -> bool {
        self.namespace.as_ref().is_some_and(|home| home != ns)
    }
    pub fn encode(ids: &HashSet<u32>) -> Result<(Self, Vec<u8>), KoshaError> {
        let bitmap: RoaringBitmap = ids.iter().copied().collect();
        let mut bytes = Vec::new();
        bitmap.serialize_into(&mut bytes)?;
        Ok((
            Self {
                generation: format!("{:x}", Sha256::digest(&bytes)),
                count: bitmap.len(),
                namespace: None,
            },
            bytes,
        ))
    }
    pub fn decode(&self, bytes: &[u8], doc_count: u32) -> Result<HashSet<u32>, KoshaError> {
        if format!("{:x}", Sha256::digest(bytes)) != self.generation {
            return Err(invalid("deletion bitmap checksum mismatch"));
        }
        let mut input = bytes;
        let bitmap = RoaringBitmap::deserialize_from(&mut input)?;
        if !input.is_empty()
            || bitmap.len() != self.count
            || bitmap.max().is_some_and(|id| id >= doc_count)
        {
            return Err(invalid("invalid deletion bitmap contents"));
        }
        Ok(bitmap.iter().collect())
    }
}
fn invalid(message: &str) -> KoshaError {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message).into()
}

/// Resolve all generations before swapping a reader's manifest. Failure must
/// not expose a snapshot with its deletions missing.
pub fn hydrate(
    manifest: &mut Manifest,
    read: impl FnMut(&SegmentId, &DeletionVector) -> Result<Vec<u8>, KoshaError>,
) -> Result<(), KoshaError> {
    hydrate_with_snapshot(manifest, None, read).map(|_| ())
}

/// Where a [`hydrate_with_snapshot`] found each deletion bitmap.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HydrateStats {
    /// Bitmaps taken from the namespace's [`DeletionSnapshot`].
    pub from_snapshot: usize,
    /// Bitmaps read one object at a time (`read`): the snapshot was
    /// missing, did not cover them (stale) or held bytes that failed to
    /// decode.
    pub read: usize,
}

/// [`hydrate`], taking each bitmap from `snapshot` where it holds the
/// manifest's generation for that segment, and calling `read` for the rest.
///
/// A snapshot can never change the outcome, only save reads: a bitmap is
/// used only when the snapshot holds it under the exact generation the
/// manifest names, and [`DeletionVector::decode`] then checks its SHA-256
/// against that generation, its count and its bounds, exactly as it checks
/// a bitmap read from its own object. Bytes that fail are read again from
/// the object instead. Like [`hydrate`], any bitmap that cannot be resolved
/// fails the whole call and leaves `manifest` untouched.
pub fn hydrate_with_snapshot(
    manifest: &mut Manifest,
    snapshot: Option<&DeletionSnapshot>,
    mut read: impl FnMut(&SegmentId, &DeletionVector) -> Result<Vec<u8>, KoshaError>,
) -> Result<HydrateStats, KoshaError> {
    let mut stats = HydrateStats::default();
    let mut tombstones = manifest.tombstones.clone();
    for (segment, vector) in &manifest.deletion_vectors {
        let entry = manifest
            .segments
            .iter()
            .find(|e| &e.segment_id == segment)
            .ok_or_else(|| invalid("deletion bitmap references an absent segment"))?;
        let cached = snapshot
            .and_then(|s| s.get(segment, &vector.generation))
            .and_then(|bytes| vector.decode(bytes, entry.doc_count).ok());
        let ids = match cached {
            Some(ids) => {
                stats.from_snapshot += 1;
                ids
            }
            None => {
                stats.read += 1;
                vector.decode(&read(segment, vector)?, entry.doc_count)?
            }
        };
        tombstones.insert(segment.clone(), ids);
    }
    manifest.tombstones = tombstones;
    Ok(stats)
}

/// File name of a namespace's deletion snapshot (#858), directly under the
/// namespace's prefix, next to its segment prefixes. Segment GC only looks
/// at objects inside a segment prefix, so it never collects it; deleting
/// the namespace's prefix removes it.
pub const SNAPSHOT_FILE: &str = "_deletion_snapshot.kds";

/// Logical storage path of `ns`'s deletion snapshot.
pub fn snapshot_path(ns: &NamespaceId) -> String {
    format!("{}/{SNAPSHOT_FILE}", ns.0)
}

const SNAPSHOT_MAGIC: &[u8; 8] = b"KDSNAP01";
const DIGEST_LEN: usize = 32;
const GENERATION_LEN: usize = 64;

/// Every deletion bitmap of one namespace in one object (#858), so loading
/// a namespace's deletes costs one read instead of one per segment.
///
/// A cache, never a source of truth: it is keyed by segment *and*
/// generation, and [`hydrate_with_snapshot`] only uses an entry whose
/// generation the manifest names, after checking its digest. So a stale
/// snapshot (written before the last few publishes), a snapshot of another
/// manifest version, or one left half-written by a crash can only cost
/// extra per-segment reads, never a missing or wrong delete. That is why
/// it lives at one fixed, overwritten path and is not referenced from the
/// manifest: nothing has to be committed atomically with it.
///
/// Layout: magic `KDSNAP01`, a `u64` entry count, then per entry a `u32`
/// segment id length, the id, the 64-hex-digit generation, a `u32` bitmap
/// length and the bitmap; then the SHA-256 of everything before it. All
/// integers little-endian.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeletionSnapshot {
    /// Segment id → (generation, bitmap): one generation per segment.
    entries: std::collections::BTreeMap<String, (String, Vec<u8>)>,
}

impl DeletionSnapshot {
    /// The bitmaps of `manifest`'s deletion vectors that its in-memory
    /// `tombstones` reproduce exactly, re-encoded from them, and the count
    /// of vectors left out: no tombstones, or tombstones that moved on
    /// since the generation was written (deletes not yet published).
    pub fn from_manifest(manifest: &Manifest) -> Result<(Self, usize), KoshaError> {
        let mut snapshot = Self::default();
        let mut skipped = 0;
        for (segment, vector) in &manifest.deletion_vectors {
            let Some(ids) = manifest.tombstones.get(segment) else {
                skipped += 1;
                continue;
            };
            let (encoded, bytes) = DeletionVector::encode(ids)?;
            if encoded.generation != vector.generation {
                skipped += 1;
                continue;
            }
            snapshot.insert(segment.clone(), vector.generation.clone(), bytes);
        }
        Ok((snapshot, skipped))
    }

    /// Hold `bytes` as `segment`'s bitmap at `generation`, replacing any
    /// other generation of it. A generation that is not 64 hex digits
    /// names no bitmap and is ignored.
    pub fn insert(&mut self, segment: SegmentId, generation: String, bytes: Vec<u8>) {
        if generation.len() == GENERATION_LEN && generation.bytes().all(|b| b.is_ascii_hexdigit()) {
            self.entries.insert(segment.0, (generation, bytes));
        }
    }

    /// The bitmap stored for `segment` at `generation`, if any.
    pub fn get(&self, segment: &SegmentId, generation: &str) -> Option<&[u8]> {
        self.entries
            .get(&segment.0)
            .filter(|(held, _)| held == generation)
            .map(|(_, bytes)| bytes.as_slice())
    }

    /// Whether this snapshot holds `vector`'s generation for `segment`.
    pub fn covers(&self, segment: &SegmentId, vector: &DeletionVector) -> bool {
        self.get(segment, &vector.generation).is_some()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The (segment, generation) pairs held, in order.
    pub fn keys(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|(s, (g, _))| (s.as_str(), g.as_str()))
    }

    pub fn encode(&self) -> Vec<u8> {
        let size: usize = self
            .entries
            .iter()
            .map(|(s, (g, b))| 8 + s.len() + g.len() + b.len())
            .sum();
        let mut out = Vec::with_capacity(SNAPSHOT_MAGIC.len() + 8 + size + DIGEST_LEN);
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.extend_from_slice(&(self.entries.len() as u64).to_le_bytes());
        for (segment, (generation, bytes)) in &self.entries {
            out.extend_from_slice(&(segment.len() as u32).to_le_bytes());
            out.extend_from_slice(segment.as_bytes());
            out.extend_from_slice(generation.as_bytes());
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        let digest = Sha256::digest(&out);
        out.extend_from_slice(&digest);
        out
    }

    /// Parse an encoded snapshot. Anything but a complete, intact object
    /// (a truncated write, a flipped bit, another format) is an error, and
    /// the caller then reads every bitmap from its own object.
    pub fn decode(bytes: &[u8]) -> Result<Self, KoshaError> {
        let corrupt = || invalid("corrupt deletion snapshot");
        if bytes.len() < SNAPSHOT_MAGIC.len() + 8 + DIGEST_LEN {
            return Err(corrupt());
        }
        let (body, digest) = bytes.split_at(bytes.len() - DIGEST_LEN);
        if Sha256::digest(body).as_slice() != digest {
            return Err(invalid("deletion snapshot checksum mismatch"));
        }
        let rest = body
            .strip_prefix(SNAPSHOT_MAGIC.as_slice())
            .ok_or_else(corrupt)?;
        let mut cursor = Cursor { rest };
        let count = cursor.u64().ok_or_else(corrupt)?;
        let mut snapshot = Self::default();
        for _ in 0..count {
            let len = cursor.u32().ok_or_else(corrupt)? as usize;
            let segment = std::str::from_utf8(cursor.take(len).ok_or_else(corrupt)?)
                .map_err(|_| corrupt())?;
            let generation = std::str::from_utf8(cursor.take(GENERATION_LEN).ok_or_else(corrupt)?)
                .map_err(|_| corrupt())?;
            if !generation.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(corrupt());
            }
            let len = cursor.u32().ok_or_else(corrupt)? as usize;
            let bitmap = cursor.take(len).ok_or_else(corrupt)?;
            snapshot.insert(
                SegmentId(segment.to_string()),
                generation.to_string(),
                bitmap.to_vec(),
            );
        }
        if !cursor.rest.is_empty() || snapshot.len() as u64 != count {
            return Err(corrupt());
        }
        Ok(snapshot)
    }
}

struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.rest.len() < n {
            return None;
        }
        let (head, tail) = self.rest.split_at(n);
        self.rest = tail;
        Some(head)
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn generations_are_immutable_and_validate_content_and_bounds() {
        let ids = HashSet::from([1, 128, 65536]);
        let (old, bytes) = DeletionVector::encode(&ids).unwrap();
        assert_eq!(old.decode(&bytes, 70000).unwrap(), ids);
        let mut more = ids.clone();
        more.insert(42);
        let (new, newer) = DeletionVector::encode(&more).unwrap();
        assert_ne!(old.generation, new.generation);
        assert!(old.decode(&newer, 70000).is_err());
        assert!(old.decode(&bytes, 100).is_err());
        assert_eq!(old.decode(&bytes, 70000).unwrap(), ids);
        let (_, again) = DeletionVector::encode(&ids).unwrap();
        assert_eq!(bytes, again);
    }

    #[test]
    fn inherited_bitmaps_resolve_to_their_home_prefix() {
        let (mut vector, _) = DeletionVector::encode(&HashSet::from([3])).unwrap();
        let parent = NamespaceId("t/prod".into());
        let branch = NamespaceId("t/test".into());
        let seg = SegmentId("t_prod-1".into());
        let own = vector.path(&branch, &seg).unwrap();
        assert!(own.starts_with("t/test/t_prod-1/deletes-"));
        assert!(!vector.is_inherited(&branch));
        // A pre-#208 manifest has no `namespace` key and serializes without one.
        let json = serde_json::to_value(&vector).unwrap();
        assert!(json.get("namespace").is_none());
        vector.namespace = Some(parent.clone());
        assert!(vector.is_inherited(&branch));
        assert!(!vector.is_inherited(&parent));
        assert!(vector
            .path(&branch, &seg)
            .unwrap()
            .starts_with("t/prod/t_prod-1/deletes-"));
    }

    /// A manifest of `segments` segments of 100 docs, every one with a
    /// deletion vector, and the bitmaps by segment.
    fn manifest_with_deletes(segments: u32) -> (Manifest, HashMap<SegmentId, Vec<u8>>) {
        let mut manifest = Manifest::empty(1);
        let mut objects = HashMap::new();
        for s in 0..segments {
            let segment = SegmentId(format!("seg-{s}"));
            manifest.segments.push(crate::ManifestEntry {
                segment_id: segment.clone(),
                doc_count: 100,
            });
            let ids = HashSet::from([s % 100, (s * 7 + 3) % 100]);
            let (vector, bytes) = DeletionVector::encode(&ids).unwrap();
            manifest.deletion_vectors.insert(segment.clone(), vector);
            objects.insert(segment, bytes);
        }
        (manifest, objects)
    }

    use std::collections::HashMap;

    fn hydrated(manifest: &Manifest, objects: &HashMap<SegmentId, Vec<u8>>) -> Manifest {
        let mut m = manifest.clone();
        hydrate(&mut m, |segment, _| Ok(objects[segment].clone())).unwrap();
        m
    }

    #[test]
    fn snapshot_round_trips_and_rejects_any_damage() {
        let (manifest, objects) = manifest_with_deletes(20);
        let (snapshot, skipped) =
            DeletionSnapshot::from_manifest(&hydrated(&manifest, &objects)).unwrap();
        assert_eq!((snapshot.len(), skipped), (20, 0));
        let bytes = snapshot.encode();
        assert_eq!(DeletionSnapshot::decode(&bytes).unwrap(), snapshot);
        assert_eq!(snapshot.encode(), bytes, "deterministic");
        // A crash mid-write leaves a prefix; a flipped bit anywhere; an
        // empty object; another format.
        for cut in [0, 1, 8, 16, bytes.len() / 2, bytes.len() - 1] {
            assert!(
                DeletionSnapshot::decode(&bytes[..cut]).is_err(),
                "cut {cut}"
            );
        }
        for at in [0, 9, bytes.len() / 2, bytes.len() - 1] {
            let mut flipped = bytes.clone();
            flipped[at] ^= 0x40;
            assert!(DeletionSnapshot::decode(&flipped).is_err(), "flip {at}");
        }
        assert!(DeletionSnapshot::decode(b"not a snapshot at all, not even close").is_err());
        let empty = DeletionSnapshot::default().encode();
        assert!(DeletionSnapshot::decode(&empty).unwrap().is_empty());
    }

    #[test]
    fn hydrating_from_a_snapshot_equals_reading_every_bitmap() {
        let (manifest, objects) = manifest_with_deletes(20);
        let eager = hydrated(&manifest, &objects);
        let (snapshot, _) = DeletionSnapshot::from_manifest(&eager).unwrap();
        let mut lazy = manifest.clone();
        let stats = hydrate_with_snapshot(&mut lazy, Some(&snapshot), |s, _| {
            panic!("read {s:?} though the snapshot covers it")
        })
        .unwrap();
        assert_eq!(
            stats,
            HydrateStats {
                from_snapshot: 20,
                read: 0
            }
        );
        assert_eq!(lazy.tombstones, eager.tombstones);
    }

    /// A snapshot written before the latest publishes: segments whose
    /// generation moved, and segments it never saw, are read from their
    /// objects. Its outdated bitmaps are never used.
    #[test]
    fn a_stale_snapshot_only_saves_reads_for_unchanged_generations() {
        let (old, old_objects) = manifest_with_deletes(10);
        let (snapshot, _) = DeletionSnapshot::from_manifest(&hydrated(&old, &old_objects)).unwrap();
        // Newer manifest: more deletes in seg-2, two new segments.
        let (mut newer, mut objects) = manifest_with_deletes(12);
        let seg2 = SegmentId("seg-2".into());
        let more = HashSet::from([2, 17, 55, 99]);
        let (vector, bytes) = DeletionVector::encode(&more).unwrap();
        newer.deletion_vectors.insert(seg2.clone(), vector);
        objects.insert(seg2.clone(), bytes);
        let mut reads = Vec::new();
        let mut m = newer.clone();
        let stats = hydrate_with_snapshot(&mut m, Some(&snapshot), |s, _| {
            reads.push(s.0.clone());
            Ok(objects[s].clone())
        })
        .unwrap();
        reads.sort();
        assert_eq!(reads, ["seg-10", "seg-11", "seg-2"]);
        assert_eq!(
            stats,
            HydrateStats {
                from_snapshot: 9,
                read: 3
            }
        );
        assert_eq!(m.tombstones[&seg2], more);
        assert_eq!(m.tombstones, hydrated(&newer, &objects).tombstones);
    }

    /// An entry under the right key whose bytes are not the generation's
    /// (a hand-built or buggy snapshot with a valid outer checksum) is
    /// never trusted: the object is read instead.
    #[test]
    fn a_snapshot_entry_with_wrong_bytes_falls_back_to_the_object() {
        let (manifest, objects) = manifest_with_deletes(3);
        let seg = SegmentId("seg-1".into());
        let generation = manifest.deletion_vectors[&seg].generation.clone();
        let (_, other) = DeletionVector::encode(&HashSet::from([1, 2, 3, 4])).unwrap();
        let mut snapshot = DeletionSnapshot::default();
        snapshot.insert(seg.clone(), generation, other);
        let snapshot = DeletionSnapshot::decode(&snapshot.encode()).unwrap();
        let mut m = manifest.clone();
        let stats =
            hydrate_with_snapshot(&mut m, Some(&snapshot), |s, _| Ok(objects[s].clone())).unwrap();
        assert_eq!(
            stats,
            HydrateStats {
                from_snapshot: 0,
                read: 3
            }
        );
        assert_eq!(m.tombstones, hydrated(&manifest, &objects).tombstones);
        // And an unreadable object still fails the whole hydration.
        let mut m = manifest.clone();
        assert!(hydrate_with_snapshot(&mut m, Some(&snapshot), |_, _| {
            Err(KoshaError::NotFound("gone".into()))
        })
        .is_err());
        assert!(m.tombstones.is_empty(), "left untouched on failure");
    }

    /// Unpublished deletes (tombstones ahead of the generation) and
    /// segments without tombstones are left out of a writer's snapshot.
    #[test]
    fn from_manifest_skips_tombstones_that_moved_on() {
        let (manifest, objects) = manifest_with_deletes(4);
        let mut m = hydrated(&manifest, &objects);
        m.tombstones
            .get_mut(&SegmentId("seg-0".into()))
            .unwrap()
            .insert(77);
        m.tombstones.remove(&SegmentId("seg-1".into()));
        let (snapshot, skipped) = DeletionSnapshot::from_manifest(&m).unwrap();
        assert_eq!(skipped, 2);
        let keys: Vec<_> = snapshot.keys().map(|(s, _)| s.to_string()).collect();
        assert_eq!(keys, ["seg-2", "seg-3"]);
    }
}
