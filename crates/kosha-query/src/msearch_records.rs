//! Immutable decoded records shared by sibling vector searches on a pinned view.
//! No in-flight reservations. Concurrent misses may both read a record, and
//! neither the hydration nor the scoring lane ever waits for a sibling.
use crate::TrackedSegment;
use kosha_core::Field;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

const BATCH_BYTES: usize = 4 << 20;
const PROCESS_BYTES: usize = 32 << 20;
const MAX_ENTRIES: usize = 1024;
static RETAINED: AtomicUsize = AtomicUsize::new(0);

type Key = (usize, u32, bool);

struct Record {
    // Prevent reuse of the address even if a segment reader is evicted and
    // reopened. Weak references keep no segment files or decoded data live.
    _reader: Weak<TrackedSegment>,
    fields: Arc<[Field]>,
}

#[derive(Default)]
struct State {
    records: HashMap<Key, Record>,
    bytes: usize,
    hits: usize,
}

impl Drop for State {
    fn drop(&mut self) {
        RETAINED.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// One msearch's immutable, unprojected page records. Keep this cache local
/// to a single pinned namespace view. Bound it separately from query permits
/// so retained records cannot block admission of the batch's remaining jobs.
#[derive(Default)]
pub struct MsearchRecords {
    records: Mutex<State>,
    pub norms: kosha_segment::BatchNorms,
}

impl MsearchRecords {
    /// Hits, retained records and their estimated bytes.
    pub fn stats(&self) -> (usize, usize, usize) {
        let state = self.records.lock().unwrap();
        (state.hits, state.records.len(), state.bytes)
    }

    pub(super) fn get(
        &self,
        reader: &Arc<TrackedSegment>,
        seq: u32,
        vectors: bool,
    ) -> Option<Arc<[Field]>> {
        let key = (Arc::as_ptr(reader) as usize, seq, vectors);
        let mut state = self.records.lock().unwrap();
        let fields = Arc::clone(&state.records.get(&key)?.fields);
        state.hits += 1;
        Some(fields)
    }

    pub(super) fn insert(
        &self,
        reader: &Arc<TrackedSegment>,
        seq: u32,
        vectors: bool,
        fields: &[Field],
    ) {
        let key = (Arc::as_ptr(reader) as usize, seq, vectors);
        // The copy retains string lengths, not spare capacity. Allow for
        // the map, Arc headers and a weakly retained reader allocation.
        let bytes = std::mem::size_of::<TrackedSegment>()
            + 256
            + std::mem::size_of_val(fields)
            + fields
                .iter()
                .map(|f| f.name.len() + f.value.len())
                .sum::<usize>();
        if bytes > BATCH_BYTES {
            return;
        }
        let mut state = self.records.lock().unwrap();
        if state.records.len() >= MAX_ENTRIES
            || state.records.contains_key(&key)
            || state.bytes + bytes > BATCH_BYTES
            || RETAINED
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    (current + bytes <= PROCESS_BYTES).then_some(current + bytes)
                })
                .is_err()
        {
            return;
        }
        state.bytes += bytes;
        state.records.insert(
            key,
            Record {
                _reader: Arc::downgrade(reader),
                fields: Arc::from(fields),
            },
        );
    }
}
