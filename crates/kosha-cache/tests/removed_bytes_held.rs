//! Removed files still held open on disk (kosha-segment's mapped
//! `doc_store.offsets`, G1) count against the cache's byte budget until
//! released. Its own test binary: the held total is process-wide.

use std::fs;

use kosha_cache::Cache;

#[test]
fn held_bytes_of_removed_files_count_against_the_budget_until_released() {
    let dir = std::env::temp_dir().join(format!("kosha-cache-held-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    for i in 0..10 {
        let seg = dir.join(format!("ns/seg-{i}"));
        fs::create_dir_all(&seg).unwrap();
        fs::write(seg.join("doc_store.bin"), [0u8; 100]).unwrap();
    }
    let cache = Cache::with_max_bytes(dir.clone(), Some(1000));
    assert_eq!(cache.total_size(), 1000);
    assert_eq!(cache.over_budget_bytes(), 0);

    // 300 bytes of evicted-but-mapped files: 300 over until released.
    kosha_core::hold_removed_local_bytes(300);
    assert_eq!(cache.over_budget_bytes(), 300);
    let mut passes = 0;
    while cache.over_budget_bytes() > 0 && passes < 20 {
        cache.evict_over_budget(2);
        passes += 1;
    }
    assert_eq!(cache.total_size(), 700, "tracked + held fits the bound");

    // Released (the readers dropped): room again, nothing more evicted.
    kosha_core::release_removed_local_bytes(300);
    assert_eq!(kosha_core::removed_local_bytes_held(), 0);
    assert_eq!(cache.over_budget_bytes(), 0);
    cache.evict_over_budget(10);
    assert_eq!(cache.total_size(), 700);
    let _ = fs::remove_dir_all(&dir);
}
