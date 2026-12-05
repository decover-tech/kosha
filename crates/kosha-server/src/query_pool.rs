//! Research knob (#698): cap how many threads one search may use.
//!
//! By default a search's per-segment work (`par_iter` over the manifest in
//! hydration and scoring) runs on rayon's global pool, so one query can
//! keep every core busy for its few milliseconds. That is good for latency
//! at low load. The 10M BM25 bench measured about 242 server CPU-ms per
//! query for about 12 ms of wall time, though, and throughput at saturation
//! is cores divided by CPU per query. `KOSHA_SEARCH_THREADS_PER_QUERY=N`
//! runs each search inside a private N-thread pool (one per handler thread,
//! built once), so the fan-out, work-stealing and idle-spin overhead of the
//! shared pool can be measured against a narrower fan-out. Unset or `0`
//! keeps today's behavior exactly.
//!
//! A search hops onto the pool's threads, which do not carry the handler
//! thread's request id or authenticated principal, so both are carried
//! across explicitly.

use std::cell::RefCell;
use std::sync::OnceLock;

fn threads_per_query() -> usize {
    static N: OnceLock<usize> = OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("KOSHA_SEARCH_THREADS_PER_QUERY")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    })
}

thread_local! {
    static POOL: RefCell<Option<rayon::ThreadPool>> = const { RefCell::new(None) };
}

/// Run one search (`f`) with at most `KOSHA_SEARCH_THREADS_PER_QUERY`
/// threads, or inline on the global pool when the knob is off.
pub(crate) fn run_search<R: Send>(f: impl FnOnce() -> R + Send) -> R {
    run_search_with(threads_per_query(), f)
}

fn run_search_with<R: Send>(n: usize, f: impl FnOnce() -> R + Send) -> R {
    if n == 0 {
        return f();
    }
    let rid = crate::api_error::current_request_id();
    let principal = crate::authz::current_principal();
    let job = move || {
        crate::api_error::begin_request(Some(&rid));
        crate::authz::with_principal(principal, f)
    };
    POOL.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            match rayon::ThreadPoolBuilder::new()
                .num_threads(n)
                .thread_name(|i| format!("kosha-query-{i}"))
                .build()
            {
                Ok(pool) => *slot = Some(pool),
                Err(e) => eprintln!("WARN: KOSHA_SEARCH_THREADS_PER_QUERY pool not built ({e}); using the global pool"),
            }
        }
        match slot.as_ref() {
            Some(pool) => pool.install(job),
            None => job(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn off_runs_inline_on_the_caller_thread() {
        let caller = std::thread::current().id();
        assert_eq!(run_search_with(0, || std::thread::current().id()), caller);
    }

    #[test]
    fn on_caps_the_fan_out_and_keeps_the_request_id() {
        let rid = crate::api_error::begin_request(Some("rid-698"));
        let (threads, seen) = run_search_with(1, || {
            (
                rayon::current_num_threads(),
                crate::api_error::current_request_id(),
            )
        });
        assert_eq!(threads, 1);
        assert_eq!(seen, rid);
        // A second search on the same handler thread reuses its pool.
        assert_eq!(run_search_with(1, rayon::current_num_threads), 1);
    }
}
