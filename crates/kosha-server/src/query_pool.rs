//! Bounded shared search pools (#698).
//!
//! `KOSHA_SEARCH_THREADS_PER_QUERY=N` limits a search to one N-worker
//! lane (default: two workers). All HTTP handlers share the lanes; their
//! combined worker count never exceeds available parallelism. This avoids the old handler-local
//! pools multiplying threads with connection count. Zero preserves the
//! global Rayon pool for controlled baseline comparisons.
//!
//! Lanes share capacity between requests, not tenant admission policy:
//! HTTP admission happens before entering a lane. Nested searches stay on the
//! current lane. Request context is restored even on panic or nested work.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

struct Lane {
    pool: rayon::ThreadPool,
    active: AtomicUsize,
}

struct SearchPools {
    lanes: Vec<Lane>,
    next: AtomicUsize,
}

impl SearchPools {
    fn new(requested: usize, budget: usize) -> Result<Self, rayon::ThreadPoolBuildError> {
        let budget = budget.max(1);
        let width = requested.max(1).min(budget);
        let lanes = (0..(budget / width).max(1))
            .map(|lane| {
                Ok(Lane {
                    pool: rayon::ThreadPoolBuilder::new()
                        .num_threads(width)
                        .thread_name(move |worker| format!("kosha-query-{lane}-{worker}"))
                        .build()?,
                    active: AtomicUsize::new(0),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            lanes,
            next: AtomicUsize::new(0),
        })
    }

    fn run<R: Send>(&self, f: impl FnOnce() -> R + Send) -> R {
        // Reentrant calls must not bounce between lanes while their caller
        // waits. Pool membership also covers nested Rayon worker tasks.
        if self
            .lanes
            .iter()
            .any(|lane| lane.pool.current_thread_index().is_some())
        {
            return f();
        }
        let start = self.next.fetch_add(1, Ordering::Relaxed) % self.lanes.len();
        let lane = (0..self.lanes.len())
            .map(|offset| &self.lanes[(start + offset) % self.lanes.len()])
            .min_by_key(|lane| lane.active.load(Ordering::Relaxed))
            .unwrap();
        // A load-balancing hint, not a semaphore: no blocking lock is held
        // during install and a panic always releases the accounting.
        lane.active.fetch_add(1, Ordering::Relaxed);
        struct Active<'a>(&'a AtomicUsize);
        impl Drop for Active<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        let _active = Active(&lane.active);
        let rid = crate::api_error::current_request_id();
        let principal = crate::authz::current_principal();
        lane.pool.install(move || {
            struct RequestId(String);
            impl Drop for RequestId {
                fn drop(&mut self) {
                    crate::api_error::begin_request(Some(&self.0));
                }
            }
            let _previous = RequestId(crate::api_error::current_request_id());
            crate::api_error::begin_request(Some(&rid));
            crate::authz::with_principal(principal, f)
        })
    }
}

pub(crate) fn run_search<R: Send>(f: impl FnOnce() -> R + Send) -> R {
    static POOLS: OnceLock<Option<SearchPools>> = OnceLock::new();
    let pools = POOLS.get_or_init(|| {
        let requested = std::env::var("KOSHA_SEARCH_THREADS_PER_QUERY")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(2);
        if requested == 0 {
            return None;
        }
        let budget = std::thread::available_parallelism().map_or(1, usize::from);
        match SearchPools::new(requested, budget) {
            Ok(pools) => Some(pools),
            Err(error) => {
                eprintln!(
                    "WARN: bounded search pools unavailable: {error}; using global Rayon pool"
                );
                None
            }
        }
    });
    match pools {
        Some(pools) => pools.run(f),
        None => f(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rayon::prelude::*;

    #[test]
    fn bounds_workers_across_concurrent_callers() {
        let pools = SearchPools::new(2, 5).unwrap();
        assert_eq!(pools.lanes.len(), 2);
        let workers = std::sync::Mutex::new(std::collections::HashSet::new());
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| {
                    pools.run(|| {
                        (0..128).into_par_iter().for_each(|_| {
                            workers.lock().unwrap().insert(std::thread::current().id());
                        });
                    })
                });
            }
        });
        assert!(workers.lock().unwrap().len() <= 4);
        assert!(pools
            .lanes
            .iter()
            .all(|lane| lane.active.load(Ordering::Relaxed) == 0));
    }

    #[test]
    fn shared_lane_keeps_concurrent_tenant_contexts_separate() {
        let pools = SearchPools::new(1, 1).unwrap();
        std::thread::scope(|scope| {
            for tenant in ["alpha", "beta", "gamma", "delta"] {
                let pools = &pools;
                scope.spawn(move || {
                    let principal = crate::auth::Principal {
                        tenant: tenant.into(),
                        scopes: kosha_control::Scopes::of(&[kosha_control::Scope::Read]),
                        namespaces: None,
                        expires_at: None,
                        key_id: None,
                        mandatory_filter: None,
                        mandatory_filter_json: None,
                        excluded_fields: None,
                    };
                    crate::api_error::begin_request(Some(tenant));
                    crate::authz::with_principal(Some(principal), || {
                        for _ in 0..32 {
                            pools.run(|| {
                                assert_eq!(
                                    crate::authz::current_principal().unwrap().tenant,
                                    tenant
                                );
                                assert_eq!(crate::api_error::current_request_id(), tenant);
                            });
                        }
                    });
                    assert!(crate::authz::current_principal().is_none());
                });
            }
        });
        pools.run(|| assert!(crate::authz::current_principal().is_none()));
    }

    #[test]
    fn caps_width_and_handles_single_cpu() {
        let pools = SearchPools::new(100, 1).unwrap();
        assert_eq!(pools.lanes.len(), 1);
        assert_eq!(pools.run(rayon::current_num_threads), 1);
    }

    #[test]
    fn nested_search_keeps_context_and_panic_releases_lane() {
        let pools = SearchPools::new(1, 2).unwrap();
        let rid = crate::api_error::begin_request(Some("bounded-search-test"));
        pools.run(|| {
            let worker = std::thread::current().id();
            pools.run(|| {
                assert_eq!(std::thread::current().id(), worker);
                assert_eq!(crate::api_error::current_request_id(), rid);
            });
        });
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            pools.run(|| panic!("request failed"));
        }));
        assert!(panic.is_err());
        assert!(pools
            .lanes
            .iter()
            .all(|lane| lane.active.load(Ordering::Relaxed) == 0));
        pools.run(|| assert_eq!(crate::api_error::current_request_id(), rid));
    }
}
