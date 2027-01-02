//! Deterministic simulation testing (DST).
//!
//! Each simulation drives the *real* protocol state machines (decoder session,
//! segmented journal, GC, readers, pool worker) against seeded fakes of every
//! outer port (PostgreSQL slot/WAL, filesystem, catalog, sink, engine, clock)
//! and checks byte-exact oracles after every step. Any failure prints the seed,
//! which replays the identical schedule:
//!
//! ```text
//! DST_SEED=<seed> cargo test -p dogpaddle-core dst -- --nocapture
//! DST_SEEDS=100000 cargo test -p dogpaddle-core --release dst
//! ```

mod journal;
mod pool;
mod sim_fs;

pub(crate) use sim_fs::{Faults, SimCrash, SimFs};

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Once;

/// SplitMix64: tiny, fast, fully deterministic.
#[derive(Debug, Clone)]
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) const fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` (`n > 0`).
    pub(crate) fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n.max(1)
    }

    /// True with probability `per_10k / 10_000`.
    pub(crate) fn chance(&mut self, per_10k: u32) -> bool {
        per_10k > 0 && self.below(10_000) < u64::from(per_10k)
    }
}

/// Outcome of one actor step executed under crash supervision.
pub(crate) enum Supervised<T> {
    Ran(T),
    Crashed,
}

fn install_quiet_crash_hook() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let default = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if info.payload().downcast_ref::<SimCrash>().is_none() {
                default(info);
            }
        }));
    });
}

/// Run `f`; a simulated crash becomes [`Supervised::Crashed`], any other panic propagates.
pub(crate) fn supervise<T>(f: impl FnOnce() -> T) -> Supervised<T> {
    install_quiet_crash_hook();
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(v) => Supervised::Ran(v),
        Err(payload) if payload.downcast_ref::<SimCrash>().is_some() => Supervised::Crashed,
        Err(payload) => resume_unwind(payload),
    }
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

fn run_seed_worker(
    start: u64,
    total: u64,
    next_idx: &std::sync::atomic::AtomicU64,
    stop: &std::sync::atomic::AtomicBool,
    failures: &std::sync::Mutex<Vec<(u64, String)>>,
    sim: &(impl Fn(u64) -> Result<(), String> + Sync),
) {
    use std::sync::atomic::Ordering;

    while !stop.load(Ordering::Relaxed) {
        let idx = next_idx.fetch_add(1, Ordering::Relaxed);
        if idx >= total {
            break;
        }
        let seed = start + idx;
        let outcome = catch_unwind(AssertUnwindSafe(|| sim(seed)))
            .unwrap_or_else(|p| Err(format!("panic: {}", panic_text(p.as_ref()))));
        let Err(err) = outcome else {
            continue;
        };
        let mut guard = failures.lock().unwrap_or_else(|e| e.into_inner());
        guard.push((seed, err));
        if guard.len() >= 5 {
            stop.store(true, Ordering::Relaxed);
        }
    }
}

/// Run a simulation over `DST_SEED` (single replay) or `DST_SEEDS` (count, default
/// `default_count`), sharded deterministically across CPU cores.
pub(crate) fn run_seeds(
    name: &str,
    default_count: u64,
    sim: impl Fn(u64) -> Result<(), String> + Sync,
) {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU64};

    let (start, total) = match env_u64("DST_SEED") {
        Some(seed) => (seed, 1u64),
        None => (0u64, env_u64("DST_SEEDS").unwrap_or(default_count)),
    };
    let workers = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(total.max(1) as usize);
    let next_idx = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let failures: Mutex<Vec<(u64, String)>> = Mutex::new(Vec::new());

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| run_seed_worker(start, total, &next_idx, &stop, &failures, &sim));
        }
    });

    let mut failed = failures.into_inner().unwrap_or_else(|e| e.into_inner());
    failed.sort_by_key(|(s, _)| *s);
    failed.truncate(5);
    assert!(
        failed.is_empty(),
        "DST '{name}' violated invariants (replay with DST_SEED=<seed>):\n{}",
        failed
            .into_iter()
            .map(|(seed, err)| format!("seed {seed}: {err}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

fn panic_text(p: &(dyn std::any::Any + Send)) -> String {
    p.downcast_ref::<String>()
        .cloned()
        .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_string()))
        .unwrap_or_else(|| "<non-string panic>".to_string())
}
