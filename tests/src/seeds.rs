//! Which seeds a simulation runs, and how a failing one is reported.

use std::{
    ops::Range,
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
};

/// The seeds to run: `SIM_SEED` alone, or the first `SIM_SEEDS`, or the first `default`.
///
/// # Panics
///
/// When a variable is set to something that is not a number.
pub fn seeds(default: u64) -> Range<u64> {
    let number = |name: &str| {
        // An unset variable is the usual case, and one that is not Unicode is no number either.
        let text = std::env::var(name).ok()?;
        let number = text.parse::<u64>();
        Some(number.unwrap_or_else(|err| panic!("{name} should be a number: {err}")))
    };
    match number("SIM_SEED") {
        Some(seed) => seed..seed + 1,
        None => 0..number("SIM_SEEDS").unwrap_or(default),
    }
}

/// Runs `simulation` with each seed, and returns the results in the order of the seeds.
///
/// A run is on one thread from start to end, so running several at once changes none of them.
///
/// # Panics
///
/// When a run does, after printing how to repeat it.
pub fn run_seeds<T: Send>(seeds: Range<u64>, simulation: impl Fn(u64) -> T + Sync) -> Vec<T> {
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let next = AtomicU64::new(seeds.start);
    let worker = || {
        let mut results = Vec::new();
        loop {
            let seed = next.fetch_add(1, Ordering::Relaxed);
            if !seeds.contains(&seed) {
                return results;
            }
            results.push((seed, with_seed(seed, &simulation)));
        }
    };
    let mut results = std::thread::scope(|scope| {
        let workers = (0..threads).map(|_| scope.spawn(worker));
        let workers = workers.collect::<Vec<_>>();
        let results = workers.into_iter().flat_map(|worker| {
            worker
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        });
        results.collect::<Vec<_>>()
    });
    results.sort_by_key(|(seed, _)| *seed);
    results.into_iter().map(|(_, result)| result).collect()
}

/// Runs `simulation` with `seed`, and prints how to repeat it if it panics.
pub fn with_seed<T>(seed: u64, simulation: impl FnOnce(u64) -> T) -> T {
    let _report = ReportOnPanic(seed);
    simulation(seed)
}

struct ReportOnPanic(u64);

impl Drop for ReportOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("replay it with SIM_SEED={}", self.0);
        }
    }
}
