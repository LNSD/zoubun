//! `zoubun-file-store` under lost replies, late writes, racing clients and restarts.

mod scenarios;
mod world;

use std::collections::BTreeMap;

use tests::seeds::{
    run_seeds,
    seeds,
    with_seed,
};

use self::{
    scenarios::SCENARIOS,
    world::World,
};

const DEFAULT_SEEDS: u64 = 200;

/// Seeds that found a bug, each with the bug.
const REGRESSIONS: [u64; 1] = [
    // The oracle dated an open file by the start of `open`, so it rejected a read of a file that was
    // created again after a delete that overlapped the `open`.
    5993,
];

/// Steps of one run, before what is in flight lands. One step polls one call once.
const STEPS: usize = 400;

/// Three clients run random operations on two groups, with few names, so that they collide.
///
/// The oracle, on every seed:
///
/// - Every outcome is one that `model::Namespace` gives. The model performs each write at the moment
///   the backend applies it, also when that is after the caller got an error, and a call returns
///   what the model answered then. A read returns what the model held at some moment of the call. A
///   call fails only if the backend failed it.
/// - After every step the backend holds what the model holds, and the guarantees in
///   `zoubun_file_store_testing::invariants` hold.
/// - When nothing is in flight any more, the entries and files that a new `Vfs` reads are the
///   model's, exactly: the namespace is recovered from the object store alone.
///
/// The default seeds must reach every scenario. One that is not reached would leave its guarantee
/// unchecked, and the test green.
#[test]
fn vfs_with_faults_and_restarts_matches_the_model() {
    //* Given
    let seeds = seeds(DEFAULT_SEEDS);
    let every_scenario = seeds.end - seeds.start >= DEFAULT_SEEDS;
    let mut reached = BTreeMap::from(SCENARIOS.map(|(scenario, _)| (scenario, 0)));

    //* When
    let runs = run_seeds(seeds.clone(), |seed| {
        let world = run(seed);
        let sizes = (world.history().calls().len(), world.effects().len());
        (sizes, scenarios::reached(&world))
    });

    //* Then
    let (mut calls, mut effects) = (0, 0);
    for ((run_calls, run_effects), scenarios) in runs {
        calls += run_calls;
        effects += run_effects;
        for (scenario, count) in scenarios {
            *reached.entry(scenario).or_default() += count;
        }
    }
    println!("seeds {seeds:?}: {calls} calls, {effects} writes applied");
    for (scenario, count) in &reached {
        println!("{count:>8}  {scenario}");
    }
    let missed = reached.iter().filter(|(_, count)| **count == 0);
    let missed = missed.map(|(scenario, _)| scenario).collect::<Vec<_>>();
    assert!(
        !every_scenario || missed.is_empty(),
        "the seeds should reach every scenario: {missed:?}"
    );
}

/// The oracle is that of the test above.
#[test]
fn vfs_with_seeds_that_found_a_bug_matches_the_model() {
    //* Given
    let seeds = REGRESSIONS;

    //* When
    let worlds = seeds.map(|seed| with_seed(seed, run));

    //* Then
    // A run that breaks the oracle panics.
    for world in &worlds {
        assert!(!world.effects().is_empty(), "a run should apply writes");
    }
}

/// The oracle is that of the first test.
#[test]
fn vfs_with_the_same_seed_repeats_every_event() {
    //* Given
    let seed = seeds(1).start;
    let first = with_seed(seed, run);

    //* When
    let second = with_seed(seed, run);

    //* Then
    assert!(!first.events().is_empty(), "a run should have events");
    assert_eq!(first.events(), second.events());
    let other = with_seed(seed + 1, run);
    assert_ne!(first.events(), other.events(), "a seed should matter");
}

fn run(seed: u64) -> World {
    let mut world = World::new(seed);
    for _ in 0..STEPS {
        world.step();
    }
    world.settle();
    world
}
