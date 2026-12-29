//! `zoubun-extractor-evm-rpc` between a node that fails and forks and a store that loses replies.

mod process;
mod world;

use std::collections::BTreeMap;

use tests::seeds::{
    run_seeds,
    seeds,
    with_seed,
};

use self::world::{
    SCENARIOS,
    World,
};

const DEFAULT_SEEDS: u64 = 100;

/// Steps of one run, before it settles. Most of them poll one extractor once.
const STEPS: usize = 1000;

/// Up to two extractors keep the same three tables of one chain, whose newest blocks are replaced
/// now and then. An extractor crashes in the middle of its calls or stops with an error, and
/// another one goes on from the tables.
///
/// The oracle, on every seed:
///
/// - At every commit, the rows of the table sum to the blocks that its boundary calls read: those that
///   lead to the end of the tail, whether or not that block is still on the chain, without the ranges
///   of history that are not finished. So no block is skipped, delivered twice, or left after it was
///   replaced.
/// - What a commit settles is on the chain, and the node had said that it is final.
/// - An extractor stops only for a reason that the run gave it: a node that keeps contradicting itself,
///   a failure of the store, or a fork that its ring does not reach. A node that is out of reach
///   stops it only at its start. It never says that the chain lost a
///   settled block, and never that the node makes no sense.
/// - When nothing is in flight any more, one more extractor brings each table to exactly the rows of
///   the chain, and a new manager finds them by name.
///
/// The default seeds must reach every scenario. One that is not reached would leave its case
/// unchecked, and the test green.
#[test]
fn run_with_faults_forks_and_restarts_keeps_the_rows_of_the_chain() {
    //* Given
    let seeds = seeds(DEFAULT_SEEDS);
    let every_scenario = seeds.end - seeds.start >= DEFAULT_SEEDS;

    //* When
    let runs = run_seeds(seeds.clone(), |seed| run(seed).reached);

    //* Then
    let mut reached = BTreeMap::from(SCENARIOS.map(|scenario| (scenario, 0)));
    for (scenario, count) in runs.into_iter().flatten() {
        *reached.entry(scenario).or_default() += count;
    }
    println!("seeds {seeds:?}");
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
fn run_with_the_same_seed_repeats_every_event() {
    //* Given
    let seed = seeds(1).start;
    let first = with_seed(seed, run);

    //* When
    let second = with_seed(seed, run);

    //* Then
    assert!(!first.events.is_empty(), "a run should have events");
    assert_eq!(
        first.events, second.events,
        "a seed should decide everything"
    );
    let other = with_seed(seed + 1, run);
    assert_ne!(first.events, other.events, "a seed should matter");
}

fn run(seed: u64) -> World {
    let mut world = World::new(seed);
    for _ in 0..STEPS {
        world.step();
    }
    world.settle();
    world
}
