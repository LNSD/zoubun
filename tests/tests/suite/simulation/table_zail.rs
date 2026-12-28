//! `zoubun-table-zail` under lost replies, late writes, rival writers, crashes and a chain that forks.

mod chain;
mod process;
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

/// Steps of one run, before it settles. One step polls one process or reader once.
const STEPS: usize = 1500;

/// Up to two processes feed two tables from one chain, whose newest blocks are replaced now and
/// then. A process crashes in the middle of its calls, and another one resumes from what the chain
/// has settled. A reader opens the tables anew, one at a time.
///
/// The oracle, on every seed:
///
/// - After every entry that appears, Z-1 to Z-6 and Z-8 hold, as judged by the predicates in
///   `zoubun_table_zail::invariants`. When a writer is told that its commit counts, Z-9 holds and
///   the commit in the log is its own.
/// - At every commit, the rows read from the table sum to the reference (Z-7): the batches that were
///   handed over, with each undo as the negation of the commits it names. They also sum to the
///   blocks that lead to the commit's end.
/// - A reader gets a version whole. It fails only if the store failed one of its requests.
/// - When nothing is in flight any more, one more process brings both tables to the end of the
///   chain, and a new `Table` on the same store reads exactly the rows of the chain.
///
/// The default seeds must reach every scenario. One that is not reached would leave its case
/// unchecked, and the test green.
#[test]
fn table_with_faults_and_restarts_holds_each_change_once() {
    //* Given
    let seeds = seeds(DEFAULT_SEEDS);
    let every_scenario = seeds.end - seeds.start >= DEFAULT_SEEDS;
    let mut reached = BTreeMap::from(SCENARIOS.map(|(scenario, _)| (scenario, 0)));

    //* When
    let runs = run_seeds(seeds.clone(), |seed| {
        let world = run(seed);
        let commits: usize = world.tables().iter().map(|table| table.log.len()).sum();
        let sizes = (world.sent().len(), commits, world.reads().len());
        (sizes, scenarios::reached(&world))
    });

    //* Then
    let (mut requests, mut commits, mut reads) = (0, 0, 0);
    for ((run_requests, run_commits, run_reads), scenarios) in runs {
        requests += run_requests;
        commits += run_commits;
        reads += run_reads;
        for (scenario, count) in scenarios {
            *reached.entry(scenario).or_default() += count;
        }
    }
    println!("seeds {seeds:?}: {requests} requests, {commits} commits, {reads} reads");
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
fn table_with_the_same_seed_repeats_every_event() {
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
