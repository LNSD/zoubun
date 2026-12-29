//! `zoubun-table-manager` under lost replies, late writes, rival managers and crashes.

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

const DEFAULT_SEEDS: u64 = 400;

/// Steps of one run, before it settles. One step polls one process once.
const STEPS: usize = 400;

/// Three processes, each with a manager of its own, create, write and read three tables by name. A
/// process crashes in the middle of its calls, and another one takes its place.
///
/// The oracle, on every seed:
///
/// - After every entry of the registry that appears, R-1, R-2 and R-3 hold, as judged by the
///   predicates in `zoubun_table_manager::invariants`, and no entry before it has changed.
/// - Nothing is stored in a group that is not registered, and a table is created only under the name
///   that its group is registered with. So whoever was told a group was told the registered one
///   (R-4).
/// - A reader sees each row once, and every row that was committed under the name before it began.
/// - A call is told that there is no such name, or no table yet, only if there was none when it
///   began. It fails otherwise only if the store failed one of its requests, or to another writer.
/// - When nothing is in flight any more, a new manager lists what the registry holds, creates every
///   name again, and finds every row that was committed under it.
///
/// The default seeds must reach every scenario. One that is not reached would leave its case
/// unchecked, and the test green.
#[test]
fn tables_with_faults_and_restarts_keep_one_group_per_name() {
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
fn tables_with_the_same_seed_repeat_every_event() {
    //* Given
    let seed = seeds(1).start;
    let first = with_seed(seed, run);

    //* When
    let second = with_seed(seed, run);

    //* Then
    assert!(!first.events.is_empty(), "a run should have events");
    assert_eq!(first.events, second.events);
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
