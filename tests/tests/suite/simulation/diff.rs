//! `zoubun-diff` under readers that pause, give up and leave, a writer that waits, and a chain that
//! moves while it is read.

mod audience;
mod chain;
mod follower;
mod ring;
mod task;
mod tree;

use std::collections::BTreeMap;

use tests::seeds::{
    run_seeds,
    seeds,
    with_seed,
};

const DEFAULT_SEEDS: u64 = 1000;

/// Seeds of the chain that found a bug, each with the bug.
const CHAIN_REGRESSIONS: [u64; 1] = [
    // The chain moved during a descent. The tick then took the old branch for final, by the depth
    // below a head that the ring had not reached, and the next one could not replace it.
    1610,
];

/// How often a run was in each situation that the default seeds must reach.
type Reached = BTreeMap<&'static str, usize>;

/// What one run leaves behind.
struct Run {
    events: Vec<String>,
    reached: Reached,
}

/// One writer appends, replaces and settles random entries of a tree. It drops some of its calls
/// before they end, and up to three readers pause, drop their waits and leave.
///
/// The oracle, on every seed:
///
/// - Each reader is given exactly what `follower::Follower` allows: whole steps, a retraction only
///   of what is there and with the rows that were given, and at each boundary the sum of all rows
///   that a tree without bounds has on the branch of the closed entry.
/// - A replacement is refused exactly when its parent is before the settled entry, or when its first
///   orphan is as many entries old as the ring is long.
/// - Nobody is polled without having been woken. When nobody is awake, no call of the writer waits
///   while the readers read.
/// - At the end, every reader that stayed was given the entries that the writer stored, in the
///   order it stored them, and then the end of the stream.
#[test]
fn ring_with_pausing_readers_gives_what_was_stored() {
    every_seed(ring::run, &ring::SCENARIOS);
}

/// The oracle is that of the test above.
#[test]
fn ring_with_the_same_seed_repeats_every_event() {
    same_seed(ring::run);
}

/// A tail follows a scripted node. The chain grows, skips positions, has blocks without rows,
/// replaces its end, returns to a branch it left and moves between two requests of a tick. The node
/// can answer from an older view, or not at all.
///
/// The oracle, on every seed:
///
/// - Each reader is given exactly what `follower::Follower` allows, as in the test of the ring.
/// - The tail ends only for a reason that the script has. A replacement is beyond the ring when it
///   starts below a block that is final as seen from a branch the tail wrote, or when its first
///   orphan is as many entries old as the ring is long. In a tick during which the chain moved or
///   an answer was old, it can also look so.
/// - Nobody is polled without having been woken, and the tail is never stuck.
/// - When the chain stands still, a tail that did not end brings every reader to its head.
#[test]
fn chain_that_moves_under_the_tail_is_followed() {
    every_seed(chain::run, &chain::SCENARIOS);
}

/// The oracle is that of the test above.
#[test]
fn chain_with_seeds_that_found_a_bug_is_followed() {
    //* Given
    let seeds = CHAIN_REGRESSIONS;

    //* When
    let runs = seeds.map(|seed| with_seed(seed, chain::run));

    //* Then
    // A run that breaks the oracle panics.
    for run in &runs {
        assert!(!run.events.is_empty(), "a run should have events");
    }
}

/// The oracle is that of the first test of the chain.
#[test]
fn chain_with_the_same_seed_repeats_every_event() {
    same_seed(chain::run);
}

fn every_seed(simulation: fn(u64) -> Run, scenarios: &[&'static str]) {
    //* Given
    let seeds = seeds(DEFAULT_SEEDS);
    let every_scenario = seeds.end - seeds.start >= DEFAULT_SEEDS;

    //* When
    let runs = run_seeds(seeds.clone(), simulation);

    //* Then
    let scenarios = audience::SCENARIOS.iter().chain(scenarios);
    let mut reached = scenarios.map(|name| (*name, 0)).collect::<Reached>();
    let mut events = 0;
    for run in runs {
        events += run.events.len();
        for (scenario, count) in run.reached {
            let total = reached.get_mut(scenario);
            *total.expect("a run should count only named scenarios") += count;
        }
    }
    println!("seeds {seeds:?}: {events} events");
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

fn same_seed(simulation: fn(u64) -> Run) {
    //* Given
    let seed = seeds(1).start;
    let first = with_seed(seed, simulation);

    //* When
    let second = with_seed(seed, simulation);

    //* Then
    assert!(!first.events.is_empty(), "a run should have events");
    assert_eq!(first.events, second.events);
    let other = with_seed(seed + 1, simulation);
    assert_ne!(first.events, other.events, "a seed should matter");
}
