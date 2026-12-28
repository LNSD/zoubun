//! Which of the situations that matter a run was in, found in its history afterwards.

use std::collections::BTreeSet;

use zoubun_file_store_testing::{
    calls::{
        Object,
        Op,
        Outcome,
    },
    faults::{
        Effect,
        Fate,
    },
    history::{
        Call,
        Time,
    },
};

use super::world::{
    Applied,
    CLIENTS,
    World,
};

/// Counts how often a run was in one situation.
type Count = fn(&World) -> usize;

/// Every situation that the default seeds must reach.
pub const SCENARIOS: [(&str, Count); 17] = [
    (
        "S-01 a write is applied and its reply is lost",
        lost_replies,
    ),
    ("S-02 a write fails before it is applied", failures_before),
    (
        "S-03 a failed publish lands after another client read the number as absent",
        publishes_after_absent,
    ),
    (
        "S-04 every client publishes one number at once",
        publish_races,
    ),
    ("S-05 a delete races an open", |world| {
        deletes_racing(
            world,
            |op, file| matches!(op, Op::Open(g, f) if Object::File(*g, *f) == file),
        )
    }),
    ("S-05 a delete races a read", |world| {
        deletes_racing(
            world,
            |op, file| matches!(op, Op::Read(g, f, _) if Object::File(*g, *f) == file),
        )
    }),
    ("S-05 a delete races a read_range", |world| {
        deletes_racing(
            world,
            |op, file| matches!(op, Op::ReadRange(g, f, ..) if Object::File(*g, *f) == file),
        )
    }),
    ("S-05 a delete races a listing", |world| {
        deletes_racing(
            world,
            |op, file| matches!(op, Op::List(group) if *group == file.group()),
        )
    }),
    (
        "S-06 a retired number is published again while a client holds the old content",
        publishes_again,
    ),
    (
        "S-07 a crash between a create and the publish that names the file",
        unnamed_files,
    ),
    ("S-08 a restart with writes in flight", restarts_in_flight),
    (
        "S-08 a write lands after a restart that it was in flight at",
        landings_after_restart,
    ),
    ("S-09 a listing fails part way", broken_listings),
    ("S-10 a foreign object ends a listing of entries", |world| {
        foreign_endings(world, |op| matches!(op, Op::Seqs(_) | Op::SeqsAfter(..)))
    }),
    ("S-10 a foreign object ends a listing of files", |world| {
        foreign_endings(world, |op| matches!(op, Op::List(_)))
    }),
    ("S-11 two groups are operated at once", overlaps_of_groups),
    (
        "a write lands after its object was removed",
        landings_after_removal,
    ),
];

/// How often `world` was in each situation.
pub fn reached(world: &World) -> [(&'static str, usize); 17] {
    SCENARIOS.map(|(scenario, count)| (scenario, count(world)))
}

fn lost_replies(world: &World) -> usize {
    let lost = writes(world).filter(|(id, call)| {
        failed(call) && stored(world, *id).is_some_and(|landed| landed.at <= end(world, call))
    });
    lost.count()
}

fn failures_before(world: &World) -> usize {
    let failures = writes(world)
        .filter(|(id, call)| call.fates == [Fate::FailBefore] && effect_of(world, *id).is_none());
    failures.count()
}

fn publishes_after_absent(world: &World) -> usize {
    let late = writes(world).filter(|(id, call)| {
        let Op::Write(Object::Entry(group, seq), _) = call.op else {
            return false;
        };
        failed(call)
            && stored(world, *id).is_some_and(|landed| {
                calls(world).iter().any(|read| {
                    read.op == Op::Entry(group, seq)
                        && read.client != call.client
                        && read.outcome() == Some(&Outcome::NotFound)
                        && read.began > end(world, call)
                        && end(world, read) < landed.at
                })
            })
    });
    late.count()
}

fn publish_races(world: &World) -> usize {
    let races = writes(world).filter(|(_, winner)| {
        let Some((entry @ Object::Entry(..), _)) = winner.writes() else {
            return false;
        };
        let rivals = calls(world).iter().filter(|call| {
            call.writes().is_some_and(|(object, _)| object == entry) && overlap(world, call, winner)
        });
        let clients = rivals.map(|call| call.client).collect::<BTreeSet<_>>();
        winner.done().is_some() && clients.len() == CLIENTS
    });
    races.count()
}

/// The calls that `races` a file and that run while the file is removed.
fn deletes_racing(world: &World, races: fn(&Op, Object) -> bool) -> usize {
    let removals = world.effects().iter();
    let removals = removals.filter(|effect| effect.effect == Effect::Removed);
    let counts = removals.map(|removal| {
        let Some(file @ Object::File(..)) = calls(world)[removal.call].removes() else {
            return 0;
        };
        let during = |call: &&Call| call.began < removal.at && removal.at < end(world, call);
        let others = calls(world).iter().filter(during);
        others.filter(|call| races(&call.op, file)).count()
    });
    counts.sum()
}

fn publishes_again(world: &World) -> usize {
    let again = writes(world).filter(|(id, call)| {
        let (Op::Write(Object::Entry(group, seq), _), Some(again)) = (&call.op, stored(world, *id))
        else {
            return false;
        };
        calls(world).iter().any(|read| {
            let old = read.op == Op::Entry(*group, *seq)
                && matches!(read.outcome(), Some(Outcome::Content(_)))
                && end(world, read) < again.at;
            let since = end(world, read)..again.at;
            let mut restarts = world.restarts().iter();
            old && !restarts.any(|restart| since.contains(&restart.at))
        })
    });
    again.count()
}

fn unnamed_files(world: &World) -> usize {
    world.restarts().iter().map(|restart| restart.unnamed).sum()
}

fn restarts_in_flight(world: &World) -> usize {
    let restarts = world.restarts().iter();
    restarts.filter(|restart| restart.in_flight > 0).count()
}

fn landings_after_restart(world: &World) -> usize {
    let landings = calls(world).iter().enumerate().filter(|(id, call)| {
        effect_of(world, *id).is_some_and(|effect| {
            let mut restarts = world.restarts().iter();
            restarts.any(|restart| call.began < restart.at && restart.at < effect.at)
        })
    });
    landings.count()
}

fn broken_listings(world: &World) -> usize {
    let broken = calls(world)
        .iter()
        .filter(|call| matches!(call.outcome(), Some(Outcome::Broken(1..))));
    broken.count()
}

fn foreign_endings(world: &World, listing: fn(&Op) -> bool) -> usize {
    let listings = calls(world).iter().filter(|call| listing(&call.op));
    let ended = listings.filter(|call| matches!(call.outcome(), Some(Outcome::Foreign(_))));
    ended.count()
}

fn overlaps_of_groups(world: &World) -> usize {
    let overlaps = calls(world).iter().enumerate().filter(|(id, call)| {
        let Some(group) = call.op.group() else {
            return false;
        };
        let mut later = calls(world)[id + 1..].iter();
        later.any(|other| {
            other.client != call.client
                && other.op.group().is_some_and(|it| it != group)
                && overlap(world, call, other)
        })
    });
    overlaps.count()
}

fn landings_after_removal(world: &World) -> usize {
    let landings = writes(world).filter(|(id, call)| {
        let (object, _) = call.writes().expect("the call should be a write");
        stored(world, *id).is_some_and(|landed| {
            world.effects().iter().any(|effect| {
                effect.effect == Effect::Removed
                    && calls(world)[effect.call].removes() == Some(object)
                    && end(world, call) < effect.at
                    && effect.at < landed.at
            })
        })
    });
    landings.count()
}

fn calls(world: &World) -> &[Call] {
    world.history().calls()
}

/// Every write, with the number of its call.
fn writes(world: &World) -> impl Iterator<Item = (usize, &Call)> {
    let numbered = calls(world).iter().enumerate();
    numbered.filter(|(_, call)| call.writes().is_some())
}

/// What `call` did to the backend, if it was applied.
fn effect_of(world: &World, call: usize) -> Option<&Applied> {
    world.effects().iter().find(|effect| effect.call == call)
}

/// The moment `call` stored its object, if it did.
fn stored(world: &World, call: usize) -> Option<&Applied> {
    effect_of(world, call).filter(|effect| effect.effect == Effect::Stored)
}

fn failed(call: &Call) -> bool {
    call.outcome() == Some(&Outcome::Indeterminate)
}

/// When the call returned, or when a restart dropped it.
fn end(world: &World, call: &Call) -> Time {
    if let Some((time, _)) = &call.returned {
        return *time;
    }
    let mut restarts = world.restarts().iter().map(|restart| restart.at);
    let dropped = restarts.find(|at| *at > call.began);
    dropped.expect("a call should return or be dropped by a restart")
}

fn overlap(world: &World, one: &Call, other: &Call) -> bool {
    one.began <= end(world, other) && other.began <= end(world, one)
}
