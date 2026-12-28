//! Which of the situations that matter a run was in, found in its history afterwards.

use zoubun_file_store::meta::Seq;
use zoubun_file_store_testing::{
    calls::Object,
    faults::{
        Effect,
        Fate,
        Operation,
    },
};

use super::{
    process::{
        Event,
        Meaning,
    },
    world::{
        Actor,
        Sent,
        World,
    },
};

/// Counts how often a run was in one situation.
type Count = fn(&World) -> usize;

/// Every situation that the default seeds must reach.
pub const SCENARIOS: [(&str, Count); 16] = [
    ("S-01 a publish is applied and its reply is lost", |world| {
        let lost = publishes(world).filter(|sent| sent.request.fate == Fate::LostReply);
        lost.filter(|sent| stored_at(sent).is_some()).count()
    }),
    ("S-02 a publish fails before it is applied", |world| {
        let failed = publishes(world).filter(|sent| sent.request.fate == Fate::FailBefore);
        failed.count()
    }),
    (
        "S-03 a failed publish lands after its writer read the number as absent",
        lands_after_absent,
    ),
    ("S-04 two appenders publish one number", races),
    (
        "S-05 a crash between a file and the commit that would name it",
        |world| crashes_with_files(world, |meaning| matches!(meaning, Meaning::Adds(_))),
    ),
    (
        "S-06 a crash between the files of an undo and its commit",
        |world| crashes_with_files(world, |meaning| matches!(meaning, Meaning::Undoes(..))),
    ),
    (
        "S-07 the same positions are appended again after an undo",
        appends_after_undo,
    ),
    (
        "S-08 a resume after the chain forked while no process ran",
        |world| {
            let resumes = world.resumes.iter();
            resumes.filter(|resume| resume.after_unseen_fork).count()
        },
    ),
    ("S-09 a restart with everything settled", |world| {
        let resumes = world.resumes.iter();
        let settled = resumes.filter(|resume| resume.head == resume.target);
        settled
            .filter(|resume| resume.head > Seq::new(1) && resume.process > 0)
            .count()
    }),
    (
        "S-10 a crash between the commits of two tables fed the same batch",
        |world| {
            let crashes = world.crashes().iter();
            crashes.filter(|crash| crash.between_tables).count()
        },
    ),
    ("S-11 a reader opens while a commit is published", |world| {
        let reads = world.reads().iter().filter(|read| {
            let mut commits = world.tables()[read.table].log.iter();
            commits.any(|logged| read.began < logged.at && logged.at < read.ended)
        });
        reads.count()
    }),
    ("an undo commit undoes an undo", |world| {
        let undoes = world.tables().iter().flat_map(|table| {
            table.log.iter().filter(|logged| match logged.meaning {
                Meaning::Undoes(from, to) => {
                    let mut undone = table.commits(from..=to).iter();
                    undone.any(|logged| matches!(logged.meaning, Meaning::Undoes(..)))
                }
                Meaning::Adds(_) => false,
            })
        });
        undoes.count()
    }),
    ("a publish lands after its process crashed", |world| {
        let late = publishes(world).filter(|sent| {
            let Actor::Process(process) = sent.by else {
                return false;
            };
            let own = |other: &&Sent| other.by == Actor::Process(process);
            let last = world.sent().iter().rev().find(own);
            let (Some(landed), Some(last)) = (stored_at(sent), last) else {
                return false;
            };
            sent.request.fate == Fate::Late
                && last.at < landed
                && world.resumes.iter().any(|resume| resume.process > process)
        });
        late.count()
    }),
    ("a file is stored in parts", |world| {
        completions(world, |fate| fate == Fate::Answer)
    }),
    ("a file in parts is stored and its reply is lost", |world| {
        completions(world, |fate| fate == Fate::LostReply)
    }),
    (
        "a file in parts appears after its writer gave it up",
        |world| completions(world, |fate| fate == Fate::Late),
    ),
];

/// How often `world` was in each situation.
pub fn reached(world: &World) -> [(&'static str, usize); 16] {
    SCENARIOS.map(|(scenario, count)| (scenario, count(world)))
}

/// The requests to store a commit.
fn publishes(world: &World) -> impl Iterator<Item = &Sent> {
    world.sent().iter().filter(|sent| {
        sent.request.operation == Operation::Put
            && matches!(sent.object, Some(Object::Entry(_, seq)) if seq > Seq::new(1))
    })
}

fn stored_at(sent: &Sent) -> Option<usize> {
    match sent.applied {
        Some((at, Effect::Stored)) => Some(at),
        _ => None,
    }
}

fn lands_after_absent(world: &World) -> usize {
    let late = publishes(world).filter(|sent| {
        let Some(landed) = stored_at(sent) else {
            return false;
        };
        // Nobody else stored the entry, so an answer before it landed was that there is none.
        let mut reads = world.sent().iter();
        sent.request.fate == Fate::Late
            && reads.any(|read| {
                read.request.operation == Operation::Get
                    && read.request.fate == Fate::Answer
                    && read.object == sent.object
                    && read.by == sent.by
                    && (sent.at..landed).contains(&read.at)
            })
    });
    late.count()
}

fn races(world: &World) -> usize {
    let winners = publishes(world).filter(|sent| stored_at(sent).is_some());
    let raced = winners.filter(|winner| {
        publishes(world).any(|loser| {
            loser.object == winner.object
                && loser.by != winner.by
                && matches!(loser.applied, Some((_, Effect::Refused)))
        })
    });
    raced.count()
}

fn crashes_with_files(world: &World, wanted: fn(&Meaning) -> bool) -> usize {
    let crashes = world.crashes().iter();
    let unnamed = crashes.flat_map(|crash| &crash.between_files_and_commit);
    unnamed.filter(|meaning| wanted(meaning)).count()
}

fn appends_after_undo(world: &World) -> usize {
    let journal = world.journal();
    let appends = journal.events.iter().filter(|noted| {
        let Event::Counts { end, .. } = &noted.event else {
            return false;
        };
        // The writer began with an undo, and the undone commits had reached this position.
        let log = &world.tables()[noted.table].log;
        let undo = log.iter().find(|logged| {
            logged.commit.writer == noted.writer && matches!(logged.meaning, Meaning::Undoes(..))
        });
        undo.is_some_and(|undo| {
            undo.commit.end.position < end.position && end.position <= undo.commit.start.position
        })
    });
    appends.count()
}

fn completions(world: &World, wanted: fn(Fate) -> bool) -> usize {
    let completions = world.sent().iter().filter(|sent| {
        sent.request.operation == Operation::CompleteUpload && stored_at(sent).is_some()
    });
    completions.filter(|sent| wanted(sent.request.fate)).count()
}
