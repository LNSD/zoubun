//! Two threads on one ring, where a change can fall between a failed try and the wait.

use std::{
    num::NonZeroUsize,
    pin::pin,
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Context,
        Wake,
        Waker,
    },
};

use super::fixtures::entry;
use crate::ring::{
    Length,
    Released,
    Settled,
    Start,
    protocol::Ring,
    shared::Shared,
};

/// All of a change has to fall into a gap of a few instructions, which few rounds in 100 000 reach.
const ROUNDS: usize = 500_000;

#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Lets the threads meet at a round, also when they share one processor.
fn wait_for(counter: &AtomicUsize, round: usize) {
    let mut turns = 0_usize;
    while counter.load(Ordering::SeqCst) < round {
        turns += 1;
        if turns.is_multiple_of(1024) {
            std::thread::yield_now();
        }
        std::hint::spin_loop();
    }
}

/// The change is the smallest there is, and starts while the try has the lock. An append takes far
/// longer than the gap, so a test with a real one passes also when wakes are lost.
///
/// It depends on timing, but only in what it can find: no order of the threads may lose a wake.
#[test]
fn change_when_with_change_before_the_wait_is_ready_or_woken() {
    //* Given
    let released = Released {
        link: entry("0", "?"),
        kind: Settled::Reported,
    };
    let length = Length::try_from(2).expect("the length should be 2 or more");
    let ring = Ring::new(length, Start::Resumed(released), NonZeroUsize::MIN);
    let shared = Shared::new(ring);
    let (tried, changed) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let change_each_round = || {
        for round in 1..=ROUNDS {
            wait_for(&tried, round);
            shared.change(|state| state.ended = true);
            changed.store(round, Ordering::SeqCst);
        }
    };

    //* When
    let lost = std::thread::scope(|scope| {
        scope.spawn(change_each_round);
        let rounds = (1..=ROUNDS).filter(|round| {
            // A lost wake leaves the change of its round behind.
            shared.change(|state| state.ended = false);
            let woken = Arc::new(Woken::default());
            let waker = Waker::from(Arc::clone(&woken));
            let mut context = Context::from_waker(&waker);
            let mut ended = pin!(shared.change_when(|state| {
                tried.store(*round, Ordering::SeqCst);
                std::mem::take(&mut state.ended).then_some(())
            }));
            let first = ended.as_mut().poll(&mut context);
            wait_for(&changed, *round);
            if first.is_ready() {
                return false;
            }
            let is_woken = woken.0.load(Ordering::SeqCst);
            !(is_woken && ended.poll(&mut context).is_ready())
        });
        rounds.collect::<Vec<_>>()
    });

    //* Then
    assert_eq!(lost, [0_usize; 0], "no round should lose its wake");
}
