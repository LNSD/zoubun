//! Calls that are polled by hand, and only when something woke them.

use std::{
    cell::Cell,
    future::poll_fn,
    pin::{
        Pin,
        pin,
    },
    rc::Rc,
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            Ordering,
        },
    },
    task::{
        Context,
        Poll,
        Wake,
        Waker,
    },
};

/// A running call. A wake that never comes leaves it asleep, as a runtime would.
pub struct Task<T> {
    future: Pin<Box<dyn Future<Output = T>>>,
    awake: Arc<Awake>,
    stop: Stop,
}

impl<T> Task<T> {
    /// Starts a call that can be told to give up what it waits for.
    pub fn start<F: Future<Output = T> + 'static>(call: impl FnOnce(Stop) -> F) -> Self {
        let stop = Stop::default();
        Self {
            future: Box::pin(call(stop.clone())),
            awake: Arc::new(Awake(AtomicBool::new(true))),
            stop,
        }
    }

    /// Whether a runtime would poll it now.
    pub fn is_awake(&self) -> bool {
        self.awake.0.load(Ordering::Relaxed)
    }

    /// Makes the call drop what it waits for, whether or not that was woken.
    pub fn stop(&self) {
        self.stop.0.set(true);
        self.awake.wake_by_ref();
    }

    /// Goes on with the call. Returns its result when it ends.
    pub fn poll(&mut self) -> Option<T> {
        assert!(self.is_awake(), "a task should be polled only when awake");
        self.awake.0.store(false, Ordering::Relaxed);
        let waker = Waker::from(Arc::clone(&self.awake));
        match self.future.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        }
    }
}

struct Awake(AtomicBool);

impl Wake for Awake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Tells a call to give up.
#[derive(Clone, Default)]
pub struct Stop(Rc<Cell<bool>>);

impl Stop {
    /// Runs `future` to its end, or drops it and returns `None` when told to stop.
    pub async fn or<T>(&self, future: impl Future<Output = T>) -> Option<T> {
        let mut future = pin!(future);
        poll_fn(|context| {
            if self.0.get() {
                return Poll::Ready(None);
            }
            future.as_mut().poll(context).map(Some)
        })
        .await
    }
}

/// Lets others go first, `times` times.
pub async fn give_way(times: u32) {
    let mut left = times;
    poll_fn(|context| {
        if left == 0 {
            return Poll::Ready(());
        }
        left -= 1;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}
