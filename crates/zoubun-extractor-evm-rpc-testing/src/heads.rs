//! A subscription to new heads that says and does what a test wants.

use std::{
    collections::VecDeque,
    sync::{
        Arc,
        Mutex,
        MutexGuard,
        PoisonError,
    },
};

use futures::{
    StreamExt as _,
    future::BoxFuture,
    stream,
};
use tokio::{
    sync::mpsc,
    time::Instant,
};
use zoubun_extractor_evm_rpc::rpc::{
    NewHeads,
    Notifications,
    TransportError,
};

/// What becomes of an attempt to subscribe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attempt {
    /// A subscription that stays until the test ends it
    Accept,
    /// A subscription that is closed at once, without an error
    AcceptAndClose,
    /// The node wants no subscription
    Refuse,
    /// The node is not reached
    Fail,
    /// The node never answers
    Hang,
}

type Sender = mpsc::UnboundedSender<Result<(), TransportError>>;

struct State {
    script: VecDeque<Attempt>,
    otherwise: Attempt,
    attempts: Vec<Instant>,
    open: Option<Sender>,
}

/// A handle to the subscriptions of one node. Every clone is the same.
#[derive(Clone)]
pub struct ScriptedHeads(Arc<Mutex<State>>);

impl ScriptedHeads {
    /// The first attempts go as in `script`, and all others as `otherwise`.
    pub fn new(script: impl Into<VecDeque<Attempt>>, otherwise: Attempt) -> Self {
        Self(Arc::new(Mutex::new(State {
            script: script.into(),
            otherwise,
            attempts: Vec::new(),
            open: None,
        })))
    }

    /// Says that there is a new head.
    ///
    /// # Panics
    ///
    /// When nobody is subscribed.
    pub fn notify(&self) {
        self.send(Ok(()));
    }

    /// Ends the subscription with an error.
    ///
    /// # Panics
    ///
    /// When nobody is subscribed.
    pub fn break_off(&self) {
        self.send(Err(TransportError::transient(Lost)));
    }

    /// When each attempt to subscribe was made.
    pub fn attempts(&self) -> Vec<Instant> {
        self.state().attempts.clone()
    }

    fn send(&self, item: Result<(), TransportError>) {
        let state = self.state();
        let sent = state.open.as_ref().map(|open| open.send(item).is_ok());
        assert_eq!(sent, Some(true), "somebody should be subscribed");
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // A panic elsewhere is the failure to report, not this one.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl std::fmt::Debug for ScriptedHeads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptedHeads").finish_non_exhaustive()
    }
}

impl NewHeads for ScriptedHeads {
    fn subscribe(&self) -> BoxFuture<'_, Result<Notifications, TransportError>> {
        Box::pin(async {
            let attempt = {
                let mut state = self.state();
                state.attempts.push(Instant::now());
                state.script.pop_front().unwrap_or(state.otherwise)
            };
            match attempt {
                Attempt::Accept => {
                    let (open, items) = mpsc::unbounded_channel();
                    self.state().open = Some(open);
                    let items = stream::unfold(items, |mut items| async {
                        items.recv().await.map(|item| (item, items))
                    });
                    Ok(items.boxed())
                }
                Attempt::AcceptAndClose => Ok(stream::empty().boxed()),
                Attempt::Refuse => Err(TransportError::permanent(Refused)),
                Attempt::Fail => Err(TransportError::transient(Lost)),
                Attempt::Hang => std::future::pending().await,
            }
        })
    }
}

/// The connection was lost
#[derive(Debug, thiserror::Error)]
#[error("the connection was lost")]
struct Lost;

/// The node has no subscriptions
#[derive(Debug, thiserror::Error)]
#[error("the node has no subscriptions")]
struct Refused;
