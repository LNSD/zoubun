//! Learns of new heads from a subscription, so that the tail need not wait for its next poll.
//!
//! Nothing waits for the subscription. All it can do is to wake the tail early.

use std::{
    convert::Infallible,
    time::Duration,
};

use futures::StreamExt as _;
use tokio::sync::Notify;

use crate::{
    logging,
    restarts::Restarts,
    rpc::{
        NewHeads,
        Notifications,
        TransportError,
    },
};

/// How a subscription is kept.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// How long it may take to subscribe.
    pub timeout: Duration,
    /// The longest wait before the next attempt.
    pub max_delay: Duration,
    /// Spreads the waits.
    pub seed: u64,
}

/// Calls `wake` for every notification, and subscribes again when a subscription ends.
///
/// It never returns, also when there is nothing left to do: a node that refuses the first attempt is
/// not asked again.
pub async fn listen(heads: &dyn NewHeads, limits: Limits, wake: &Notify) -> Infallible {
    let mut restarts = Restarts::new(limits.max_delay, limits.seed);
    let mut is_first = true;
    loop {
        let err = match subscribe(heads, limits.timeout).await {
            Ok(mut notifications) => loop {
                match notifications.next().await {
                    Some(Ok(())) => {
                        restarts.reset();
                        // Holds one wake at the most, however many come during a tick.
                        wake.notify_one();
                    }
                    Some(Err(err)) => break SubscriptionError::Lost(err),
                    None => break SubscriptionError::Ended,
                }
            },
            Err(err) => {
                if is_first && err.is_refusal() {
                    tracing::warn!(
                        error = %err,
                        error_source = logging::error_source(&err),
                        "subscription to new heads refused, polling only"
                    );
                    return std::future::pending().await;
                }
                err
            }
        };
        is_first = false;
        restarts.wait("new heads", &err).await;
    }
}

async fn subscribe(
    heads: &dyn NewHeads,
    limit: Duration,
) -> Result<Notifications, SubscriptionError> {
    let subscribed = tokio::time::timeout(limit, heads.subscribe()).await;
    let subscribed = subscribed.map_err(|_| SubscriptionError::Timeout { limit })?;
    subscribed.map_err(SubscriptionError::Subscribe)
}

/// Why there is no subscription at the moment
#[derive(Debug, thiserror::Error)]
enum SubscriptionError {
    /// The node did not answer in time
    #[error("the node did not accept the subscription within {limit:?}")]
    Timeout {
        /// The configured limit
        limit: Duration,
    },

    /// The attempt failed
    #[error("failed to subscribe to new heads")]
    Subscribe(#[source] TransportError),

    /// It broke later
    #[error("the subscription to new heads was lost")]
    Lost(#[source] TransportError),

    /// It ended without a reason
    #[error("the subscription to new heads ended")]
    Ended,
}

impl SubscriptionError {
    /// Whether the node does not want to be subscribed to.
    const fn is_refusal(&self) -> bool {
        matches!(self, Self::Subscribe(err) if !err.is_transient())
    }
}
