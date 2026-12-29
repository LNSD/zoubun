//! How long to wait before something that failed begins again.

use std::time::Duration;

use backon::{
    BackoffBuilder as _,
    ExponentialBackoff,
    ExponentialBuilder,
};

use crate::logging;

const FIRST_DELAY: Duration = Duration::from_secs(1);

/// The restarts of one stream since its last success.
///
/// The number is not bounded, unlike that of the retries of a request: a node that is gone for an
/// hour should find the extractor running when it is back.
#[derive(Debug)]
pub struct Restarts {
    policy: ExponentialBuilder,
    delays: ExponentialBackoff,
    count: u32,
}

impl Restarts {
    /// The delays begin at one second and double up to `ceiling`. `seed` adds up to as much again to
    /// each, so that streams which failed together do not come back together.
    pub fn new(ceiling: Duration, seed: u64) -> Self {
        let policy = ExponentialBuilder::default()
            .with_min_delay(FIRST_DELAY.min(ceiling))
            .with_max_delay(ceiling)
            .without_max_times()
            .with_jitter()
            .with_jitter_seed(seed);
        Self {
            policy,
            delays: policy.build(),
            count: 0,
        }
    }

    /// Logs why `stream` begins again, and waits.
    pub async fn wait(&mut self, stream: &str, err: &(dyn std::error::Error + Send + Sync)) {
        self.count = self.count.saturating_add(1);
        // A policy without a limit always has another delay.
        let delay = self.delays.next().unwrap_or(FIRST_DELAY);
        tracing::warn!(
            stream,
            retry_attempt = self.count,
            retry_delay_ms = delay.as_millis(),
            error = %err,
            error_source = logging::error_source(err),
            "stream failed, starting it again"
        );
        tokio::time::sleep(delay).await;
    }

    /// Forgets the failures: something was committed.
    pub fn reset(&mut self) {
        self.count = 0;
        self.delays = self.policy.build();
    }
}
