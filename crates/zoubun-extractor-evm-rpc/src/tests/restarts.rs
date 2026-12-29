//! How long a stream waits before it begins again.

use std::time::Duration;

use tokio::time::Instant;

use crate::restarts::Restarts;

#[tokio::test(start_paused = true)]
async fn wait_after_each_failure_doubles_up_to_the_ceiling_until_a_success() {
    //* Given
    let mut restarts = Restarts::new(Duration::from_secs(5), 7);
    let failure = std::fmt::Error;
    let mut waited = Vec::new();

    //* When
    for number in 0..6 {
        if number == 5 {
            restarts.reset();
        }
        let begin = Instant::now();
        restarts.wait("history", &failure).await;
        waited.push(begin.elapsed());
    }

    //* Then
    // Up to as much again is added at random.
    for (waited, least) in waited.iter().zip([1, 2, 4, 5, 5, 1]) {
        let least = Duration::from_secs(least);
        assert!(
            (least..=2 * least).contains(waited),
            "{waited:?} is not from {least:?} on"
        );
    }
}
