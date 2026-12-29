//! How long a process that failed waits before it is started again, and when it no longer is.

use std::time::Duration;

/// The waits before each restart. One that fails after the last is left stopped.
pub(crate) const WAITS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(5),
    Duration::from_secs(30),
    Duration::from_secs(2 * 60),
    Duration::from_secs(10 * 60),
];

/// A process that stayed up this long has the whole of [`WAITS`] again.
pub(crate) const STEADY: Duration = Duration::from_secs(10 * 60);

/// The restarts one process has had since it last held up.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Restarts(usize);

impl Restarts {
    /// What to wait after a failure that came `up_for` after the start; `None` to stop trying.
    pub(crate) fn after_failure(&mut self, up_for: Duration) -> Option<Duration> {
        if up_for >= STEADY {
            self.0 = 0;
        }
        let wait = WAITS.get(self.0).copied();
        self.0 += 1;
        wait
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn five_restarts_are_tried_at_growing_waits_and_then_none() {
        let mut restarts = Restarts::default();
        let waits: Vec<_> = (0..7)
            .map(|_| {
                restarts
                    .after_failure(Duration::ZERO)
                    .map(|wait| wait.as_secs())
            })
            .collect();
        let tried = [1, 5, 30, 120, 600].map(Some);
        assert_eq!(waits, [&tried[..], &[None, None]].concat());
    }

    #[test]
    fn a_process_that_held_up_begins_the_count_again() {
        let mut restarts = Restarts::default();
        while restarts.after_failure(Duration::ZERO).is_some() {}
        let short = STEADY
            .checked_sub(Duration::from_secs(1))
            .expect("is longer");
        assert_eq!(restarts.after_failure(short), None);
        assert_eq!(restarts.after_failure(STEADY), Some(WAITS[0]));
        assert_eq!(restarts.after_failure(Duration::ZERO), Some(WAITS[1]));
    }
}
