//! Milliseconds since the Unix epoch, the Uniji protocol's one time unit.

use std::time::{SystemTime, UNIX_EPOCH};

/// The current time, 0 on a clock set before the epoch.
#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// An RFC 3339 timestamp, as both backends stamp their rows.
#[must_use]
pub fn millis(timestamp: &str) -> Option<u64> {
    let at: jiff::Timestamp = timestamp.parse().ok()?;
    u64::try_from(at.as_millisecond()).ok()
}

/// RFC 3339 in UTC to the millisecond, as ACP's `updatedAt` is spelled.
#[must_use]
pub fn rfc3339_from_millis(ms: u64) -> String {
    let at = i64::try_from(ms)
        .ok()
        .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
        .unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    format!("{at:.3}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn updated_at_is_last_activity_as_rfc_3339() {
        assert_eq!(
            rfc3339_from_millis(1_758_870_123_456),
            "2025-09-26T07:02:03.456Z"
        );
        assert_eq!(
            rfc3339_from_millis(1_758_870_123_000),
            "2025-09-26T07:02:03.000Z"
        );
    }
}
