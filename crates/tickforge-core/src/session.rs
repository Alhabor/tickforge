//! Default-market compatibility helpers. Replay uses the configured clock directly.
use crate::market::MarketProfile;
pub use crate::market::SessionClock;
use std::sync::LazyLock;
pub static DEFAULT_MARKET: LazyLock<MarketProfile> = LazyLock::new(MarketProfile::cn_a_share);
pub static DEFAULT_CLOCK: LazyLock<SessionClock> =
    LazyLock::new(|| SessionClock::new(&DEFAULT_MARKET).unwrap());
pub const CALL_OPEN_START: i64 = 33_300_000;
pub const CALL_MATCH: i64 = 33_900_000;
pub const AM_START: i64 = 34_200_000;
pub const AM_END: i64 = 41_400_000;
pub const PM_START: i64 = 46_800_000;
pub const PM_END: i64 = 53_820_000;

pub fn is_continuous(ts_ms: i64) -> bool {
    DEFAULT_CLOCK.is_active(ts_ms)
}
pub fn minute_bucket(ts_ms: i64) -> Option<u32> {
    DEFAULT_CLOCK.bucket_index(ts_ms)
}

#[test]
fn boundaries() {
    for (t, expected) in [
        (CALL_MATCH, None),
        (AM_START - 1, None),
        (AM_START, Some(0)),
        (AM_END - 1, Some(119)),
        (AM_END, None),
        (PM_START - 1, None),
        (PM_START, Some(120)),
        (PM_END - 1, Some(236)),
        (PM_END, None),
    ] {
        assert_eq!(minute_bucket(t), expected);
        assert_eq!(is_continuous(t), expected.is_some());
    }
}
