//! Milliseconds since Shanghai midnight. The lunch break has no buckets.
pub const CALL_OPEN_START: i64 = 33_300_000;
pub const CALL_MATCH: i64 = 33_900_000;
pub const AM_START: i64 = 34_200_000;
pub const AM_END: i64 = 41_400_000;
pub const PM_START: i64 = 46_800_000;
pub const PM_END: i64 = 53_820_000;
pub const MINUTES: usize = 237;

#[inline]
pub fn is_continuous(ts_ms: i64) -> bool {
    (AM_START..AM_END).contains(&ts_ms) || (PM_START..PM_END).contains(&ts_ms)
}

#[inline]
pub fn minute_bucket(ts_ms: i64) -> Option<u16> {
    match ts_ms {
        AM_START..AM_END => Some(((ts_ms - AM_START) / 60_000) as u16),
        PM_START..PM_END => Some(120 + ((ts_ms - PM_START) / 60_000) as u16),
        _ => None,
    }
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
