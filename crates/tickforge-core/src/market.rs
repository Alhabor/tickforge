//! Market-local timestamps, economic units and continuous trading windows.
use crate::{factors::safe_div, Error, Result};
use serde::{Deserialize, Serialize};

pub const MAX_LOB_DEPTH: usize = 5;
pub const DEFAULT_OFI_WEIGHTS: [f64; MAX_LOB_DEPTH] = [1.0, 0.8, 0.6, 0.4, 0.2];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionWindow {
    pub name: String,
    pub start_ms: i64,
    pub end_ms: i64,
}

impl SessionWindow {
    fn minutes(name: &str, start: i64, end: i64) -> Self {
        Self {
            name: name.into(),
            start_ms: start * 60_000,
            end_ms: end * 60_000,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MarketProfile {
    pub name: String,
    pub timezone: String,
    pub quote_currency: String,
    pub price_scale: f64,
    pub qty_scale: f64,
    pub contract_multiplier: f64,
    pub bar_interval_ms: i64,
    pub day_ms: i64,
    pub sessions: Vec<SessionWindow>,
    pub pre_open_start_ms: Option<i64>,
    pub lot_size: i64,
    pub price_tick_step: i32,
    pub price_limit_pct: Option<f64>,
    pub lob_depth: usize,
    pub ofi_weights: Vec<f64>,
    pub big_order_threshold: f64,
    pub small_order_threshold: f64,
    pub symbol_suffix: String,
    pub neutralize_categorical: Vec<String>,
    pub neutralize_log_continuous: Vec<String>,
}

impl MarketProfile {
    pub fn cn_a_share() -> Self {
        Self {
            name: "cn_a_share".into(),
            timezone: "Asia/Shanghai".into(),
            quote_currency: "CNY".into(),
            price_scale: 1e-4,
            qty_scale: 1.,
            contract_multiplier: 1.,
            bar_interval_ms: 60_000,
            day_ms: 86_400_000,
            sessions: vec![
                SessionWindow::minutes("morning", 570, 690),
                SessionWindow::minutes("afternoon", 780, 897),
            ],
            pre_open_start_ms: Some(33_300_000),
            lot_size: 100,
            price_tick_step: 100,
            price_limit_pct: Some(0.10),
            lob_depth: MAX_LOB_DEPTH,
            ofi_weights: DEFAULT_OFI_WEIGHTS.to_vec(),
            big_order_threshold: 200_000.,
            small_order_threshold: 40_000.,
            symbol_suffix: "CN".into(),
            neutralize_categorical: vec!["industry".into()],
            neutralize_log_continuous: vec!["mkt_cap".into()],
        }
    }

    pub fn us_equity() -> Self {
        Self {
            name: "us_equity".into(),
            timezone: "America/New_York".into(),
            quote_currency: "USD".into(),
            sessions: vec![SessionWindow::minutes("regular", 570, 960)],
            pre_open_start_ms: Some(32_400_000),
            lot_size: 1,
            price_limit_pct: None,
            big_order_threshold: 50_000.,
            small_order_threshold: 10_000.,
            symbol_suffix: "US".into(),
            neutralize_categorical: vec!["sector".into()],
            ..Self::cn_a_share()
        }
    }

    pub fn hk_equity() -> Self {
        Self {
            name: "hk_equity".into(),
            timezone: "Asia/Hong_Kong".into(),
            quote_currency: "HKD".into(),
            sessions: vec![
                SessionWindow::minutes("morning", 570, 720),
                SessionWindow::minutes("afternoon", 780, 960),
            ],
            pre_open_start_ms: Some(32_400_000),
            price_limit_pct: None,
            symbol_suffix: "HK".into(),
            neutralize_categorical: vec!["sector".into()],
            ..Self::cn_a_share()
        }
    }

    pub fn crypto_24x7() -> Self {
        Self {
            name: "crypto_24x7".into(),
            timezone: "UTC".into(),
            quote_currency: "USDT".into(),
            qty_scale: 1e-4,
            sessions: vec![SessionWindow::minutes("continuous", 0, 1440)],
            pre_open_start_ms: None,
            lot_size: 1,
            price_tick_step: 1,
            price_limit_pct: None,
            big_order_threshold: 100_000.,
            small_order_threshold: 5_000.,
            symbol_suffix: "USDT".into(),
            neutralize_categorical: vec!["sector".into()],
            ..Self::cn_a_share()
        }
    }

    pub fn cn_futures() -> Self {
        Self {
            name: "cn_futures".into(),
            contract_multiplier: 300.,
            sessions: vec![
                SessionWindow::minutes("morning", 570, 690),
                SessionWindow::minutes("afternoon", 780, 900),
            ],
            pre_open_start_ms: Some(33_900_000),
            lot_size: 1,
            price_tick_step: 2000,
            big_order_threshold: 5_000_000.,
            small_order_threshold: 500_000.,
            symbol_suffix: "CFE".into(),
            neutralize_categorical: vec!["sector".into()],
            ..Self::cn_a_share()
        }
    }

    pub fn preset(name: &str) -> Result<Self> {
        match name {
            "cn_a_share" => Ok(Self::cn_a_share()),
            "us_equity" => Ok(Self::us_equity()),
            "hk_equity" => Ok(Self::hk_equity()),
            "crypto_24x7" => Ok(Self::crypto_24x7()),
            "cn_futures" => Ok(Self::cn_futures()),
            _ => Err(Error::Invalid(format!("Unknown market preset '{name}'"))),
        }
    }

    pub fn all_presets() -> Vec<Self> {
        vec![
            Self::cn_a_share(),
            Self::us_equity(),
            Self::hk_equity(),
            Self::crypto_24x7(),
            Self::cn_futures(),
        ]
    }

    pub fn to_json(&self) -> Result<String> {
        serde_json::to_string(self)
            .map_err(|e| Error::Invalid(format!("Cannot serialize market: {e}")))
    }

    pub fn from_json(json: &str) -> Result<Self> {
        let invalid = |e| Error::Invalid(format!("Invalid market JSON: {e}"));
        let mut value: serde_json::Value = serde_json::from_str(json).map_err(invalid)?;
        if let Some(obj) = value.as_object_mut() {
            let depth = obj
                .entry("lob_depth")
                .or_insert(MAX_LOB_DEPTH.into())
                .as_u64();
            if let Some(d) = depth.filter(|&d| d <= MAX_LOB_DEPTH as u64) {
                obj.entry("ofi_weights")
                    .or_insert_with(|| serde_json::json!(&DEFAULT_OFI_WEIGHTS[..d as usize]));
            }
        }
        let profile: Self = serde_json::from_value(value).map_err(invalid)?;
        profile.validate()?;
        Ok(profile)
    }

    pub fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("price_scale", self.price_scale),
            ("qty_scale", self.qty_scale),
            ("contract_multiplier", self.contract_multiplier),
        ] {
            if !value.is_finite() || value <= 0. {
                return Err(Error::Invalid(format!(
                    "{name} must be finite and positive"
                )));
            }
        }
        if self.bar_interval_ms <= 0 || self.day_ms <= 0 || self.sessions.is_empty() {
            return Err(Error::Invalid(
                "Expected positive bar_interval_ms, day_ms and nonempty sessions".into(),
            ));
        }
        let mut end = 0;
        let mut total = 0i64;
        for s in &self.sessions {
            if s.start_ms < end || s.start_ms >= s.end_ms || s.end_ms > self.day_ms {
                return Err(Error::Invalid(format!(
                    "Invalid or overlapping session '{}'",
                    s.name
                )));
            }
            end = s.end_ms;
            total += 1 + (end - s.start_ms - 1) / self.bar_interval_ms;
        }
        if total > i64::from(u32::MAX) {
            return Err(Error::Invalid("Market bucket count exceeds UInt32".into()));
        }
        if self
            .pre_open_start_ms
            .is_some_and(|t| !(0..=self.sessions[0].start_ms).contains(&t))
        {
            return Err(Error::Invalid("Invalid pre_open_start_ms".into()));
        }
        if !(1..=MAX_LOB_DEPTH).contains(&self.lob_depth)
            || self.ofi_weights.len() != self.lob_depth
            || self.ofi_weights.iter().any(|v| !v.is_finite())
        {
            return Err(Error::Invalid(
                "Expected lob_depth in 1..=5 and one finite OFI weight per level".into(),
            ));
        }
        if [
            Some(self.big_order_threshold),
            Some(self.small_order_threshold),
            self.price_limit_pct,
        ]
        .into_iter()
        .flatten()
        .any(|v| !v.is_finite() || v < 0.)
        {
            return Err(Error::Invalid(
                "Thresholds and price limit must be finite and non-negative".into(),
            ));
        }
        if self.lot_size < 1 || self.price_tick_step < 1 {
            return Err(Error::Invalid(
                "lot_size and price_tick_step must be positive".into(),
            ));
        }
        Ok(())
    }

    #[inline]
    pub fn price(&self, price_ticks: i32) -> f64 {
        price_ticks as f64 * self.price_scale
    }
    #[inline]
    pub fn qty(&self, volume: i64) -> f64 {
        volume as f64 * self.qty_scale
    }
    #[inline]
    pub fn notional(&self, price_ticks: i32, volume: i64) -> f64 {
        self.price(price_ticks) * self.qty(volume) * self.contract_multiplier
    }
    #[inline]
    pub fn vwap(&self, total_amount: f64, total_volume: i64) -> f64 {
        safe_div(
            total_amount,
            self.qty(total_volume) * self.contract_multiplier,
        )
    }
}

#[derive(Clone, Debug)]
struct Segment {
    start_ms: i64,
    end_ms: i64,
    bucket_offset: u32,
}

#[derive(Clone, Debug)]
pub struct SessionClock {
    segments: Vec<Segment>,
    bar_interval_ms: i64,
    total_buckets: u32,
}

impl SessionClock {
    pub fn new(market: &MarketProfile) -> Result<Self> {
        market.validate()?;
        let mut total_buckets = 0;
        let bar_interval_ms = market.bar_interval_ms;
        let segments = market
            .sessions
            .iter()
            .map(|s| {
                let segment = Segment {
                    start_ms: s.start_ms,
                    end_ms: s.end_ms,
                    bucket_offset: total_buckets,
                };
                total_buckets += (1 + (s.end_ms - s.start_ms - 1) / bar_interval_ms) as u32;
                segment
            })
            .collect();
        Ok(Self {
            segments,
            bar_interval_ms,
            total_buckets,
        })
    }
    #[inline]
    fn segment(&self, ts: i64) -> Option<&Segment> {
        let s = if self.segments.len() <= 4 {
            self.segments.iter().find(|s| ts < s.end_ms)?
        } else {
            self.segments
                .get(self.segments.partition_point(|s| s.end_ms <= ts))?
        };
        (ts >= s.start_ms).then_some(s)
    }
    #[inline]
    pub fn is_active(&self, ts_ms: i64) -> bool {
        self.segment(ts_ms).is_some()
    }
    #[inline]
    pub fn bucket_index(&self, ts_ms: i64) -> Option<u32> {
        let s = self.segment(ts_ms)?;
        Some(s.bucket_offset + ((ts_ms - s.start_ms) / self.bar_interval_ms) as u32)
    }
    pub fn total_buckets(&self) -> u32 {
        self.total_buckets
    }
    pub fn open_window_end_bucket(&self) -> u32 {
        ((1_800_000. / self.bar_interval_ms as f64).round_ties_even() as u32)
            .min(self.total_buckets / 6)
            .max(1)
    }
    pub fn close_window_start_bucket(&self) -> u32 {
        self.total_buckets - self.open_window_end_bucket()
    }
    pub fn first_half_end_bucket(&self) -> u32 {
        self.segments
            .get(1)
            .map_or(self.total_buckets / 2, |s| s.bucket_offset)
    }
}
