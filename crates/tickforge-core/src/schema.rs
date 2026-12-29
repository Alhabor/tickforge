use crate::{Error, Result};
use arrow::datatypes::{DataType::*, Field, Schema, SchemaRef};
use std::sync::Arc;

pub const STAGE1_ENGINE_VERSION: &str = "0.3.0-v1";
pub const EVENT_ADD: u8 = 1;
pub const EVENT_CANCEL: u8 = 2;
pub const EVENT_TRADE: u8 = 3;
pub const SIDE_AUCTION: u8 = 0;
pub const SIDE_BID: u8 = 1;
pub const SIDE_ASK: u8 = 2;
pub const ORDER_LIMIT: u8 = 1;
pub const ORDER_MARKET: u8 = 2;
pub const L2_EVENTS_SCHEMA_VERSION: &str = "tickforge.l2_events.v1";
pub const ATOMIC_BARS_SCHEMA_VERSION: &str = "tickforge.atomic_bars.v1";
pub const STAGE1_DAILY_SCHEMA_VERSION: &str = "tickforge.stage1_daily.v1";
pub const NUM_FACTORS: usize = ALL_BUILTIN_FACTORS.len();

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TickEvent {
    pub symbol_id: u32,
    pub biz_seq: u64,
    pub timestamp_ms: i64,
    pub event_type: u8,
    pub side: u8,
    pub order_type: u8,
    pub price_ticks: i32,
    pub volume: i64,
    pub order_id: u64,
    pub bid_order_id: u64,
    pub ask_order_id: u64,
}

#[derive(Clone, Debug)]
pub struct SymbolMeta {
    pub symbol_id: u32,
    pub symbol: String,
    pub exchange: String,
    pub sector: String,
    pub prev_close_ticks: i32,
    pub mkt_cap: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct FactorMeta {
    pub name: &'static str,
    pub group: &'static str,
    pub requires_lob: bool,
    pub requires_order_table: bool,
    pub description: &'static str,
}

// The discriminants are the bit positions and daily output offsets.
macro_rules! factors {
    ($($group:literal, $lob:literal, $table:literal => { $($variant:ident: $name:literal, $desc:literal;)+ })+) => {
        #[derive(Clone, Copy, Debug)]
        #[repr(u8)]
        pub enum Factor { $($($variant,)+)+ }
        pub const ALL_BUILTIN_FACTORS: [&str; 22] = [$($($name,)+)+];
        pub const FACTOR_META: [FactorMeta; 22] = [$($(FactorMeta {
            name: $name, group: $group, requires_lob: $lob, requires_order_table: $table, description: $desc,
        },)+)+];
    }
}

factors! {
    "trade_flow", false, false => {
        VwapDev: "vwap_dev", "Closing price deviation from VWAP, relative to VWAP";
        ActiveBuy: "active_buy_ratio", "Share of traded value initiated by buyers";
        NetInflow: "net_inflow_ratio", "Net buyer-initiated value divided by traded value";
        Big: "big_order_net_ratio", "Net large-trade buying divided by traded value";
        Small: "small_order_net_ratio", "Net small-trade buying divided by traded value";
        Count: "trade_count_imbalance", "Signed imbalance of buyer and seller trade counts";
        Vol: "realized_vol_1m", "Root sum of squared log returns between active bars";
        Amihud: "amihud_illiq", "Mean absolute bar return per million quote units traded";
    }
    "order_flow", false, true => {
        OrderAmount: "order_imbalance_amt", "Imbalance of bid and ask order values";
        CancelRate: "cancel_rate_vol", "Cancelled volume divided by added volume";
        BidCancel: "bid_cancel_rate", "Bid cancellation rate by volume";
        AskCancel: "ask_cancel_rate", "Ask cancellation rate by volume";
        CancelImbalance: "cancel_imbalance", "Imbalance of bid and ask cancelled volumes";
        Latency: "mean_cancel_latency_ms", "Mean age of matched cancellations in milliseconds";
    }
    "lob", true, true => {
        Ofi1: "ofi_l1_norm", "Net best-level order flow divided by absolute flow";
        Ofi5: "ofi_l5_norm", "Normalized weighted configured order flow";
        Queue: "queue_imbalance_l1", "Mean imbalance at the best quotes";
        Depth: "depth_imbalance_l5", "Mean imbalance of aggregate configured depth";
        Microprice: "microprice_bias_bps", "Mean microprice deviation from midpoint in basis points";
        Quoted: "rel_quoted_spread_bps", "Mean quoted spread relative to midpoint in basis points";
        Effective: "effective_spread_bps", "Volume-weighted effective spread in basis points";
        Slope: "book_depth_slope", "Mean difference between bid and ask best-level depth shares";
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FactorMask(u32);

impl FactorMask {
    pub const ALL: Self = Self((1 << 22) - 1);
    pub const TRADE: Self = Self((1 << 8) - 1);
    pub const NON_LOB: Self = Self((1 << 14) - 1);
    pub const ORDER: Self = Self(Self::NON_LOB.0 ^ Self::TRADE.0);
    pub const LOB: Self = Self(Self::ALL.0 ^ Self::NON_LOB.0);

    pub fn from_names(names: &[String]) -> Result<Self> {
        let mut bits = 0;
        for name in names {
            let i = ALL_BUILTIN_FACTORS
                .iter()
                .position(|&n| n == name)
                .ok_or_else(|| Error::Invalid(format!("Unknown factor '{name}'")))?;
            bits |= 1 << i;
        }
        Ok(Self(bits))
    }
    #[inline]
    pub fn contains(self, factor: Factor) -> bool {
        self.0 & (1 << factor as u8) != 0
    }
    #[inline]
    pub fn intersects(self, other: Self) -> bool {
        self.0 & other.0 != 0
    }
    pub fn indices(self) -> impl Iterator<Item = usize> {
        (0..ALL_BUILTIN_FACTORS.len()).filter(move |i| self.0 & (1 << i) != 0)
    }
    pub fn names(self) -> Vec<&'static str> {
        self.indices().map(|i| ALL_BUILTIN_FACTORS[i]).collect()
    }
}

// All missing numeric observations are NaNs, never Arrow nulls.
macro_rules! fields {
    ($($name:ident: $ty:ident),+ $(,)?) => { vec![$(Field::new(stringify!($name), $ty, false)),+] }
}

pub fn l2_events_schema() -> SchemaRef {
    Arc::new(Schema::new(fields![
        symbol_id: UInt32, biz_seq: UInt64, timestamp_ms: Int64, event_type: UInt8,
        side: UInt8, order_type: UInt8, price_ticks: Int32, volume: Int64,
        order_id: UInt64, bid_order_id: UInt64, ask_order_id: UInt64,
    ]))
}
pub fn symbols_schema() -> SchemaRef {
    Arc::new(Schema::new(fields![
        symbol_id: UInt32, symbol: Utf8, exchange: Utf8, sector: Utf8,
        prev_close_ticks: Int32, mkt_cap: Float64,
    ]))
}
pub fn forward_returns_schema() -> SchemaRef {
    Arc::new(Schema::new(
        fields![date: Utf8, symbol_id: UInt32, fwd_ret_1d: Float64],
    ))
}
pub fn stage1_daily_schema(mask: FactorMask) -> SchemaRef {
    let mut fields = fields![
        date: Utf8, symbol_id: UInt32, n_events: UInt64, n_trades: UInt64,
        n_orders: UInt64, n_cancels: UInt64, open: Float64, high: Float64,
        low: Float64, close: Float64, total_volume: Int64, total_amount: Float64, vwap: Float64,
    ];
    fields.extend(
        mask.indices()
            .map(|i| Field::new(ALL_BUILTIN_FACTORS[i], Float64, false)),
    );
    Arc::new(Schema::new(fields))
}
pub fn atomic_bars_schema() -> SchemaRef {
    Arc::new(Schema::new(fields![
        date: Utf8, symbol_id: UInt32, bucket_idx: UInt32, open: Float64, high: Float64,
        low: Float64, close: Float64, volume: Int64, amount: Float64,
        active_buy_amt: Float64, active_sell_amt: Float64, big_buy_amt: Float64, big_sell_amt: Float64,
        n_trades: UInt32, n_orders: UInt32, n_cancels: UInt32, cancel_vol: Int64, add_vol: Int64,
        end_bid1: Float64, end_ask1: Float64, end_bid1_vol: Int64, end_ask1_vol: Int64,
        bucket_ofi_l1: Float64, avg_spread_bps: Float64,
    ]))
}
