//! One accumulator lives from the first to the last event for one symbol,
//! independently of record-batch and row-group boundaries.
mod lob_factors;
mod order_flow;
mod trade_flow;

use crate::{
    orderbook::{EventResult, LimitOrderBook, OrderTable},
    schema::*,
    session::{minute_bucket, MINUTES},
    Result,
};
use lob_factors::LobFactors;
use order_flow::OrderFlow;
pub use trade_flow::TradeBar;
use trade_flow::TradeFlow;

pub const EPS: f64 = 1e-12;
#[inline]
pub fn safe_div(num: f64, den: f64) -> f64 {
    if den.abs() > EPS {
        num / den
    } else {
        f64::NAN
    }
}

#[derive(Clone, Copy, Debug)]
pub struct FactorConfig {
    pub mask: FactorMask,
    pub enable_lob: bool,
    pub atomic: bool,
    pub big_order_threshold_rmb: f64,
    pub small_order_threshold_rmb: f64,
}
impl Default for FactorConfig {
    fn default() -> Self {
        Self {
            mask: FactorMask::ALL,
            enable_lob: true,
            atomic: false,
            big_order_threshold_rmb: 200_000.0,
            small_order_threshold_rmb: 40_000.0,
        }
    }
}
impl FactorConfig {
    fn needs_returns(self) -> bool {
        self.mask.contains(Factor::Vol) || self.mask.contains(Factor::Amihud)
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub struct MinuteBucket {
    pub trade: TradeBar,
    pub n_orders: u32,
    pub n_cancels: u32,
    pub cancel_vol: i64,
    pub add_vol: i64,
    pub end_bid1: f64,
    pub end_ask1: f64,
    pub end_bid1_vol: i64,
    pub end_ask1_vol: i64,
    pub minute_ofi_l1: f64,
    pub lob_updates: u32,
    pub spread_bps_sum: f64,
}
impl MinuteBucket {
    pub fn active(&self) -> bool {
        self.trade.n_trades > 0 || self.n_orders > 0 || self.n_cancels > 0 || self.lob_updates > 0
    }
    pub fn avg_spread_bps(&self) -> f64 {
        safe_div(self.spread_bps_sum, self.lob_updates as f64)
    }
}

#[derive(Debug)]
pub struct DailyFactorRow {
    pub symbol_id: u32,
    pub n_events: u64,
    pub n_orders: u64,
    pub n_cancels: u64,
    pub trade: TradeBar,
    pub vwap: f64,
    pub values: [f64; 22],
}

pub struct SymbolOutput {
    pub daily: DailyFactorRow,
    pub minutes: Option<Box<[MinuteBucket; MINUTES]>>,
}

enum Replay {
    Orders(OrderTable),
    Full(Box<LimitOrderBook>),
}

pub struct SymbolAccumulator {
    symbol_id: u32,
    config: FactorConfig,
    replay: Replay,
    trades: TradeFlow,
    orders: OrderFlow,
    lob: LobFactors,
    n_events: u64,
    n_orders: u64,
    n_cancels: u64,
    minutes: Option<Box<[MinuteBucket; MINUTES]>>,
}

impl SymbolAccumulator {
    pub fn new(symbol_id: u32, config: FactorConfig) -> Self {
        // Live IDs must be validated even for trade-only factor selections.
        let replay = if config.enable_lob {
            Replay::Full(Box::default())
        } else {
            Replay::Orders(OrderTable::default())
        };
        Self {
            symbol_id,
            config,
            replay,
            trades: TradeFlow::new(config),
            orders: OrderFlow::default(),
            lob: LobFactors::default(),
            n_events: 0,
            n_orders: 0,
            n_cancels: 0,
            minutes: config
                .atomic
                .then(|| Box::new([MinuteBucket::default(); MINUTES])),
        }
    }

    #[inline]
    pub fn push(&mut self, e: &TickEvent) -> Result<()> {
        let result = match &mut self.replay {
            Replay::Orders(table) => EventResult {
                cancellation: table.apply(e)?,
                ..Default::default()
            },
            Replay::Full(book) => book.apply(e)?,
        };
        let Some(idx) = minute_bucket(e.timestamp_ms).map(usize::from) else {
            return Ok(());
        };
        self.n_events += 1;
        let mut minute = self.minutes.as_mut().map(|m| &mut m[idx]);
        let mask = self.config.mask;
        match e.event_type {
            EVENT_TRADE => {
                self.trades.record(
                    e,
                    idx,
                    self.config,
                    minute.as_deref_mut().map(|m| &mut m.trade),
                );
                if let Some(mid) = result.pre_trade_mid {
                    self.lob.trade(e, mid);
                }
            }
            EVENT_ADD => {
                self.n_orders += 1;
                if mask.intersects(FactorMask::ORDER) {
                    self.orders.add(e);
                }
                if let Some(m) = &mut minute {
                    m.n_orders += 1;
                    m.add_vol += e.volume;
                }
            }
            EVENT_CANCEL => {
                self.n_cancels += 1;
                if let Some(c) = result.cancellation {
                    if mask.intersects(FactorMask::ORDER) {
                        self.orders.cancel(c);
                    }
                    if let Some(m) = &mut minute {
                        m.n_cancels += 1;
                        m.cancel_vol += c.0;
                    }
                }
            }
            _ => {}
        }
        if let Some(snapshot) = result.snapshot {
            self.lob.sample(snapshot, minute, mask);
        }
        Ok(())
    }

    pub fn finalize(mut self) -> SymbolOutput {
        self.trades.bar.finish();
        let trade = self.trades.bar;
        let vwap = safe_div(trade.amount, trade.volume as f64);
        let mut values = [f64::NAN; 22];
        values[..8].copy_from_slice(&self.trades.values(
            vwap,
            self.minutes.as_deref(),
            self.config,
        ));
        values[8..14].copy_from_slice(&self.orders.values());
        values[14..].copy_from_slice(&self.lob.values());
        if let Some(minutes) = &mut self.minutes {
            for m in minutes.iter_mut() {
                m.trade.finish();
                if m.lob_updates == 0 {
                    m.end_bid1 = f64::NAN;
                    m.end_ask1 = f64::NAN;
                    m.minute_ofi_l1 = f64::NAN;
                }
            }
        }
        let daily = DailyFactorRow {
            symbol_id: self.symbol_id,
            n_events: self.n_events,
            n_orders: self.n_orders,
            n_cancels: self.n_cancels,
            trade,
            vwap,
            values,
        };
        SymbolOutput {
            daily,
            minutes: self.minutes,
        }
    }
}
