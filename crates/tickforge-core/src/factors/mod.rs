//! Statically dispatched operators share one replay and one decoded event.
//! Each shard recycles its accumulator across symbol and record batch boundaries.
mod lob_factors;
mod order_flow;
mod trade_flow;

use crate::{
    market::{MarketProfile, SessionClock},
    orderbook::{ofi_step, Cancellation, EventResult, LimitOrderBook, LobSnapshot, OrderTable},
    schema::*,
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

pub struct LobTransition<'a> {
    pub snapshot: &'a LobSnapshot,
    pub ofi_l1: f64,
    pub weighted_ofi: f64,
    pub spread_bps: f64,
}

pub struct EventContext<'a> {
    pub event: &'a TickEvent,
    pub is_active: bool,
    pub bucket_idx: Option<u32>,
    pub price: f64,
    pub qty: f64,
    pub notional: f64,
    pub cancellation: Option<Cancellation>,
    pub pre_trade_mid: Option<f64>,
    pub lob_transition: Option<LobTransition<'a>>,
    pub config: &'a FactorConfig<'a>,
}

pub trait StreamOperator {
    fn on_event(&mut self, ctx: &EventContext);
    fn finalize(&self, out: &mut [f64; NUM_FACTORS]);
}
pub use StreamOperator as FactorOperator;

#[derive(Clone, Copy, Debug)]
pub struct ReplayRequirements {
    pub needs_order_table: bool,
    pub needs_lob: bool,
    pub needs_bar_returns: bool,
}

pub struct OperatorCatalog;
impl OperatorCatalog {
    pub const FACTORS: &'static [FactorMeta] = &FACTOR_META;

    pub fn requirements(mask: FactorMask, enable_lob: bool) -> ReplayRequirements {
        ReplayRequirements {
            // Duplicate active IDs must be rejected even for trade-only runs.
            needs_order_table: true,
            needs_lob: enable_lob || mask.intersects(FactorMask::LOB),
            needs_bar_returns: mask.contains(Factor::Vol) || mask.contains(Factor::Amihud),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct FactorConfig<'a> {
    pub mask: FactorMask,
    pub enable_lob: bool,
    pub atomic: bool,
    pub big_order_threshold: f64,
    pub small_order_threshold: f64,
    pub market: &'a MarketProfile,
    pub clock: &'a SessionClock,
}
impl Default for FactorConfig<'_> {
    fn default() -> Self {
        let market = &*crate::session::DEFAULT_MARKET;
        Self {
            mask: FactorMask::ALL,
            enable_lob: true,
            atomic: false,
            big_order_threshold: market.big_order_threshold,
            small_order_threshold: market.small_order_threshold,
            market,
            clock: &crate::session::DEFAULT_CLOCK,
        }
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub struct BarBucket {
    pub trade: TradeBar,
    pub n_orders: u32,
    pub n_cancels: u32,
    pub cancel_vol: i64,
    pub add_vol: i64,
    pub end_bid1: f64,
    pub end_ask1: f64,
    pub end_bid1_vol: i64,
    pub end_ask1_vol: i64,
    pub bucket_ofi_l1: f64,
    pub lob_updates: u32,
    pub spread_bps_sum: f64,
}
impl BarBucket {
    pub fn active(&self) -> bool {
        self.trade.n_trades > 0 || self.n_orders > 0 || self.n_cancels > 0 || self.lob_updates > 0
    }
    pub fn avg_spread_bps(&self) -> f64 {
        safe_div(self.spread_bps_sum, self.lob_updates as f64)
    }
    fn record(&mut self, ctx: &EventContext) {
        let e = ctx.event;
        match e.event_type {
            EVENT_TRADE => self.trade.record(ctx, true),
            EVENT_ADD => {
                self.n_orders += 1;
                self.add_vol += e.volume;
            }
            EVENT_CANCEL => {
                if let Some((volume, _, _)) = ctx.cancellation {
                    self.n_cancels += 1;
                    self.cancel_vol += volume;
                }
            }
            _ => {}
        }
        if let Some(t) = &ctx.lob_transition {
            let snap = t.snapshot;
            self.lob_updates += 1;
            self.spread_bps_sum += t.spread_bps;
            self.bucket_ofi_l1 += t.ofi_l1;
            self.end_bid1 = ctx.config.market.price(snap.bids[0].0);
            self.end_ask1 = ctx.config.market.price(snap.asks[0].0);
            self.end_bid1_vol = snap.bids[0].1;
            self.end_ask1_vol = snap.asks[0].1;
        }
    }
    fn finish(&mut self) {
        self.trade.finish();
        if self.lob_updates == 0 {
            self.end_bid1 = f64::NAN;
            self.end_ask1 = f64::NAN;
            self.bucket_ofi_l1 = f64::NAN;
        }
    }
}

/// Dense for common clocks. Very fine intervals must not force a full
/// day of millisecond bars into RAM for each worker. Sparse slots are
/// recycled too, and sorted only at symbol boundaries (biz_seq orders events).
pub struct Buckets<T> {
    values: Vec<T>,
    sparse: Option<SparseIndex>,
}

#[derive(Default)]
struct SparseIndex {
    slots: rustc_hash::FxHashMap<u32, usize>,
    ordered: Vec<(u32, usize)>,
}

impl<T: Default + Copy> Buckets<T> {
    fn new(len: u32) -> Self {
        let sparse = (len > 100_000).then(SparseIndex::default);
        let values = if sparse.is_none() {
            vec![T::default(); len as usize]
        } else {
            Vec::new()
        };
        Self { values, sparse }
    }
    fn clear(&mut self) {
        if let Some(index) = &mut self.sparse {
            index.slots.clear();
            index.ordered.clear();
            self.values.clear();
        } else {
            self.values.fill(T::default());
        }
    }
    #[inline]
    fn get_mut(&mut self, idx: u32) -> &mut T {
        let slot = if let Some(index) = &mut self.sparse {
            *index.slots.entry(idx).or_insert_with(|| {
                let slot = self.values.len();
                index.ordered.push((idx, slot));
                self.values.push(T::default());
                slot
            })
        } else {
            idx as usize
        };
        &mut self.values[slot]
    }
    fn prepare(&mut self) {
        if let Some(index) = &mut self.sparse {
            index.ordered.sort_unstable_by_key(|&(idx, _)| idx);
        }
    }
    pub fn iter(&self) -> impl Iterator<Item = (u32, &T)> {
        (0..self.values.len()).map(|i| {
            let (idx, slot) = self.sparse.as_ref().map_or((i as u32, i), |s| s.ordered[i]);
            (idx, &self.values[slot])
        })
    }
}

impl<T> std::ops::Index<u32> for Buckets<T> {
    type Output = T;
    fn index(&self, idx: u32) -> &T {
        &self.values[self.sparse.as_ref().map_or(idx as usize, |s| s.slots[&idx])]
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
    pub values: [f64; NUM_FACTORS],
}

pub struct SymbolOutput<'a> {
    pub daily: DailyFactorRow,
    pub bars: Option<&'a Buckets<BarBucket>>,
}

enum Replay {
    Orders(OrderTable),
    Full(Box<LimitOrderBook>),
}

pub struct SymbolAccumulator<'a> {
    pub(crate) symbol_id: u32,
    config: FactorConfig<'a>,
    replay: Replay,
    trades: TradeFlow<'a>,
    orders: OrderFlow,
    lob: LobFactors,
    prev_active: Option<LobSnapshot>,
    n_events: u64,
    n_orders: u64,
    n_cancels: u64,
}

impl<'a> SymbolAccumulator<'a> {
    pub fn new(symbol_id: u32, config: FactorConfig<'a>) -> Self {
        let requirements = OperatorCatalog::requirements(config.mask, config.enable_lob);
        let replay = if requirements.needs_lob {
            Replay::Full(Box::new(LimitOrderBook::for_market(config.market)))
        } else {
            Replay::Orders(OrderTable::default())
        };
        Self {
            symbol_id,
            config,
            replay,
            trades: TradeFlow::new(config, requirements.needs_bar_returns),
            orders: OrderFlow::default(),
            lob: LobFactors::default(),
            prev_active: None,
            n_events: 0,
            n_orders: 0,
            n_cancels: 0,
        }
    }

    pub(crate) fn reset(&mut self, symbol_id: u32) {
        self.symbol_id = symbol_id;
        match &mut self.replay {
            Replay::Orders(table) => table.clear(),
            Replay::Full(book) => book.clear(),
        }
        self.trades.reset();
        self.orders = OrderFlow::default();
        self.lob = LobFactors::default();
        self.prev_active = None;
        self.n_events = 0;
        self.n_orders = 0;
        self.n_cancels = 0;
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
        let bucket_idx = self.config.clock.bucket_index(e.timestamp_ms);
        if bucket_idx.is_none() {
            return Ok(());
        }
        self.n_events += 1;
        self.n_orders += u64::from(e.event_type == EVENT_ADD);
        self.n_cancels += u64::from(e.event_type == EVENT_CANCEL);
        let market = self.config.market;
        let mask = self.config.mask;
        let lob_transition = result
            .snapshot
            .as_ref()
            .filter(|snap| self.prev_active.as_ref() != Some(*snap))
            .map(|snap| {
                let (ofi_l1, weighted_ofi) = self
                    .prev_active
                    .as_ref()
                    .filter(|_| {
                        self.config.atomic
                            || mask.contains(Factor::Ofi1)
                            || mask.contains(Factor::Ofi5)
                    })
                    .map_or((0., 0.), |prev| ofi_step(prev, snap, market));
                self.prev_active = Some(*snap);
                LobTransition {
                    snapshot: snap,
                    ofi_l1,
                    weighted_ofi,
                    spread_bps: snap.spread_bps(market.price_scale),
                }
            });
        let price = market.price(e.price_ticks);
        let qty = market.qty(e.volume);
        let ctx = EventContext {
            event: e,
            is_active: true,
            bucket_idx,
            price,
            qty,
            notional: price * qty * market.contract_multiplier,
            cancellation: result.cancellation,
            pre_trade_mid: result.pre_trade_mid,
            lob_transition,
            config: &self.config,
        };
        self.trades.on_event(&ctx);
        if mask.intersects(FactorMask::ORDER) {
            self.orders.on_event(&ctx);
        }
        if mask.intersects(FactorMask::LOB) {
            self.lob.on_event(&ctx);
        }
        Ok(())
    }

    pub fn finalize(&mut self) -> SymbolOutput<'_> {
        let mut values = [f64::NAN; NUM_FACTORS];
        self.trades.prepare();
        self.trades.finalize(&mut values);
        self.orders.finalize(&mut values);
        self.lob.finalize(&mut values);
        let mut trade = self.trades.bar;
        trade.finish();
        let daily = DailyFactorRow {
            symbol_id: self.symbol_id,
            n_events: self.n_events,
            n_orders: self.n_orders,
            n_cancels: self.n_cancels,
            vwap: self.config.market.vwap(trade.amount, trade.volume),
            trade,
            values,
        };
        SymbolOutput {
            daily,
            bars: self.trades.bars(),
        }
    }
}
