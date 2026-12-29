use super::{safe_div, BarBucket, Buckets, EventContext, FactorConfig, StreamOperator};
use crate::{market::MarketProfile, schema::*};

#[derive(Clone, Copy, Debug, Default)]
pub struct TradeBar {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: i64,
    pub amount: f64,
    pub active_buy_amt: f64,
    pub active_sell_amt: f64,
    pub big_buy_amt: f64,
    pub big_sell_amt: f64,
    pub n_trades: u64,
}

impl TradeBar {
    pub(super) fn record(&mut self, ctx: &EventContext, signed: bool) {
        let (e, price, amt) = (ctx.event, ctx.price, ctx.notional);
        let big = amt >= ctx.config.big_order_threshold;
        if self.n_trades == 0 {
            self.open = price;
            self.high = price;
            self.low = price;
        } else {
            self.high = self.high.max(price);
            self.low = self.low.min(price);
        }
        self.n_trades += 1;
        self.close = price;
        self.volume += e.volume;
        self.amount += amt;
        if signed {
            match e.side {
                SIDE_BID => {
                    self.active_buy_amt += amt;
                    if big {
                        self.big_buy_amt += amt;
                    }
                }
                SIDE_ASK => {
                    self.active_sell_amt += amt;
                    if big {
                        self.big_sell_amt += amt;
                    }
                }
                _ => {}
            }
        }
    }

    pub(super) fn finish(&mut self) {
        if self.n_trades == 0 {
            self.open = f64::NAN;
            self.high = f64::NAN;
            self.low = f64::NAN;
            self.close = f64::NAN;
        }
    }
}

#[derive(Default)]
struct SignedTrades {
    small_buy: f64,
    small_sell: f64,
    n_buy: u64,
    n_sell: u64,
}

pub(super) struct TradeFlow<'a> {
    pub bar: TradeBar,
    signed: SignedTrades,
    market: &'a MarketProfile,
    needs_returns: bool,
    atomic: Option<Buckets<BarBucket>>,
    closes: Option<Buckets<Option<(f64, f64)>>>,
}

impl<'a> TradeFlow<'a> {
    pub fn new(config: FactorConfig<'a>, needs_returns: bool) -> Self {
        let len = config.clock.total_buckets();
        Self {
            market: config.market,
            needs_returns,
            bar: TradeBar::default(),
            signed: SignedTrades::default(),
            atomic: config.atomic.then(|| Buckets::new(len)),
            closes: (!config.atomic && needs_returns).then(|| Buckets::new(len)),
        }
    }

    pub fn reset(&mut self) {
        self.bar = TradeBar::default();
        self.signed = SignedTrades::default();
        if let Some(bars) = &mut self.atomic {
            bars.clear();
        }
        if let Some(closes) = &mut self.closes {
            closes.clear();
        }
    }

    pub fn prepare(&mut self) {
        if let Some(bars) = &mut self.atomic {
            bars.prepare();
            for b in &mut bars.values {
                b.finish();
            }
        }
        if let Some(closes) = &mut self.closes {
            closes.prepare();
        }
    }

    pub fn bars(&self) -> Option<&Buckets<BarBucket>> {
        self.atomic.as_ref()
    }
}

impl StreamOperator for TradeFlow<'_> {
    #[inline]
    fn on_event(&mut self, ctx: &EventContext) {
        let Some(idx) = ctx.bucket_idx else { return };
        if let Some(bars) = &mut self.atomic {
            bars.get_mut(idx).record(ctx);
        }
        let e = ctx.event;
        if e.event_type != EVENT_TRADE {
            return;
        }
        let mask = ctx.config.mask;
        self.bar.record(ctx, mask.intersects(FactorMask::TRADE));
        if let Some(closes) = &mut self.closes {
            let m = closes.get_mut(idx).get_or_insert((ctx.price, 0.0));
            m.0 = ctx.price;
            m.1 += ctx.notional;
        }
        if mask.contains(Factor::Small) && ctx.notional < ctx.config.small_order_threshold {
            match e.side {
                SIDE_BID => self.signed.small_buy += ctx.notional,
                SIDE_ASK => self.signed.small_sell += ctx.notional,
                _ => {}
            }
        }
        if mask.contains(Factor::Count) {
            self.signed.n_buy += u64::from(e.side == SIDE_BID);
            self.signed.n_sell += u64::from(e.side == SIDE_ASK);
        }
    }

    fn finalize(&self, out: &mut [f64; NUM_FACTORS]) {
        let b = &self.bar;
        let vwap = self.market.vwap(b.amount, b.volume);
        let (vol, amihud) = if !self.needs_returns {
            (f64::NAN, f64::NAN)
        } else if let Some(bars) = &self.atomic {
            returns(
                bars.iter()
                    .filter(|(_, m)| m.trade.n_trades > 0)
                    .map(|(_, m)| (m.trade.close, m.trade.amount)),
            )
        } else {
            returns(
                self.closes
                    .iter()
                    .flat_map(|c| c.iter().filter_map(|(_, v)| *v)),
            )
        };
        out[..8].copy_from_slice(&[
            safe_div(b.close - vwap, vwap),
            safe_div(b.active_buy_amt, b.amount),
            safe_div(b.active_buy_amt - b.active_sell_amt, b.amount),
            safe_div(b.big_buy_amt - b.big_sell_amt, b.amount),
            safe_div(self.signed.small_buy - self.signed.small_sell, b.amount),
            safe_div(
                self.signed.n_buy as f64 - self.signed.n_sell as f64,
                (self.signed.n_buy + self.signed.n_sell) as f64,
            ),
            vol,
            amihud,
        ]);
    }
}

fn returns(mut active: impl Iterator<Item = (f64, f64)>) -> (f64, f64) {
    let Some((mut prev, _)) = active.next() else {
        return (f64::NAN, f64::NAN);
    };
    let (mut squared, mut impact, mut count) = (0.0, 0.0, 0);
    for (price, amt) in active {
        let r = (price / prev).ln();
        squared += r * r;
        impact += r.abs() / (amt * 1e-6 + super::EPS);
        count += 1;
        prev = price;
    }
    if count == 0 {
        (f64::NAN, f64::NAN)
    } else {
        (squared.sqrt(), impact / count as f64)
    }
}
