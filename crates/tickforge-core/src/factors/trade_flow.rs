use super::{safe_div, FactorConfig};
use crate::schema::*;
use crate::session::MINUTES;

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
    pub(super) fn record(&mut self, e: &TickEvent, price: f64, amt: f64, big: bool, signed: bool) {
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

type MinuteCloseAmount = [Option<(f64, f64)>; MINUTES];

#[derive(Default)]
pub(super) struct TradeFlow {
    pub bar: TradeBar,
    small_buy: f64,
    small_sell: f64,
    n_buy: u64,
    n_sell: u64,
    // Only needed if minute-return factors are selected without the atomic cache.
    minutes: Option<Box<MinuteCloseAmount>>,
}

impl TradeFlow {
    pub fn new(config: FactorConfig) -> Self {
        let minutes = (!config.atomic && config.needs_returns()).then(|| Box::new([None; MINUTES]));
        Self {
            minutes,
            ..Self::default()
        }
    }

    pub fn record(
        &mut self,
        e: &TickEvent,
        idx: usize,
        config: FactorConfig,
        minute: Option<&mut TradeBar>,
    ) {
        let price = e.price_ticks as f64 * TICK_RMB;
        let amt = price * e.volume as f64;
        let big = amt >= config.big_order_threshold_rmb;
        let mask = config.mask;
        self.bar
            .record(e, price, amt, big, mask.intersects(FactorMask::TRADE));
        if let Some(bar) = minute {
            bar.record(e, price, amt, big, true);
        } else if let Some(minutes) = &mut self.minutes {
            let m = minutes[idx].get_or_insert((price, 0.0));
            m.0 = price;
            m.1 += amt;
        }
        if mask.contains(Factor::Small) && amt < config.small_order_threshold_rmb {
            match e.side {
                SIDE_BID => self.small_buy += amt,
                SIDE_ASK => self.small_sell += amt,
                _ => {}
            }
        }
        if mask.contains(Factor::Count) {
            self.n_buy += u64::from(e.side == SIDE_BID);
            self.n_sell += u64::from(e.side == SIDE_ASK);
        }
    }

    pub fn values(
        &self,
        vwap: f64,
        atomic: Option<&[super::MinuteBucket; MINUTES]>,
        config: FactorConfig,
    ) -> [f64; 8] {
        let b = &self.bar;
        let (vol, amihud) = if !config.needs_returns() {
            (f64::NAN, f64::NAN)
        } else if let Some(minutes) = atomic {
            returns(
                minutes
                    .iter()
                    .filter(|m| m.trade.n_trades > 0)
                    .map(|m| (m.trade.close, m.trade.amount)),
            )
        } else {
            returns(
                self.minutes
                    .iter()
                    .flat_map(|m| m.iter().flatten().copied()),
            )
        };
        [
            safe_div(b.close - vwap, vwap),
            safe_div(b.active_buy_amt, b.amount),
            safe_div(b.active_buy_amt - b.active_sell_amt, b.amount),
            safe_div(b.big_buy_amt - b.big_sell_amt, b.amount),
            safe_div(self.small_buy - self.small_sell, b.amount),
            safe_div(
                self.n_buy as f64 - self.n_sell as f64,
                (self.n_buy + self.n_sell) as f64,
            ),
            vol,
            amihud,
        ]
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
