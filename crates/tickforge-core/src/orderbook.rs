use crate::{
    market::{MarketProfile, MAX_LOB_DEPTH},
    schema::*,
    Error, Result,
};
use rustc_hash::FxHashMap;
use std::collections::{hash_map::Entry, BTreeMap};

#[derive(Clone, Copy, Debug)]
pub struct OrderEntry {
    pub side: u8,
    pub price_ticks: i32,
    pub remaining_vol: i64,
    pub add_ts_ms: i64,
    pub resting: bool,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct LobSnapshot {
    pub bids: [(i32, i64); MAX_LOB_DEPTH],
    pub asks: [(i32, i64); MAX_LOB_DEPTH],
}

impl LobSnapshot {
    pub fn mid(&self, price_scale: f64) -> f64 {
        0.5 * (self.bids[0].0 as f64 + self.asks[0].0 as f64) * price_scale
    }
    pub fn qi_l1(&self) -> f64 {
        let (b, a) = (self.bids[0].1 as f64, self.asks[0].1 as f64);
        (b - a) / (b + a)
    }
    pub fn spread_bps(&self, price_scale: f64) -> f64 {
        let (b, a) = (
            self.bids[0].0 as f64 * price_scale,
            self.asks[0].0 as f64 * price_scale,
        );
        (a - b) / (0.5 * (a + b)) * 1e4
    }
}

pub type Cancellation = (i64, u8, Option<i64>);

#[derive(Default, Debug)]
pub struct EventResult {
    pub cancellation: Option<Cancellation>,
    pub pre_trade_mid: Option<f64>,
    /// Valid post-event snapshot only. Locked and crossed states return None.
    pub snapshot: Option<LobSnapshot>,
}

/// The same order mutations drive both replay modes. The no-op price callback
/// in table-only mode is monomorphized away.
#[derive(Default)]
pub struct OrderTable(FxHashMap<u64, OrderEntry>);

impl OrderTable {
    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }

    pub fn get(&self, id: u64) -> Option<&OrderEntry> {
        self.0.get(&id)
    }

    #[inline]
    fn reduce(
        &mut self,
        id: u64,
        volume: i64,
        update: &mut impl FnMut(u8, i32, i64),
    ) -> Option<(OrderEntry, i64)> {
        let entry = self.0.get_mut(&id)?;
        let dec = volume.min(entry.remaining_vol);
        entry.remaining_vol -= dec;
        let order = *entry;
        if order.resting {
            update(order.side, order.price_ticks, -dec);
        }
        if order.remaining_vol == 0 {
            self.0.remove(&id);
        }
        Some((order, dec))
    }

    #[inline]
    fn mutate(
        &mut self,
        e: &TickEvent,
        mut update: impl FnMut(u8, i32, i64),
    ) -> Result<Option<Cancellation>> {
        match e.event_type {
            EVENT_ADD => {
                let Entry::Vacant(slot) = self.0.entry(e.order_id) else {
                    return Err(Error::Invalid(format!(
                        "Duplicate active order_id {} for symbol {}",
                        e.order_id, e.symbol_id
                    )));
                };
                let resting = e.order_type == ORDER_LIMIT;
                slot.insert(OrderEntry {
                    resting,
                    side: e.side,
                    price_ticks: e.price_ticks,
                    remaining_vol: e.volume,
                    add_ts_ms: e.timestamp_ms,
                });
                if resting {
                    update(e.side, e.price_ticks, e.volume);
                }
            }
            EVENT_CANCEL => {
                let request = if e.volume > 0 { e.volume } else { i64::MAX };
                return Ok(Some(match self.reduce(e.order_id, request, &mut update) {
                    Some((order, actual)) => (
                        actual,
                        order.side,
                        Some((e.timestamp_ms - order.add_ts_ms).max(0)),
                    ),
                    None => (e.volume.max(0), e.side, None),
                }));
            }
            EVENT_TRADE => {
                self.reduce(e.bid_order_id, e.volume, &mut update);
                self.reduce(e.ask_order_id, e.volume, &mut update);
            }
            _ => {}
        }
        Ok(None)
    }

    #[inline]
    pub fn apply(&mut self, e: &TickEvent) -> Result<Option<Cancellation>> {
        self.mutate(e, |_, _, _| {})
    }
}

/// Keep the best prices in rank order. Most mutations hit these few levels
/// and require no tree lookup. An evicted level stays live in the tail and
/// is promoted when a better price empties.
#[derive(Default)]
struct BookSide<const BID: bool> {
    top: [(i32, i64); MAX_LOB_DEPTH],
    tail: BTreeMap<i32, i64>,
}

impl<const BID: bool> BookSide<BID> {
    fn clear(&mut self) {
        self.top.fill((0, 0));
        self.tail.clear();
    }

    #[inline]
    fn update(&mut self, depth: usize, price: i32, delta: i64) {
        let top = &mut self.top[..depth];
        for i in 0..depth {
            let (current, volume) = top[i];
            if current == price {
                let remaining = volume + delta;
                if remaining > 0 {
                    top[i].1 = remaining;
                } else {
                    top.copy_within(i + 1.., i);
                    top[depth - 1] = if BID {
                        self.tail.pop_last()
                    } else {
                        self.tail.pop_first()
                    }
                    .unwrap_or_default();
                }
                return;
            }
            if current == 0
                || (if BID {
                    price > current
                } else {
                    price < current
                })
            {
                debug_assert!(delta > 0);
                let (last, vol) = top[depth - 1];
                if last != 0 {
                    self.tail.insert(last, vol);
                }
                top.copy_within(i..depth - 1, i + 1);
                top[i] = (price, delta);
                return;
            }
        }
        let total = self.tail.entry(price).or_default();
        *total += delta;
        if *total == 0 {
            self.tail.remove(&price);
        }
    }
}

pub struct LimitOrderBook {
    price_scale: f64,
    depth: usize,
    orders: OrderTable,
    bids: BookSide<true>,
    asks: BookSide<false>,
    pub last_valid_snap: Option<LobSnapshot>,
}

impl Default for LimitOrderBook {
    fn default() -> Self {
        Self::new()
    }
}

impl LimitOrderBook {
    pub fn new() -> Self {
        Self::for_market(&crate::session::DEFAULT_MARKET)
    }
    pub fn for_market(market: &MarketProfile) -> Self {
        Self {
            price_scale: market.price_scale,
            depth: market.lob_depth,
            orders: OrderTable::default(),
            bids: BookSide::default(),
            asks: BookSide::default(),
            last_valid_snap: None,
        }
    }
    pub(crate) fn clear(&mut self) {
        self.orders.clear();
        self.bids.clear();
        self.asks.clear();
        self.last_valid_snap = None;
    }
    pub fn order(&self, id: u64) -> Option<&OrderEntry> {
        self.orders.get(id)
    }

    pub fn apply(&mut self, e: &TickEvent) -> Result<EventResult> {
        let pre_trade_mid = if e.event_type == EVENT_TRADE {
            self.last_valid_snap
                .as_ref()
                .map(|s| s.mid(self.price_scale))
        } else {
            None
        };
        let cancellation = self.orders.mutate(e, |side, price, delta| match side {
            SIDE_BID => self.bids.update(self.depth, price, delta),
            SIDE_ASK => self.asks.update(self.depth, price, delta),
            _ => {}
        })?;
        let snapshot = self.extract_valid_snapshot();
        if snapshot.is_some() {
            self.last_valid_snap = snapshot;
        }
        Ok(EventResult {
            cancellation,
            pre_trade_mid,
            snapshot,
        })
    }

    pub fn extract_valid_snapshot(&self) -> Option<LobSnapshot> {
        let bid = self.bids.top[0].0;
        if bid == 0 || bid >= self.asks.top[0].0 {
            return None;
        }
        Some(LobSnapshot {
            bids: self.bids.top,
            asks: self.asks.top,
        })
    }
}

/// Cont–Kukanov–Stoikov flow at each rank, including appearing/disappearing levels.
pub fn ofi_levels(prev: &LobSnapshot, curr: &LobSnapshot) -> [f64; MAX_LOB_DEPTH] {
    std::array::from_fn(|k| ofi_level(prev, curr, k))
}

#[inline]
fn ofi_level(prev: &LobSnapshot, curr: &LobSnapshot, k: usize) -> f64 {
    let (bp, bv) = prev.bids[k];
    let (bq, bw) = curr.bids[k];
    // Missing levels are (0, 0). A new bid always improves on zero,
    // whereas a missing ask sorts behind every positive ask.
    let e_b = if bq == bp {
        bw - bv
    } else if bq > bp {
        bw
    } else {
        -bv
    };
    let (ap, av) = prev.asks[k];
    let (aq, aw) = curr.asks[k];
    let e_a = if aq == ap {
        aw - av
    } else if ap == 0 || (aq > 0 && aq < ap) {
        aw
    } else {
        -av
    };
    e_b as f64 - e_a as f64
}

#[inline]
pub fn ofi_step(prev: &LobSnapshot, curr: &LobSnapshot, market: &MarketProfile) -> (f64, f64) {
    let l1 = ofi_level(prev, curr, 0);
    let mut weighted = l1 * market.ofi_weights[0];
    for (k, &weight) in market
        .ofi_weights
        .iter()
        .take(market.lob_depth)
        .enumerate()
        .skip(1)
    {
        weighted += ofi_level(prev, curr, k) * weight;
    }
    (l1, weighted)
}
