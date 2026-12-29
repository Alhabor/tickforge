use crate::{schema::*, Error, Result};
use rustc_hash::FxHashMap;
use std::collections::{btree_map, BTreeMap};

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
    pub bids: [(i32, i64); 5],
    pub asks: [(i32, i64); 5],
}

impl LobSnapshot {
    pub fn mid(&self) -> f64 {
        0.5 * (self.bids[0].0 as f64 + self.asks[0].0 as f64) * TICK_RMB
    }
    pub fn qi_l1(&self) -> f64 {
        let (b, a) = (self.bids[0].1 as f64, self.asks[0].1 as f64);
        (b - a) / (b + a)
    }
    pub fn spread_bps(&self) -> f64 {
        let (b, a) = (
            self.bids[0].0 as f64 * TICK_RMB,
            self.asks[0].0 as f64 * TICK_RMB,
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
                if self.0.contains_key(&e.order_id) {
                    return Err(Error::Invalid(format!(
                        "Duplicate active order_id {} for symbol {}",
                        e.order_id, e.symbol_id
                    )));
                }
                let resting = e.order_type == ORDER_LIMIT;
                self.0.insert(
                    e.order_id,
                    OrderEntry {
                        resting,
                        side: e.side,
                        price_ticks: e.price_ticks,
                        remaining_vol: e.volume,
                        add_ts_ms: e.timestamp_ms,
                    },
                );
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

#[derive(Default)]
pub struct LimitOrderBook {
    orders: OrderTable,
    bids: BTreeMap<i32, i64>,
    asks: BTreeMap<i32, i64>,
    pub last_valid_snap: Option<LobSnapshot>,
}

impl LimitOrderBook {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn order(&self, id: u64) -> Option<&OrderEntry> {
        self.orders.get(id)
    }

    pub fn apply(&mut self, e: &TickEvent) -> Result<EventResult> {
        let pre_trade_mid = if e.event_type == EVENT_TRADE {
            self.last_valid_snap.as_ref().map(LobSnapshot::mid)
        } else {
            None
        };
        let cancellation = self.orders.mutate(e, |side, price, delta| {
            let levels = match side {
                SIDE_BID => &mut self.bids,
                SIDE_ASK => &mut self.asks,
                _ => return,
            };
            match levels.entry(price) {
                btree_map::Entry::Vacant(slot) => {
                    if delta > 0 {
                        slot.insert(delta);
                    }
                }
                btree_map::Entry::Occupied(mut slot) => {
                    *slot.get_mut() += delta;
                    if *slot.get() <= 0 {
                        slot.remove();
                    }
                }
            }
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
        if self.bids.last_key_value()?.0 >= self.asks.first_key_value()?.0 {
            return None;
        }
        let mut snap = LobSnapshot::default();
        for (slot, (&p, &v)) in snap.bids.iter_mut().zip(self.bids.iter().rev()) {
            *slot = (p, v);
        }
        for (slot, (&p, &v)) in snap.asks.iter_mut().zip(&self.asks) {
            *slot = (p, v);
        }
        Some(snap)
    }
}

/// Cont–Kukanov–Stoikov flow at each rank, including appearing/disappearing levels.
pub fn ofi_levels(prev: &LobSnapshot, curr: &LobSnapshot) -> [f64; 5] {
    std::array::from_fn(|k| {
        let (bp, bv) = prev.bids[k];
        let (bq, bw) = curr.bids[k];
        let e_b = if bp > 0 && bq > 0 {
            if bq > bp {
                bw
            } else if bq == bp {
                bw - bv
            } else {
                -bv
            }
        } else if bq > 0 {
            bw
        } else if bp > 0 {
            -bv
        } else {
            0
        };
        let (ap, av) = prev.asks[k];
        let (aq, aw) = curr.asks[k];
        let e_a = if ap > 0 && aq > 0 {
            if aq < ap {
                aw
            } else if aq == ap {
                aw - av
            } else {
                -av
            }
        } else if aq > 0 {
            aw
        } else if ap > 0 {
            -av
        } else {
            0
        };
        (e_b - e_a) as f64
    })
}

pub fn ofi_step(prev: &LobSnapshot, curr: &LobSnapshot) -> (f64, f64) {
    let flows = ofi_levels(prev, curr);
    let weighted = flows
        .iter()
        .zip([1.0, 0.8, 0.6, 0.4, 0.2])
        .map(|(flow, w)| flow * w)
        .sum();
    (flows[0], weighted)
}
