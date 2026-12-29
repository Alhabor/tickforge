use super::{safe_div, MinuteBucket};
use crate::{
    orderbook::{ofi_step, LobSnapshot},
    schema::*,
};

#[derive(Default)]
pub(super) struct LobFactors {
    prev_continuous_snap: Option<LobSnapshot>,
    samples: u64,
    ofi1: f64,
    ofi1_abs: f64,
    ofi5: f64,
    ofi5_abs: f64,
    queue: f64,
    depth: f64,
    micro: f64,
    quoted: f64,
    slope: f64,
    effective: f64,
    effective_vol: f64,
}

impl LobFactors {
    pub fn trade(&mut self, e: &TickEvent, mid: f64) {
        if mid > 0.0 {
            let eff = 2.0 * (e.price_ticks as f64 * TICK_RMB - mid).abs() / mid * 1e4;
            self.effective += eff * e.volume as f64;
            self.effective_vol += e.volume as f64;
        }
    }
    pub fn sample(
        &mut self,
        snap: LobSnapshot,
        mut minute: Option<&mut MinuteBucket>,
        mask: FactorMask,
    ) {
        if let Some(prev) = &self.prev_continuous_snap {
            if prev == &snap {
                return;
            }
            if minute.is_some() || mask.contains(Factor::Ofi1) || mask.contains(Factor::Ofi5) {
                let (l1, l5) = ofi_step(prev, &snap);
                self.ofi1 += l1;
                self.ofi1_abs += l1.abs();
                self.ofi5 += l5;
                self.ofi5_abs += l5.abs();
                if let Some(m) = &mut minute {
                    m.minute_ofi_l1 += l1;
                }
            }
        }
        self.samples += 1;
        let (bp, bv) = (snap.bids[0].0 as f64 * TICK_RMB, snap.bids[0].1 as f64);
        let (ap, av) = (snap.asks[0].0 as f64 * TICK_RMB, snap.asks[0].1 as f64);
        if mask.contains(Factor::Queue) {
            self.queue += snap.qi_l1();
        }
        if mask.contains(Factor::Depth) || mask.contains(Factor::Slope) {
            let b5: f64 = snap.bids.iter().map(|l| l.1 as f64).sum();
            let a5: f64 = snap.asks.iter().map(|l| l.1 as f64).sum();
            self.depth += (b5 - a5) / (b5 + a5);
            self.slope += bv / b5 - av / a5;
        }
        if mask.contains(Factor::Microprice) {
            let mid = 0.5 * (bp + ap);
            let micro = (bp * av + ap * bv) / (bv + av);
            self.micro += (micro - mid) / mid * 1e4;
        }
        let spread = snap.spread_bps();
        self.quoted += spread;
        if let Some(m) = minute {
            m.lob_updates += 1;
            m.spread_bps_sum += spread;
            m.end_bid1 = bp;
            m.end_ask1 = ap;
            m.end_bid1_vol = snap.bids[0].1;
            m.end_ask1_vol = snap.asks[0].1;
        }
        self.prev_continuous_snap = Some(snap);
    }
    pub fn values(&self) -> [f64; 8] {
        let n = self.samples as f64;
        [
            safe_div(self.ofi1, self.ofi1_abs),
            safe_div(self.ofi5, self.ofi5_abs),
            safe_div(self.queue, n),
            safe_div(self.depth, n),
            safe_div(self.micro, n),
            safe_div(self.quoted, n),
            safe_div(self.effective, self.effective_vol),
            safe_div(self.slope, n),
        ]
    }
}
