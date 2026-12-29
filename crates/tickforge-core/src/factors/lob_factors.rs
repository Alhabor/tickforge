use super::{safe_div, EventContext, StreamOperator};
use crate::schema::*;

#[derive(Default)]
pub(super) struct LobFactors {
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

impl StreamOperator for LobFactors {
    #[inline]
    fn on_event(&mut self, ctx: &EventContext) {
        let mask = ctx.config.mask;
        if let Some(mid) = ctx.pre_trade_mid.filter(|&mid| mid > 0.) {
            let eff = 2.0 * (ctx.price - mid).abs() / mid * 1e4;
            self.effective += eff * ctx.event.volume as f64;
            self.effective_vol += ctx.event.volume as f64;
        }
        let Some(t) = &ctx.lob_transition else {
            return;
        };
        let snap = t.snapshot;
        self.ofi1 += t.ofi_l1;
        self.ofi1_abs += t.ofi_l1.abs();
        self.ofi5 += t.weighted_ofi;
        self.ofi5_abs += t.weighted_ofi.abs();
        self.quoted += t.spread_bps;
        let market = ctx.config.market;
        self.samples += 1;
        let (bp, bv) = (
            snap.bids[0].0 as f64 * market.price_scale,
            snap.bids[0].1 as f64,
        );
        let (ap, av) = (
            snap.asks[0].0 as f64 * market.price_scale,
            snap.asks[0].1 as f64,
        );
        if mask.contains(Factor::Queue) {
            self.queue += snap.qi_l1();
        }
        if mask.contains(Factor::Depth) || mask.contains(Factor::Slope) {
            // Snapshot levels beyond the configured depth are zero padded.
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
    }
    fn finalize(&self, out: &mut [f64; NUM_FACTORS]) {
        let n = self.samples as f64;
        out[14..].copy_from_slice(&[
            safe_div(self.ofi1, self.ofi1_abs),
            safe_div(self.ofi5, self.ofi5_abs),
            safe_div(self.queue, n),
            safe_div(self.depth, n),
            safe_div(self.micro, n),
            safe_div(self.quoted, n),
            safe_div(self.effective, self.effective_vol),
            safe_div(self.slope, n),
        ]);
    }
}
