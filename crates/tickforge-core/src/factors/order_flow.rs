use super::{safe_div, EventContext, StreamOperator};
use crate::{orderbook::Cancellation, schema::*};

#[derive(Default)]
struct SideFlow {
    add_amt: f64,
    add_vol: i64,
    cancel_vol: i64,
}
#[derive(Default)]
pub(super) struct OrderFlow {
    bid: SideFlow,
    ask: SideFlow,
    latency_sum: f64,
    latency_count: u64,
}

impl StreamOperator for OrderFlow {
    #[inline]
    fn on_event(&mut self, ctx: &EventContext) {
        let e = ctx.event;
        if let Some(c) = ctx.cancellation {
            self.cancel(c);
        }
        if e.event_type != EVENT_ADD {
            return;
        }
        let flow = match e.side {
            SIDE_BID => &mut self.bid,
            SIDE_ASK => &mut self.ask,
            _ => return,
        };
        flow.add_amt += ctx.notional;
        flow.add_vol += e.volume;
    }
    fn finalize(&self, out: &mut [f64; NUM_FACTORS]) {
        let (b, a) = (&self.bid, &self.ask);
        let cancelled = (b.cancel_vol + a.cancel_vol) as f64;
        out[8..14].copy_from_slice(&[
            safe_div(b.add_amt - a.add_amt, b.add_amt + a.add_amt),
            safe_div(cancelled, (b.add_vol + a.add_vol) as f64),
            safe_div(b.cancel_vol as f64, b.add_vol as f64),
            safe_div(a.cancel_vol as f64, a.add_vol as f64),
            safe_div((b.cancel_vol - a.cancel_vol) as f64, cancelled),
            safe_div(self.latency_sum, self.latency_count as f64),
        ]);
    }
}

impl OrderFlow {
    fn cancel(&mut self, (volume, side, latency): Cancellation) {
        match side {
            SIDE_BID => self.bid.cancel_vol += volume,
            SIDE_ASK => self.ask.cancel_vol += volume,
            _ => {}
        }
        if let Some(ms) = latency {
            self.latency_sum += ms as f64;
            self.latency_count += 1;
        }
    }
}
