"""Independent Stage-1 implementations. Keep the oracle independent of the native registry."""

from math import isfinite

from ..market import MarketProfile

CORE_COLUMNS = [
    "date",
    "symbol_id",
    "n_events",
    "n_trades",
    "n_orders",
    "n_cancels",
    "open",
    "high",
    "low",
    "close",
    "total_volume",
    "total_amount",
    "vwap",
]

TRADE_FACTORS = [
    "vwap_dev",
    "active_buy_ratio",
    "net_inflow_ratio",
    "big_order_net_ratio",
    "small_order_net_ratio",
    "trade_count_imbalance",
    "realized_vol_1m",
    "amihud_illiq",
]
ORDER_FACTORS = [
    "order_imbalance_amt",
    "cancel_rate_vol",
    "bid_cancel_rate",
    "ask_cancel_rate",
    "cancel_imbalance",
    "mean_cancel_latency_ms",
]
LOB_FACTORS = [
    "ofi_l1_norm",
    "ofi_l5_norm",
    "queue_imbalance_l1",
    "depth_imbalance_l5",
    "microprice_bias_bps",
    "rel_quoted_spread_bps",
    "effective_spread_bps",
    "book_depth_slope",
]
ALL_BUILTIN_FACTORS = TRADE_FACTORS + ORDER_FACTORS + LOB_FACTORS


def _thresholds(
    market: MarketProfile, big: float | None, small: float | None
) -> tuple[float, float]:
    big = market.big_order_threshold if big is None else big
    small = market.small_order_threshold if small is None else small
    if not all(isfinite(x) and x >= 0 for x in (big, small)):
        raise ValueError("Order thresholds must be finite and nonnegative")
    return big, small
