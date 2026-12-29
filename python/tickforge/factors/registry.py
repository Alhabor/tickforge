"""Stage 1 catalog and extensible Stage 2 aggregation functions."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import polars as pl

FACTOR_DESCRIPTIONS = {
    "vwap_dev": "Close relative to continuous-session VWAP, minus one",
    "active_buy_ratio": "Active buy amount / turnover",
    "net_inflow_ratio": "Active buy less active sell amount / turnover",
    "big_order_net_ratio": "Net large trade amount / turnover",
    "small_order_net_ratio": "Net small trade amount / turnover",
    "trade_count_imbalance": "Net / total directional trade count",
    "realized_vol_1m": "Root sum of squared log returns between active minutes",
    "amihud_illiq": "Mean absolute minute log return per million RMB traded",
    "order_imbalance_amt": "Bid less ask placement amount / all placement amount",
    "cancel_rate_vol": "Cancelled shares / submitted shares",
    "bid_cancel_rate": "Cancelled / submitted bid shares",
    "ask_cancel_rate": "Cancelled / submitted ask shares",
    "cancel_imbalance": "Bid less ask cancelled shares / cancelled shares",
    "mean_cancel_latency_ms": "Mean time to cancellation for matched orders (ms)",
    "ofi_l1_norm": "Net / absolute best-level order flow imbalance",
    "ofi_l5_norm": "Net / absolute weighted five-level order flow imbalance",
    "queue_imbalance_l1": "Mean best-level queue imbalance",
    "depth_imbalance_l5": "Mean five-level depth imbalance",
    "microprice_bias_bps": "Mean microprice premium to midpoint (bps)",
    "rel_quoted_spread_bps": "Mean quoted spread relative to midpoint (bps)",
    "effective_spread_bps": "Volume-weighted effective spread vs pre-trade midpoint (bps)",
    "book_depth_slope": "Mean bid minus ask fraction of five-level depth at best price",
}
ALL_BUILTIN_FACTORS = list(FACTOR_DESCRIPTIONS)
FACTOR_GROUPS = {
    "trade_flow": ALL_BUILTIN_FACTORS[:8],
    "order_flow": ALL_BUILTIN_FACTORS[8:14],
    "lob": ALL_BUILTIN_FACTORS[14:],
}


def get_stage1_catalog() -> list[dict[str, Any]]:
    try:
        from tickforge._core import list_builtin_factors
    except ImportError:
        return [
            dict(
                name=name,
                group=group,
                requires_lob=group == "lob",
                description=FACTOR_DESCRIPTIONS[name],
            )
            for group, names in FACTOR_GROUPS.items()
            for name in names
        ]
    return list_builtin_factors()


def expand_factors(names: Sequence[str] | None) -> list[str]:
    """Accept factor names, family names or 'all', preserving canonical order."""
    if names is None:
        return ALL_BUILTIN_FACTORS.copy()
    selected = set()
    for name in names:
        if name == "all":
            selected.update(ALL_BUILTIN_FACTORS)
        elif name in FACTOR_GROUPS:
            selected.update(FACTOR_GROUPS[name])
        elif name in FACTOR_DESCRIPTIONS:
            selected.add(name)
        else:
            raise ValueError(f"Unknown Stage 1 factor or group: {name}")
    if not selected:
        raise ValueError("Select at least one Stage 1 factor")
    return [name for name in ALL_BUILTIN_FACTORS if name in selected]


FactorFn = Callable[[pl.DataFrame | None, pl.DataFrame], pl.Expr | pl.DataFrame]


@dataclass(frozen=True)
class Stage2Factor:
    name: str
    description: str
    requires_atomic_1m: bool
    func: FactorFn


STAGE2_REGISTRY: dict[str, Stage2Factor] = {}


def stage2_factor(
    name: str, description: str, requires_atomic_1m: bool = True
) -> Callable[[FactorFn], FactorFn]:
    """Register fn(atomic_1m, daily) returning an expression or a keyed frame.

    Expressions aggregate minute rows per (date, symbol_id), or run row-wise
    on daily when requires_atomic_1m=False. Frames must contain both keys and
    the named output column. Register before loading the pipeline config.
    """

    def register(fn: FactorFn) -> FactorFn:
        if not name or name in STAGE2_REGISTRY or name in FACTOR_DESCRIPTIONS:
            raise ValueError(f"Invalid or duplicate factor name: {name!r}")
        STAGE2_REGISTRY[name] = Stage2Factor(name, description, requires_atomic_1m, fn)
        return fn

    return register


def _ratio(num: pl.Expr, den: pl.Expr) -> pl.Expr:
    return pl.when(den.abs() > 1e-12).then(num / den)


_minute = pl.col("minute_idx")
_tail = _minute >= 207
_net = pl.col("active_buy_amt") - pl.col("active_sell_amt")
_active = pl.col("n_trades") > 0


@stage2_factor("open_30m_ofi_ratio", "Net / absolute minute L1 OFI in buckets 0–29")
def open_30m_ofi_ratio(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    ofi = pl.col("minute_ofi_l1")
    flow = ofi.filter((_minute < 30) & ofi.is_finite())
    return _ratio(flow.sum(), flow.abs().sum())


@stage2_factor("tail_30m_net_inflow", "Net active turnover in buckets 207–236 (RMB)")
def tail_30m_net_inflow(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    return _net.filter(_tail).sum()


@stage2_factor("am_pm_flow_diff", "Morning minus afternoon net active turnover ratios")
def am_pm_flow_diff(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    def session(mask: pl.Expr) -> pl.Expr:
        return _ratio(_net.filter(mask).sum(), pl.col("amount").filter(mask).sum())

    return session(_minute < 120) - session(_minute >= 120)


@stage2_factor("intraday_vol_skew", "Adjusted skewness of active-minute log returns")
def intraday_vol_skew(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    return pl.col("close").filter(_active).log().diff().skew(bias=False)


@stage2_factor("price_vol_corr_1m", "Pearson correlation of close and volume across active minutes")
def price_vol_corr_1m(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    return pl.corr(pl.col("close").filter(_active), pl.col("volume").filter(_active))


@stage2_factor("big_order_close_tilt", "Last 30 minutes minus full-day net large trade ratios")
def big_order_close_tilt(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    big = pl.col("big_buy_amt") - pl.col("big_sell_amt")
    amt = pl.col("amount")
    return _ratio(big.filter(_tail).sum(), amt.filter(_tail).sum()) - _ratio(big.sum(), amt.sum())


@stage2_factor("spread_vol_ratio", "Mean minute spread / realized volatility, both in bps")
def spread_vol_ratio(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    returns = pl.col("close").filter(_active).log().diff()
    return _ratio(pl.col("avg_spread_bps").fill_nan(None).mean(), returns.pow(2).sum().sqrt() * 1e4)


@stage2_factor(
    "smart_money_imbalance", "Net flow ratio in top quintile by absolute bar return / √volume"
)
def smart_money_imbalance(atomic: pl.DataFrame | None, daily: pl.DataFrame) -> pl.Expr:
    change = (pl.col("close") / pl.col("open") - 1).abs()
    score = pl.when(_active).then(_ratio(change, pl.col("volume").sqrt())).fill_nan(None)
    smart = score >= score.quantile(0.8)
    return _ratio(_net.filter(smart).sum(), pl.col("amount").filter(smart).sum())


BUILTIN_STAGE2_FACTORS = tuple(STAGE2_REGISTRY)
LOB_STAGE2_FACTORS = {"open_30m_ofi_ratio", "spread_vol_ratio"}
