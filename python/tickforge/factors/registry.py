"""Stage 1 catalog and extensible Stage 2 aggregation functions."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from inspect import signature
from typing import Any

import polars as pl

from ..contracts import Stage2FactorProtocol
from ..market import MarketProfile

FACTOR_DESCRIPTIONS = {
    "vwap_dev": "Close relative to continuous-session VWAP, minus one",
    "active_buy_ratio": "Active buy amount / turnover",
    "net_inflow_ratio": "Active buy less active sell amount / turnover",
    "big_order_net_ratio": "Net large trade amount / turnover",
    "small_order_net_ratio": "Net small trade amount / turnover",
    "trade_count_imbalance": "Net / total directional trade count",
    "realized_vol_1m": "Root sum of squared log returns between active bars",
    "amihud_illiq": "Mean absolute bar log return per million quote units traded",
    "order_imbalance_amt": "Bid less ask placement amount / all placement amount",
    "cancel_rate_vol": "Cancelled volume / submitted volume",
    "bid_cancel_rate": "Cancelled / submitted bid volume",
    "ask_cancel_rate": "Cancelled / submitted ask volume",
    "cancel_imbalance": "Bid less ask cancelled volume / cancelled volume",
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


FactorFn = Callable[..., pl.Expr | pl.DataFrame]


@dataclass(frozen=True)
class Stage2Factor:
    name: str
    description: str
    requires_atomic_bars: bool
    requires_lob: bool
    func: Stage2FactorProtocol

    @property
    def requires_atomic_1m(self) -> bool:
        return self.requires_atomic_bars


STAGE2_REGISTRY: dict[str, Stage2Factor] = {}


def stage2_factor(
    name: str,
    description: str,
    requires_atomic_bars: bool = True,
    requires_lob: bool = False,
    *,
    requires_atomic_1m: bool | None = None,
) -> Callable[[FactorFn], FactorFn]:
    """Register a bar aggregation or daily expression, or a keyed result frame.

    Resolve legacy two-argument functions once, without catching errors raised
    by user code during evaluation.
    """
    if requires_atomic_1m is not None:
        requires_atomic_bars = requires_atomic_1m

    def register(fn: FactorFn) -> FactorFn:
        if not name.strip() or name in STAGE2_REGISTRY or name in FACTOR_DESCRIPTIONS:
            raise ValueError(f"Invalid or duplicate factor name: {name!r}")
        sig = signature(fn)
        try:
            sig.bind(None, None, None)
            invoke = fn
        except TypeError:
            sig.bind(None, None)

            def invoke(atomic, daily, market):
                return fn(atomic, daily)

        STAGE2_REGISTRY[name] = Stage2Factor(
            name, description, requires_atomic_bars, requires_lob, invoke
        )
        return fn

    return register


def _ratio(num: pl.Expr, den: pl.Expr) -> pl.Expr:
    return pl.when(den.abs() > 1e-12).then(num / den)


_bucket = pl.col("bucket_idx")
_net = pl.col("active_buy_amt") - pl.col("active_sell_amt")
_active = pl.col("n_trades") > 0


@stage2_factor(
    "open_30m_ofi_ratio", "Net / absolute bar L1 OFI in the opening window", requires_lob=True
)
def open_30m_ofi_ratio(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    ofi = pl.col("bucket_ofi_l1")
    flow = ofi.filter((_bucket < market.open_window_end_bucket) & ofi.is_finite())
    return _ratio(flow.sum(), flow.abs().sum())


@stage2_factor("tail_30m_net_inflow", "Net active turnover in the closing window")
def tail_30m_net_inflow(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    return _net.filter(_bucket >= market.close_window_start_bucket).sum()


@stage2_factor("am_pm_flow_diff", "First minus second session segment net active turnover ratios")
def am_pm_flow_diff(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    def session(mask: pl.Expr) -> pl.Expr:
        return _ratio(_net.filter(mask).sum(), pl.col("amount").filter(mask).sum())

    return session(_bucket < market.first_half_end_bucket) - session(
        _bucket >= market.first_half_end_bucket
    )


@stage2_factor("intraday_vol_skew", "Adjusted skewness of active-bar log returns")
def intraday_vol_skew(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    return pl.col("close").filter(_active).log().diff().skew(bias=False)


@stage2_factor("price_vol_corr_1m", "Pearson correlation of close and volume across active bars")
def price_vol_corr_1m(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    return pl.corr(pl.col("close").filter(_active), pl.col("volume").filter(_active))


@stage2_factor("big_order_close_tilt", "Closing window minus full-day net large trade ratios")
def big_order_close_tilt(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    tail = _bucket >= market.close_window_start_bucket
    big = pl.col("big_buy_amt") - pl.col("big_sell_amt")
    amt = pl.col("amount")
    return _ratio(big.filter(tail).sum(), amt.filter(tail).sum()) - _ratio(big.sum(), amt.sum())


@stage2_factor(
    "spread_vol_ratio", "Mean bar spread / realized volatility, both in bps", requires_lob=True
)
def spread_vol_ratio(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    returns = pl.col("close").filter(_active).log().diff()
    return _ratio(pl.col("avg_spread_bps").fill_nan(None).mean(), returns.pow(2).sum().sqrt() * 1e4)


@stage2_factor(
    "smart_money_imbalance", "Net flow ratio in top quintile by absolute bar return / √volume"
)
def smart_money_imbalance(
    atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile
) -> pl.Expr:
    change = (pl.col("close") / pl.col("open") - 1).abs()
    score = pl.when(_active).then(_ratio(change, pl.col("volume").sqrt())).fill_nan(None)
    smart = score >= score.quantile(0.8)
    return _ratio(_net.filter(smart).sum(), pl.col("amount").filter(smart).sum())


BUILTIN_STAGE2_FACTORS = tuple(STAGE2_REGISTRY)
LOB_STAGE2_FACTORS = {name for name, spec in STAGE2_REGISTRY.items() if spec.requires_lob}
