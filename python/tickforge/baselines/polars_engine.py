"""Lazy relational baseline for all 14 Stage-1 factors that need no price levels."""

from pathlib import Path

import polars as pl
from polars import col

from . import ALL_BUILTIN_FACTORS, CORE_COLUMNS

POLARS_SUPPORTED_FACTORS: list[str] = ALL_BUILTIN_FACTORS[:14]
_AM_START, _AM_END = 34_200_000, 41_400_000
_PM_START, _PM_END = 46_800_000, 53_820_000
_EPS = 1e-12
_NAN = float("nan")


def _divide(num: pl.Expr, den: pl.Expr) -> pl.Expr:
    return pl.when(den.abs() > _EPS).then(num / den).otherwise(_NAN)


def _minute_returns(events: pl.LazyFrame) -> pl.LazyFrame:
    # Each symbol occupies one contiguous biz_seq-ordered range in its shard.
    # Grouping only trades implicitly skips empty buckets, including across lunch.
    prev = col("close").shift().over("symbol_id", order_by="minute")
    return (
        events.filter(col("minute").is_not_null(), col("event_type") == 3)
        .group_by("symbol_id", "minute")
        .agg(close=col("price").last(), turnover=col("amount").sum())
        .with_columns(ret=(col("close") / prev).log())
        .filter(col("ret").is_not_null())
        .group_by("symbol_id")
        .agg(
            realized_vol_1m=col("ret").pow(2).sum().sqrt(),
            amihud_illiq=(col("ret").abs() / (col("turnover") * 1e-6 + _EPS)).mean(),
        )
    )


def _cancellations(events: pl.LazyFrame) -> pl.LazyFrame:
    """Resolve cancellation side, remaining quantity and latency over the entire day."""
    keys = ["symbol_id", "order_id"]
    adds = events.filter(col("event_type") == 1).select(
        *keys,
        placed=col("timestamp_ms"),
        add_seq=col("biz_seq"),
        initial=col("volume"),
        add_side=col("side"),
    )
    # Both legs of a fill consume inventory. Keep non-session fills and cancels
    # through the window calculation, since they affect subsequent live orders.
    updates = pl.concat(
        [
            events.filter(col("event_type") == kind).select(
                "symbol_id",
                "biz_seq",
                "timestamp_ms",
                "minute",
                "event_type",
                "side",
                "volume",
                col(order).alias("order_id"),
            )
            for kind, order in [(2, "order_id"), (3, "bid_order_id"), (3, "ask_order_id")]
        ]
    ).filter((col("event_type") == 2) | (col("order_id") != 0))

    after_add = col("biz_seq") > col("add_seq")
    cancel = col("event_type") == 2
    # Order IDs are never reused. Once cumulative demand reaches the initial
    # volume, subsequent cancels are unknown, even if the last fill was oversized.
    # A nonpositive cancel requests all remaining shares.
    demand = (
        pl.when(~after_add.fill_null(False))
        .then(0)
        .when(cancel & (col("volume") <= 0))
        .then(col("initial"))
        .otherwise(col("volume"))
    )
    prior = demand.cum_sum().shift(1, fill_value=0).over(keys, order_by="biz_seq")
    live = after_add & (col("remaining") > 0)
    actual = (
        pl.when(~live.fill_null(False))
        .then(col("volume").clip(lower_bound=0))
        .when(col("volume") <= 0)
        .then(col("remaining"))
        .otherwise(pl.min_horizontal("volume", "remaining"))
    )
    return (
        updates.join(adds, on=keys, how="left", validate="m:1")
        .with_columns(remaining=col("initial") - prior)
        .filter(cancel, col("minute").is_not_null())
        .with_columns(
            cancel_side=pl.when(live).then(col("add_side")).otherwise(col("side")),
            actual=actual,
            latency=pl.when(live).then((col("timestamp_ms") - col("placed")).clip(lower_bound=0)),
        )
        .group_by("symbol_id")
        .agg(
            bid_cancel=col("actual").filter(col("cancel_side") == 1).sum(),
            ask_cancel=col("actual").filter(col("cancel_side") == 2).sum(),
            mean_cancel_latency_ms=col("latency").mean(),
        )
    )


def compute_stage1_polars(
    shard_paths: list[str | Path],
    date: str,
    selected_factors: list[str] | None = None,
    big_order_threshold_rmb: float = 200_000.0,
    small_order_threshold_rmb: float = 40_000.0,
) -> pl.DataFrame:
    """Compute daily metadata and selected non-LOB factors from canonical shards."""
    if not shard_paths:
        raise ValueError("At least one Parquet shard is required")
    requested = set(POLARS_SUPPORTED_FACTORS if selected_factors is None else selected_factors)
    unsupported = requested.difference(POLARS_SUPPORTED_FACTORS)
    if unsupported:
        raise ValueError(f"Unsupported Polars factors: {sorted(unsupported)}")
    factors = [name for name in POLARS_SUPPORTED_FACTORS if name in requested]

    ts = col("timestamp_ms")
    minute = (
        pl.when(ts.is_between(_AM_START, _AM_END, closed="left"))
        .then((ts - _AM_START) // 60_000)
        .when(ts.is_between(_PM_START, _PM_END, closed="left"))
        .then(120 + (ts - _PM_START) // 60_000)
    )
    events = (
        pl.scan_parquet(shard_paths, hive_partitioning=False, glob=False)
        .with_columns(minute=minute, price=col("price_ticks").cast(pl.Float64) * 1e-4)
        .with_columns(amount=col("price") * col("volume"))
    )
    continuous = col("minute").is_not_null()
    trade = continuous & (col("event_type") == 3)
    add = continuous & (col("event_type") == 1)
    bid, ask = col("side") == 1, col("side") == 2
    price, volume, amount = col("price").filter(trade), col("volume"), col("amount")
    big, small = amount >= big_order_threshold_rmb, amount < small_order_threshold_rmb

    # Filter inside the aggregation to preserve symbols with no continuous trades
    # or no continuous events. Projection pushdown removes unused aggregates.
    daily = (
        events.group_by("symbol_id")
        .agg(
            n_events=continuous.sum().cast(pl.UInt64),
            n_trades=trade.sum().cast(pl.UInt64),
            n_orders=add.sum().cast(pl.UInt64),
            n_cancels=(continuous & (col("event_type") == 2)).sum().cast(pl.UInt64),
            open=price.first(),
            high=price.max(),
            low=price.min(),
            close=price.last(),
            total_volume=volume.filter(trade).sum(),
            total_amount=amount.filter(trade).sum(),
            buy=amount.filter(trade & bid).sum(),
            sell=amount.filter(trade & ask).sum(),
            big_buy=amount.filter(trade & bid & big).sum(),
            big_sell=amount.filter(trade & ask & big).sum(),
            small_buy=amount.filter(trade & bid & small).sum(),
            small_sell=amount.filter(trade & ask & small).sum(),
            n_buy=(trade & bid).sum().cast(pl.Float64),
            n_sell=(trade & ask).sum().cast(pl.Float64),
            bid_amt=amount.filter(add & bid).sum(),
            ask_amt=amount.filter(add & ask).sum(),
            bid_vol=volume.filter(add & bid).sum(),
            ask_vol=volume.filter(add & ask).sum(),
        )
        .with_columns(date=pl.lit(date), vwap=_divide(col("total_amount"), col("total_volume")))
    )
    if requested.intersection({"realized_vol_1m", "amihud_illiq"}):
        daily = daily.join(_minute_returns(events), on="symbol_id", how="left")
    if requested.intersection(POLARS_SUPPORTED_FACTORS[9:]):
        daily = daily.join(_cancellations(events), on="symbol_id", how="left").with_columns(
            col("bid_cancel", "ask_cancel").fill_null(0)
        )

    total = col("total_amount")
    bid_cancel, ask_cancel = col("bid_cancel"), col("ask_cancel")
    expressions = {
        "vwap_dev": _divide(col("close") - col("vwap"), col("vwap")),
        "active_buy_ratio": _divide(col("buy"), total),
        "net_inflow_ratio": _divide(col("buy") - col("sell"), total),
        "big_order_net_ratio": _divide(col("big_buy") - col("big_sell"), total),
        "small_order_net_ratio": _divide(col("small_buy") - col("small_sell"), total),
        "trade_count_imbalance": _divide(
            col("n_buy") - col("n_sell"), col("n_buy") + col("n_sell")
        ),
        "order_imbalance_amt": _divide(
            col("bid_amt") - col("ask_amt"), col("bid_amt") + col("ask_amt")
        ),
        "cancel_rate_vol": _divide(bid_cancel + ask_cancel, col("bid_vol") + col("ask_vol")),
        "bid_cancel_rate": _divide(bid_cancel, col("bid_vol")),
        "ask_cancel_rate": _divide(ask_cancel, col("ask_vol")),
        "cancel_imbalance": _divide(bid_cancel - ask_cancel, bid_cancel + ask_cancel),
    }
    return (
        daily.with_columns(
            expr.alias(name) for name, expr in expressions.items() if name in requested
        )
        .select(*CORE_COLUMNS, *factors)
        .with_columns(col(pl.Float64).fill_null(_NAN))
        .sort("symbol_id")
        .collect()
    )
