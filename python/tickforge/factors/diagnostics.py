"""Cross-sectional diagnostics for one day and equal-weight daily summaries."""

from collections.abc import Sequence

import polars as pl

_KEYS = ["date", "symbol_id"]
_SCHEMA = {
    "factor": pl.String,
    "coverage": pl.Float64,
    "mean": pl.Float64,
    "std": pl.Float64,
    "ic": pl.Float64,
    "rank_ic": pl.Float64,
    "q5_minus_q1_bps": pl.Float64,
    "n_valid": pl.UInt32,
}


def evaluate_factors(
    panel_df: pl.DataFrame,
    forward_returns_df: pl.DataFrame,
    factor_cols: Sequence[str],
) -> pl.DataFrame:
    """Compute coverage/moments on finite factors and ICs on finite matched pairs.

    Q5–Q1 includes ties at the 80th/20th percentiles. At least five pairs are
    required. Missing and constant inputs give null correlations.
    """
    if not factor_cols or panel_df.is_empty():
        return pl.DataFrame(schema=_SCHEMA)
    ret = "fwd_ret_1d"
    joined = panel_df.select(*_KEYS, *factor_cols).join(
        forward_returns_df.select(*_KEYS, ret), on=_KEYS, how="left", validate="1:1"
    )
    data = joined.unpivot(on=list(factor_cols), index=ret, variable_name="factor").with_columns(
        pl.when(pl.col(c).is_finite()).then(pl.col(c).cast(pl.Float64)).alias(c)
        for c in ("value", ret)
    )
    value = pl.col("value")
    valid = value.is_not_null() & pl.col(ret).is_not_null()
    x, y = value.filter(valid), pl.col(ret).filter(valid)
    high = y.filter(x >= x.quantile(0.8, interpolation="linear")).mean()
    low = y.filter(x <= x.quantile(0.2, interpolation="linear")).mean()
    return (
        data.group_by("factor", maintain_order=True)
        .agg(
            value.is_not_null().mean().alias("coverage"),
            value.mean().alias("mean"),
            value.std().alias("std"),
            pl.corr(x, y).alias("ic"),
            pl.corr(x, y, method="spearman").alias("rank_ic"),
            pl.when(valid.sum() >= 5).then((high - low) * 1e4).alias("q5_minus_q1_bps"),
            valid.sum().cast(pl.UInt32).alias("n_valid"),
        )
        .fill_nan(None)
    )


def aggregate_diagnostics(daily_diags: Sequence[pl.DataFrame] | pl.DataFrame) -> pl.DataFrame:
    """Non-annualized mean / sample standard deviation over available daily ICs."""
    if isinstance(daily_diags, pl.DataFrame):
        daily = daily_diags
    elif daily_diags:
        daily = pl.concat(daily_diags)
    else:
        daily = pl.DataFrame(schema=_SCHEMA)
    ic, rank = pl.col("ic"), pl.col("rank_ic")
    return (
        daily.fill_nan(None)
        .group_by("factor", maintain_order=True)
        .agg(
            ic.mean().alias("mean_ic"),
            rank.mean().alias("mean_rank_ic"),
            pl.when(ic.std() > 0).then(ic.mean() / ic.std()).alias("icir"),
            pl.when(rank.std() > 0).then(rank.mean() / rank.std()).alias("rank_icir"),
            (ic > 0).mean().alias("ic_win_rate"),
            pl.col("q5_minus_q1_bps").mean().alias("avg_q5_minus_q1_bps"),
        )
    )
