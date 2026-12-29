"""Vectorized minute aggregations and date-local cross-sectional transforms."""

from collections.abc import Sequence

import numpy as np
import polars as pl

from ..config import Stage2Config
from .registry import ALL_BUILTIN_FACTORS, STAGE2_REGISTRY

_KEYS = ["date", "symbol_id"]
EPS = 1e-12


def _finite(name: str) -> pl.Expr:
    x = pl.col(name).cast(pl.Float64)
    return pl.when(x.is_finite()).then(x)


def winsorize_mad(df: pl.DataFrame, factor_cols: Sequence[str], k: float = 3.0) -> pl.DataFrame:
    """Append median ± k times scaled MAD. Preserve observations when MAD <= EPS."""

    def clip(name: str) -> pl.Expr:
        x = _finite(name)
        center = x.median().over("date")
        mad = (x - center).abs().median().over("date")
        radius = mad * (1.4826 * k)
        return (
            pl.when(mad > EPS)
            .then(x.clip(center - radius, center + radius))
            .otherwise(x)
            .alias(f"{name}_winsor")
        )

    return df.with_columns(clip(name) for name in factor_cols)


def cs_rank(df: pl.DataFrame, factor_cols: Sequence[str]) -> pl.DataFrame:
    """Append fractional ranks in (0, 1], using average ranks for ties."""
    return df.with_columns(
        (_finite(c).rank().over("date") / _finite(c).count().over("date")).alias(f"{c}_rank")
        for c in factor_cols
    )


def cs_zscore(df: pl.DataFrame, factor_cols: Sequence[str]) -> pl.DataFrame:
    """Append population z-scores. Constant cross sections have undefined scores."""

    def score(name: str) -> pl.Expr:
        x = _finite(name)
        std = x.std(ddof=0).over("date")
        return pl.when(std > EPS).then((x - x.mean().over("date")) / std).alias(f"{name}_zscore")

    return df.with_columns(score(c) for c in factor_cols)


def neutralize_industry_mktcap(
    df: pl.DataFrame,
    factor_cols: Sequence[str],
    symbols_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Append OLS residuals on all industry dummies and log cap, with no extra intercept.

    Fit each response on its own finite subset. Responses with the same mask
    share a single least-squares solve. Preserve the input row order and keys.
    """
    if not factor_cols:
        return df
    meta = ["industry", "mkt_cap_yi"]
    data = df.select("date", "symbol_id", *factor_cols)
    if symbols_df is not None:
        data = data.join(
            symbols_df.select("symbol_id", *meta),
            on="symbol_id",
            how="left",
            validate="m:1",
            maintain_order="left",
        )
    else:
        data = data.hstack(df.select(meta))
    residuals = np.full((len(df), len(factor_cols)), np.nan)
    for day in data.with_row_index().partition_by("date"):
        rows = day["index"].to_numpy()
        cap = day["mkt_cap_yi"].cast(pl.Float64).to_numpy()
        industry = day["industry"].cast(pl.String)
        usable = np.isfinite(cap) & (cap > 0) & industry.is_not_null().to_numpy()
        if not usable.any():
            continue
        codes = industry.filter(pl.Series(usable)).to_numpy()
        labels, idx = np.unique(codes, return_inverse=True)
        design = np.column_stack([np.eye(len(labels))[idx], np.log(cap[usable])])
        y = day.select(pl.col(c).cast(pl.Float64) for c in factor_cols).to_numpy()[usable]
        finite = np.isfinite(y)
        groups: dict[bytes, list[int]] = {}
        for j in range(y.shape[1]):
            groups.setdefault(finite[:, j].tobytes(), []).append(j)
        for cols in groups.values():
            mask = finite[:, cols[0]]
            if mask.any():
                x = design[mask]
                target = y[np.ix_(mask, cols)]
                beta, _, rank, _ = np.linalg.lstsq(x, target, rcond=None)
                if len(target) <= rank:
                    continue
                errors = target - x @ beta
                raw_std = target.std(axis=0)
                roundoff = (raw_std > EPS) & (errors.std(axis=0) <= 1e-10 * raw_std)
                errors[:, roundoff] = np.nan
                residuals[np.ix_(rows[usable][mask], cols)] = errors
    return df.with_columns(
        pl.Series(f"{name}_neutral", residuals[:, j], nan_to_null=True)
        for j, name in enumerate(factor_cols)
    )


def run_stage2_day(
    daily_df: pl.DataFrame,
    atomic_1m_df: pl.DataFrame | None,
    symbols_df: pl.DataFrame | None,
    config: Stage2Config,
) -> pl.DataFrame:
    """Join registered outputs onto daily rows, then add transforms without replacing raw factors."""
    if not config.enabled:
        return daily_df
    if config.needs_atomic and atomic_1m_df is None:
        raise ValueError("Selected Stage 2 factors require atomic_1m")
    bars = atomic_1m_df
    if config.needs_atomic and bars is not None:
        bars = bars.sort(*_KEYS, "minute_idx")
    expressions, daily_expressions, frames = [], [], []
    for name in config.derived_factors:
        if name in daily_df.columns:
            raise ValueError(f"Derived factor would overwrite {name}")
        spec = STAGE2_REGISTRY[name]
        result = spec.func(bars, daily_df)
        if isinstance(result, pl.DataFrame):
            frames.append(result.select(*_KEYS, name))
        else:
            target = expressions if spec.requires_atomic_1m else daily_expressions
            target.append(result.alias(name))
    if expressions and bars is not None:
        frames.append(bars.lazy().group_by(_KEYS).agg(expressions).collect())
    panel = daily_df.with_columns(daily_expressions)
    for frame in frames:
        panel = panel.join(frame, on=_KEYS, how="left", validate="1:1", maintain_order="left")

    cols = config.transform_factors
    if cols is None:
        cols = [c for c in ALL_BUILTIN_FACTORS if c in daily_df.columns] + config.derived_factors
    if not cols or not config.transforms:
        return panel
    if missing := set(cols).difference(panel.columns):
        raise ValueError(f"Missing transform factors: {sorted(missing)}")
    # Winsorization, when requested, supplies all other transforms independently.
    source = panel.select(*_KEYS, *cols)
    if "winsorize_mad" in config.transforms:
        panel = winsorize_mad(panel, cols, config.mad_k)
        source = panel.select(*_KEYS, *(pl.col(f"{c}_winsor").alias(c) for c in cols))
    if "cs_rank" in config.transforms:
        source = cs_rank(source, cols)
    if "cs_zscore" in config.transforms:
        source = cs_zscore(source, cols)
    if "neutralize_industry_mktcap" in config.transforms:
        if symbols_df is None:
            symbols_df = panel.select("symbol_id", "industry", "mkt_cap_yi").unique()
        source = neutralize_industry_mktcap(source, cols, symbols_df)
    return panel.hstack(source.drop(*_KEYS, *cols))
