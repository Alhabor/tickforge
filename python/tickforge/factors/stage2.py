"""Vectorized bar aggregations and date-local cross-sectional transforms."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
import polars as pl

from ..contracts import CrossSectionalTransformProtocol
from ..market import MarketProfile
from .registry import ALL_BUILTIN_FACTORS, STAGE2_REGISTRY

if TYPE_CHECKING:
    from ..config import Stage2Config

_KEYS = ["date", "symbol_id"]
EPS = 1e-12


@dataclass(frozen=True)
class Transform:
    name: str
    description: str
    func: CrossSectionalTransformProtocol


TRANSFORM_REGISTRY: dict[str, Transform] = {}


def register_transform(name: str, description: str) -> Callable:
    """Register a transform that appends columns, preserving keys and row order."""

    def register(fn: CrossSectionalTransformProtocol) -> CrossSectionalTransformProtocol:
        if not name.strip() or name in TRANSFORM_REGISTRY:
            raise ValueError(f"Invalid or duplicate transform name: {name!r}")
        TRANSFORM_REGISTRY[name] = Transform(name, description, fn)
        return fn

    return register


def _finite(name: str) -> pl.Expr:
    x = pl.col(name).cast(pl.Float64)
    return pl.when(x.is_finite()).then(x)


@register_transform("winsorize_mad", "Clip each date at scaled median absolute deviations")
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


@register_transform("cs_rank", "Fractional cross-sectional rank")
def cs_rank(df: pl.DataFrame, factor_cols: Sequence[str]) -> pl.DataFrame:
    """Append fractional ranks in (0, 1], using average ranks for ties."""
    return df.with_columns(
        (_finite(c).rank().over("date") / _finite(c).count().over("date")).alias(f"{c}_rank")
        for c in factor_cols
    )


@register_transform("cs_zscore", "Cross-sectional population z-score")
def cs_zscore(df: pl.DataFrame, factor_cols: Sequence[str]) -> pl.DataFrame:
    """Append population z-scores. Constant cross sections have undefined scores."""

    def score(name: str) -> pl.Expr:
        x = _finite(name)
        std = x.std(ddof=0).over("date")
        return pl.when(std > EPS).then((x - x.mean().over("date")) / std).alias(f"{name}_zscore")

    return df.with_columns(score(c) for c in factor_cols)


_ALIASES = {
    "industry": "sector",
    "sector": "industry",
    "mkt_cap": "mkt_cap_yi",
    "mkt_cap_yi": "mkt_cap",
}


def _exposures(
    df: pl.DataFrame, symbols: pl.DataFrame | None, names: Sequence[str]
) -> pl.DataFrame:
    """Resolve requested exposures from the panel or point-in-time symbol master."""
    local, external = [], []
    for name in dict.fromkeys(names):
        alias = _ALIASES.get(name)
        if name in df.columns or alias in df.columns:
            local.append(pl.col(name if name in df.columns else alias).alias(name))
        elif symbols is not None and (name in symbols.columns or alias in symbols.columns):
            external.append(pl.col(name if name in symbols.columns else alias).alias(name))
        else:
            raise ValueError(f"Missing neutralization exposure: {name}")
    data = df.select(*_KEYS, *local)
    if external:
        keys = _KEYS if "date" in symbols.columns else ["symbol_id"]
        data = data.join(
            symbols.select(*keys, *external),
            on=keys,
            how="left",
            validate="m:1",
            maintain_order="left",
        )
    return data


@register_transform("neutralize_exposures", "Date-local OLS residuals against configured exposures")
def neutralize_exposures(
    df: pl.DataFrame,
    factor_cols: Sequence[str],
    categorical_cols: Sequence[str] = (),
    continuous_cols: Sequence[str] = (),
    log_continuous_cols: Sequence[str] = (),
    *,
    symbols_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Fit each response on its finite rows, sharing solves across identical masks."""
    if not factor_cols:
        return df
    names = [*categorical_cols, *continuous_cols, *log_continuous_cols]
    data = _exposures(df, symbols_df, names)
    data = data.hstack(df.select(c for c in factor_cols if c not in data.columns))
    residuals = np.full((len(df), len(factor_cols)), np.nan)
    for day in data.with_row_index().partition_by("date"):
        rows = day["index"].to_numpy()
        usable = np.ones(len(day), dtype=bool)
        for c in categorical_cols:
            usable &= day[c].is_not_null().to_numpy()
            if day[c].dtype.is_float():
                usable &= day[c].is_finite().to_numpy()
        numeric = []
        for cols, logarithmic in ((continuous_cols, False), (log_continuous_cols, True)):
            for c in cols:
                values = day[c].cast(pl.Float64).to_numpy()
                usable &= np.isfinite(values)
                if logarithmic:
                    usable &= values > 0
                numeric.append((values, logarithmic))
        if usable.sum() < 2:
            continue
        # One intercept plus reference-coded categories spans the full dummy basis.
        design_cols = [np.ones(usable.sum())]
        for c in categorical_cols:
            codes = day[c].filter(pl.Series(usable)).cast(pl.String).to_numpy()
            labels, idx = np.unique(codes, return_inverse=True)
            if len(labels) == len(codes):
                break  # A distinct category per row saturates every response.
            design_cols.append((idx[:, None] == np.arange(1, len(labels))).astype(float))
        else:
            for values, logarithmic in numeric:
                v = np.log(values[usable]) if logarithmic else values[usable]
                # Unit scaling keeps large raw exposures from obscuring the intercept.
                design_cols.append(v / (np.max(np.abs(v)) or 1.0))
            design = np.column_stack(design_cols)
            y = day.select(pl.col(c).cast(pl.Float64) for c in factor_cols).to_numpy()[usable]
            _fit_residuals(design, y, rows[usable], residuals)
    return df.with_columns(
        pl.Series(f"{name}_neutral", residuals[:, j], nan_to_null=True)
        for j, name in enumerate(factor_cols)
    )


def _fit_residuals(
    design: np.ndarray, y: np.ndarray, rows: np.ndarray, residuals: np.ndarray
) -> None:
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
            residuals[np.ix_(rows[mask], cols)] = errors


TRANSFORM_REGISTRY["neutralize_industry_mktcap"] = TRANSFORM_REGISTRY["neutralize_exposures"]


def neutralize_industry_mktcap(
    df: pl.DataFrame,
    factor_cols: Sequence[str],
    symbols_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Compatibility entry point for the original industry and log-cap model."""
    return neutralize_exposures(
        df, factor_cols, ["industry"], [], ["mkt_cap"], symbols_df=symbols_df
    )


def run_stage2_day(
    daily_df: pl.DataFrame,
    atomic_bars_df: pl.DataFrame | None,
    symbols_df: pl.DataFrame | None,
    config: Stage2Config,
    market: MarketProfile | None = None,
) -> pl.DataFrame:
    """Join registered outputs onto daily rows, then add transforms without replacing raw factors."""
    if not config.enabled:
        return daily_df
    if config.needs_atomic and atomic_bars_df is None:
        raise ValueError("Selected Stage 2 factors require atomic_bars")
    market = MarketProfile.resolve(market)
    bars = atomic_bars_df
    if config.needs_atomic and bars is not None:
        legacy = {"minute_idx": "bucket_idx", "minute_ofi_l1": "bucket_ofi_l1"}
        bars = bars.rename({k: v for k, v in legacy.items() if k in bars and v not in bars})
        bars = bars.sort(*_KEYS, "bucket_idx")
    expressions, daily_expressions, frames = [], [], []
    for name in config.derived_factors:
        if name in daily_df.columns:
            raise ValueError(f"Derived factor would overwrite {name}")
        spec = STAGE2_REGISTRY[name]
        result = spec.func(bars, daily_df, market)
        if isinstance(result, pl.DataFrame):
            frames.append(result.select(*_KEYS, name))
        else:
            target = expressions if spec.requires_atomic_bars else daily_expressions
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
        if collisions := {f"{c}_winsor" for c in cols}.intersection(panel.columns):
            raise ValueError(f"Winsorization would overwrite {sorted(collisions)}")
        panel = winsorize_mad(panel, cols, config.mad_k)
        source = panel.select(*_KEYS, *(pl.col(f"{c}_winsor").alias(c) for c in cols))
    transforms = dict.fromkeys(TRANSFORM_REGISTRY[t].name for t in config.transforms)
    for name in transforms:
        if name == "winsorize_mad":
            continue
        if name == "neutralize_exposures":
            exposures = config.neutralize.resolved(market)
            # Keep panel-supplied exposures available alongside the selected signals.
            signals = panel.with_columns(source.select(cols))
            result = neutralize_exposures(
                signals, cols, **exposures.model_dump(), symbols_df=symbols_df
            )
            result = result.select(*_KEYS, *(f"{c}_neutral" for c in cols))
        else:
            result = TRANSFORM_REGISTRY[name].func(source, cols)
        if not result.select(_KEYS).equals(source.select(_KEYS)):
            raise ValueError(f"Transform {name} changed panel keys or row order")
        added = [c for c in result.columns if c not in source.columns]
        if collisions := set(added).intersection(panel.columns):
            raise ValueError(f"Transform {name} would overwrite {sorted(collisions)}")
        panel = panel.hstack(result.select(added))
    return panel
