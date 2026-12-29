"""Compare independent Stage-1 engines on the same deterministic symbol slice."""

from dataclasses import asdict, dataclass
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any

import numpy as np
import polars as pl
import pyarrow.parquet as pq

from .baselines import CORE_COLUMNS, LOB_FACTORS, ORDER_FACTORS, TRADE_FACTORS
from .baselines.pandas_ref import compute_stage1_pandas
from .market import MarketProfile

_INTEGER_COLUMNS = {"n_events", "n_trades", "n_orders", "n_cancels", "total_volume"}


@dataclass
class FactorParityResult:
    factor: str
    group: str
    n_compared: int
    nan_match: bool
    rust_nan_count: int
    pandas_nan_count: int
    max_abs_err: float
    max_rel_err: float
    passed: bool


@dataclass
class ParityReport:
    date: str
    num_symbols: int
    atol: float
    rtol: float
    all_passed: bool
    rust_elapsed_sec: float
    pandas_elapsed_sec: float
    results: list[FactorParityResult]
    market: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _symbol_counts(paths: list[str]) -> pl.DataFrame:
    if not paths:
        raise FileNotFoundError("No raw Parquet shards found for requested date")
    counts = (
        pl.scan_parquet(paths, hive_partitioning=False)
        .group_by("symbol_id")
        .len()
        .sort("symbol_id")
        .collect()
    )
    if counts.is_empty():
        raise ValueError("Cannot evaluate empty shards")
    return counts


def _sample_shards(
    paths: list[str], counts: pl.DataFrame, selected: pl.DataFrame, dest: Path
) -> list[str]:
    """Native Stage 1 has no ID predicate. Materialize a common input outside both timers."""
    if counts.height == selected.height:
        return paths
    dest.mkdir(parents=True, exist_ok=True)
    ids = selected["symbol_id"].to_list()
    sample = []
    for source in paths:
        table = pq.read_table(source, partitioning=None, filters=[("symbol_id", "in", ids)])
        if table.num_rows:
            path = dest / Path(source).name
            pq.write_table(table, path, compression="zstd")
            sample.append(str(path))
    return sample


def _compare(
    name: str, group: str, rust: np.ndarray, pandas: np.ndarray, atol: float, rtol: float
) -> FactorParityResult:
    rn, pn = np.isnan(rust), np.isnan(pandas)
    nan_match = np.array_equal(rn, pn)
    valid = ~(rn | pn)
    r, p = rust[valid], pandas[valid]
    # Accumulators cannot legitimately produce infinities. Treat these as failures.
    finite = np.isfinite(r) & np.isfinite(p)
    r, p = r[finite], p[finite]
    scale = np.abs(p.astype(np.float64, copy=False))
    if name in _INTEGER_COLUMNS:
        # Subtract as Python integers to avoid unsigned wrap and float rounding above 2**53.
        diff = np.abs(r.astype(object) - p.astype(object)).astype(np.float64)
        passed = valid.all() and finite.all() and np.all(diff == 0)
    else:
        diff = np.abs(r - p)
        passed = nan_match and finite.all() and np.all(diff <= atol + rtol * scale)
    return FactorParityResult(
        name,
        group,
        int(valid.sum()),
        nan_match,
        int(rn.sum()),
        int(pn.sum()),
        float(diff.max(initial=0)),
        float((diff / np.maximum(scale, 1e-12)).max(initial=0)),
        bool(passed),
    )


def run_parity_check(
    data_dir: str | Path,
    date: str,
    num_symbols: int = 10,
    atol: float = 1e-7,
    rtol: float = 1e-6,
    big_order_threshold: float | None = None,
    small_order_threshold: float | None = None,
    market: MarketProfile | str | Path | None = None,
) -> ParityReport:
    """Audit 11 daily measures and 22 factors. Error maxima use paired numeric values."""
    from . import _core

    if num_symbols < 1 or not all(isfinite(x) and x >= 0 for x in (atol, rtol)):
        raise ValueError("Expected positive symbol count and finite, nonnegative tolerances")
    profile = MarketProfile.resolve(market)
    paths = sorted(map(str, (Path(data_dir) / "raw" / f"date={date}").glob("shard=*.parquet")))
    counts = _symbol_counts(paths)
    selected = counts.head(num_symbols)
    ids = selected["symbol_id"].to_list()
    with TemporaryDirectory(prefix="tickforge-parity-") as tmp:
        sample = _sample_shards(paths, counts, selected, Path(tmp) / "sample")
        output = Path(tmp) / "daily.parquet"
        start = perf_counter()
        _core.run_stage1_day(
            sample,
            date,
            str(output),
            market_json=profile.to_rust_json(),
            big_order_threshold=big_order_threshold,
            small_order_threshold=small_order_threshold,
            enable_lob=True,
        )
        rust_sec = perf_counter() - start
        rust = pl.read_parquet(output).sort("symbol_id")
        start = perf_counter()
        pandas = compute_stage1_pandas(
            sample,
            date,
            symbol_ids=ids,
            market=profile,
            big_order_threshold=big_order_threshold,
            small_order_threshold=small_order_threshold,
            enable_lob=True,
        )
        pandas_sec = perf_counter() - start
    if rust["symbol_id"].to_list() != ids or pandas["symbol_id"].tolist() != ids:
        raise ValueError("Stage 1 output has missing, duplicate, or unexpected symbol IDs")
    results = [
        _compare(name, group, rust[name].to_numpy(), pandas[name].to_numpy(), atol, rtol)
        for group, names in (
            ("core", CORE_COLUMNS[2:]),
            ("trade_flow", TRADE_FACTORS),
            ("order_flow", ORDER_FACTORS),
            ("lob", LOB_FACTORS),
        )
        for name in names
    ]
    return ParityReport(
        date=date,
        num_symbols=len(ids),
        atol=atol,
        rtol=rtol,
        all_passed=all(r.passed for r in results),
        rust_elapsed_sec=rust_sec,
        pandas_elapsed_sec=pandas_sec,
        results=results,
        market=profile.name,
    )
