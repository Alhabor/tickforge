"""Date-at-a-time orchestration. The native module is optional on cache hits."""

import json
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any

import polars as pl

from .adapters import PartitionedParquetAdapter
from .config import PipelineConfig, canonical_date, date_lock
from .contracts import STAGE1_ENGINE_VERSION, FeedAdapterProtocol
from .factors.diagnostics import aggregate_diagnostics, evaluate_factors
from .factors.stage2 import run_stage2_day


def _stage1_engine_version() -> str:
    try:
        from . import _core
    except ImportError:
        return STAGE1_ENGINE_VERSION
    info = _core.engine_info() if hasattr(_core, "engine_info") else {}
    return info.get("stage1_engine_version") or STAGE1_ENGINE_VERSION


@dataclass
class PipelineRunResult:
    dates: list[str]
    stage1_results: list[dict[str, Any]] = field(default_factory=list)
    daily_paths: list[Path] = field(default_factory=list)
    atomic_paths: list[Path] = field(default_factory=list)
    panel_paths: list[Path] = field(default_factory=list)
    daily_diagnostics: dict[str, pl.DataFrame] = field(default_factory=dict)
    diagnostics: pl.DataFrame | None = None
    report_path: Path | None = None
    elapsed_sec: float = 0.0

    @property
    def cached_dates(self) -> list[str]:
        return [item["date"] for item in self.stage1_results if item["cached"]]


def _file_state(path: Path) -> list[str | int]:
    stat = path.stat()
    return [str(path.resolve()), stat.st_size, stat.st_mtime_ns]


def _cache_hit(path: Path, inputs: dict[str, Any], outputs: list[Path]) -> dict[str, Any] | None:
    try:
        cache = json.loads(path.read_text(encoding="utf-8"))
        if cache["inputs"] == inputs and cache["outputs"] == [_file_state(p) for p in outputs]:
            return dict(cache["stats"], cached=True, elapsed_sec=0.0)
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        pass
    return None


class PipelineRunner:
    def __init__(self, config: PipelineConfig, adapter: FeedAdapterProtocol | None = None) -> None:
        self.config = config
        self.data_dir = config.data.data_dir
        self.adapter = adapter or PartitionedParquetAdapter(self.data_dir)

    def _stage1_locked(
        self, date: str, daily: Path, atomic: Path | None, force: bool
    ) -> dict[str, Any]:
        cfg = self.config.stage1
        paths = [Path(p) for p in self.adapter.get_shard_paths(date)]
        if not paths:
            raise FileNotFoundError(f"No raw shards for {date} under {self.data_dir}")
        settings = {
            "selected_factors": cfg.factor_names,
            "big_order_threshold": cfg.big_order_threshold,
            "small_order_threshold": cfg.small_order_threshold,
            "enable_lob": True if self.config.needs_lob_bars else cfg.enable_lob,
        }
        market_json = self.config.market.to_rust_json()
        inputs = {
            "shards": [_file_state(p) for p in paths],
            "settings": settings,
            "market": market_json,
            "stage1_engine_version": STAGE1_ENGINE_VERSION,
            "native_engine_version": _stage1_engine_version(),
        }
        outputs = [daily] + ([atomic] if atomic is not None else [])
        cache = daily.with_name(f".{daily.stem}.cache.json")
        if not force and (hit := _cache_hit(cache, inputs, outputs)):
            return hit

        from . import _core

        for path in outputs:
            path.parent.mkdir(parents=True, exist_ok=True)
        # Keep the last good outputs until Rust finishes writing both files.
        with TemporaryDirectory(dir=daily.parent) as temp:
            tmp = Path(temp)
            stats = _core.run_stage1_day(
                shard_paths=[str(p) for p in paths],
                date=date,
                daily_output_path=str(tmp / "daily.parquet"),
                atomic_bars_output_path=str(tmp / "atomic.parquet") if atomic else None,
                market_json=market_json,
                num_threads=cfg.num_threads,
                **settings,
            )
            current = [_file_state(Path(p)) for p in self.adapter.get_shard_paths(date)]
            if current != inputs["shards"]:
                raise RuntimeError(f"Raw shards changed during Stage 1 for {date}, retry the run")
            (tmp / "daily.parquet").replace(daily)
            if atomic is not None:
                (tmp / "atomic.parquet").replace(atomic)
            stats.update(
                cached=False,
                date=date,
                daily_output_path=str(daily),
                atomic_bars_output_path=str(atomic) if cfg.cache_atomic_bars else None,
            )
            payload = {
                "inputs": inputs,
                "outputs": [_file_state(p) for p in outputs],
                "stats": stats,
            }
            (tmp / "cache.json").write_text(json.dumps(payload), encoding="utf-8")
            (tmp / "cache.json").replace(cache)
        return stats

    def run(
        self,
        dates: list[str] | None = None,
        *,
        force: bool = False,
        report_path: str | Path | None = None,
    ) -> PipelineRunResult:
        start = perf_counter()
        cfg = self.config
        days = dates or cfg.data.dates or self.adapter.discover_dates()
        if not days:
            raise FileNotFoundError(f"No trading dates found under {self.data_dir}")
        result = PipelineRunResult(list(dict.fromkeys(canonical_date(d) for d in days)))
        factors = cfg.stage1.factor_names + (
            cfg.stage2.derived_factors if cfg.stage2.enabled else []
        )
        self.data_dir.mkdir(parents=True, exist_ok=True)
        for day in result.dates:
            stage2 = cfg.stage2
            filename = f"date={day}.parquet"
            daily = self.data_dir / "stage1_daily" / filename
            # Read both outputs under the publishing lock to keep the market and day consistent.
            with date_lock(self.data_dir, day), TemporaryDirectory(dir=self.data_dir) as scratch:
                atomic = None
                if cfg.stage1.cache_atomic_bars:
                    atomic = self.data_dir / "atomic_bars" / filename
                    result.atomic_paths.append(atomic)
                elif stage2.needs_atomic:
                    atomic = Path(scratch) / "bars.parquet"
                stats = self._stage1_locked(day, daily, atomic, force)
                result.stage1_results.append(stats)
                result.daily_paths.append(daily)
                panel = pl.read_parquet(daily, hive_partitioning=False)
                if stage2.enabled:
                    symbols = None
                    neutralize = {"neutralize_exposures", "neutralize_industry_mktcap"}
                    exposures = stage2.neutralize
                    required = set(
                        exposures.categorical_cols
                        + exposures.continuous_cols
                        + exposures.log_continuous_cols
                    )
                    if neutralize.intersection(stage2.transforms) and required.difference(
                        panel.columns
                    ):
                        try:
                            symbols = self.adapter.load_symbols(day)
                        except FileNotFoundError:
                            warnings.warn(
                                f"No symbols metadata for {day}, skipping exposure neutralization",
                                stacklevel=2,
                            )
                            transforms = [t for t in stage2.transforms if t not in neutralize]
                            stage2 = stage2.model_copy(update={"transforms": transforms})
                    bars = (
                        pl.read_parquet(atomic, hive_partitioning=False)
                        if stage2.needs_atomic
                        else None
                    )
                    panel = run_stage2_day(panel, bars, symbols, stage2, market=cfg.market)
                    del bars
                    output = self.data_dir / "stage2_panel" / filename
                    output.parent.mkdir(parents=True, exist_ok=True)
                    tmp_panel = Path(scratch) / "panel.parquet"
                    panel.write_parquet(tmp_panel)
                    tmp_panel.replace(output)
                    result.panel_paths.append(output)
            if cfg.diagnostics.enabled:
                try:
                    returns = self.adapter.load_forward_returns(day)
                except FileNotFoundError:
                    warnings.warn(
                        f"No forward returns for {day}; skipping diagnostics", stacklevel=2
                    )
                else:
                    result.daily_diagnostics[day] = evaluate_factors(
                        panel, returns, cfg.diagnostics.factor_cols or factors
                    )
        diags = list(result.daily_diagnostics.values())
        if diags:
            result.diagnostics = diags[0] if len(diags) == 1 else aggregate_diagnostics(diags)
        if target := report_path or cfg.diagnostics.report_path:
            from .reporting import generate_html_report

            result.report_path = generate_html_report(
                target,
                diagnostics=result.diagnostics,
                market=cfg.market,
                pipeline_summary={
                    "Dates": ", ".join(result.dates),
                    "Cached Stage 1 days": len(result.cached_dates),
                    "Symbol-days": sum(s["num_symbols"] for s in result.stage1_results),
                    "Factors": len(factors),
                    "Days evaluated": len(diags),
                },
            )
        result.elapsed_sec = perf_counter() - start
        return result
