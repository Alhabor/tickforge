"""A flat Python interface to TickForge's validated, date-at-a-time pipeline."""

from __future__ import annotations

from datetime import date as Date
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

import polars as pl
import yaml

from .adapters import CsvIngestionAdapter, DataAdapter, SchemaMapping, convert_to_canonical_parquet
from .agent_io import probe_file
from .config import NeutralizationConfig, PipelineConfig, canonical_date
from .factors import register_transform, stage2_factor
from .market import MarketProfile
from .pipeline import PipelineRunner, PipelineRunResult

if TYPE_CHECKING:
    from .benchmark import BenchmarkReport
    from .parity import ParityReport

factor = stage2_factor
transform = register_transform


def market(
    spec: str | Path | MarketProfile = "cn_a_share",
    *,
    bar_interval_sec: float | None = None,
    **overrides: Any,
) -> MarketProfile:
    """Clone a preset, YAML profile or existing market and validate its new units and clock."""
    values = MarketProfile.resolve(spec).model_dump()
    if bar_interval_sec is not None:
        if "bar_interval_ms" in overrides:
            raise ValueError("Choose bar_interval_sec or bar_interval_ms")
        overrides["bar_interval_ms"] = int(round(bar_interval_sec * 1000))
    if overrides.get("lob_depth", values["lob_depth"]) != values["lob_depth"]:
        # Let MarketProfile size its default weights unless the caller supplies a new vector.
        values.pop("ofi_weights")
    return MarketProfile.model_validate(values | overrides)


def mapping(preset: str = "canonical", **overrides: Any) -> SchemaMapping:
    """Extend a feed preset with vendor columns or codes, keeping unspecified entries."""
    values = SchemaMapping.preset(preset, market=overrides.pop("market", None)).model_dump()
    for key, value in overrides.items():
        if isinstance(values.get(key), dict) and isinstance(value, dict):
            values[key].update(value)
        else:
            values[key] = value
    return SchemaMapping.model_validate(values)


_FIELDS = {
    "data_dir": ("data", "data_dir"),
    "dates": ("data", "dates"),
    "factors": ("stage1", "selected_factors"),
    "big_order_threshold": ("stage1", "big_order_threshold"),
    "small_order_threshold": ("stage1", "small_order_threshold"),
    "enable_lob": ("stage1", "enable_lob"),
    "cache_bars": ("stage1", "cache_atomic_bars"),
    "threads": ("stage1", "num_threads"),
    "stage2": ("stage2", "enabled"),
    "derived_factors": ("stage2", "derived_factors"),
    "transforms": ("stage2", "transforms"),
    "mad_k": ("stage2", "mad_k"),
    "neutralize": ("stage2", "neutralize"),
    "diagnostics": ("diagnostics", "enabled"),
}
_METRICS = ["factor", "ic", "rank_ic", "q5_minus_q1_bps", "coverage"]


def _neutralization(value: NeutralizationConfig | dict | None) -> dict:
    if isinstance(value, NeutralizationConfig):
        return value.model_dump(exclude_unset=True)
    fields = {} if value is None else value.copy()
    for short in ("categorical", "continuous", "log_continuous"):
        if short in fields:
            key = f"{short}_cols"
            if key in fields:
                raise ValueError(f"Choose {short} or {key}")
            fields[key] = fields.pop(short)
    return NeutralizationConfig.model_validate(fields).model_dump(exclude_unset=True)


def _configure(values: dict, **params: Any) -> PipelineConfig:
    """Apply flat settings to a private config dump, retaining YAML-only options."""
    profile = params.pop("market", None)
    interval = params.pop("bar_interval_sec", None)
    if profile is not None or interval is not None:
        if profile is None:
            profile = MarketProfile.model_validate(values["market"])
        values["market"] = market(profile, bar_interval_sec=interval)
    for name, value in params.items():
        if name not in _FIELDS:
            raise TypeError(f"Unknown Engine parameter: {name!r}")
        section, field = _FIELDS[name]
        target = values.setdefault(section, {})
        if name == "factors" and isinstance(value, str):
            value = None if value == "all" else [value]
        if name in ("dates", "derived_factors", "transforms") and value is None:
            target.pop(field, None)
        else:
            target[field] = value
    return PipelineConfig.model_validate(values)


class Engine:
    """Configure once, then simulate or ingest, run, and compare on the same partitions.

    Use with_params() to create independent configurations. Engines sharing a data
    directory also share its per-date output files and validated Stage 1 cache.
    """

    def __init__(
        self,
        market: str | Path | MarketProfile = "cn_a_share",
        *,
        data_dir: str | Path = "data",
        dates: list[str] | None = None,
        factors: str | list[str] | None = "all",
        big_order_threshold: float | None = None,
        small_order_threshold: float | None = None,
        bar_interval_sec: float | None = None,
        enable_lob: bool | None = None,
        cache_bars: bool = True,
        threads: int | None = None,
        stage2: bool = True,
        derived_factors: list[str] | None = None,
        transforms: list[str] | None = None,
        mad_k: float = 3.0,
        neutralize: dict[str, list[str]] | NeutralizationConfig | None = None,
        diagnostics: bool = True,
        adapter: DataAdapter | None = None,
        _config: PipelineConfig | None = None,
    ) -> None:
        self._adapter = adapter
        # Keep explicit choices separate so changing markets picks up new exposure defaults.
        self._neutralize = _neutralization(neutralize)
        self._config = _config or _configure(
            {},
            market=market,
            data_dir=data_dir,
            dates=dates,
            factors=factors,
            big_order_threshold=big_order_threshold,
            small_order_threshold=small_order_threshold,
            bar_interval_sec=bar_interval_sec,
            enable_lob=enable_lob,
            cache_bars=cache_bars,
            threads=threads,
            stage2=stage2,
            derived_factors=derived_factors,
            transforms=transforms,
            mad_k=mad_k,
            neutralize=self._neutralize,
            diagnostics=diagnostics,
        )

    @property
    def config(self) -> PipelineConfig:
        """A detached snapshot of the fully resolved pipeline settings."""
        return self._config.model_copy(deep=True)

    @property
    def market(self) -> MarketProfile:
        return self._config.market.model_copy(deep=True)

    @property
    def data_dir(self) -> Path:
        return self._config.data.data_dir

    @classmethod
    def from_yaml(cls, path: str | Path, **overrides: Any) -> Self:
        """Load a pipeline YAML file, then apply the same flat options as the constructor."""
        config = PipelineConfig.from_yaml(path, market=overrides.pop("market", None))
        return cls(_config=config, neutralize=config.stage2.neutralize).with_params(**overrides)

    def with_params(self, **overrides: Any) -> Self:
        """Return a new engine without changing this engine or its adapter."""
        adapter = overrides.pop("adapter", self._adapter)
        neutralize = _neutralization(overrides.pop("neutralize", self._neutralize))
        config = _configure(self._config.model_dump(), neutralize=neutralize, **overrides)
        return type(self)(_config=config, adapter=adapter, neutralize=neutralize)

    def to_yaml(self, path: str | Path) -> Path:
        """Save all resolved settings. Register custom Python operators before reloading."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            yaml.safe_dump(
                self._config.model_dump(mode="json"), sort_keys=False, allow_unicode=True
            ),
            encoding="utf-8",
        )
        return target

    def simulate(
        self,
        date: str = "2025-03-03",
        *,
        days: int = 1,
        symbols: int = 100,
        events_per_symbol: int = 3000,
        shards: int = 8,
        seed: int = 42,
        overwrite: bool = False,
    ) -> list[dict]:
        """Generate consecutive calendar days, keeping a stable symbol master."""
        from . import _core

        start = Date.fromisoformat(canonical_date(date))
        if min(days, symbols, events_per_symbol, shards) < 1 or seed < 0:
            raise ValueError("Simulation sizes must be positive and seed nonnegative")
        profile = self.market.to_rust_json()
        return [
            _core.generate_synthetic_day(
                output_dir=str(self.data_dir),
                date=(start + timedelta(days=i)).isoformat(),
                num_symbols=symbols,
                events_per_symbol=events_per_symbol,
                num_shards=shards,
                seed=seed,
                num_threads=self._config.stage1.num_threads,
                overwrite=overwrite,
                market_json=profile,
            )
            for i in range(days)
        ]

    def probe(self, path: str | Path, *, sample_rows: int = 2000) -> dict[str, Any]:
        """Inspect a vendor sample using the configured market clock and units."""
        return probe_file(path, market=self.market, sample_rows=sample_rows)

    def ingest(
        self,
        date: str,
        *,
        events: str | Path | None = None,
        orders: str | Path | None = None,
        trades: str | Path | None = None,
        mapping: SchemaMapping | str | Path | None = None,
        preset: str | None = None,
        shards: int = 8,
        allow_approximate_order: bool = False,
    ) -> list[Path]:
        """Convert one merged feed or a pair of files using a preset, mapping or YAML."""
        if events is None:
            if orders is None or trades is None:
                raise ValueError("Supply events or both orders and trades")
        elif orders is not None or trades is not None:
            raise ValueError("Supply events alone or orders and trades together")
        if mapping is not None and preset is not None:
            raise ValueError("Choose mapping or preset")
        profile = self.market
        if mapping is None:
            mapping = SchemaMapping.preset(preset or "canonical", market=profile)
        elif not isinstance(mapping, SchemaMapping):
            mapping = SchemaMapping.from_yaml(mapping)
        inputs = [str(p).lower() for p in (events, orders, trades) if p is not None]
        options = dict(
            events=events,
            orders=orders,
            trades=trades,
            num_shards=shards,
            allow_approximate_order=allow_approximate_order,
            market=profile,
        )
        if all(p.endswith((".csv", ".csv.gz")) for p in inputs):
            return CsvIngestionAdapter(self.data_dir, mapping).convert(date, **options)
        if all(p.endswith((".parquet", ".pq")) for p in inputs):
            return convert_to_canonical_parquet(self.data_dir, date, mapping=mapping, **options)
        raise ValueError("Supply either CSV/CSV.GZ files or Parquet files")

    def run(
        self,
        date: str | None = None,
        *,
        dates: list[str] | None = None,
        force: bool = False,
        report: str | Path | None = None,
    ) -> PipelineRunResult:
        """Run an explicit day or date list, falling back to configured or discovered dates."""
        if date is not None and dates is not None:
            raise ValueError("Choose date or dates")
        return PipelineRunner(self.config, self._adapter).run(
            [date] if date is not None else dates, force=force, report_path=report
        )

    def verify_parity(
        self,
        date: str,
        *,
        symbols: int = 20,
        atol: float = 1e-7,
        rtol: float = 1e-6,
        report: str | Path | None = None,
    ) -> ParityReport:
        """Compare all Stage 1 measures on the same raw symbols in Rust and Pandas."""
        from .parity import run_parity_check

        result = run_parity_check(
            self.data_dir,
            canonical_date(date),
            num_symbols=symbols,
            atol=atol,
            rtol=rtol,
            big_order_threshold=self._config.stage1.big_order_threshold,
            small_order_threshold=self._config.stage1.small_order_threshold,
            market=self.market,
        )
        if report is not None:
            from .reporting import generate_html_report

            generate_html_report(report, parity=result, market=self.market)
        return result

    def benchmark(
        self,
        date: str = "2025-03-03",
        *,
        symbols: int = 200,
        events_per_symbol: int = 3000,
        pandas_symbols: int = 20,
        stress_symbols: int | None = None,
        shards: int = 16,
        seed: int = 42,
        report: str | Path | None = None,
    ) -> BenchmarkReport:
        """Run the isolated Pandas, Polars and Rust benchmark suite."""
        from .benchmark import run_benchmark_suite

        result = run_benchmark_suite(
            self.data_dir,
            canonical_date(date),
            num_symbols=symbols,
            events_per_symbol=events_per_symbol,
            pandas_symbols=pandas_symbols,
            stress_symbols=stress_symbols,
            shards=shards,
            seed=seed,
            market=self.market,
        )
        if report is not None:
            from .reporting import generate_html_report

            generate_html_report(report, benchmark=result, market=self.market)
        return result

    def inspect(self, symbol_id: int, date: str, *, snapshots: int = 5) -> list[dict]:
        """Sample the book at the configured depth. Sizes are integer quantity units."""
        from . import _core

        if snapshots < 1:
            raise ValueError("snapshots must be positive")
        date = canonical_date(date)
        adapter = PipelineRunner(self.config, self._adapter).adapter
        path = _symbol_shard(adapter.get_shard_paths(date), symbol_id, date)
        profile = self.market
        rows = _core.replay_symbol_lob(
            str(path), symbol_id, max_snapshots=snapshots, market_json=profile.to_rust_json()
        )
        for row in rows:
            for side in ("bids", "asks"):
                row[side] = row[side][: profile.lob_depth]
        return rows

    def sweep(
        self,
        date: str,
        param_grid: list[dict[str, Any]],
        *,
        factors: list[str] | None = None,
        force: bool = True,
    ) -> pl.DataFrame:
        """Compare one day of diagnostics per parameter set, with zero-based run IDs.

        Select transformed columns such as big_order_net_ratio_winsor to study mad_k.
        Each run publishes to its configured data directory, so only the last panel remains.
        """
        frames = []
        for run_id, params in enumerate(param_grid):
            trial = self.with_params(**params)
            if factors is not None:
                trial._config.diagnostics.factor_cols = factors
            diagnostics = trial.run(date=date, force=force).diagnostics
            if diagnostics is None:
                raise ValueError("A sweep requires enabled diagnostics and forward returns")
            tags = {"run_id": run_id, **params}
            frames.append(
                diagnostics.select(
                    *(pl.lit(v).alias(k) for k, v in tags.items()),
                    *_METRICS,
                )
            )
        if not frames:
            return pl.DataFrame(
                schema={
                    "run_id": pl.Int64,
                    "factor": pl.String,
                    **dict.fromkeys(_METRICS[1:], pl.Float64),
                }
            )
        return pl.concat(frames, how="diagonal_relaxed")


def _symbol_shard(paths: list[Path], symbol_id: int, date: str) -> Path:
    for path in paths:
        match = (
            pl.scan_parquet(path, hive_partitioning=False)
            .filter(pl.col("symbol_id") == symbol_id)
            .select("symbol_id")
            .head(1)
            .collect()
        )
        if not match.is_empty():
            return path
    raise ValueError(f"Symbol {symbol_id} not found for {date}")
