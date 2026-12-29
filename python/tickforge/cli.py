"""TickForge terminal entry point."""

import json
import os
from collections.abc import Callable
from decimal import Decimal
from functools import wraps
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, ParamSpec

import polars as pl
import typer
import yaml
from rich.console import Console
from rich.table import Table

from . import __version__
from .adapters import (
    PartitionedParquetAdapter,
    SchemaMapping,
)
from .config import PipelineConfig, canonical_date
from .contracts import L2_EVENTS_SCHEMA_VERSION
from .factors.registry import ALL_BUILTIN_FACTORS, STAGE2_REGISTRY, get_stage1_catalog
from .market import MarketProfile, list_market_presets
from .pipeline import PipelineRunner
from .sdk import Engine, _symbol_shard

app = typer.Typer(
    no_args_is_help=True, help="TickForge · Market-agnostic tick and order-book research"
)
console = Console()
P = ParamSpec("P")
Positive = Annotated[int, typer.Option(min=1)]
Threads = Annotated[int | None, typer.Option(min=1, help="Number of Rust worker threads.")]
Input = Annotated[Path | None, typer.Option(exists=True, dir_okay=False, readable=True)]
Day = Annotated[str, typer.Option(help="Trading date (YYYY-MM-DD).")]
Market = Annotated[str, typer.Option(help="Market preset name or profile YAML path.")]
DEFAULT_DATE = "2025-03-03"
DATA = Path("data")


def _guard(fn: Callable[P, None]) -> Callable[P, None]:  # noqa: UP047 - Python 3.11 support
    """Keep user input and native engine errors concise in the terminal."""

    @wraps(fn)
    def command(*args: P.args, **kwargs: P.kwargs) -> None:
        try:
            fn(*args, **kwargs)
        except (
            ValueError,
            RuntimeError,
            OSError,
            ImportError,
            yaml.YAMLError,
            pl.exceptions.PolarsError,
        ) as exc:
            Console(stderr=True).print(f"Error: {exc}", style="red", markup=False)
            raise typer.Exit(1) from exc

    return command


_STARTER_SCRIPT = '''"""Run from the project directory with python run_custom.py."""

import polars as pl

import tickforge as tf


# A daily expression can use any selected Stage 1 column.
@tf.factor("buy_pressure", "Active buying centered at 50%", requires_atomic_bars=False)
def buy_pressure(bars, daily, market):
    return pl.col("active_buy_ratio") - 0.5


if __name__ == "__main__":
    base = tf.Engine.from_yaml("tickforge.yaml")
    # Keep the YAML usable by the CLI without importing this Python module.
    engine = base.with_params(derived_factors=[*base.config.stage2.derived_factors, "buy_pressure"])
    date = "2025-03-03"
    if not (engine.data_dir / "raw" / f"date={date}").exists():
        engine.simulate(date, symbols=30, events_per_symbol=500)

    result = engine.run(date, report="reports/factors.html")
    panel = pl.read_parquet(result.panel_paths[0])
    print(panel.select("symbol_id", "active_buy_ratio", "buy_pressure").head())
    audit = engine.verify_parity(date, symbols=5)
    print(f"Parity {sum(r.passed for r in audit.results)}/{len(audit.results)}")
    if not audit.all_passed:
        raise SystemExit("Rust and Pandas disagree")
'''


@app.command()
@_guard
def init(
    target_dir: Annotated[Path, typer.Argument(help="Starter project directory.")] = Path(
        "tickforge_project"
    ),
    market: Market = "cn_a_share",
    preset: Annotated[str | None, typer.Option(help="Vendor mapping preset.")] = None,
    force: Annotated[bool, typer.Option("--force", help="Replace existing starter files.")] = False,
) -> None:
    """Create a pipeline YAML, feed mapping and runnable custom factor example."""
    profile = MarketProfile.resolve(market)
    preset = preset or {
        "cn_a_share": "cn_szse_split",
        "us_equity": "us_itch_csv",
        "crypto_24x7": "crypto_l2",
    }.get(profile.name, "canonical")
    schema = SchemaMapping.preset(preset, market=profile)
    # Embed custom profiles so the project can move independently of the source YAML.
    spec = profile.model_dump() if Path(market).is_file() else profile.name
    pipeline = (
        "# Run python run_custom.py here to simulate a day and evaluate a custom factor.\n"
        "# For the built-ins, run tickforge run --config tickforge.yaml after simulation.\n"
        + yaml.safe_dump({"market": spec}, sort_keys=False, allow_unicode=True)
        + """
data:
  data_dir: data             # Relative to the working directory
  dates: []                  # Discover dates or set ["2025-03-03"]

stage1:
  selected_factors: null     # All 22, or try [trade_flow, ofi_l1_norm]
  big_order_threshold: null  # Market default in quote currency
  small_order_threshold: null
  num_threads: null          # Automatic
  cache_atomic_bars: true    # Reuse bars while tuning Stage 2

stage2:
  enabled: true              # Use the built-in derived factors
  transforms: [winsorize_mad, cs_rank, cs_zscore, neutralize_exposures]
  mad_k: 3.0                 # Clipping radius in scaled MAD units

diagnostics:
  enabled: true              # Requires forward returns, included in simulated data
  factor_cols: null          # Raw factors or a list such as [active_buy_ratio_rank]
  report_path: null          # Set a path here or use --report
"""
    )
    feed = (
        f"# Feed preset {preset}. Map vendor headers to canonical column names.\n"
        "# Table-specific entries override columns. Multipliers convert to integer units.\n"
        "# Pass --mapping mapping.yaml to tickforge convert for your own files.\n"
        + yaml.safe_dump(schema.model_dump(), sort_keys=False, allow_unicode=True)
    )
    files = {
        target_dir / "tickforge.yaml": pipeline,
        target_dir / "mapping.yaml": feed,
        target_dir / "run_custom.py": _STARTER_SCRIPT,
    }
    for path in files:
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise ValueError(f"Expected a regular file at {path}")
        if path.exists() and not force:
            raise FileExistsError(f"{path} already exists. Use --force to replace starter files.")
    target_dir.mkdir(parents=True, exist_ok=True)
    for path, content in files.items():
        with path.open("w" if force else "x", encoding="utf-8") as stream:
            stream.write(content)
    console.print(f"Created {target_dir} ({profile.name}, {preset})")
    console.print("Run python run_custom.py from the project directory.")


@app.command()
@_guard
def info() -> None:
    """Show engine version, availability, core count and factor count."""
    try:
        from . import _core
    except ImportError:
        engine = {
            "version": __version__,
            "num_cpus": os.cpu_count(),
            "builtin_factors": ALL_BUILTIN_FACTORS,
        }
        status = "unavailable (build with maturin develop --release)"
    else:
        engine = _core.engine_info()
        status = "available"
    console.print(
        f"TickForge {engine['version']}\nRust core: {status}\nCPU cores: {engine['num_cpus']}"
        f"\nSchema: {engine.get('schema_version', L2_EVENTS_SCHEMA_VERSION)}"
        f"\nMarkets: {', '.join(list_market_presets())}"
        f"\nBuilt-in factors: {len(engine['builtin_factors'])}\nStage 2 factors: {len(STAGE2_REGISTRY)}"
    )


@app.command()
@_guard
def markets() -> None:
    """Show the built-in market clocks, scales and notional thresholds."""

    def clock(ms: int) -> str:
        minutes = ms // 60_000
        return f"{minutes // 60:02}:{minutes % 60:02}"

    table = Table(
        "Preset / zone",
        "CCY / sessions",
        "Bars",
        "Price / qty / ×",
        "Big / small",
        title="TickForge markets · local time · 60s bars",
        show_lines=True,
        padding=(0, 1),
    )
    for name in list_market_presets():
        m = MarketProfile.preset(name)
        sessions = "\n".join(f"{clock(s.start_ms)}–{clock(s.end_ms)}" for s in m.sessions)
        table.add_row(
            f"[bold]{m.name}[/bold]\n{m.timezone}",
            f"{m.quote_currency}\n{sessions}",
            str(m.total_buckets),
            f"{m.price_scale:g} / {m.qty_scale:g}\n× {m.contract_multiplier:g}",
            f"{m.big_order_threshold:,.0f}\n{m.small_order_threshold:,.0f}",
        )
    console.print(table)


@app.command()
@_guard
def factors() -> None:
    """List Stage 1 and registered Stage 2 factors."""
    table = Table("Stage", "Family", "Factor", "Description", title="TickForge factors")
    for item in get_stage1_catalog():
        table.add_row("1", item["group"], item["name"], item["description"])
    for spec in STAGE2_REGISTRY.values():
        table.add_row(
            "2", "bar" if spec.requires_atomic_bars else "daily", spec.name, spec.description
        )
    console.print(table)


@app.command()
@_guard
def sim(
    market: Market = "cn_a_share",
    date: Day = DEFAULT_DATE,
    days: Annotated[int, typer.Option(min=1, help="Consecutive calendar days.")] = 1,
    symbols: Positive = 100,
    events_per_symbol: Positive = 3000,
    shards: Positive = 8,
    output: Path = DATA,
    seed: Annotated[int, typer.Option(min=0)] = 42,
    threads: Threads = None,
    overwrite: Annotated[
        bool, typer.Option("--overwrite", help="Replace existing raw shards for the date(s).")
    ] = False,
) -> None:
    """Generate matching-engine-consistent synthetic partitions and metadata."""
    engine = Engine(market, data_dir=output, threads=threads)
    for stats in engine.simulate(
        date,
        days=days,
        symbols=symbols,
        events_per_symbol=events_per_symbol,
        shards=shards,
        seed=seed,
        overwrite=overwrite,
    ):
        day = stats["date"]
        console.print(
            f"{day}  {stats['num_symbols']:,} symbols  {stats['total_events']:,} events  "
            f"{stats['events_per_sec']:,.0f} events/s  {output}"
        )


def _split(value: str) -> list[str]:
    items = [s.strip() for s in value.split(",")]
    if not all(items):
        raise ValueError("Expected a comma-separated list of nonempty values")
    return items


@app.command()
@_guard
def run(
    config: Input = None,
    market: Annotated[
        str | None,
        typer.Option(help="Override YAML with a preset or profile path (default cn_a_share)."),
    ] = None,
    data_dir: Path | None = None,
    date: str | None = None,
    dates: Annotated[str | None, typer.Option(help="Comma-separated YYYY-MM-DD dates.")] = None,
    factors: Annotated[
        str | None, typer.Option(help="Comma-separated Stage 1 factors or groups.")
    ] = None,
    threads: Threads = None,
    force: Annotated[bool, typer.Option("--force", help="Ignore cached Stage 1 outputs.")] = False,
    report: Annotated[Path | None, typer.Option(help="Standalone HTML report path.")] = None,
) -> None:
    """Run Stage 1, Stage 2 and diagnostics. CLI values override the YAML."""
    if date is not None and dates is not None:
        raise typer.BadParameter("Choose --date or --dates")
    cfg = (
        PipelineConfig.from_yaml(config, market=market)
        if config
        else PipelineConfig(market=MarketProfile.resolve(market))
    )
    values = cfg.model_dump()
    if data_dir is not None:
        values["data"]["data_dir"] = data_dir
    if date is not None:
        values["data"]["dates"] = [date]
    if dates is not None:
        values["data"]["dates"] = _split(dates)
    if factors is not None:
        values["stage1"]["selected_factors"] = _split(factors)
    if threads is not None:
        values["stage1"]["num_threads"] = threads
    result = PipelineRunner(PipelineConfig.model_validate(values)).run(
        force=force, report_path=report
    )
    for stats, path in zip(
        result.stage1_results, result.panel_paths or result.daily_paths, strict=True
    ):
        state = "cached" if stats["cached"] else "computed"
        console.print(f"{stats['date']}  Stage 1 {state}  {stats['num_symbols']:,} symbols  {path}")
    if result.diagnostics is not None:
        from .reporting import render_diagnostics_terminal

        render_diagnostics_terminal(result.diagnostics, console=console, market=cfg.market)
    if result.report_path:
        console.print(f"Report: {result.report_path}")
    console.print(f"Completed {len(result.dates)} day(s) in {result.elapsed_sec:.3f}s")


@app.command()
@_guard
def parity(
    market: Market = "cn_a_share",
    data_dir: Path = DATA,
    date: Day = DEFAULT_DATE,
    symbols: Positive = 10,
    rtol: Annotated[float, typer.Option(min=0)] = 1e-6,
    atol: Annotated[float, typer.Option(min=0)] = 1e-7,
    report: Path | None = None,
) -> None:
    """Compare Rust with the Pandas reference. Exit nonzero for mismatches."""
    from .parity import run_parity_check
    from .reporting import generate_html_report, render_parity_terminal

    result = run_parity_check(
        market=MarketProfile.resolve(market),
        data_dir=data_dir,
        date=canonical_date(date),
        num_symbols=symbols,
        atol=atol,
        rtol=rtol,
    )
    render_parity_terminal(result, console=console)
    if report:
        console.print(f"Report: {generate_html_report(report, parity=result)}")
    if not result.all_passed:
        raise typer.Exit(1)


@app.command()
@_guard
def bench(
    market: Market = "cn_a_share",
    data_dir: Path = Path("data/bench"),
    date: Day = DEFAULT_DATE,
    symbols: Positive = 200,
    events_per_symbol: Positive = 3000,
    pandas_symbols: Positive = 20,
    stress_symbols: Annotated[int | None, typer.Option(min=1)] = None,
    shards: Positive = 16,
    report: Path = Path("reports/benchmark.html"),
    json_out: Path | None = None,
) -> None:
    """Benchmark Pandas, Polars and Rust, shared I/O, memory and thread scaling."""
    from .benchmark import run_benchmark_suite
    from .reporting import generate_html_report, render_benchmark_terminal

    result = run_benchmark_suite(
        market=MarketProfile.resolve(market),
        data_dir=data_dir,
        date=canonical_date(date),
        num_symbols=symbols,
        events_per_symbol=events_per_symbol,
        pandas_symbols=pandas_symbols,
        stress_symbols=stress_symbols,
        shards=shards,
    )
    render_benchmark_terminal(result, console=console)
    console.print(f"Report: {generate_html_report(report, benchmark=result)}")
    if json_out:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(
            json.dumps(result.to_dict(), indent=2, allow_nan=False) + "\n", encoding="utf-8"
        )
        console.print(f"JSON: {json_out}")


def _levels(levels: list[tuple[float, int]], profile: MarketProfile, precision: int) -> str:
    return "\n".join(
        f"{price:.{precision}f} × {profile.qty(size):,.12g}"
        for price, size in levels[: profile.lob_depth]
        if size > 0
    )


@app.command()
@_guard
def inspect(
    symbol_id: Annotated[int, typer.Option(min=0, max=2**32 - 1)],
    data_dir: Path = DATA,
    date: Day = DEFAULT_DATE,
    snapshots: Positive = 5,
    market: Market = "cn_a_share",
) -> None:
    """Show sampled top-five quotes and daily factors for one symbol."""
    from . import _core

    profile = MarketProfile.resolve(market)
    precision = max(0, -Decimal(str(profile.price_scale)).normalize().as_tuple().exponent)
    date = canonical_date(date)
    paths = PartitionedParquetAdapter(data_dir).get_shard_paths(date)
    predicate = pl.col("symbol_id") == symbol_id
    path = _symbol_shard(paths, symbol_id, date)
    rows = _core.replay_symbol_lob(
        str(path), symbol_id, max_snapshots=snapshots, market_json=profile.to_rust_json()
    )
    table = Table(
        "Seq",
        profile.timezone,
        "Bids",
        "Asks",
        "Mid",
        "Spread (bps)",
        "QI",
        show_lines=True,
        title=f"{date} · {symbol_id:06d} · {profile.timezone} · Top {profile.lob_depth}",
    )
    for row in rows:
        sec, ms = divmod(row["timestamp_ms"], 1000)
        table.add_row(
            str(row["biz_seq"]),
            f"{sec // 3600:02}:{sec // 60 % 60:02}:{sec % 60:02}.{ms:03}",
            _levels(row["bids"], profile, precision),
            _levels(row["asks"], profile, precision),
            f"{row['mid']:.{precision + 1}f}",
            f"{row['spread_bps']:.3f}",
            f"{row['qi_l1']:.4f}",
        )
    console.print(table)
    daily = data_dir / "stage1_daily" / f"date={date}.parquet"
    data = pl.DataFrame()
    if daily.is_file() and daily.stat().st_mtime_ns >= path.stat().st_mtime_ns:
        import pyarrow.parquet as pq

        metadata = pq.read_metadata(daily).metadata or {}
        stage1 = json.loads(metadata.get(b"tickforge.stage1", b"{}"))
        if stage1.get("market") == profile.model_dump():
            data = pl.scan_parquet(daily, hive_partitioning=False).filter(predicate).collect()
    if data.is_empty():
        # Replay only the requested instrument and leave date-level caches untouched.
        with TemporaryDirectory() as scratch:
            tape = Path(scratch) / "symbol.parquet"
            output = Path(scratch) / "daily.parquet"
            pl.scan_parquet(path, hive_partitioning=False).filter(predicate).sink_parquet(tape)
            _core.run_stage1_day([str(tape)], date, str(output), market_json=profile.to_rust_json())
            data = pl.read_parquet(output)
    table = Table("Factor", "Value", title="Daily factors")
    for key, value in data.row(0, named=True).items():
        if key in ALL_BUILTIN_FACTORS:
            table.add_row(key, f"{value:.8g}" if value is not None else "—")
    console.print(table)


@app.command()
@_guard
def convert(
    date: Day,
    orders: Input = None,
    trades: Input = None,
    events: Input = None,
    output: Path = DATA,
    shards: Positive = 8,
    mapping: Input = None,
    market: Market = "cn_a_share",
    preset: Annotated[
        str | None,
        typer.Option(help="canonical, cn_sse_merged, cn_szse_split, us_itch_csv or crypto_l2"),
    ] = None,
    allow_approximate_order: Annotated[
        bool,
        typer.Option(
            "--allow-approx-order", help="Allow orders before same-ms trades without biz_seq."
        ),
    ] = False,
) -> None:
    """Convert CSV, CSV.GZ or Parquet. Supply --events or both --orders and --trades."""
    paths = Engine(market, data_dir=output).ingest(
        date,
        events=events,
        orders=orders,
        trades=trades,
        mapping=mapping,
        preset=preset,
        shards=shards,
        allow_approximate_order=allow_approximate_order,
    )
    console.print(f"Wrote {len(paths)} populated shards to {paths[0].parent}")


if __name__ == "__main__":
    app()
