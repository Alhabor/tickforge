"""TickForge terminal entry point."""

import json
import os
from collections.abc import Callable
from datetime import date as Date
from datetime import timedelta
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
    CsvIngestionAdapter,
    PartitionedParquetAdapter,
    SchemaMapping,
    convert_to_canonical_parquet,
)
from .config import PipelineConfig, canonical_date
from .factors.registry import ALL_BUILTIN_FACTORS, STAGE2_REGISTRY, get_stage1_catalog
from .pipeline import PipelineRunner

app = typer.Typer(no_args_is_help=True, help="TickForge · A-share Level 2 research pipeline")
console = Console()
P = ParamSpec("P")
Positive = Annotated[int, typer.Option(min=1)]
Threads = Annotated[int | None, typer.Option(min=1, help="Number of Rust worker threads.")]
Input = Annotated[Path | None, typer.Option(exists=True, dir_okay=False, readable=True)]
Day = Annotated[str, typer.Option(help="Trading date (YYYY-MM-DD).")]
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
        f"\nBuilt-in factors: {len(engine['builtin_factors'])}\nStage 2 factors: {len(STAGE2_REGISTRY)}"
    )


@app.command()
@_guard
def factors() -> None:
    """List Stage 1 and registered Stage 2 factors."""
    table = Table("Stage", "Family", "Factor", "Description", title="TickForge factors")
    for item in get_stage1_catalog():
        table.add_row("1", item["group"], item["name"], item["description"])
    for spec in STAGE2_REGISTRY.values():
        table.add_row(
            "2", "minute" if spec.requires_atomic_1m else "daily", spec.name, spec.description
        )
    console.print(table)


@app.command()
@_guard
def sim(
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
    from . import _core

    start = Date.fromisoformat(canonical_date(date))
    # Rust mixes the date into event streams. Keep the shared symbol master stable.
    for i in range(days):
        day = (start + timedelta(days=i)).isoformat()
        stats = _core.generate_synthetic_day(
            output_dir=str(output),
            date=day,
            num_symbols=symbols,
            events_per_symbol=events_per_symbol,
            num_shards=shards,
            seed=seed,
            num_threads=threads,
            overwrite=overwrite,
        )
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
    cfg = PipelineConfig.from_yaml(config) if config else PipelineConfig()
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

        render_diagnostics_terminal(result.diagnostics, console=console)
    if result.report_path:
        console.print(f"Report: {result.report_path}")
    console.print(f"Completed {len(result.dates)} day(s) in {result.elapsed_sec:.3f}s")


@app.command()
@_guard
def parity(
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
        data_dir=data_dir, date=canonical_date(date), num_symbols=symbols, atol=atol, rtol=rtol
    )
    render_parity_terminal(result, console=console)
    if report:
        console.print(f"Report: {generate_html_report(report, parity=result)}")
    if not result.all_passed:
        raise typer.Exit(1)


@app.command()
@_guard
def bench(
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


def _levels(levels: list[tuple[float, int]]) -> str:
    return "\n".join(f"{price:.4f} × {size:,}" for price, size in levels if size > 0)


@app.command()
@_guard
def inspect(
    symbol_id: Annotated[int, typer.Option(min=0, max=2**32 - 1)],
    data_dir: Path = DATA,
    date: Day = DEFAULT_DATE,
    snapshots: Positive = 5,
) -> None:
    """Show sampled top-five quotes and daily factors for one symbol."""
    from . import _core

    date = canonical_date(date)
    paths = PartitionedParquetAdapter(data_dir).get_shard_paths(date)
    predicate = pl.col("symbol_id") == symbol_id
    for path in paths:
        if (
            not pl.scan_parquet(path, hive_partitioning=False)
            .filter(predicate)
            .select("symbol_id")
            .head(1)
            .collect()
            .is_empty()
        ):
            break
    else:
        raise ValueError(f"Symbol {symbol_id} not found for {date}")
    rows = _core.replay_symbol_lob(str(path), symbol_id, max_snapshots=snapshots)
    table = Table(
        "Seq",
        "Shanghai",
        "Bids",
        "Asks",
        "Mid",
        "Spread (bps)",
        "QI",
        show_lines=True,
        title=f"{date} · {symbol_id:06d} · Top 5",
    )
    for row in rows:
        sec, ms = divmod(row["timestamp_ms"], 1000)
        table.add_row(
            str(row["biz_seq"]),
            f"{sec // 3600:02}:{sec // 60 % 60:02}:{sec % 60:02}.{ms:03}",
            _levels(row["bids"]),
            _levels(row["asks"]),
            f"{row['mid']:.4f}",
            f"{row['spread_bps']:.3f}",
            f"{row['qi_l1']:.4f}",
        )
    console.print(table)
    daily = data_dir / "stage1_daily" / f"date={date}.parquet"
    data = pl.DataFrame()
    if daily.is_file() and daily.stat().st_mtime_ns >= path.stat().st_mtime_ns:
        data = pl.scan_parquet(daily, hive_partitioning=False).filter(predicate).collect()
    if data.is_empty():
        # Replay only the requested stock and leave date-level caches untouched.
        with TemporaryDirectory() as scratch:
            tape = Path(scratch) / "symbol.parquet"
            output = Path(scratch) / "daily.parquet"
            pl.scan_parquet(path, hive_partitioning=False).filter(predicate).sink_parquet(tape)
            _core.run_stage1_day([str(tape)], date, str(output))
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
    allow_approximate_order: Annotated[
        bool,
        typer.Option(
            "--allow-approx-order", help="Allow orders before same-ms trades without biz_seq."
        ),
    ] = False,
) -> None:
    """Convert CSV, CSV.GZ or Parquet. Supply --events or both --orders and --trades."""
    if (events is None and (orders is None or trades is None)) or (
        events is not None and (orders is not None or trades is not None)
    ):
        raise typer.BadParameter("Use --events alone or --orders and --trades together")
    schema = SchemaMapping.from_yaml(mapping) if mapping else SchemaMapping()
    inputs = [p for p in (events, orders, trades) if p is not None]
    if all(p.name.lower().endswith((".csv", ".csv.gz")) for p in inputs):
        paths = CsvIngestionAdapter(output, schema).convert(
            date,
            events=events,
            orders=orders,
            trades=trades,
            num_shards=shards,
            allow_approximate_order=allow_approximate_order,
        )
    elif all(p.suffix.lower() in (".parquet", ".pq") for p in inputs):
        paths = convert_to_canonical_parquet(
            output,
            date,
            events=events,
            orders=orders,
            trades=trades,
            mapping=schema,
            num_shards=shards,
            allow_approximate_order=allow_approximate_order,
        )
    else:
        raise typer.BadParameter("Supply either CSV/CSV.GZ files or Parquet files")
    console.print(f"Wrote {len(paths)} populated shards to {paths[0].parent}")


if __name__ == "__main__":
    app()
