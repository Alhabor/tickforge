"""End-to-end, process-isolated Stage-1 timings, including daily Parquet output."""

import json
import os
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import perf_counter
from typing import Any

import polars as pl
import psutil

from .baselines import ALL_BUILTIN_FACTORS, TRADE_FACTORS
from .baselines.polars_engine import POLARS_SUPPORTED_FACTORS
from .market import MarketProfile


@dataclass
class EngineBenchRow:
    engine: str
    mode: str
    num_symbols: int
    total_events: int
    num_factors: int
    enable_lob: bool
    num_threads: int
    elapsed_sec: float
    events_per_sec: float
    peak_rss_mb: float
    speedup_vs_pandas: float | None = None
    extrapolated_full_day_sec: float | None = None


@dataclass
class BenchmarkReport:
    date: str
    cpu_count: int
    ram_gb: float
    engine_comparison: list[EngineBenchRow]
    shared_io_scaling: list[EngineBenchRow]
    thread_scaling: list[EngineBenchRow]
    market: str
    stress_test: EngineBenchRow | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _worker(
    engine: str,
    paths: list[str],
    date: str,
    factors: list[str],
    threads: int,
    lob: bool,
    output: str,
    atomic: str | None,
    market_json: str,
) -> dict[str, Any]:
    """Run exactly one engine. Exclude imports and IPC from the wall clock."""
    try:
        import resource
    except ImportError:
        resource = None

    if engine == "Pandas":
        from .baselines.pandas_ref import compute_stage1_pandas
    elif engine == "Polars":
        from .baselines.polars_engine import compute_stage1_polars
    else:
        from . import _core

    profile = MarketProfile.model_validate_json(market_json)
    native = {}
    start = perf_counter()
    if engine == "Pandas":
        compute_stage1_pandas(
            paths, date, selected_factors=factors, enable_lob=lob, market=profile
        ).to_parquet(output, index=False, compression="zstd")
    elif engine == "Polars":
        compute_stage1_polars(paths, date, factors, market=profile).write_parquet(output)
    else:
        native = _core.run_stage1_day(
            paths,
            date,
            output,
            atomic_bars_output_path=atomic,
            market_json=market_json,
            selected_factors=factors,
            num_threads=threads,
            enable_lob=lob,
        )
    elapsed = perf_counter() - start
    if resource is not None:
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_bytes = peak if sys.platform == "darwin" else peak * 1024
    else:
        mem = psutil.Process().memory_info()
        peak_bytes = getattr(mem, "peak_wset", mem.rss)
    return {
        "elapsed_sec": elapsed,
        "peak_bytes": peak_bytes,
        "native": native,
    }


def _measure(**workload: Any) -> tuple[float, float, dict[str, Any]]:
    """Sample the child every 2 ms and include short spikes captured by the kernel."""
    env = {**os.environ, "PYTHONUTF8": "1"}
    with subprocess.Popen(
        [sys.executable, "-m", "tickforge.benchmark"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        env=env,
    ) as proc:
        done = Event()
        peak = 0

        def sample() -> None:
            nonlocal peak
            try:
                child = psutil.Process(proc.pid)
                while not done.is_set():
                    peak = max(peak, child.memory_info().rss)
                    done.wait(0.002)
            except psutil.NoSuchProcess:
                pass  # Child exited between samples.

        sampler = Thread(target=sample, name="tickforge-rss", daemon=True)
        sampler.start()
        try:
            stdout, stderr = proc.communicate(json.dumps(workload))
        finally:
            done.set()
            sampler.join()
        if proc.returncode:
            raise RuntimeError(
                f"{workload['engine']} benchmark failed ({proc.returncode}): {stderr}"
            )
    result = json.loads(stdout)
    rss_mb = max(peak, result["peak_bytes"]) / 2**20
    return result["elapsed_sec"], rss_mb, result["native"]


def _even_sample(counts: pl.DataFrame, size: int) -> pl.DataFrame:
    """Spread the sample across the sorted universe, taking the middle for a singleton."""
    if counts.height <= size:
        return counts
    if size == 1:
        return counts.slice(counts.height // 2, 1)
    return counts[[round(i * (counts.height - 1) / (size - 1)) for i in range(size)]]


@dataclass
class _Dataset:
    paths: list[str]
    symbols: int
    events: int


def run_benchmark_suite(
    data_dir: str | Path,
    date: str,
    num_symbols: int = 200,
    events_per_symbol: int = 3000,
    pandas_symbols: int = 20,
    stress_symbols: int | None = None,
    shards: int = 16,
    seed: int = 42,
    market: MarketProfile | str | Path | None = None,
) -> BenchmarkReport:
    """Reuse raw shards up to num_symbols, or simulate an isolated day if absent.

    Preparation and stress generation are untimed. Extrapolate by raw event counts,
    since symbol activity need not be uniform. Only the stress run writes atomic bars.
    """
    from . import _core
    from .parity import _sample_shards, _symbol_counts

    if min(num_symbols, events_per_symbol, pandas_symbols, shards) < 1:
        raise ValueError("Benchmark sizes must be positive")
    if stress_symbols is not None and stress_symbols < 0:
        raise ValueError("stress_symbols cannot be negative")
    cpus = os.cpu_count() or 1
    profile = MarketProfile.resolve(market)
    market_json = profile.to_rust_json()
    report = BenchmarkReport(
        date, cpus, psutil.virtual_memory().total / 2**30, [], [], [], market=profile.name
    )
    with TemporaryDirectory(prefix="tickforge-bench-") as tmp:
        work = Path(tmp)

        def simulate(size: int, directory: str, shard_count: int | None = None) -> _Dataset:
            n_shards = min(shard_count or shards, size)
            info = _core.generate_synthetic_day(
                str(work / directory),
                date,
                size,
                events_per_symbol,
                n_shards,
                seed,
                market_json=market_json,
            )
            return _Dataset(
                list(map(str, info["shard_paths"])), info["num_symbols"], info["total_events"]
            )

        paths = sorted(map(str, (Path(data_dir) / "raw" / f"date={date}").glob("shard=*.parquet")))
        if not paths:
            paths = simulate(num_symbols, "synthetic").paths
        counts = _symbol_counts(paths)

        def subset(selected: pl.DataFrame, directory: str) -> _Dataset:
            sample = _sample_shards(paths, counts, selected, work / directory)
            return _Dataset(sample, selected.height, int(selected["len"].cast(pl.UInt64).sum()))

        universe = _even_sample(counts, num_symbols)
        day = subset(universe, "day")
        small = (
            subset(_even_sample(universe, pandas_symbols), "sample")
            if pandas_symbols < day.symbols
            else day
        )

        def run(
            data: _Dataset,
            engine: str,
            mode: str,
            factors: list[str],
            threads: int,
            *,
            atomic: bool = False,
        ) -> EngineBenchRow:
            lob = len(factors) == len(ALL_BUILTIN_FACTORS)
            elapsed, rss, native = _measure(
                engine=engine,
                market_json=market_json,
                paths=data.paths,
                date=date,
                factors=factors,
                threads=threads,
                lob=lob,
                output=str(work / f"{mode}-{engine}.parquet"),
                atomic=str(work / "atomic_bars.parquet") if atomic else None,
            )
            if native and (
                native["total_events"] != data.events
                or native["num_symbols"] != data.symbols
                or native["num_factors"] != len(factors)
            ):
                raise ValueError("Native benchmark processed a different workload")
            label = {
                "Pandas": "Pandas (naive LOB)" if lob else "Pandas (naive)",
                "Polars": "Polars (LazyFrame)",
                "Rust": "Rust One-Pass + LOB" if lob else "Rust One-Pass",
            }[engine]
            return EngineBenchRow(
                label,
                mode,
                data.symbols,
                data.events,
                len(factors),
                lob,
                native.get("num_threads", threads),
                elapsed,
                data.events / elapsed,
                rss,
            )

        for mode, factors in (
            ("non_lob_14", POLARS_SUPPORTED_FACTORS),
            ("full_lob_22", ALL_BUILTIN_FACTORS),
        ):
            baseline = run(small, "Pandas", mode, factors, 1)
            if small.symbols < day.symbols:
                baseline.extrapolated_full_day_sec = day.events / baseline.events_per_sec
            rows = [baseline]
            if not baseline.enable_lob:
                rows.append(run(day, "Polars", mode, factors, pl.thread_pool_size()))
            rows.append(run(day, "Rust", mode, factors, cpus))
            for row in rows:
                row.speedup_vs_pandas = row.events_per_sec / baseline.events_per_sec
            report.engine_comparison.extend(rows)

        for factors in (["vwap_dev"], TRADE_FACTORS, POLARS_SUPPORTED_FACTORS, ALL_BUILTIN_FACTORS):
            report.shared_io_scaling.append(
                run(day, "Rust", f"shared_io_{len(factors)}f", factors, cpus)
            )
        for n in sorted({min(n, cpus) for n in (1, 2, 4, cpus)}):
            report.thread_scaling.append(run(day, "Rust", f"threads_{n}", ALL_BUILTIN_FACTORS, n))
        if stress_symbols:
            stress = (
                subset(_even_sample(counts, stress_symbols), "stress")
                if stress_symbols <= counts.height
                else simulate(stress_symbols, "stress", shard_count=max(shards, 32))
            )
            report.stress_test = run(
                stress, "Rust", "stress", ALL_BUILTIN_FACTORS, cpus, atomic=True
            )
    return report


if __name__ == "__main__":
    print(json.dumps(_worker(**json.load(sys.stdin))))
