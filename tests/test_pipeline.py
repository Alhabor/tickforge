"""Stage-2 mathematics, native cache lifecycle, and real benchmark reporting."""

import json
import os

import polars as pl
import psutil
import pytest

from tickforge.baselines import ALL_BUILTIN_FACTORS, CORE_COLUMNS
from tickforge.benchmark import _even_sample, run_benchmark_suite
from tickforge.config import (
    DataConfig,
    DiagnosticsConfig,
    PipelineConfig,
    Stage1Config,
    Stage2Config,
)
from tickforge.factors import evaluate_factors
from tickforge.factors.stage2 import cs_rank, cs_zscore, neutralize_industry_mktcap, run_stage2_day
from tickforge.pipeline import PipelineRunner
from tickforge.reporting import generate_html_report

from .test_orderbook import AM, DATE, add, shard, trade


def test_selected_derived_factor_and_clock_boundaries():
    daily = pl.DataFrame({"date": [DATE], "symbol_id": [1]})
    bars = pl.DataFrame(
        {
            "date": DATE,
            "symbol_id": 1,
            "minute_idx": [0, 29, 30, 206, 207, 236],
            "minute_ofi_l1": [2.0, -1.0, 100.0, 0.0, 0.0, 0.0],
            "active_buy_amt": [0.0, 0.0, 0.0, 500.0, 3.0, 1.0],
            "active_sell_amt": [0.0, 0.0, 0.0, 0.0, 0.0, 2.0],
        }
    )
    cfg = Stage2Config(derived_factors=["open_30m_ofi_ratio", "tail_30m_net_inflow"], transforms=[])
    panel = run_stage2_day(daily, bars, None, cfg)
    assert panel["open_30m_ofi_ratio"][0] == pytest.approx(1 / 3)
    assert panel["tail_30m_net_inflow"][0] == 2
    gap = bars.head(1).with_columns(
        minute_idx=pl.lit(15, dtype=pl.Int64), minute_ofi_l1=float("nan")
    )
    with_gap = run_stage2_day(daily, bars.vstack(gap), None, cfg)
    assert with_gap["open_30m_ofi_ratio"][0] == pytest.approx(1 / 3)
    with pytest.raises(ValueError, match="atomic"):
        run_stage2_day(daily, None, None, cfg)


def test_cross_section_and_forward_return_alignment():
    panel = pl.DataFrame(
        {
            "date": DATE,
            "symbol_id": list(range(6)),
            "signal": [1.0, 2.0, 3.0, 4.0, 5.0, float("nan")],
        }
    )
    returns = panel.select(
        "date", "symbol_id", (pl.col("symbol_id") * -0.01).alias("fwd_ret_1d")
    ).reverse()
    diag = evaluate_factors(panel, returns, ["signal"]).row(0, named=True)
    assert diag["coverage"] == pytest.approx(5 / 6)
    assert diag["ic"] == pytest.approx(-1)
    assert diag["rank_ic"] == pytest.approx(-1)
    assert diag["q5_minus_q1_bps"] == pytest.approx(-400)
    assert cs_rank(panel, ["signal"])["signal_rank"].to_list() == [0.2, 0.4, 0.6, 0.8, 1.0, None]
    z = cs_zscore(panel, ["signal"])["signal_zscore"]
    assert z.mean() == pytest.approx(0)
    assert z.std(ddof=0) == pytest.approx(1)


def test_saturated_industry_fit_has_null_residuals():
    panel = pl.DataFrame(
        {
            "date": DATE,
            "symbol_id": [1, 2, 3, 4, 5],
            "industry": list("ABCDE"),
            "mkt_cap_yi": [10, 20, 30, 40, 50],
            "signal": [3.1, -2.0, 0.7, 4.0, 5.2],
        }
    )
    result = neutralize_industry_mktcap(panel, ["signal"])
    assert result["signal_neutral"].null_count() == 5


def test_pipeline_prefers_point_in_time_symbols(tmp_path):
    shard(tmp_path, *[[trade(AM, 1, 100_000, qty)] for qty in range(1, 6)])
    meta = tmp_path / "meta"
    meta.mkdir()
    symbols = pl.DataFrame(
        {"symbol_id": [1, 2, 3, 4, 5], "industry": list("ABCDE"), "mkt_cap_yi": 10},
        schema_overrides={"symbol_id": pl.UInt32},
    )
    symbols.write_parquet(meta / "symbols.parquet")
    symbols.with_columns(industry=pl.lit("A")).write_parquet(meta / f"symbols_date={DATE}.parquet")
    config = PipelineConfig(
        data=DataConfig(data_dir=tmp_path, dates=[DATE]),
        stage2=Stage2Config(
            derived_factors=[],
            transforms=["neutralize_industry_mktcap"],
            transform_factors=["total_volume"],
        ),
        diagnostics=DiagnosticsConfig(enabled=False),
    )
    panel = pl.read_parquet(PipelineRunner(config).run().panel_paths[0])
    # One industry and equal caps imply simple demeaning. Static metadata would saturate the fit.
    assert panel["total_volume_neutral"].to_list() == pytest.approx([-2, -1, 0, 1, 2])


def test_atomic_minutes_respect_explicit_lob_disable(tmp_path):
    shard(
        tmp_path,
        [add(AM, 1, 100_000, 100, 1), add(AM, 2, 100_200, 100, 2), trade(AM, 1, 100_200, 10, 0, 2)],
    )
    result = PipelineRunner(
        PipelineConfig(
            data=DataConfig(data_dir=tmp_path, dates=[DATE]),
            stage1=Stage1Config(
                selected_factors=["vwap_dev"], enable_lob=False, cache_atomic_1m=True
            ),
            stage2=Stage2Config(enabled=False),
            diagnostics=DiagnosticsConfig(enabled=False),
        )
    ).run()
    assert result.stage1_results[0]["enable_lob"] is False
    bars = pl.read_parquet(result.atomic_paths[0])
    assert bars["volume"].sum() == 10
    assert bars["minute_ofi_l1"].is_nan().all()
    assert bars["avg_spread_bps"].is_nan().all()


def test_simulation_refuses_to_clobber_existing_shards(tmp_path):
    from tickforge import _core

    path = shard(tmp_path, [trade(AM, 1, 100_000, 123)])
    original = pl.read_parquet(path)
    with pytest.raises(ValueError, match="overwrite"):
        _core.generate_synthetic_day(str(tmp_path), DATE, 2, 300, 1, overwrite=False)
    assert pl.read_parquet(path).equals(original)


def test_pipeline_cache_and_minute_conservation(tmp_path):
    from tickforge import _core

    _core.generate_synthetic_day(str(tmp_path), DATE, 12, 500, 3)
    config = PipelineConfig(data=DataConfig(data_dir=tmp_path, dates=[DATE]))
    runner = PipelineRunner(config)
    result = runner.run(report_path=tmp_path / "summary.html")
    assert not result.cached_dates
    daily, bars, panel = [
        pl.read_parquet(paths[0], hive_partitioning=False)
        for paths in (result.daily_paths, result.atomic_paths, result.panel_paths)
    ]
    assert daily.columns == CORE_COLUMNS + ALL_BUILTIN_FACTORS
    assert daily.height == panel.height == 12
    assert daily["symbol_id"].is_sorted()
    assert "open_30m_ofi_ratio" in panel.columns
    assert result.diagnostics.height >= 22
    assert "Factor IC diagnostics" in result.report_path.read_text()
    assert bars["minute_idx"].max() < 237
    assert bars.select("symbol_id", "minute_idx").is_duplicated().sum() == 0
    sums = (
        bars.group_by("symbol_id")
        .agg(pl.col("volume", "n_trades", "n_orders", "n_cancels").sum())
        .sort("symbol_id")
    )
    for col in ("n_trades", "n_orders", "n_cancels", "volume"):
        assert sums[col].to_list() == daily["total_volume" if col == "volume" else col].to_list()
    assert runner.run().cached_dates == [DATE]
    assert not runner.run(force=True).cached_dates
    changed = config.model_copy(update={"stage1": Stage1Config(big_order_threshold_rmb=100_000)})
    assert not PipelineRunner(changed).run().cached_dates


def test_benchmark_sample_spans_sorted_universe():
    counts = pl.DataFrame({"symbol_id": [1, 2, 4, 10, 14, 19, 27], "len": [1, 5, 9, 7, 4, 2, 8]})
    assert _even_sample(counts, 3).rows() == [(1, 1), (10, 7), (27, 8)]
    assert _even_sample(counts, 1).rows() == [(10, 7)]


def test_benchmark_modes_rss_and_static_report(tmp_path, monkeypatch):
    monitored = set()
    process = psutil.Process

    def observe(pid=None):
        child = process(pid)
        monitored.add(child.pid)
        return child

    monkeypatch.setattr(psutil, "Process", observe)
    report = run_benchmark_suite(tmp_path, DATE, 5, 300, 2, stress_symbols=6, shards=2)
    rows = report.engine_comparison
    assert [r.num_factors for r in rows] == [14, 14, 14, 22, 22]
    assert [r.num_symbols for r in rows] == [2, 5, 5, 2, 5]
    assert [r.num_factors for r in report.shared_io_scaling] == [1, 8, 14, 22]
    cpus = os.cpu_count() or 1
    assert [r.num_threads for r in report.thread_scaling] == sorted(
        {min(cpus, n) for n in [1, 2, 4, cpus]}
    )
    assert report.stress_test.num_symbols == 6
    workloads = rows + report.shared_io_scaling + report.thread_scaling + [report.stress_test]
    assert os.getpid() not in monitored
    assert len(monitored) == len(workloads)
    for r in workloads:
        assert r.elapsed_sec > 0 and r.peak_rss_mb > 0
        assert r.events_per_sec == pytest.approx(r.total_events / r.elapsed_sec)
    for pandas, rust in [(rows[0], rows[2]), (rows[3], rows[4])]:
        assert pandas.extrapolated_full_day_sec == pytest.approx(
            rust.total_events / pandas.events_per_sec
        )
        assert rust.speedup_vs_pandas == pytest.approx(rust.events_per_sec / pandas.events_per_sec)
    json.dumps(report.to_dict(), allow_nan=False)
    html = generate_html_report(
        tmp_path / "nested" / "bench.html", benchmark=report, title="<unsafe>"
    ).read_text()
    assert "isolated subprocess" in html and "ru_maxrss" in html
    assert html.count("<svg") == 3 and "<script" not in html and "<link" not in html
    assert "&lt;unsafe&gt;" in html and "<unsafe>" not in html
