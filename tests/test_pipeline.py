"""Stage-2 mathematics, native cache lifecycle, and real benchmark reporting."""

import json
import os

import polars as pl
import psutil
import pyarrow.parquet as pq
import pytest

from tickforge.baselines import ALL_BUILTIN_FACTORS, CORE_COLUMNS
from tickforge.benchmark import _even_sample, run_benchmark_suite
from tickforge.config import (
    DataConfig,
    DiagnosticsConfig,
    NeutralizationConfig,
    PipelineConfig,
    Stage1Config,
    Stage2Config,
)
from tickforge.factors import evaluate_factors
from tickforge.factors.registry import STAGE2_REGISTRY, stage2_factor
from tickforge.factors.stage2 import (
    TRANSFORM_REGISTRY,
    cs_rank,
    cs_zscore,
    neutralize_industry_mktcap,
    register_transform,
    run_stage2_day,
)
from tickforge.market import MarketProfile
from tickforge.pipeline import PipelineRunner
from tickforge.reporting import generate_html_report

from .test_orderbook import AM, DATE, add, shard, trade


@pytest.mark.parametrize(
    "name,half,tail,total",
    [
        ("cn_a_share", 120, 207, 237),
        ("us_equity", 195, 360, 390),
        ("hk_equity", 150, 300, 330),
        ("crypto_24x7", 720, 1410, 1440),
        ("cn_futures", 120, 210, 240),
    ],
)
def test_selected_derived_factor_and_clock_boundaries(name, half, tail, total):
    market = MarketProfile.preset(name)
    assert market.total_buckets == total
    assert market.first_half_end_bucket == half
    assert market.open_window_end_bucket == 30
    assert market.close_window_start_bucket == tail
    daily = pl.DataFrame({"date": [DATE], "symbol_id": [1]})
    bars = pl.DataFrame(
        {
            "date": DATE,
            "symbol_id": 1,
            "bucket_idx": [0, 29, 30, half - 1, half, tail - 1, tail, total - 1],
            "bucket_ofi_l1": [2.0, -1.0, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            "active_buy_amt": [0.0, 0.0, 0.0, 3.0, 0.0, 500.0, 3.0, 1.0],
            "active_sell_amt": [0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 2.0],
            "amount": [0.0, 0.0, 0.0, 3.0, 1.0, 500.0, 3.0, 3.0],
        }
    )
    cfg = Stage2Config(
        derived_factors=["open_30m_ofi_ratio", "tail_30m_net_inflow", "am_pm_flow_diff"],
        transforms=[],
    )
    panel = run_stage2_day(daily, bars, None, cfg, market=market)
    assert panel["open_30m_ofi_ratio"][0] == pytest.approx(1 / 3)
    assert panel["tail_30m_net_inflow"][0] == 2
    assert panel["am_pm_flow_diff"][0] == pytest.approx(1 - 501 / 507)
    gap = bars.head(1).with_columns(
        bucket_idx=pl.lit(15, dtype=pl.Int64), bucket_ofi_l1=float("nan")
    )
    with_gap = run_stage2_day(daily, bars.vstack(gap), None, cfg, market=market)
    assert with_gap["open_30m_ofi_ratio"][0] == pytest.approx(1 / 3)
    with pytest.raises(ValueError, match="atomic"):
        run_stage2_day(daily, None, None, cfg, market=market)


def test_custom_stage2_factors_and_transform(request):
    @stage2_factor("tail_qty", "Executed quantity in the closing window")
    def tail_qty(atomic, daily, market):
        closing = pl.col("bucket_idx") >= market.close_window_start_bucket
        return pl.col("volume").filter(closing).sum() * market.qty_scale

    request.addfinalizer(lambda: STAGE2_REGISTRY.pop("tail_qty"))

    @stage2_factor("raw_twice", "Legacy two-argument factor", requires_atomic_bars=False)
    def raw_twice(atomic, daily):
        return pl.col("total_volume") * 2

    request.addfinalizer(lambda: STAGE2_REGISTRY.pop("raw_twice"))

    @register_transform("negate", "Invert each selected signal")
    def negate(df, factor_cols):
        return df.with_columns((-pl.col(c)).alias(f"{c}_neg") for c in factor_cols)

    request.addfinalizer(lambda: TRANSFORM_REGISTRY.pop("negate"))
    daily = pl.DataFrame({"date": DATE, "symbol_id": [1], "total_volume": 12_500})
    bars = pl.DataFrame(
        {"date": DATE, "symbol_id": 1, "bucket_idx": [1409, 1410], "volume": [10_000, 2_500]}
    )
    config = Stage2Config(derived_factors=["tail_qty", "raw_twice"], transforms=["negate"])
    panel = run_stage2_day(daily, bars, None, config, market=MarketProfile.preset("crypto_24x7"))
    assert panel.select("tail_qty", "raw_twice", "tail_qty_neg", "raw_twice_neg").row(0) == (
        0.25,
        25_000,
        -0.25,
        -25_000,
    )


def test_neutralize_custom_category_and_log_adv():
    # log(adv) is linear in [0, 1, 2] within each category. The residual
    # [1, -2, 1] is orthogonal to both that trend and each category dummy.
    daily = pl.DataFrame(
        {
            "date": DATE,
            "symbol_id": list(range(7)),
            "signal": [11.0, 10.0, 15.0, 21.0, 20.0, 25.0, 42.0],
        }
    )
    symbols = pl.DataFrame(
        {
            "symbol_id": list(range(7)),
            "category": list("AAABBBA"),
            "adv": [1, 10, 100, 1, 10, 100, 0],
        }
    ).reverse()
    config = Stage2Config(
        derived_factors=[],
        transforms=["neutralize_exposures"],
        transform_factors=["signal"],
        neutralize=NeutralizationConfig(categorical_cols=["category"], log_continuous_cols=["adv"]),
    )
    panel = run_stage2_day(daily, None, symbols, config, market=MarketProfile.preset("us_equity"))
    residual = panel["signal_neutral"]
    assert residual[:6].to_list() == pytest.approx([1, -2, 1, 1, -2, 1])
    assert residual[6] is None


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
        {"symbol_id": [1, 2, 3, 4, 5], "sector": list("ABCDE"), "mkt_cap": 10},
        schema_overrides={"symbol_id": pl.UInt32},
    )
    symbols.write_parquet(meta / "symbols.parquet")
    symbols.with_columns(sector=pl.lit("A")).write_parquet(meta / f"symbols_date={DATE}.parquet")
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
    # One sector and equal caps imply simple demeaning. Static metadata would saturate the fit.
    assert panel["total_volume_neutral"].to_list() == pytest.approx([-2, -1, 0, 1, 2])


def test_atomic_bars_respect_explicit_lob_disable(tmp_path):
    shard(
        tmp_path,
        [add(AM, 1, 100_000, 100, 1), add(AM, 2, 100_200, 100, 2), trade(AM, 1, 100_200, 10, 0, 2)],
    )
    result = PipelineRunner(
        PipelineConfig(
            data=DataConfig(data_dir=tmp_path, dates=[DATE]),
            stage1=Stage1Config(
                selected_factors=["vwap_dev"], enable_lob=False, cache_atomic_bars=True
            ),
            stage2=Stage2Config(enabled=False),
            diagnostics=DiagnosticsConfig(enabled=False),
        )
    ).run()
    assert result.stage1_results[0]["enable_lob"] is False
    bars = pl.read_parquet(result.atomic_paths[0])
    assert bars["volume"].sum() == 10
    assert bars["bucket_ofi_l1"].is_nan().all()
    assert bars["avg_spread_bps"].is_nan().all()


def test_simulation_refuses_to_clobber_existing_shards(tmp_path):
    from tickforge import _core

    path = shard(tmp_path, [trade(AM, 1, 100_000, 123)])
    original = pl.read_parquet(path)
    with pytest.raises(ValueError, match="overwrite"):
        _core.generate_synthetic_day(str(tmp_path), DATE, 2, 300, 1, overwrite=False)
    assert pl.read_parquet(path).equals(original)


@pytest.mark.parametrize("name", ["cn_a_share", "us_equity", "crypto_24x7"])
def test_pipeline_cache_and_bar_conservation(tmp_path, name):
    from tickforge import _core

    market = MarketProfile.preset(name)
    _core.generate_synthetic_day(str(tmp_path), DATE, 12, 500, 3, market_json=market.to_rust_json())
    symbols = pl.read_parquet(tmp_path / "meta" / f"symbols_date={DATE}.parquet")
    assert {"sector", "mkt_cap"} <= set(symbols.columns)
    config = PipelineConfig(data=DataConfig(data_dir=tmp_path, dates=[DATE]), market=name)
    runner = PipelineRunner(config)
    result = runner.run(report_path=tmp_path / "summary.html")
    assert not result.cached_dates
    daily, bars, panel = [
        pl.read_parquet(paths[0], hive_partitioning=False)
        for paths in (result.daily_paths, result.atomic_paths, result.panel_paths)
    ]
    assert daily.columns == CORE_COLUMNS + ALL_BUILTIN_FACTORS
    stage1 = json.loads(pq.read_metadata(result.daily_paths[0]).metadata[b"tickforge.stage1"])
    assert stage1["market"]["name"] == name
    assert stage1["big_order_threshold"] == market.big_order_threshold
    assert stage1["small_order_threshold"] == market.small_order_threshold
    assert daily.height == panel.height == 12
    assert daily["symbol_id"].is_sorted()
    assert "open_30m_ofi_ratio" in panel.columns
    assert result.diagnostics.height >= 22
    html = result.report_path.read_text(encoding="utf-8")
    assert "Factor IC diagnostics" in html
    assert f"TICKFORGE / LEVEL 2 · {name}" in html
    assert result.atomic_paths[0] == tmp_path / "atomic_bars" / f"date={DATE}.parquet"
    assert bars.width == 24 and bars.schema["bucket_idx"] == pl.UInt32
    assert "bucket_ofi_l1" in bars.columns
    metadata = pq.read_metadata(result.atomic_paths[0]).metadata
    assert metadata[b"tickforge.schema"] == b"tickforge.atomic_bars.v1"
    assert json.loads(metadata[b"tickforge.market"])["name"] == name
    assert bars["bucket_idx"].min() >= 0
    assert bars["bucket_idx"].max() < market.total_buckets
    assert bars.select("symbol_id", "bucket_idx").is_duplicated().sum() == 0
    sums = (
        bars.group_by("symbol_id")
        .agg(pl.col("volume", "n_trades", "n_orders", "n_cancels").sum())
        .sort("symbol_id")
    )
    for col in ("n_trades", "n_orders", "n_cancels", "volume"):
        assert sums[col].to_list() == daily["total_volume" if col == "volume" else col].to_list()
    assert runner.run().cached_dates == [DATE]
    if name != "cn_a_share":
        return
    assert not runner.run(force=True).cached_dates
    changed = config.model_copy(update={"stage1": Stage1Config(big_order_threshold=100_000)})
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
    report = run_benchmark_suite(
        tmp_path, DATE, 5, 300, 2, stress_symbols=6, shards=2, market="crypto_24x7"
    )
    assert report.market == "crypto_24x7"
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
    ).read_text(encoding="utf-8")
    assert "TICKFORGE / LEVEL 2 · crypto_24x7" in html
    assert "isolated subprocess" in html and "ru_maxrss" in html
    assert html.count("<svg") == 3 and "<script" not in html and "<link" not in html
    assert "&lt;unsafe&gt;" in html and "<unsafe>" not in html
