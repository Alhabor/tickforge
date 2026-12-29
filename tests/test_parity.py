"""Independent checks for numerical rules, ID alignment, and the full native registry."""

import json

import numpy as np
import polars as pl
import pytest

from tickforge import _core
from tickforge.baselines import ALL_BUILTIN_FACTORS, CORE_COLUMNS
from tickforge.baselines.pandas_ref import compute_stage1_pandas
from tickforge.baselines.polars_engine import POLARS_SUPPORTED_FACTORS, compute_stage1_polars
from tickforge.market import MarketProfile
from tickforge.parity import _compare, run_parity_check

from .test_orderbook import AM, DATE, PM, add, cancel, shard, trade


def test_equal_nan_masks_and_asymmetric_tolerances():
    def check(r, p):
        return _compare("x", "core", np.array(r), np.array(p), atol=0.125, rtol=0.25)

    equal = check([np.nan, 5.125, 0.125], [np.nan, 4.0, 0.0])
    assert equal.nan_match and equal.passed and equal.n_compared == 2
    assert equal.max_abs_err == 1.125
    assert not check([5.126], [4.0]).passed
    assert check([np.nan], [np.nan]).passed
    mismatch = check([1.0, np.nan], [np.nan, 1.0])
    assert not mismatch.passed and not mismatch.nan_match
    assert mismatch.rust_nan_count == mismatch.pandas_nan_count == 1


@pytest.mark.parametrize("column", [*CORE_COLUMNS[2:6], "total_volume"])
@pytest.mark.parametrize("value", [10_000_000, 2**53])
def test_integer_parity_has_no_tolerance(column, value):
    dtype = np.int64 if column == "total_volume" else np.uint64
    lower, higher = np.array([value], dtype=dtype), np.array([value + 1], dtype=dtype)
    for rust, pandas in [(higher, lower), (lower, higher)]:
        result = _compare(column, "core", rust, pandas, atol=1e-7, rtol=1e-6)
        assert not result.passed
        assert result.max_abs_err == 1


def test_projection_filters_and_all_non_lob_values(tmp_path):
    path = shard(
        tmp_path,
        [
            add(AM - 1, 1, 100_000, 200, 1),
            add(AM, 2, 102_000, 100, 2),
            trade(AM, 1, 102_000, 90, 1, 2),
            trade(PM, 2, 101_000, 10, 1, 2),
            cancel(PM + 1, 1, 101, 1),
        ],
        [add(AM - 1, 2, 102_000, 100, 2)],
        [
            add(AM, 1, 99_000, 200, 1),
            cancel(AM + 10, 1, 20, 1),
        ],
    )
    ref = compute_stage1_pandas([path], DATE, enable_lob=False)
    actual = compute_stage1_polars([path], DATE)
    assert actual.columns == list(ref) == CORE_COLUMNS + POLARS_SUPPORTED_FACTORS
    assert len(POLARS_SUPPORTED_FACTORS) == 14
    assert ref["n_events"].tolist() == [4, 0, 2]
    assert actual["date"].to_list() == [DATE] * 3
    for column in actual.columns[1:]:
        np.testing.assert_allclose(actual[column].to_numpy(), ref[column], atol=1e-10, rtol=1e-12)
    selected = ["mean_cancel_latency_ms", "vwap_dev"]
    subset = compute_stage1_pandas([path], DATE, [3, 1], selected)
    assert subset["symbol_id"].tolist() == [1, 3]
    assert list(subset) == CORE_COLUMNS + selected[::-1]
    assert subset["mean_cancel_latency_ms"].tolist() == [PM - AM + 2, 10]
    assert compute_stage1_pandas([path], DATE, []).empty
    assert compute_stage1_polars([path], DATE, selected).columns == list(subset)
    with pytest.raises(ValueError):
        compute_stage1_polars([path], DATE, ["ofi_l1_norm"])
    with pytest.raises(ValueError):
        compute_stage1_pandas([path], DATE, selected_factors=["ofi_l1_norm"], enable_lob=False)


@pytest.mark.parametrize(
    "name",
    ["cn_a_share", "us_equity", "hk_equity", "crypto_24x7", "cn_futures", "custom_5s"],
)
def test_simulated_native_parity(tmp_path, name):
    if name == "custom_5s":
        profile = MarketProfile.preset("us_equity").model_copy(
            update={
                "name": name,
                "bar_interval_ms": 5_000,
                "lob_depth": 3,
                "ofi_weights": [1.0, 0.5, 0.125],
                "price_scale": 0.001,
            }
        )
        market = tmp_path / "custom.yaml"
        market.write_text(profile.to_rust_json())
    else:
        profile = MarketProfile.preset(name)
        market = name
    if name == "crypto_24x7":
        assert profile.qty_scale == 1e-4
    if name == "cn_futures":
        assert profile.contract_multiplier == 300.0
    _core.generate_synthetic_day(
        str(tmp_path), DATE, 7, 800, 3, 91, market_json=profile.to_rust_json()
    )
    assert _core.engine_info()["builtin_factors"] == ALL_BUILTIN_FACTORS
    report = run_parity_check(tmp_path, DATE, 5, atol=1e-9, rtol=0, market=market)
    assert report.market == name and report.num_symbols == 5
    assert len(report.results) == 33
    assert [r.factor for r in report.results] == CORE_COLUMNS[2:] + ALL_BUILTIN_FACTORS
    assert report.all_passed, [r for r in report.results if not r.passed]
    assert all(r.passed and r.nan_match and r.max_abs_err <= 1e-9 for r in report.results)
    for r in report.results:
        if r.factor in {"total_amount", "vwap", "ofi_l5_norm"}:
            assert r.n_compared > 0 and r.max_abs_err == 0, r
    assert json.loads(json.dumps(report.to_dict(), allow_nan=False))["market"] == name


@pytest.mark.parametrize("name", ["cn_a_share", "us_equity", "crypto_24x7", "cn_futures"])
def test_polars_native_non_lob_parity(tmp_path, name):
    profile = MarketProfile.preset(name)
    paths = _core.generate_synthetic_day(
        str(tmp_path), DATE, 4, 600, 2, 91, market_json=profile.to_rust_json()
    )["shard_paths"]
    out = tmp_path / "daily.parquet"
    _core.run_stage1_day(
        paths,
        DATE,
        str(out),
        selected_factors=POLARS_SUPPORTED_FACTORS,
        enable_lob=False,
        market_json=profile.to_rust_json(),
    )
    rust = pl.read_parquet(out).sort("symbol_id")
    lazy = compute_stage1_polars(paths, DATE, market=profile)
    assert lazy.columns == rust.columns == CORE_COLUMNS + POLARS_SUPPORTED_FACTORS
    assert len(POLARS_SUPPORTED_FACTORS) == 14
    for column in lazy.columns:
        if lazy.schema[column] == pl.Float64:
            np.testing.assert_allclose(
                lazy[column].to_numpy(),
                rust[column].to_numpy(),
                atol=1e-9,
                rtol=1e-12,
                err_msg=column,
            )
        else:
            assert lazy[column].equals(rust[column]), column


def test_threshold_overrides_and_partial_session_offsets(tmp_path):
    profile = MarketProfile(
        name="split",
        timezone="UTC",
        quote_currency="USD",
        day_ms=30_000,
        bar_interval_ms=5_000,
        price_scale=0.01,
        qty_scale=0.25,
        contract_multiplier=8.0,
        sessions=[
            {"name": "one", "start_ms": 500, "end_ms": 6_000},
            {"name": "two", "start_ms": 8_000, "end_ms": 10_000},
            {"name": "three", "start_ms": 20_000, "end_ms": 30_000},
        ],
    )
    path = shard(
        tmp_path,
        [
            trade(499, 1, 9999, 100),
            trade(500, 1, 100, 1),
            trade(5999, 1, 200, 2),
            trade(6000, 1, 9999, 100),
            trade(8000, 2, 400, 3),
            trade(10000, 1, 9999, 100),
            trade(20000, 1, 800, 4),
        ],
    )
    kwargs = dict(market=profile, big_order_threshold=24.0, small_order_threshold=8.0)
    report = run_parity_check(tmp_path, DATE, **kwargs)
    assert report.all_passed, [r for r in report.results if not r.passed]
    for row in [
        compute_stage1_pandas([path], DATE, **kwargs).iloc[0],
        compute_stage1_polars([path], DATE, **kwargs).row(0, named=True),
    ]:
        assert (row["n_events"], row["total_volume"], row["total_amount"]) == (4, 10, 98)
        assert row["vwap"] == pytest.approx(4.9)
        assert row["big_order_net_ratio"] == pytest.approx(20 / 49)
        assert row["small_order_net_ratio"] == pytest.approx(1 / 49)
        assert row["realized_vol_1m"] == pytest.approx(np.sqrt(3) * np.log(2))
