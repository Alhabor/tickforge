"""Independent checks for numerical rules, ID alignment, and the full native registry."""

import json

import numpy as np
import pytest

from tickforge.baselines import ALL_BUILTIN_FACTORS, CORE_COLUMNS
from tickforge.baselines.pandas_ref import compute_stage1_pandas
from tickforge.baselines.polars_engine import POLARS_SUPPORTED_FACTORS, compute_stage1_polars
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


def test_simulated_native_parity_and_polars(tmp_path):
    from tickforge import _core

    info = _core.generate_synthetic_day(str(tmp_path), DATE, 7, 800, 3, 91)
    assert _core.engine_info()["builtin_factors"] == ALL_BUILTIN_FACTORS
    report = run_parity_check(
        tmp_path,
        DATE,
        5,
        atol=1e-9,
        rtol=0,
        big_order_threshold_rmb=50_000,
        small_order_threshold_rmb=15_000,
    )
    assert report.num_symbols == 5
    assert [r.factor for r in report.results] == CORE_COLUMNS[2:] + ALL_BUILTIN_FACTORS
    assert report.all_passed, [r for r in report.results if not r.passed]
    assert all(r.nan_match and r.max_abs_err < 1e-9 for r in report.results)
    assert json.loads(json.dumps(report.to_dict(), allow_nan=False))["all_passed"]

    paths = info["shard_paths"]
    ref = compute_stage1_pandas(paths, DATE, selected_factors=POLARS_SUPPORTED_FACTORS)
    lazy = compute_stage1_polars(paths, DATE)
    assert lazy["symbol_id"].to_list() == ref["symbol_id"].tolist()
    for column in lazy.columns[2:]:
        np.testing.assert_allclose(
            lazy[column].to_numpy(), ref[column], atol=1e-9, rtol=1e-12, err_msg=column
        )
