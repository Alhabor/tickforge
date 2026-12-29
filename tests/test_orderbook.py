"""Small tapes with hand-derived answers, independent of either implementation."""

from math import isnan, log, sqrt

import polars as pl
import pytest

from tickforge.baselines.pandas_ref import compute_stage1_pandas
from tickforge.baselines.polars_engine import compute_stage1_polars
from tickforge.market import MarketProfile

DATE = "2026-01-05"
AM = 34_200_000
PM = 46_800_000
SCHEMA = {
    "symbol_id": pl.UInt32,
    "biz_seq": pl.UInt64,
    "timestamp_ms": pl.Int64,
    "event_type": pl.UInt8,
    "side": pl.UInt8,
    "order_type": pl.UInt8,
    "price_ticks": pl.Int32,
    "volume": pl.Int64,
    "order_id": pl.UInt64,
    "bid_order_id": pl.UInt64,
    "ask_order_id": pl.UInt64,
}


def add(ts, side, ticks, vol, oid):
    return ts, 1, side, 1, ticks, vol, oid, 0, 0


def cancel(ts, side, vol, oid):
    return ts, 2, side, 0, 0, vol, oid, 0, 0


def trade(ts, side, ticks, vol, bid=0, ask=0):
    return ts, 3, side, 0, ticks, vol, 0, bid, ask


def shard(tmp_path, *tapes):
    path = tmp_path / "raw" / f"date={DATE}" / "shard=0000.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [(sid, seq, *e) for sid, tape in enumerate(tapes, 1) for seq, e in enumerate(tape, 1)]
    pl.DataFrame(rows, schema=SCHEMA, orient="row").write_parquet(path)
    return path


def _daily(engine, path, **kwargs):
    if engine == "pandas":
        return compute_stage1_pandas([path], DATE, **kwargs).iloc[0].to_dict()
    if engine == "polars":
        return compute_stage1_polars([path], DATE, **kwargs).row(0, named=True)
    from tickforge import _core

    out = path.parent / "daily.parquet"
    _core.run_stage1_day([str(path)], DATE, str(out), **kwargs)
    return pl.read_parquet(out).row(0, named=True)


@pytest.fixture
def sweep(tmp_path):
    return shard(
        tmp_path,
        [
            add(33_300_000, 1, 100_000, 100, 1),
            add(33_300_001, 2, 100_200, 100, 2),
            trade(33_900_000, 0, 100_100, 40, 1, 2),  # auction leaves 60 on both sides
            add(AM, 2, 100_300, 80, 3),
            add(AM + 1, 2, 100_400, 50, 4),
            add(AM + 2, 1, 100_300, 140, 5),  # crossed, then locked, then valid
            trade(AM + 3, 1, 100_200, 60, 5, 2),
            trade(AM + 4, 1, 100_300, 80, 5, 3),
            cancel(AM + 5, 2, 20, 1),  # stored bid side wins
            cancel(AM + 6, 2, 7, 999),  # no latency or changed book
        ],
    )


@pytest.mark.parametrize("engine", ["pandas", "rust"])
def test_auction_sweep_and_changed_snapshots(sweep, engine):
    row = _daily(engine, sweep)
    assert (row["n_events"], row["n_trades"], row["n_orders"], row["n_cancels"]) == (7, 2, 3, 2)
    assert row["total_volume"] == 140
    assert row["mean_cancel_latency_ms"] == 900_005
    assert row["cancel_imbalance"] == pytest.approx(13 / 27)
    # Steps at L1: 0, +60, -20. At L5: -0.6*50, 60+0.8*80+0.6*50, -20.
    assert row["ofi_l1_norm"] == pytest.approx(40 / 80)
    assert row["ofi_l5_norm"] == pytest.approx(104 / 204)
    assert row["effective_spread_bps"] == pytest.approx(
        2e4 * (60 * 0.01 + 80 * 0.02) / (140 * 10.01), abs=1e-9
    )
    qi = (1 / 11 - 1 / 9) / 4
    assert row["queue_imbalance_l1"] == pytest.approx(qi)
    assert row["depth_imbalance_l5"] == pytest.approx((-80 / 200 - 130 / 250 + 1 / 11 - 1 / 9) / 4)
    assert row["book_depth_slope"] == pytest.approx((1 - 60 / 140 + 1 - 60 / 190) / 4)
    assert row["microprice_bias_bps"] == pytest.approx(qi * 0.02 / 10.02 * 1e4, abs=1e-9)
    assert row["rel_quoted_spread_bps"] == pytest.approx((0.01 / 10.01 + 0.02 / 10.02) * 1e4)


def test_replay_and_atomic_ofi(sweep, tmp_path):
    from tickforge import _core

    snaps = _core.replay_symbol_lob(str(sweep), 1, 100)
    assert all(s["biz_seq"] >= 4 and s["bids"][0][0] < s["asks"][0][0] for s in snaps)
    assert snaps[-1]["bids"][0] == pytest.approx((10.0, 40))
    assert snaps[-1]["asks"][0] == pytest.approx((10.04, 50))
    atomic = tmp_path / "atomic_bars.parquet"
    _core.run_stage1_day([str(sweep)], DATE, str(tmp_path / "daily.parquet"), str(atomic))
    bar = pl.read_parquet(atomic).row(0, named=True)
    assert (bar["bucket_ofi_l1"], bar["cancel_vol"], bar["volume"]) == (40, 27, 140)


@pytest.mark.parametrize("engine", ["pandas", "rust"])
def test_zero_trade_fifth_level_and_invisible_sixth(tmp_path, engine):
    path = shard(
        tmp_path,
        [
            add(AM, 1, 100_000, 100, 1),
            add(AM, 2, 100_200, 100, 2),
            add(AM, 1, 99_900, 10, 3),
            add(AM, 1, 99_800, 20, 4),
            add(AM, 1, 99_700, 30, 5),
            add(AM, 1, 99_600, 40, 6),
            add(AM, 1, 99_500, 50, 7),
            cancel(AM + 1, 1, 25, 6),
        ],
    )
    row = _daily(engine, path)
    assert row["n_trades"] == row["total_volume"] == row["total_amount"] == 0
    assert all(
        isnan(row[c])
        for c in (
            "open",
            "high",
            "low",
            "close",
            "vwap",
            "ofi_l1_norm",
            "effective_spread_bps",
            "active_buy_ratio",
            "amihud_illiq",
            "realized_vol_1m",
        )
    )
    assert row["ofi_l5_norm"] == pytest.approx((8 + 12 + 12 + 8 - 5) / (8 + 12 + 12 + 8 + 5))
    assert row["depth_imbalance_l5"] == pytest.approx(
        (10 / 210 + 30 / 230 + 60 / 260 + 100 / 300 + 75 / 275) / 6
    )


@pytest.mark.parametrize("engine", ["pandas", "polars", "rust"])
def test_partial_fill_cancel_clamping_and_depleted_id(tmp_path, engine):
    oid = 2**63 + 19
    path = shard(
        tmp_path,
        [
            add(AM, 1, 100_000, 100, oid),
            add(AM, 2, 100_200, 90, oid + 1),
            trade(AM + 1, 2, 100_000, 40, oid, oid + 1),
            cancel(AM + 2, 2, 10, oid),
            cancel(AM + 4, 2, 80, oid),
            cancel(AM + 6, 2, 7, oid),
            cancel(AM + 9, 1, 0, oid + 1),
        ],
    )
    row = _daily(engine, path)
    assert row["bid_cancel_rate"] == pytest.approx(60 / 100)
    assert row["ask_cancel_rate"] == pytest.approx(57 / 90)
    assert row["cancel_rate_vol"] == pytest.approx(117 / 190)
    assert row["mean_cancel_latency_ms"] == 5


@pytest.mark.parametrize("engine", ["pandas", "polars", "rust"])
def test_session_edges_and_sparse_bucket_returns(tmp_path, engine):
    path = shard(
        tmp_path,
        [
            trade(AM - 1, 1, 500_000, 100),
            trade(AM, 1, 100_000, 20),
            trade(AM + 1, 2, 110_000, 10),
            trade(41_400_000 - 1, 0, 120_000, 1),
            trade(41_400_000, 1, 500_000, 10),
            trade(PM, 2, 100_000, 1),
            trade(53_820_000 - 1, 1, 100_000, 2),
            trade(53_820_000, 1, 500_000, 10),
        ],
    )
    row = _daily(engine, path, big_order_threshold=200.0, small_order_threshold=110.0)
    assert (row["open"], row["high"], row["low"], row["close"]) == (10, 12, 10, 10)
    assert (row["n_trades"], row["total_amount"], row["total_volume"]) == (5, 352, 34)
    assert row["big_order_net_ratio"] == pytest.approx(200 / 352)
    assert row["small_order_net_ratio"] == pytest.approx(10 / 352)
    assert row["trade_count_imbalance"] == 0
    r1, r2 = log(12 / 11), log(10 / 12)
    assert row["realized_vol_1m"] == pytest.approx(sqrt(r1 * r1 + r2 * r2))
    assert row["amihud_illiq"] == pytest.approx(
        (abs(r1) / (12e-6 + 1e-12) + abs(r2) / (10e-6 + 1e-12)) / 3
    )


@pytest.mark.parametrize("engine", ["pandas", "rust", "adapter"])
@pytest.mark.parametrize(
    "tape",
    [
        [add(AM, 1, 100_000, 20, 1), add(AM + 1, 2, 100_100, 10, 1)],
        [trade(AM, 1, 0, 10)],
        [trade(AM, 1, -1, 10)],
        [trade(AM, 1, 100_000, 0)],
        [trade(AM, 1, 100_000, -1)],
        [add(AM, 1, -1, 10, 1)],
        [add(AM, 1, 0, 10, 1)],
        [add(AM, 1, 100_000, 0, 1)],
        [trade(-1, 1, 100_000, 10)],
        [trade(86_400_000, 1, 100_000, 10)],
        [(AM, 9, 1, 0, 100_000, 10, 0, 0, 0)],
    ],
    ids=[
        "duplicate-live-id",
        "zero-trade-price",
        "negative-trade-price",
        "zero-trade-volume",
        "negative-trade-volume",
        "negative-limit-price",
        "zero-limit-price",
        "zero-limit-volume",
        "before-midnight",
        "next-day",
        "unknown-event",
    ],
)
def test_reject_invalid_tape(tmp_path, engine, tape):
    from tickforge.adapters import convert_to_canonical_parquet

    path = shard(tmp_path, tape)
    with pytest.raises(ValueError):
        if engine == "adapter":
            convert_to_canonical_parquet(tmp_path / "converted", DATE, events=path)
        else:
            _daily(engine, path, selected_factors=["vwap_dev"], enable_lob=False)


def test_polars_cancel_join_rejects_duplicate_adds(tmp_path):
    path = shard(
        tmp_path,
        [add(AM, 1, 100_000, 20, 1), add(AM + 1, 1, 100_000, 10, 1), cancel(AM + 2, 1, 5, 1)],
    )
    with pytest.raises(pl.exceptions.ComputeError, match="m:1"):
        _daily("polars", path)


@pytest.mark.parametrize("engine", ["rust", "pandas"])
def test_market_order_consumes_fills_without_changing_displayed_ask(tmp_path, engine):
    path = shard(
        tmp_path,
        [
            add(AM, 1, 100_000, 100, 1),
            add(AM, 2, 100_200, 100, 2),
            (AM + 1, 1, 2, 2, 0, 100, 3, 0, 0),  # non-resting market sell
            add(AM + 2, 1, 100_000, 100, 4),
            trade(AM + 3, 2, 100_000, 40, 1, 3),
            cancel(AM + 6, 2, 0, 3),
        ],
    )
    row = _daily(engine, path)
    assert row["ask_cancel_rate"] == pytest.approx(60 / 200)
    assert row["mean_cancel_latency_ms"] == 5
    assert row["rel_quoted_spread_bps"] == pytest.approx(0.02 / 10.01 * 1e4)
    # The best ask stays at 100 shares while the bid moves 100 -> 200 -> 160.
    assert row["queue_imbalance_l1"] == pytest.approx((0 + 100 / 300 + 60 / 260) / 3)


def test_second_bars_keep_uint32_indices_and_fractional_notional(tmp_path):
    from tickforge import _core

    market = MarketProfile.preset("crypto_24x7").model_copy(update={"bar_interval_ms": 1000})
    path = shard(tmp_path, [trade(0, 1, 500_000_000, 2), trade(86_399_999, 2, 600_000_000, 3)])
    bars = tmp_path / "bars.parquet"
    _core.run_stage1_day(
        [str(path)],
        DATE,
        str(tmp_path / "daily.parquet"),
        atomic_bars_output_path=str(bars),
        market_json=market.to_rust_json(),
    )
    active = pl.read_parquet(bars).filter(pl.col("n_trades") > 0)
    assert active.schema["bucket_idx"] == pl.UInt32
    assert active["bucket_idx"].to_list() == [0, 86_399]
    assert active["volume"].to_list() == [2, 3]
    assert active["amount"].to_list() == pytest.approx([10.0, 18.0])
