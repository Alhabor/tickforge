"""Scalar Stage-1 oracle. Replay in sequence order, with a separate clock for sampling."""

from dataclasses import dataclass, field
from math import log, nan, sqrt
from pathlib import Path
from typing import NamedTuple

import pandas as pd

from ..market import MarketProfile
from . import ALL_BUILTIN_FACTORS, CORE_COLUMNS, LOB_FACTORS, _thresholds

EPS = 1e-12
_Level = tuple[int, int]
_Levels = tuple[_Level, ...]
_EVENT_COLUMNS = [
    "timestamp_ms",
    "event_type",
    "side",
    "order_type",
    "price_ticks",
    "volume",
    "order_id",
    "bid_order_id",
    "ask_order_id",
]


def safe_div(num: float, den: float) -> float:
    return num / den if abs(den) > EPS else nan


@dataclass(slots=True)
class _Order:
    side: int
    ticks: int
    remaining: int
    added: int
    resting: bool


class LobSnapshot(NamedTuple):
    bids: _Levels
    asks: _Levels


def _top(levels: dict[int, int], descending: bool, depth: int) -> _Levels:
    prices = sorted(levels, reverse=descending)[:depth]
    return tuple((p, levels[p]) for p in prices) + ((0, 0),) * (depth - len(prices))


def _flow(prev: _Level, curr: _Level, direction: int) -> int:
    """Signed change of displayed quantity at a fixed rank, including empty ranks."""
    p, v = prev
    q, w = curr
    if p <= 0:
        return w if q > 0 else 0
    if q <= 0:
        return -v
    if p == q:
        return w - v
    return w if (q - p) * direction > 0 else -v


@dataclass(slots=True)
class _Book:
    enabled: bool
    market: MarketProfile
    orders: dict[int, _Order] = field(default_factory=dict)
    bids: dict[int, int] = field(default_factory=dict)
    asks: dict[int, int] = field(default_factory=dict)
    last_valid_snap: LobSnapshot | None = None
    prev_continuous_snap: LobSnapshot | None = None
    samples: int = 0
    ofi1: float = 0.0
    abs1: float = 0.0
    ofi5: float = 0.0
    abs5: float = 0.0
    queue: float = 0.0
    depth: float = 0.0
    bias: float = 0.0
    spread: float = 0.0
    slope: float = 0.0
    effective: float = 0.0
    effective_volume: float = 0.0

    def _adjust(self, order: _Order, delta: int) -> None:
        if not self.enabled or not order.resting:
            return
        levels = self.bids if order.side == 1 else self.asks
        new = levels.get(order.ticks, 0) + delta
        if new > 0:
            levels[order.ticks] = new
        else:
            levels.pop(order.ticks, None)

    def add(self, oid: int, side: int, kind: int, ticks: int, volume: int, ts: int) -> None:
        if oid in self.orders:
            raise ValueError(f"Duplicate live order_id {oid}")
        if side not in (1, 2) or kind not in (1, 2):
            raise ValueError("Invalid ADD side or order_type")
        if volume <= 0 or ticks < 0 or (kind == 1 and ticks == 0):
            raise ValueError("Invalid ADD volume or price_ticks")
        order = _Order(side, ticks, volume, ts, resting=kind == 1)
        self.orders[oid] = order
        self._adjust(order, volume)

    def _reduce(self, oid: int, order: _Order, volume: int) -> int:
        actual = min(volume, order.remaining)
        order.remaining -= actual
        self._adjust(order, -actual)
        if not order.remaining:
            del self.orders[oid]
        return actual

    def cancel(self, oid: int, side: int, volume: int, ts: int) -> tuple[int, int, int | None]:
        order = self.orders.get(oid)
        if order is None:
            return side, max(volume, 0), None
        actual = self._reduce(oid, order, volume if volume > 0 else order.remaining)
        return order.side, actual, max(ts - order.added, 0)

    def trade(self, bid: int, ask: int, price: float, volume: int, continuous: bool) -> None:
        # An aggressive input can leave the current book crossed for multiple executions.
        snap = self.last_valid_snap
        if continuous and snap is not None:
            mid = 0.5 * (snap.bids[0][0] + snap.asks[0][0]) * self.market.price_scale
            if mid > 0:
                self.effective += 2.0 * abs(price - mid) / mid * 1e4 * volume
                self.effective_volume += volume
        for oid in (bid, ask):
            if (order := self.orders.get(oid)) is not None:
                self._reduce(oid, order, volume)

    def sample(self, continuous: bool) -> None:
        if not self.bids or not self.asks or max(self.bids) >= min(self.asks):
            return
        depth = self.market.lob_depth
        snap = LobSnapshot(_top(self.bids, True, depth), _top(self.asks, False, depth))
        self.last_valid_snap = snap
        prev = self.prev_continuous_snap
        if not continuous or prev == snap:
            return
        if prev is not None:
            step = 0.0
            for k, weight in enumerate(self.market.ofi_weights):
                bid_flow = _flow(prev.bids[k], snap.bids[k], 1)
                ask_flow = _flow(prev.asks[k], snap.asks[k], -1)
                ofi = float(bid_flow) - float(ask_flow)
                if k == 0:
                    self.ofi1 += ofi
                    self.abs1 += abs(ofi)
                step += weight * ofi
            self.ofi5 += step
            self.abs5 += abs(step)
        self.prev_continuous_snap = snap
        self.samples += 1
        bp, bv = snap.bids[0]
        ap, av = snap.asks[0]
        bv, av = float(bv), float(av)
        b, a = bp * self.market.price_scale, ap * self.market.price_scale
        mid = 0.5 * (b + a)
        b5 = sum(float(v) for _, v in snap.bids)
        a5 = sum(float(v) for _, v in snap.asks)
        self.queue += (bv - av) / (bv + av)
        self.depth += (b5 - a5) / (b5 + a5)
        micro = (b * av + a * bv) / (bv + av)
        self.bias += (micro - mid) / mid * 1e4
        self.spread += (a - b) / mid * 1e4
        self.slope += bv / b5 - av / a5

    def factors(self) -> dict[str, float]:
        return {
            "ofi_l1_norm": safe_div(self.ofi1, self.abs1),
            "ofi_l5_norm": safe_div(self.ofi5, self.abs5),
            "queue_imbalance_l1": safe_div(self.queue, self.samples),
            "depth_imbalance_l5": safe_div(self.depth, self.samples),
            "microprice_bias_bps": safe_div(self.bias, self.samples),
            "rel_quoted_spread_bps": safe_div(self.spread, self.samples),
            "effective_spread_bps": safe_div(self.effective, self.effective_volume),
            "book_depth_slope": safe_div(self.slope, self.samples),
        }


def _compute_symbol(
    events: pd.DataFrame,
    big: float,
    small: float,
    lob: bool,
    market: MarketProfile,
) -> dict[str, float]:
    book = _Book(lob, market)
    counts = [0, 0, 0, 0]
    add_vol, cancel_vol = [0, 0, 0], [0, 0, 0]
    add_amt, active, large, tiny = ([0.0, 0.0, 0.0] for _ in range(4))
    trades = [0, 0, 0]
    latency_sum, latency_count = 0.0, 0
    first = high = low = close = nan
    total_volume, total_amount = 0, 0.0
    # Keep the final print in sequence order per bucket, then traverse in clock order.
    buckets: dict[int, tuple[float, float]] = {}
    for ts, kind, side, order_type, ticks, vol, oid, bid, ask in events[_EVENT_COLUMNS].itertuples(
        index=False, name=None
    ):
        if not 0 <= ts < market.day_ms:
            raise ValueError(f"Invalid timestamp_ms {ts}")
        if side not in (0, 1, 2):
            raise ValueError(f"Invalid side {side}")
        if kind in (1, 2) and (not oid or bid or ask):
            raise ValueError("ADD and CANCEL require an order_id and no trade legs")
        continuous = market.is_active(ts)
        price = ticks * market.price_scale
        amount = price * (vol * market.qty_scale) * market.contract_multiplier
        # Validate live IDs even for trade-only projections and outside continuous trading.
        if kind == 1:
            book.add(oid, side, order_type, ticks, vol, ts)
        elif kind == 2:
            if ticks < 0 or vol < 0:
                raise ValueError("CANCEL requires nonnegative price_ticks and volume")
            side, vol, latency = book.cancel(oid, side, vol, ts)
            if continuous and latency is not None:
                latency_sum += latency
                latency_count += 1
        elif kind == 3:
            if oid:
                raise ValueError("TRADE requires order_id=0")
            if ticks <= 0 or vol <= 0:
                raise ValueError("TRADE requires positive price_ticks and volume")
            book.trade(bid, ask, price, vol, continuous)
        else:
            raise ValueError(f"Unknown event_type {kind}")
        if lob:
            book.sample(continuous)
        if not continuous:
            continue
        counts[kind] += 1
        if kind == 1:
            add_amt[side] += amount
            add_vol[side] += vol
        elif kind == 2:
            cancel_vol[side] += vol
        elif kind == 3:
            if counts[3] == 1:
                first = high = low = price
            high, low, close = max(high, price), min(low, price), price
            total_volume += vol
            total_amount += amount
            trades[side] += 1
            active[side] += amount
            if amount >= big:
                large[side] += amount
            if amount < small:
                tiny[side] += amount
            idx = market.bucket_index(ts)
            assert idx is not None
            buckets[idx] = price, buckets.get(idx, (0.0, 0.0))[1] + amount

    variance = illiquidity = 0.0
    last = None
    for idx in sorted(buckets):
        price, amount = buckets[idx]
        if last is not None:
            r = log(price / last)
            variance += r * r
            illiquidity += abs(r) / (amount * 1e-6 + EPS)
        last = price
    vwap = safe_div(total_amount, total_volume * market.qty_scale * market.contract_multiplier)
    cancels = cancel_vol[1] + cancel_vol[2]
    return {
        "n_events": sum(counts),
        "n_trades": counts[3],
        "n_orders": counts[1],
        "n_cancels": counts[2],
        "open": first,
        "high": high,
        "low": low,
        "close": close,
        "total_volume": total_volume,
        "total_amount": total_amount,
        "vwap": vwap,
        "vwap_dev": safe_div(close - vwap, vwap),
        "active_buy_ratio": safe_div(active[1], total_amount),
        "net_inflow_ratio": safe_div(active[1] - active[2], total_amount),
        "big_order_net_ratio": safe_div(large[1] - large[2], total_amount),
        "small_order_net_ratio": safe_div(tiny[1] - tiny[2], total_amount),
        "trade_count_imbalance": safe_div(trades[1] - trades[2], trades[1] + trades[2]),
        "realized_vol_1m": sqrt(variance) if len(buckets) >= 2 else nan,
        "amihud_illiq": safe_div(illiquidity, max(0, len(buckets) - 1)),
        "order_imbalance_amt": safe_div(add_amt[1] - add_amt[2], add_amt[1] + add_amt[2]),
        "cancel_rate_vol": safe_div(cancels, add_vol[1] + add_vol[2]),
        "bid_cancel_rate": safe_div(cancel_vol[1], add_vol[1]),
        "ask_cancel_rate": safe_div(cancel_vol[2], add_vol[2]),
        "cancel_imbalance": safe_div(cancel_vol[1] - cancel_vol[2], cancels),
        "mean_cancel_latency_ms": safe_div(latency_sum, latency_count),
        **book.factors(),
    }


def compute_stage1_pandas(
    shard_paths: list[str | Path],
    date: str,
    symbol_ids: list[int] | None = None,
    selected_factors: list[str] | None = None,
    big_order_threshold: float | None = None,
    small_order_threshold: float | None = None,
    enable_lob: bool | None = None,
    market: MarketProfile | str | Path | None = None,
) -> pd.DataFrame:
    """Replay each symbol independently, preserving integer order IDs and output dtypes."""
    profile = MarketProfile.resolve(market)
    big, small = _thresholds(profile, big_order_threshold, small_order_threshold)
    wanted = set(ALL_BUILTIN_FACTORS if selected_factors is None else selected_factors)
    if unknown := wanted.difference(ALL_BUILTIN_FACTORS):
        raise ValueError(f"Unknown factors {sorted(unknown)}")
    if enable_lob is False:
        if selected_factors is not None and wanted.intersection(LOB_FACTORS):
            raise ValueError("LOB factors require enable_lob=True or None")
        wanted.difference_update(LOB_FACTORS)
    lob = bool(wanted.intersection(LOB_FACTORS)) if enable_lob is None else enable_lob
    factors = [name for name in ALL_BUILTIN_FACTORS if name in wanted]
    columns = CORE_COLUMNS + factors
    rows = []
    filters = None if symbol_ids is None else [("symbol_id", "in", symbol_ids)]
    # Each symbol lives on exactly one shard. Limit memory to one shard plus daily rows.
    for path in shard_paths if symbol_ids != [] else ():
        frame = pd.read_parquet(
            path,
            columns=["symbol_id", "biz_seq", *_EVENT_COLUMNS],
            filters=filters,
            engine="pyarrow",
        ).sort_values(["symbol_id", "biz_seq"])
        for sid, group in frame.groupby("symbol_id", sort=False):
            values = _compute_symbol(group, big, small, lob, profile)
            rows.append({"date": date, "symbol_id": sid, **values})
    dtypes = {
        "date": "str",
        "symbol_id": "uint32",
        "total_volume": "int64",
        **dict.fromkeys(CORE_COLUMNS[2:6], "uint64"),
    }
    return (
        pd.DataFrame.from_records(rows, columns=columns)
        .astype({c: dtypes.get(c, "float64") for c in columns})
        .sort_values("symbol_id", ignore_index=True)
    )
