"""Vendor mapping and canonical data discovery interfaces."""

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Literal

import polars as pl
import yaml
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

EVENT_SCHEMA = {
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


class SchemaMapping(BaseModel):
    """Map vendor names to canonical names. Table-specific mappings override common ones.

    Example YAML (use price_multiplier=1 for prices already in ticks):
        columns: {code: symbol_id, time: timestamp_ms, px: price_ticks, qty: volume}
        orders_columns: {action: event_type, id: order_id}
        trades_columns: {buyer: bid_order_id, seller: ask_order_id}
        price_multiplier: 10000
        timestamp_format: hhmmss_mmm
        event_type_map: {A: 1, C: 2, T: 3}
        side_map: {B: 1, S: 2, U: 0}
    """

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    columns: dict[str, str] = Field(
        default_factory=dict, validation_alias=AliasChoices("columns", "column_map", "rename")
    )
    orders_columns: dict[str, str] = Field(default_factory=dict)
    trades_columns: dict[str, str] = Field(default_factory=dict)
    price_multiplier: float = Field(1.0, gt=0)
    timestamp_format: Literal["ms_since_midnight", "hhmmss_mmm", "epoch_ms", "iso_datetime"] = (
        "ms_since_midnight"
    )
    event_type_map: dict[str | int, int] = Field(default_factory=dict)
    side_map: dict[str | int, int] = Field(default_factory=dict)

    @classmethod
    def from_yaml(cls, path: str | Path) -> "SchemaMapping":
        with Path(path).open(encoding="utf-8") as stream:
            return cls.model_validate(yaml.safe_load(stream) or {})

    def _time(self, frame: pl.DataFrame, expected_date: str | None) -> pl.Expr | pl.Series:
        ts = pl.col("timestamp_ms")
        if self.timestamp_format == "ms_since_midnight":
            return ts.cast(pl.Int64)
        if self.timestamp_format == "hhmmss_mmm":
            t = ts.cast(pl.Int64)
            hour, minute, second = t // 10_000_000, (t // 100_000) % 100, (t // 1000) % 100
            return pl.when((t >= 0) & (hour < 24) & (minute < 60) & (second < 60)).then(
                hour * 3_600_000 + minute * 60_000 + second * 1_000 + t % 1_000
            )
        if self.timestamp_format == "epoch_ms":
            dt = pl.from_epoch(ts.cast(pl.Int64), time_unit="ms").dt.convert_time_zone(
                "Asia/Shanghai"
            )
        else:
            # Localize naive wall times and convert offset-aware ISO instants.
            dt = ts.cast(pl.String).str.to_datetime(time_zone="Asia/Shanghai")
        local = frame.select(dt).to_series()
        days = local.dt.date()
        if days.null_count() or days.min() != days.max():
            raise ValueError("Missing or mixed Shanghai trading dates in timestamps")
        if expected_date is not None and len(days) and str(days[0]) != expected_date:
            raise ValueError(f"Shanghai trading date {days[0]} does not match {expected_date}")
        return local.dt.time().cast(pl.Int64) // 1_000_000

    def normalize(
        self,
        frame: pl.DataFrame,
        table: Literal["events", "orders", "trades"] = "events",
        expected_date: str | None = None,
    ) -> pl.DataFrame:
        """Project one table into typed events. Sequence assignment happens after merging."""
        extra = {"orders": self.orders_columns, "trades": self.trades_columns, "events": {}}[table]
        mapping = self.columns | extra
        frame = frame.rename({src: dst for src, dst in mapping.items() if src in frame.columns})
        required = {"symbol_id", "timestamp_ms", "price_ticks", "volume"}
        if table == "events":
            required.add("event_type")
        if missing := required.difference(frame.columns):
            raise ValueError(f"Missing {table} columns: {sorted(missing)}")

        # A strict Polars integer cast still truncates fractions, e.g. side=1.9.
        integral = [
            name
            for name, dtype in frame.schema.items()
            if name in EVENT_SCHEMA
            and (dtype.is_float() or dtype.is_decimal())
            and not (name == "price_ticks" and self.price_multiplier != 1)
        ]
        if integral:
            fractions = frame.select((pl.col(c) != pl.col(c).floor()).any() for c in integral)
            if invalid := [c for c in integral if fractions[c][0]]:
                raise ValueError(f"Expected integer values for {invalid}")

        def mapped(name: str, values: dict[str | int, int]) -> pl.Expr:
            col = pl.col(name)
            if not values:
                return col.cast(pl.UInt8)
            codes = {str(k): v for k, v in values.items()}
            return col.cast(pl.String).replace_strict(codes, return_dtype=pl.UInt8)

        if "event_type" not in frame.columns:
            event = pl.lit(3 if table == "trades" else 1)
        else:
            event = mapped("event_type", self.event_type_map)
        try:
            frame = frame.with_columns(event.cast(pl.UInt8).alias("event_type"))
        except pl.exceptions.InvalidOperationError as exc:
            raise ValueError(f"Invalid event_type in {table}: {exc}") from exc
        add = pl.col("event_type") == 1
        symbol = pl.col("symbol_id")
        if frame.schema["symbol_id"] == pl.String:
            symbol = symbol.str.replace(r"(?i)\.(SZ|SH|BJ)$", "")
        price = pl.col("price_ticks")
        if self.price_multiplier != 1:
            price = (price.cast(pl.Float64) * self.price_multiplier).round(0)
        side = mapped("side", self.side_map) if "side" in frame.columns else pl.lit(0)

        def optional(name: str, default: int = 0) -> pl.Expr:
            if name in frame.columns:
                return pl.col(name).cast(EVENT_SCHEMA[name]).fill_null(default)
            return pl.lit(default, dtype=EVENT_SCHEMA[name])

        expressions = {
            "symbol_id": symbol,
            "price_ticks": price,
            "side": side.fill_null(0),
            "order_type": pl.when(add).then(optional("order_type", 1)).otherwise(0),
            "order_id": optional("order_id"),
            "bid_order_id": optional("bid_order_id"),
            "ask_order_id": optional("ask_order_id"),
        }
        try:
            expressions["timestamp_ms"] = self._time(frame, expected_date)
            result = frame.select(
                expressions.get(name, pl.col(name)).cast(dtype).alias(name)
                for name, dtype in EVENT_SCHEMA.items()
                if name != "biz_seq" or name in frame.columns
            )
        except (pl.exceptions.InvalidOperationError, pl.exceptions.ComputeError) as exc:
            raise ValueError(f"Invalid {table} data: {exc}") from exc
        return _normalize_trades(result) if table == "trades" else result


def _normalize_trades(frame: pl.DataFrame) -> pl.DataFrame:
    """Resolve cancellations embedded in an execution feed before merging."""
    event = pl.col("event_type")
    if not frame.select(event.is_in([2, 3]).fill_null(False).all()).item():
        raise ValueError("Expected only CANCEL (2) or TRADE (3) event_type in trades")
    cancel = event == 2
    order = pl.col("order_id")
    bid, ask = pl.col("bid_order_id"), pl.col("ask_order_id")
    both = (bid != 0) & (ask != 0)
    missing = (order == 0) & (bid == 0) & (ask == 0)
    if frame.select((cancel & (both | missing)).any()).item():
        raise ValueError("Ambiguous cancellation in trades: supply order_id or one nonzero leg")
    side = pl.col("side")
    inferred = pl.when(bid != 0).then(1).when(ask != 0).then(2).otherwise(0)
    zero = pl.lit(0, dtype=pl.UInt64)
    cancel_id = pl.when(order != 0).then(order).otherwise(pl.max_horizontal(bid, ask))
    return frame.with_columns(
        pl.when(cancel & (side == 0)).then(inferred).otherwise(side).cast(pl.UInt8).alias("side"),
        pl.when(cancel).then(cancel_id).otherwise(zero).alias("order_id"),
        pl.when(cancel).then(zero).otherwise(bid).alias("bid_order_id"),
        pl.when(cancel).then(zero).otherwise(ask).alias("ask_order_id"),
    )


class DataAdapter(ABC):
    """Resolve canonical shards for Rust and load Python-side metadata."""

    @abstractmethod
    def discover_dates(self) -> list[str]: ...

    @abstractmethod
    def get_shard_paths(self, date: str) -> list[Path]: ...

    @abstractmethod
    def load_symbols(self, date: str | None = None) -> pl.DataFrame: ...

    @abstractmethod
    def load_forward_returns(self, date: str) -> pl.DataFrame: ...
