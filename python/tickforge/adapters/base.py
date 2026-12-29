"""Vendor mapping and canonical data discovery interfaces."""

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Literal

import polars as pl
import yaml
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator

from ..contracts import EventType, OrderType, Side
from ..market import MarketProfile, validate_timezone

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
    timezone: str | None = None
    price_multiplier: float = Field(1.0, gt=0)
    qty_multiplier: float = Field(1.0, gt=0)
    timestamp_format: Literal["ms_since_midnight", "hhmmss_mmm", "epoch_ms", "iso_datetime"] = (
        "ms_since_midnight"
    )
    event_type_map: dict[str | int, int] = Field(default_factory=dict)
    side_map: dict[str | int, int] = Field(default_factory=dict)

    @field_validator("timezone")
    @classmethod
    def check_timezone(cls, value: str | None) -> str | None:
        return validate_timezone(value) if value is not None else None

    @classmethod
    def preset(cls, name: str, *, market: MarketProfile | None = None) -> "SchemaMapping":
        """Vendor presets expect numeric security IDs and prices in quote units.

        ITCH CSV uses decoded millisecond times. Crypto uses Unix milliseconds.
        Canonical input is already integer-scaled, irrespective of the market.
        """
        if name == "canonical":
            return cls()
        sides = {"B": 1, "S": 2, "U": 0, "N": 0, "0": 0, "1": 1, "2": 2}
        events = {"A": 1, "D": 2, "C": 2, "T": 3, "F": 3, "1": 1, "2": 2, "3": 3}
        if name in {"cn_sse_merged", "cn_szse_split"}:
            profile = market or MarketProfile.preset("cn_a_share")
            columns = {
                "SecurityID": "symbol_id",
                "TransactTime": "timestamp_ms",
                "Side": "side",
                "Price": "price_ticks",
                "Qty": "volume",
                "OrderID": "order_id",
                "code": "symbol_id",
                "time": "timestamp_ms",
                "px": "price_ticks",
                "qty": "volume",
                "seq": "biz_seq",
            }
            if name == "cn_sse_merged":
                columns.update(
                    TickIndex="biz_seq",
                    TickTime="timestamp_ms",
                    Type="event_type",
                    TickBSFlag="side",
                    BuyNo="bid_order_id",
                    SellNo="ask_order_id",
                    BizIndex="biz_seq",
                    TickType="event_type",
                    OrderNo="order_id",
                )
                events["S"] = 3
                return cls(
                    columns=columns,
                    timestamp_format="hhmmss_mmm",
                    side_map=sides,
                    price_multiplier=1 / profile.price_scale,
                    event_type_map=events,
                )
            columns["ApplSeqNum"] = "biz_seq"
            events["4"] = int(EventType.CANCEL_ORDER)
            return cls(
                columns=columns,
                timestamp_format="hhmmss_mmm",
                side_map=sides,
                price_multiplier=1 / profile.price_scale,
                event_type_map=events,
                orders_columns={
                    "OrderPrice": "price_ticks",
                    "OrderQty": "volume",
                    "id": "order_id",
                    "action": "event_type",
                },
                trades_columns={
                    "LastPx": "price_ticks",
                    "LastQty": "volume",
                    "BidApplSeqNum": "bid_order_id",
                    "OfferApplSeqNum": "ask_order_id",
                    "ExecType": "event_type",
                    "exec_type": "event_type",
                    "buyer": "bid_order_id",
                    "seller": "ask_order_id",
                },
            )
        if name == "us_itch_csv":
            profile = market or MarketProfile.preset("us_equity")
            return cls(
                columns={
                    "stock_locate": "symbol_id",
                    "timestamp": "timestamp_ms",
                    "message_type": "event_type",
                    "buy_sell_indicator": "side",
                    "order_reference_number": "order_id",
                    "price": "price_ticks",
                    "shares": "volume",
                    "sequence": "biz_seq",
                },
                event_type_map=events | {"E": 3, "P": 3, "X": 2},
                side_map=sides,
                price_multiplier=1 / profile.price_scale,
            )
        if name == "crypto_l2":
            profile = market or MarketProfile.preset("crypto_24x7")
            return cls(
                columns={
                    "timestamp": "timestamp_ms",
                    "ts": "timestamp_ms",
                    "price": "price_ticks",
                    "qty": "volume",
                    "quantity": "volume",
                    "type": "event_type",
                    "sequence": "biz_seq",
                },
                timestamp_format="epoch_ms",
                price_multiplier=1 / profile.price_scale,
                qty_multiplier=1 / profile.qty_scale,
                event_type_map=events
                | {"add": 1, "cancel": 2, "trade": 3, "ADD": 1, "CANCEL": 2, "TRADE": 3},
                side_map=sides | {"buy": 1, "sell": 2, "BUY": 1, "SELL": 2, "bid": 1, "ask": 2},
            )
        raise ValueError(f"Unknown schema preset: {name!r}")

    @classmethod
    def from_yaml(cls, path: str | Path) -> "SchemaMapping":
        with Path(path).open(encoding="utf-8") as stream:
            return cls.model_validate(yaml.safe_load(stream) or {})

    def _time(
        self, frame: pl.DataFrame, expected_date: str | None, timezone: str
    ) -> pl.Expr | pl.Series:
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
            dt = pl.from_epoch(ts.cast(pl.Int64), time_unit="ms").dt.convert_time_zone(timezone)
        else:
            # Localize naive wall times and convert offset-aware ISO instants.
            dt = (
                ts.cast(pl.String)
                .str.to_datetime(time_zone=self.timezone or timezone)
                .dt.convert_time_zone(timezone)
            )
        local = frame.select(dt).to_series()
        days = local.dt.date()
        if days.null_count() or days.min() != days.max():
            raise ValueError(f"Missing or mixed {timezone} trading dates in timestamps")
        if expected_date is not None and len(days) and str(days[0]) != expected_date:
            raise ValueError(f"{timezone} trading date {days[0]} does not match {expected_date}")
        return local.dt.time().cast(pl.Int64) // 1_000_000

    def normalize(
        self,
        frame: pl.DataFrame,
        table: Literal["events", "orders", "trades"] = "events",
        expected_date: str | None = None,
        market: MarketProfile | None = None,
    ) -> pl.DataFrame:
        """Project one table into typed events. Sequence assignment happens after merging."""
        extra = {"orders": self.orders_columns, "trades": self.trades_columns, "events": {}}[table]
        mapping = self.columns | extra
        profile = MarketProfile.resolve(market)
        timezone = profile.timezone if market else self.timezone or profile.timezone
        # SZSE's application sequence identifies the order as well as its replay position.
        if (
            table == "orders"
            and mapping.get("ApplSeqNum") == "biz_seq"
            and "ApplSeqNum" in frame
            and not any(mapping.get(c, c) == "order_id" for c in frame.columns)
        ):
            frame = frame.with_columns(order_id=pl.col("ApplSeqNum"))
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
            and not (name == "volume" and self.qty_multiplier != 1)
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
            event = pl.lit(int(EventType.TRADE if table == "trades" else EventType.ADD_ORDER))
        else:
            event = mapped("event_type", self.event_type_map)
        try:
            frame = frame.with_columns(event.cast(pl.UInt8).alias("event_type"))
        except pl.exceptions.InvalidOperationError as exc:
            raise ValueError(f"Invalid event_type in {table}: {exc}") from exc
        add = pl.col("event_type") == EventType.ADD_ORDER
        symbol = pl.col("symbol_id")
        if frame.schema["symbol_id"] == pl.String:
            symbol = symbol.str.replace(r"(?i)\.(SZ|SH|BJ)$", "")

        def scaled(name: str, multiplier: float) -> pl.Expr:
            raw = pl.col(name)
            if multiplier == 1:
                return raw
            value = raw.cast(pl.Float64)
            # A negative fraction must not round into a valid zero-price cancellation.
            return pl.when(value >= 0).then((value * multiplier).round(0)).otherwise(-1)

        side = (
            mapped("side", self.side_map) if "side" in frame.columns else pl.lit(int(Side.UNKNOWN))
        )

        def optional(name: str, default: int = 0) -> pl.Expr:
            if name in frame.columns:
                return pl.col(name).cast(EVENT_SCHEMA[name]).fill_null(default)
            return pl.lit(default, dtype=EVENT_SCHEMA[name])

        expressions = {
            "symbol_id": symbol,
            "price_ticks": scaled("price_ticks", self.price_multiplier),
            "volume": scaled("volume", self.qty_multiplier),
            "side": side.fill_null(0),
            "order_type": pl.when(add)
            .then(optional("order_type", int(OrderType.LIMIT)))
            .otherwise(int(OrderType.NONE)),
            "order_id": optional("order_id"),
            "bid_order_id": optional("bid_order_id"),
            "ask_order_id": optional("ask_order_id"),
        }
        try:
            expressions["timestamp_ms"] = self._time(frame, expected_date, timezone)
            result = frame.select(
                expressions.get(name, pl.col(name)).cast(dtype).alias(name)
                for name, dtype in EVENT_SCHEMA.items()
                if name != "biz_seq" or name in frame.columns
            )
        except (pl.exceptions.InvalidOperationError, pl.exceptions.ComputeError) as exc:
            raise ValueError(f"Invalid {table} data: {exc}") from exc
        if (
            not result["timestamp_ms"]
            .is_between(0, profile.day_ms, closed="left")
            .fill_null(False)
            .all()
        ):
            raise ValueError(f"timestamp_ms must be in [0, {profile.day_ms})")
        if table == "events" and mapping.get("BuyNo") == "bid_order_id":
            return _resolve_order_legs(result, pl.col("event_type") != EventType.TRADE)
        return _normalize_trades(result) if table == "trades" else result


def _normalize_trades(frame: pl.DataFrame) -> pl.DataFrame:
    """Resolve cancellations embedded in an execution feed before merging."""
    event = pl.col("event_type")
    if not frame.select(
        event.is_in([int(EventType.CANCEL_ORDER), int(EventType.TRADE)]).fill_null(False).all()
    ).item():
        raise ValueError("Expected only CANCEL (2) or TRADE (3) event_type in trades")
    return _resolve_order_legs(frame, event == EventType.CANCEL_ORDER)


def _resolve_order_legs(frame: pl.DataFrame, single: pl.Expr) -> pl.DataFrame:
    order = pl.col("order_id")
    bid, ask = pl.col("bid_order_id"), pl.col("ask_order_id")
    both = (bid != 0) & (ask != 0)
    missing = (order == 0) & (bid == 0) & (ask == 0)
    conflict = (order != 0) & (((bid != 0) & (bid != order)) | ((ask != 0) & (ask != order)))
    if frame.select((single & (both | missing | conflict)).any()).item():
        raise ValueError("Ambiguous cancellation in trades: supply order_id or one nonzero leg")
    side = pl.col("side")
    inferred = (
        pl.when(bid != 0)
        .then(int(Side.BID))
        .when(ask != 0)
        .then(int(Side.ASK))
        .otherwise(int(Side.UNKNOWN))
    )
    zero = pl.lit(0, dtype=pl.UInt64)
    resolved_id = pl.when(order != 0).then(order).otherwise(pl.max_horizontal(bid, ask))
    return frame.with_columns(
        pl.when(single & (side == Side.UNKNOWN))
        .then(inferred)
        .otherwise(side)
        .cast(pl.UInt8)
        .alias("side"),
        pl.when(single).then(resolved_id).otherwise(zero).alias("order_id"),
        pl.when(single).then(zero).otherwise(bid).alias("bid_order_id"),
        pl.when(single).then(zero).otherwise(ask).alias("ask_order_id"),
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
