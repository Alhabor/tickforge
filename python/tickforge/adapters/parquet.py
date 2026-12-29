"""Partition discovery and conversion for a single trading date."""

import json
import warnings
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from ..config import canonical_date, date_lock
from ..contracts import L2_EVENTS_SCHEMA_VERSION, EventType, OrderType, Side
from ..market import MarketProfile
from .base import EVENT_SCHEMA, DataAdapter, SchemaMapping


class PartitionedParquetAdapter(DataAdapter):
    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir)
        self._static_symbols: tuple[tuple[int, int, int], pl.DataFrame] | None = None

    def discover_dates(self) -> list[str]:
        dates = []
        for directory in sorted((self.data_dir / "raw").glob("date=????-??-??")):
            try:
                day = canonical_date(directory.name[5:])
            except ValueError:
                continue
            if any(directory.glob("shard=*.parquet")):
                dates.append(day)
        return dates

    def get_shard_paths(self, date: str) -> list[Path]:
        directory = self.data_dir / "raw" / f"date={canonical_date(date)}"
        return sorted(directory.glob("shard=*.parquet"))

    def load_symbols(self, date: str | None = None) -> pl.DataFrame:
        meta = self.data_dir / "meta"
        if date is not None:
            for prefix in ("symbols", "instruments"):
                dated = meta / f"{prefix}_date={canonical_date(date)}.parquet"
                if dated.is_file():
                    return pl.read_parquet(dated, hive_partitioning=False)
        path = meta / "symbols.parquet"
        stat = path.stat()
        key = (stat.st_ino, stat.st_size, stat.st_mtime_ns)
        if self._static_symbols is None or self._static_symbols[0] != key:
            self._static_symbols = (key, pl.read_parquet(path, hive_partitioning=False))
        return self._static_symbols[1].clone()

    def load_forward_returns(self, date: str) -> pl.DataFrame:
        path = self.data_dir / "meta" / f"forward_returns_date={canonical_date(date)}.parquet"
        return pl.read_parquet(path, hive_partitioning=False)


Source = str | Path | pl.DataFrame


def _read(source: Source) -> pl.DataFrame:
    if isinstance(source, pl.DataFrame):
        return source
    return pl.read_parquet(source, hive_partitioning=False)


def _validate(frame: pl.DataFrame) -> None:
    if frame.is_empty() or any(frame.null_count().row(0)):
        raise ValueError("Expected nonempty events without missing or invalid values")
    event = pl.col("event_type")
    side, kind = pl.col("side"), pl.col("order_type")
    price, volume = pl.col("price_ticks"), pl.col("volume")
    order = pl.col("order_id")
    single_order = (order != 0) & (pl.col("bid_order_id") == 0) & (pl.col("ask_order_id") == 0)
    add = (
        (event == EventType.ADD_ORDER)
        & single_order
        & side.is_in([int(Side.BID), int(Side.ASK)])
        & (volume > 0)
        & (((kind == OrderType.LIMIT) & (price > 0)) | ((kind == OrderType.MARKET) & (price >= 0)))
    )
    cancel = (event == EventType.CANCEL_ORDER) & single_order & (volume >= 0) & (price >= 0)
    trade = (event == EventType.TRADE) & (order == 0) & (price > 0) & (volume > 0)
    valid = side.is_in([int(s) for s in Side])  # normalize already checked the market day
    if not frame.select((valid & (add | cancel | trade)).all()).item():
        raise ValueError(
            "Invalid event_type, timestamp_ms, side, order_type, order_id, "
            "bid_order_id, ask_order_id, price_ticks or volume"
        )
    adds = frame.select("symbol_id", "order_id", "event_type").filter(event == EventType.ADD_ORDER)
    if adds.select(pl.struct("symbol_id", "order_id").is_duplicated().any()).item():
        raise ValueError("Duplicate ADD_ORDER order_id for the same symbol_id")


def _ordered(frame: pl.DataFrame) -> pl.DataFrame:
    _validate(frame)
    if "biz_seq" in frame.columns:
        frame = frame.sort("symbol_id", "biz_seq")
        seq = pl.col("biz_seq")
        if frame.select(
            ((seq == seq.shift()) & (pl.col("symbol_id") == pl.col("symbol_id").shift())).any()
        ).item():
            raise ValueError("Duplicate biz_seq for a symbol; supply a shared sequence or omit it")
        first = frame.group_by("symbol_id").agg(seq.first())["biz_seq"]
        if (first == 1).all():
            return frame
    else:
        # Ties preserve input order. In split files orders precede same-time trades.
        frame = frame.sort("symbol_id", "timestamp_ms", maintain_order=True)
    return frame.with_columns(
        pl.col("symbol_id").cum_count().over("symbol_id").cast(pl.UInt64).alias("biz_seq")
    ).select(list(EVENT_SCHEMA))


def convert_to_canonical_parquet(
    output_dir: str | Path,
    date: str,
    *,
    events: Source | None = None,
    orders: Source | None = None,
    trades: Source | None = None,
    mapping: SchemaMapping | None = None,
    market: MarketProfile | None = None,
    num_shards: int = 8,
    allow_approximate_order: bool = False,
) -> list[Path]:
    """Write one day's populated shards. Provide events or the orders/trades pair.

    A supplied shared biz_seq determines replay order. Otherwise stable time
    order is used, with explicit opt-in required for cross-table ties.
    """
    date = canonical_date(date)
    if num_shards <= 0:
        raise ValueError("num_shards must be positive")
    schema = mapping or SchemaMapping()
    if events is not None and orders is None and trades is None:
        frame = schema.normalize(_read(events), expected_date=date, market=market)
        del events
    elif events is None and orders is not None and trades is not None:
        left = schema.normalize(_read(orders), "orders", expected_date=date, market=market)
        del orders
        right = schema.normalize(_read(trades), "trades", expected_date=date, market=market)
        del trades
        if left.columns != right.columns:
            raise ValueError("Provide biz_seq on both input tables or neither")
        if "biz_seq" not in left.columns:
            keys = ["symbol_id", "timestamp_ms"]
            collisions = (
                left.select(keys).unique().join(right.select(keys), on=keys, how="semi").height
            )
            if collisions:
                message = (
                    f"Found {collisions} cross-table (symbol_id, timestamp_ms) collisions "
                    "between orders and trades without a shared biz_seq (e.g. ApplSeqNum)."
                )
                if not allow_approximate_order:
                    raise ValueError(
                        f"{message} Supply a shared biz_seq or opt in with --allow-approx-order."
                    )
                warnings.warn(f"{message} Using approximate order, orders first.", stacklevel=2)
        frame = pl.concat([left, right])
        del left, right
    else:
        raise ValueError("Provide either events alone or both orders and trades")
    frame = _ordered(frame)
    dest = Path(output_dir) / "raw" / f"date={date}"
    dest.mkdir(parents=True, exist_ok=True)
    paths = []
    # Materialize all shards before replacing an existing date. Remove obsolete
    # partitions on re-sharding so Rust never reads two copies of a symbol.
    shard_ids = frame["symbol_id"] % num_shards
    with date_lock(Path(output_dir), date), TemporaryDirectory(dir=dest) as temp:
        for shard_id in shard_ids.unique():
            path = dest / f"shard={shard_id:04d}.parquet"
            frame.filter(shard_ids == shard_id).write_parquet(Path(temp) / path.name)
            paths.append(path)
        manifest = {
            "schema_version": L2_EVENTS_SCHEMA_VERSION,
            "market": MarketProfile.resolve(market).name,
            "date": date,
            "num_shards": len(paths),
            "total_events": frame.height,
            "num_symbols": frame["symbol_id"].n_unique(),
        }
        staged = Path(temp) / "manifest.json"
        staged.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        del frame, shard_ids
        for path in paths:
            (Path(temp) / path.name).replace(path)
        for stale in set(dest.glob("shard=*.parquet")).difference(paths):
            stale.unlink()
        staged.replace(dest / staged.name)
    return sorted(paths)
