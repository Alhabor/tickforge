"""Canonicalization at the CSV / vendor-Parquet boundary."""

from datetime import datetime

import polars as pl
import pytest

from tickforge.adapters import (
    CsvIngestionAdapter,
    PartitionedParquetAdapter,
    SchemaMapping,
    convert_to_canonical_parquet,
)
from tickforge.market import MarketProfile

from .test_orderbook import AM, DATE, SCHEMA


def test_csv_vendor_mapping_partition_and_replacement(tmp_path):
    raw = tmp_path / "ticks.csv"
    raw.write_text(
        "code,t,kind,dir,px,qty,id\n"
        "000001.SZ,093000123,C,B,10.01,1,9223372036854775825\n"
        "600000.SH,093000124,A,S,3.45,12,2\n"
        "000001.SZ,092959999,A,B,10.01,2,9223372036854775825\n"
    )
    adapter = CsvIngestionAdapter(
        tmp_path,
        SchemaMapping(
            columns={
                "code": "symbol_id",
                "t": "timestamp_ms",
                "kind": "event_type",
                "dir": "side",
                "px": "price_ticks",
                "qty": "volume",
                "id": "order_id",
            },
            event_type_map={"A": 1, "C": 2},
            side_map={"B": 1, "S": 2},
            timestamp_format="hhmmss_mmm",
            price_multiplier=10_000,
        ),
    )
    paths = adapter.convert(DATE, events=raw, num_shards=2)
    assert adapter.discover_dates() == [DATE]
    assert adapter.get_shard_paths(DATE) == paths
    assert len(paths) == 2
    for path in paths:
        data = pl.read_parquet(path)
        assert data.schema == pl.Schema(SCHEMA)
        assert data["symbol_id"].n_unique() == 1
    one = pl.read_parquet(paths).filter(pl.col("symbol_id") == 1)
    assert one["event_type"].to_list() == [1, 2]
    assert one["timestamp_ms"].to_list() == [AM - 1, AM + 123]
    assert one["biz_seq"].to_list() == [1, 2]
    assert one["price_ticks"].to_list() == [100_100, 100_100]
    assert one["order_id"].to_list() == [2**63 + 17] * 2
    replacement = adapter.convert(DATE, events=raw, num_shards=1)
    assert PartitionedParquetAdapter(tmp_path).get_shard_paths(DATE) == replacement
    assert pl.read_parquet(replacement)["symbol_id"].to_list() == [1, 1, 600000]


def test_split_parquet_merges_by_shared_sequence(tmp_path):
    common = {"symbol_id": 7, "timestamp_ms": AM, "price_ticks": 100_000, "volume": 10}
    orders = tmp_path / "orders.parquet"
    trades = tmp_path / "trades.parquet"
    pl.DataFrame({**common, "biz_seq": [3, 1], "side": [2, 1], "id": [9, 8]}).write_parquet(orders)
    pl.DataFrame({**common, "biz_seq": [2], "buyer": [8]}).write_parquet(trades)
    paths = convert_to_canonical_parquet(
        tmp_path,
        DATE,
        orders=orders,
        trades=trades,
        num_shards=1,
        mapping=SchemaMapping(
            orders_columns={"id": "order_id"}, trades_columns={"buyer": "bid_order_id"}
        ),
    )
    result = pl.read_parquet(paths)
    assert result.schema == pl.Schema(SCHEMA)
    assert result.select("event_type", "order_id", "bid_order_id").rows() == [
        (1, 8, 0),
        (3, 0, 8),
        (1, 9, 0),
    ]


@pytest.mark.parametrize("bad", [{"volume": 0}, {"event_type": 4}, {"biz_seq": [1, 1]}])
def test_reject_invalid_events_without_publishing(tmp_path, bad):
    frame = pl.DataFrame(
        {
            "symbol_id": [1, 1],
            "timestamp_ms": AM,
            "price_ticks": 100_000,
            "volume": 100,
            "event_type": 3,
            **bad,
        }
    )
    with pytest.raises(ValueError):
        convert_to_canonical_parquet(tmp_path, DATE, events=frame)
    assert not PartitionedParquetAdapter(tmp_path).get_shard_paths(DATE)


@pytest.mark.parametrize("leg, side", [("bid_order_id", 1), ("ask_order_id", 2)])
def test_split_trades_mapped_cancel_derives_order_id(tmp_path, leg, side):
    common = {"symbol_id": 1, "timestamp_ms": AM, "volume": 10}
    orders = pl.DataFrame(
        {**common, "price_ticks": 100_000, "biz_seq": 1, "side": side, "order_id": 42}
    )
    trades = pl.DataFrame({**common, "price_ticks": 0, "biz_seq": 2, "code": "C", leg: 42})
    paths = convert_to_canonical_parquet(
        tmp_path,
        DATE,
        orders=orders,
        trades=trades,
        mapping=SchemaMapping(trades_columns={"code": "event_type"}, event_type_map={"C": 2}),
    )
    assert pl.read_parquet(paths).select(
        "event_type", "side", "order_id", "bid_order_id", "ask_order_id"
    ).rows() == [(1, side, 42, 0, 0), (2, side, 42, 0, 0)]


def test_split_same_ms_requires_sequence_or_explicit_approximation(tmp_path):
    common = {"symbol_id": 1, "timestamp_ms": AM, "volume": 10, "price_ticks": 100_000}
    orders = pl.DataFrame({**common, "side": 1, "order_id": 42})
    trades = pl.DataFrame({**common, "bid_order_id": 42})
    with pytest.raises(ValueError, match="biz_seq|allow_approximate_order"):
        convert_to_canonical_parquet(tmp_path, DATE, orders=orders, trades=trades)
    with pytest.warns(UserWarning, match="approximate"):
        paths = convert_to_canonical_parquet(
            tmp_path, DATE, orders=orders, trades=trades, allow_approximate_order=True
        )
    assert pl.read_parquet(paths).select("biz_seq", "event_type").rows() == [(1, 1), (2, 3)]


@pytest.mark.parametrize("timestamp_format", ["epoch_ms", "iso_datetime"])
def test_reject_wrong_shanghai_date(tmp_path, timestamp_format):
    # Still Jan 5 in UTC, already Jan 6 in Shanghai.
    instant = datetime.fromisoformat(f"{DATE}T16:30:00+00:00")
    ts = int(instant.timestamp() * 1000) if timestamp_format == "epoch_ms" else instant.isoformat()
    events = pl.DataFrame(
        {"symbol_id": 1, "timestamp_ms": ts, "volume": 1, "price_ticks": 100_000, "event_type": 3}
    )
    with pytest.raises(ValueError, match="date"):
        convert_to_canonical_parquet(
            tmp_path, DATE, events=events, mapping=SchemaMapping(timestamp_format=timestamp_format)
        )


def test_us_itch_csv_preset(tmp_path):
    csv = tmp_path / "itch.csv"
    csv.write_text(
        "stock_locate,sequence,timestamp,message_type,buy_sell_indicator,"
        "order_reference_number,price,shares\n"
        "17,1,34200123,A,B,42,123.45,250\n"
        "17,2,34200456,X,B,42,0,25\n"
    )
    adapter = CsvIngestionAdapter(tmp_path, SchemaMapping.preset("us_itch_csv"))
    paths = adapter.convert(
        DATE, events=csv, market=MarketProfile.preset("us_equity"), num_shards=1
    )
    events = pl.read_parquet(paths)
    assert events.schema == pl.Schema(SCHEMA)
    assert events.select(
        "symbol_id", "timestamp_ms", "event_type", "side", "order_id", "price_ticks", "volume"
    ).rows() == [(17, AM + 123, 1, 1, 42, 1_234_500, 250), (17, AM + 456, 2, 1, 42, 0, 25)]


def test_crypto_l2_fractional_qty_and_utc_date(tmp_path):
    market = MarketProfile.preset("crypto_24x7")
    mapping = SchemaMapping.preset("crypto_l2")
    assert mapping.qty_multiplier == 10_000
    instant = datetime.fromisoformat(f"{DATE}T23:59:59.999+00:00")
    ts = int(instant.timestamp() * 1000)
    raw = pl.DataFrame(
        {
            "symbol_id": 9,
            "timestamp": [ts - 1, ts],
            "price": 65000.125,
            "qty": [0.0001, 0.1234],
            "type": "trade",
            "side": ["buy", "sell"],
        }
    )
    paths = convert_to_canonical_parquet(
        tmp_path,
        DATE,
        events=raw,
        mapping=mapping,
        market=market,
        num_shards=1,
    )
    events = pl.read_parquet(paths)
    assert events.schema == pl.Schema(SCHEMA)
    assert events.select("timestamp_ms", "side", "price_ticks", "volume").rows() == [
        (86_399_998, 1, 650_001_250, 1),
        (86_399_999, 2, 650_001_250, 1234),
    ]
    with pytest.raises(ValueError, match="date"):
        mapping.normalize(raw.with_columns(timestamp=ts + 1), expected_date=DATE, market=market)


@pytest.mark.parametrize("timestamp_format", ["iso_datetime", "epoch_ms"])
def test_us_itch_verifies_new_york_date(timestamp_format):
    # The same instant belongs to Jan 6 in UTC and Jan 5 in New York (EST).
    instant = datetime.fromisoformat("2026-01-06T02:00:00.123+00:00")
    ts = int(instant.timestamp() * 1000) if timestamp_format == "epoch_ms" else instant.isoformat()
    raw = pl.DataFrame(
        {
            "stock_locate": 7,
            "timestamp": ts,
            "message_type": "P",
            "buy_sell_indicator": "S",
            "price": 100.0,
            "shares": 20,
        }
    )
    mapping = SchemaMapping.preset("us_itch_csv").model_copy(
        update={"timestamp_format": timestamp_format}
    )
    market = MarketProfile.preset("us_equity")
    events = mapping.normalize(raw, expected_date=DATE, market=market)
    assert events["timestamp_ms"].to_list() == [21 * 3_600_000 + 123]
    with pytest.raises(ValueError, match="date"):
        mapping.normalize(raw, expected_date="2026-01-06", market=market)
