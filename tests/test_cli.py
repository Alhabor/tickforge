"""Exercise Typer entry points with isolated data and reports."""

import json

import polars as pl
from typer.testing import CliRunner

from tickforge.cli import app

from .test_orderbook import DATE

runner = CliRunner()


def invoke(*args):
    result = runner.invoke(app, list(map(str, args)), env={"COLUMNS": "150"})
    assert result.exit_code == 0, (result.output, result.exception)
    return result.output


def test_catalog_and_argument_validation():
    info = invoke("info")
    assert "TickForge" in info and "22" in info
    markets = invoke("markets")
    for name in ("cn_a_share", "us_equity", "hk_equity", "crypto_24x7", "cn_futures"):
        assert name in markets
    catalog = invoke("factors")
    assert "vwap_dev" in catalog and "ofi_l5_norm" in catalog
    assert "open_30m_ofi_ratio" in catalog
    assert runner.invoke(app, ["sim", "--symbols", "0"]).exit_code != 0
    assert runner.invoke(app, ["convert", "--date", DATE]).exit_code != 0


def test_convert_mapped_csv(tmp_path):
    csv = tmp_path / "input.csv"
    csv.write_text("symbol_id,timestamp_ms,event_type,price,volume\n1,34200000,3,12.34,100\n")
    mapping = tmp_path / "mapping.yml"
    mapping.write_text("columns: {price: price_ticks}\nprice_multiplier: 10000\n")
    invoke(
        "convert",
        "--events",
        csv,
        "--date",
        DATE,
        "--mapping",
        mapping,
        "--output",
        tmp_path,
        "--shards",
        1,
    )
    frame = pl.read_parquet(tmp_path / "raw" / f"date={DATE}" / "shard=0000.parquet")
    assert frame["price_ticks"].to_list() == [123400]


def test_sim_run_parity_inspect_and_bench(tmp_path):
    common = ["--date", DATE, "--data-dir", tmp_path, "--market", "us_equity"]
    invoke(
        "sim",
        "--market",
        "us_equity",
        "--date",
        DATE,
        "--output",
        tmp_path,
        "--symbols",
        6,
        "--shards",
        2,
        "--events-per-symbol",
        400,
        "--threads",
        1,
    )
    invoke("run", *common, "--threads", 2, "--report", tmp_path / "pipeline.html")
    assert (tmp_path / "pipeline.html").is_file()
    daily = pl.read_parquet(tmp_path / "stage1_daily" / f"date={DATE}.parquet")
    sid = daily["symbol_id"][0]
    output = invoke("inspect", *common, "--symbol-id", sid, "--snapshots", 2)
    assert "America/New_York" in output and "vwap_dev" in output
    invoke("parity", *common, "--symbols", 3, "--report", tmp_path / "audit.html")
    audit = (tmp_path / "audit.html").read_text(encoding="utf-8")
    assert "PASS" in audit and "book_depth_slope" in audit
    invoke(
        "bench",
        *common,
        "--symbols",
        4,
        "--pandas-symbols",
        1,
        "--report",
        tmp_path / "benchmark.html",
        "--json-out",
        tmp_path / "bench.json",
    )
    report = json.loads((tmp_path / "bench.json").read_text(encoding="utf-8"))
    assert report["market"] == "us_equity"
    rows = report["engine_comparison"]
    assert [row["num_symbols"] for row in rows] == [1, 4, 4, 1, 4]
    assert (tmp_path / "benchmark.html").is_file()


def test_crypto_parity(tmp_path):
    invoke(
        "sim",
        "--market",
        "crypto_24x7",
        "--date",
        DATE,
        "--output",
        tmp_path,
        "--symbols",
        3,
        "--events-per-symbol",
        400,
        "--shards",
        1,
    )
    report = tmp_path / "crypto.html"
    summary = invoke(
        "parity",
        "--market",
        "crypto_24x7",
        "--date",
        DATE,
        "--data-dir",
        tmp_path,
        "--symbols",
        3,
        "--report",
        report,
    )
    for output in (summary, report.read_text(encoding="utf-8")):
        assert "TICKFORGE / LEVEL 2 · crypto_24x7" in output
        assert "33/33 passed" in output
