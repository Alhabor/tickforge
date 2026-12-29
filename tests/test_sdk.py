"""End-to-end checks for the Python facade and the generated starter project."""

import gzip
import os
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest
import yaml
from pydantic import ValidationError
from typer.testing import CliRunner

import tickforge as tf
from tickforge.cli import app

DATE = "2025-03-03"
EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def test_market_clones_profiles_and_validates_overrides(tmp_path):
    base = tf.market()
    tuned = tf.market(base, bar_interval_sec=2.1236, lob_depth=2, price_scale=0.01)
    assert (tuned.bar_interval_ms, tuned.ofi_weights, tuned.price_scale) == (2124, [1.0, 0.8], 0.01)
    tuned.sessions[0].name = "custom"
    assert base == tf.MarketProfile.preset("cn_a_share")
    path = tmp_path / "market.yaml"
    path.write_text(yaml.safe_dump(base.model_dump()))
    assert tf.market(path, contract_multiplier=20).contract_multiplier == 20
    assert tf.market("crypto_24x7", qty_scale=1e-6).qty_scale == 1e-6
    for invalid in (
        {"lob_depth": 6},
        {"bar_interval_sec": 0.0001},
        {"big_order_threshold": 1},
        {"lob_depth": 2, "ofi_weights": [1]},
        {"bad_option": True},
    ):
        with pytest.raises(ValidationError):
            tf.market(**invalid)
    with pytest.raises(ValueError, match="Unknown market"):
        tf.market("missing")


def test_mapping_merges_all_preset_dicts():
    schema = tf.mapping(
        "cn_szse_split",
        columns={"ticker": "symbol_id"},
        orders_columns={"order_ref": "order_id"},
        trades_columns={"bid_ref": "bid_order_id"},
        event_type_map={"execution": 3},
        side_map={"bid": 1, "U": 2},
        price_multiplier=100,
    )
    base = tf.SchemaMapping.preset("cn_szse_split")
    assert schema.columns == base.columns | {"ticker": "symbol_id"}
    assert schema.orders_columns == base.orders_columns | {"order_ref": "order_id"}
    assert schema.trades_columns == base.trades_columns | {"bid_ref": "bid_order_id"}
    assert schema.event_type_map == base.event_type_map | {"execution": 3}
    assert schema.side_map == base.side_map | {"bid": 1, "U": 2}
    assert schema.price_multiplier == 100
    with pytest.raises(ValidationError):
        tf.mapping(qty_multiplier=0)


def test_engine_yaml_and_immutable_variants(tmp_path):
    engine = tf.Engine(
        tf.market("us_equity", lob_depth=3),
        data_dir=tmp_path,
        dates=[DATE],
        bar_interval_sec=30,
        factors="trade_flow",
        neutralize={"categorical": [], "continuous": ["beta"], "log_continuous": ["size"]},
    )
    cfg = engine.config
    assert cfg.stage1.factor_names == tf.FACTOR_GROUPS["trade_flow"]
    assert cfg.stage2.neutralize == tf.NeutralizationConfig(
        categorical_cols=[], continuous_cols=["beta"], log_continuous_cols=["size"]
    )
    path = engine.to_yaml(tmp_path / "experiment" / "settings.yaml")
    assert yaml.safe_load(path.read_text(encoding="utf-8"))["data"]["data_dir"] == str(tmp_path)
    assert tf.Engine.from_yaml(path).config == cfg
    variant = tf.Engine.from_yaml(
        path, factors="all", threads=2, mad_k=2, bar_interval_sec=10, diagnostics=False
    )
    assert variant.config.stage1.selected_factors is None
    assert variant.config.stage1.num_threads == 2
    assert variant.config.stage2.mad_k == 2
    assert variant.market.bar_interval_ms == 10_000
    assert not variant.config.diagnostics.enabled
    assert variant.config.stage2.neutralize == cfg.stage2.neutralize
    reduced = engine.with_params(stage2=False, cache_bars=False, enable_lob=False, dates=[])
    assert not reduced.config.stage1.cache_atomic_bars and not reduced.config.stage2.enabled
    assert reduced.config.data.dates == []
    reduced.market.sessions.clear()
    engine.config.data.dates.clear()
    assert reduced.market.sessions and engine.config == cfg
    assert tf.Engine().with_params(
        market="us_equity"
    ).config.stage2.neutralize.categorical_cols == ["sector"]
    with pytest.raises(ValidationError):
        engine.with_params(small_order_threshold=1e9)
    with pytest.raises(TypeError, match="typo"):
        engine.with_params(typo=True)


def test_engine_lifecycle(tmp_path):
    engine = tf.Engine(
        data_dir=tmp_path,
        dates=[DATE],
        threads=2,
        big_order_threshold=125_000,
        small_order_threshold=15_000,
        bar_interval_sec=30,
    )
    days = engine.simulate(days=2, symbols=12, events_per_symbol=300, shards=2)
    assert [d["date"] for d in days] == [DATE, "2025-03-04"]
    result = engine.run(report=tmp_path / "run.html")
    assert result.dates == [DATE] and result.report_path.is_file()
    assert result.diagnostics.height == 30
    assert all(p.is_file() for p in (result.daily_paths + result.panel_paths + result.atomic_paths))
    assert engine.run(dates=[DATE]).cached_dates == [DATE]
    with pytest.raises(ValueError, match="date or dates"):
        engine.run(DATE, dates=[DATE])
    symbol = pl.read_parquet(result.daily_paths[0])["symbol_id"][0]
    rows = engine.inspect(symbol, DATE, snapshots=3)
    assert len(rows) == 3
    assert 0 < len(rows[-1]["bids"]) <= engine.market.lob_depth
    assert rows[0]["biz_seq"] < rows[-1]["biz_seq"]
    with pytest.raises(ValueError, match="not found"):
        engine.inspect(2**32 - 1, DATE)
    audit = engine.verify_parity(DATE, symbols=3, report=tmp_path / "audit.html")
    assert audit.num_symbols == 3 and audit.all_passed and len(audit.results) == 33
    assert "33/33" in (tmp_path / "audit.html").read_text(encoding="utf-8")
    adapter = tf.PartitionedParquetAdapter(tmp_path)
    other = tf.Engine(adapter=adapter, data_dir=tmp_path / "other").with_params(stage2=False)
    assert other.run(DATE).daily_paths[0].is_relative_to(other.data_dir)
    assert other.inspect(symbol, DATE, snapshots=1)


def test_ingest_csv_gzip_and_parquet(tmp_path):
    source = tmp_path / "feed.csv.gz"
    with gzip.open(source, "wt") as stream:
        stream.write(
            "symbol_id,sequence,timestamp,type,side,price,qty,order_id\n"
            "7,1,1740960000000,add,buy,30.50,0.1234,101\n"
        )
    engine = tf.Engine(tf.market("crypto_24x7", qty_scale=1e-5), data_dir=tmp_path / "data")
    [path] = engine.ingest(DATE, events=str(source), preset="crypto_l2")
    tape = pl.read_parquet(path)
    assert tape.select("price_ticks", "volume").row(0) == (305_000, 12_340)
    [copy] = engine.ingest("2025-03-04", events=path, mapping=tf.mapping())
    assert pl.read_parquet(copy).equals(tape)
    with pytest.raises(ValueError, match="mapping or preset"):
        engine.ingest(DATE, events=source, mapping=tf.mapping(), preset="canonical")
    with pytest.raises(ValueError, match="Parquet"):
        engine.ingest(DATE, orders=source, trades=path)


def test_ingest_split_mapping_yaml(tmp_path):
    orders, trades = tmp_path / "orders.csv", tmp_path / "trades.csv"
    orders.write_text("code,time,seq,id,px,qty,Side\n7,093000000,1,10,5.20,200,B\n")
    trades.write_text("code,time,seq,buyer,px,qty\n7,093000000,2,10,5.20,100\n")
    mapping = tmp_path / "mapping.yml"
    mapping.write_text(yaml.safe_dump(tf.mapping("cn_szse_split").model_dump()))
    engine = tf.Engine(data_dir=tmp_path)
    [tape] = engine.ingest(DATE, orders=orders, trades=trades, mapping=mapping)
    assert pl.read_parquet(tape)["event_type"].to_list() == [1, 3]


def test_custom_operators_and_sweep(tmp_path, monkeypatch):
    assert tf.factor is tf.stage2_factor and tf.transform is tf.register_transform
    # Restore the module-level registries even when a trial fails.
    monkeypatch.setattr("tickforge.factors.registry.STAGE2_REGISTRY", tf.STAGE2_REGISTRY.copy())
    monkeypatch.setattr("tickforge.factors.stage2.TRANSFORM_REGISTRY", tf.TRANSFORM_REGISTRY.copy())
    from tickforge.factors import registry, stage2

    monkeypatch.setattr("tickforge.config.STAGE2_REGISTRY", registry.STAGE2_REGISTRY)
    monkeypatch.setattr("tickforge.config.TRANSFORM_REGISTRY", stage2.TRANSFORM_REGISTRY)
    monkeypatch.setattr(stage2, "STAGE2_REGISTRY", registry.STAGE2_REGISTRY)

    @tf.factor("sdk_flow", "Net flow in percent", requires_atomic_bars=False)
    def flow(bars, daily, market):
        return pl.col("big_order_net_ratio") * 100

    @tf.transform("sdk_abs", "Absolute value")
    def absolute(frame, factors):
        return frame.with_columns(pl.col(c).abs().alias(f"{c}_abs") for c in factors)

    engine = tf.Engine(
        data_dir=tmp_path,
        factors="big_order_net_ratio",
        derived_factors=["sdk_flow"],
        transforms=["winsorize_mad", "sdk_abs"],
    )
    engine.simulate(symbols=24, events_per_symbol=300, shards=2)
    grid = [
        {"big_order_threshold": 60_000, "mad_k": 1.0},
        {"big_order_threshold": 500_000, "mad_k": 2.5},
    ]
    scores = engine.sweep(DATE, grid, factors=["sdk_flow", "sdk_flow_abs"])
    assert scores.columns == [
        "run_id",
        "big_order_threshold",
        "mad_k",
        "factor",
        "ic",
        "rank_ic",
        "q5_minus_q1_bps",
        "coverage",
    ]
    assert scores["run_id"].to_list() == [0, 0, 1, 1]
    assert scores["factor"].to_list() == ["sdk_flow", "sdk_flow_abs"] * 2
    assert scores["big_order_threshold"].to_list() == [60_000] * 2 + [500_000] * 2
    assert scores["mad_k"].to_list() == [1.0, 1.0, 2.5, 2.5]
    assert scores["ic"][0] != scores["ic"][2]
    assert engine.config.stage1.big_order_threshold is None and engine.config.stage2.mad_k == 3
    assert engine.config.diagnostics.factor_cols is None


def run_script(script, cwd, *args):
    result = subprocess.run(
        [sys.executable, str(script), *map(str, args)],
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        env={**os.environ, "PYTHONUTF8": "1"},
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def test_init_guard_force_and_runnable_project(tmp_path):
    runner = CliRunner()
    project = tmp_path / "test project"
    project.mkdir()
    script = project / "run_custom.py"
    script.write_text("# my code")
    args = ["init", str(project)]
    blocked = runner.invoke(app, args)
    assert blocked.exit_code != 0 and "--force" in blocked.output
    assert script.read_text() == "# my code"
    assert not (project / "tickforge.yaml").exists()
    created = runner.invoke(app, [*args, "--force"])
    assert created.exit_code == 0, created.output
    assert tf.Engine.from_yaml(project / "tickforge.yaml").market == tf.market()
    assert tf.SchemaMapping.from_yaml(project / "mapping.yaml") == tf.mapping("cn_szse_split")
    output = run_script(script, project)
    assert "buy_pressure" in output and "33/33" in output
    assert (project / "reports/factors.html").is_file()


@pytest.mark.parametrize(
    ("market", "preset", "expected"),
    [
        ("crypto_24x7", None, "crypto_l2"),
        ("us_equity", None, "us_itch_csv"),
        ("cn_futures", None, "canonical"),
        ("cn_a_share", "cn_sse_merged", "cn_sse_merged"),
    ],
)
def test_init_presets(tmp_path, monkeypatch, market, preset, expected):
    monkeypatch.chdir(tmp_path)
    args = ["init", "--market", market]
    if preset:
        args.extend(["--preset", preset])
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output
    project = tmp_path / "tickforge_project"
    assert tf.PipelineConfig.from_yaml(project / "tickforge.yaml").market == tf.market(market)
    assert tf.SchemaMapping.from_yaml(project / "mapping.yaml") == tf.mapping(expected)


@pytest.mark.parametrize(
    ("name", "artifact", "message"),
    [
        ("01_a_share_5000_showcase.py", "factors.html", "Parity 33/33"),
        ("02_custom_factors_and_tuning.py", "sweep.csv", "rank_ic"),
        ("03_multi_market_and_real_data.py", "crypto.csv", "CSV parity 33/33"),
    ],
)
def test_examples(tmp_path, name, artifact, message):
    output = run_script(EXAMPLES / name, tmp_path, "--output-dir", tmp_path)
    assert message in output
    assert (tmp_path / artifact).is_file()
