"""Cross-layer invariants and machine-readable TickForge CLI contracts."""

import json
import re
import tomllib
from pathlib import Path

import polars as pl
import pytest
import yaml
from typer.testing import CliRunner

import tickforge as tf
from tickforge import _core, parity
from tickforge.agent_io import ExitCode, export_schemas
from tickforge.baselines import ALL_BUILTIN_FACTORS
from tickforge.cli import app
from tickforge.contracts import STAGE1_ENGINE_VERSION
from tickforge.factors.registry import get_stage1_catalog

from .test_orderbook import SCHEMA

ROOT = Path(__file__).resolve().parents[1]
DATE = "2025-03-03"
SKILLS = ("tickforge-operate", "tickforge-extend")
MARKETS = {"cn_a_share", "us_equity", "hk_equity", "crypto_24x7", "cn_futures"}
GRID = [{"big_order_threshold": 100_000}, {"big_order_threshold": 300_000}]
runner = CliRunner()


def test_version_sync_across_manifests_rust_and_python():
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    info = _core.engine_info()
    assert cargo["workspace"]["package"]["version"] == project["project"]["version"] == "0.3.0"
    assert tf.__version__ == info["version"] == "0.3.0"
    assert info["stage1_engine_version"] == STAGE1_ENGINE_VERSION == "0.3.0-v1"


def test_stage1_factor_catalog_sync_rust_python_schema():
    # get_stage1_catalog delegates to Rust when installed. Check the Python groups too.
    expected = [
        (name, group, group == "lob") for group, names in tf.FACTOR_GROUPS.items() for name in names
    ]
    assert len(ALL_BUILTIN_FACTORS) == len(set(ALL_BUILTIN_FACTORS)) == 22
    assert [name for name, _, _ in expected] == tf.ALL_BUILTIN_FACTORS == ALL_BUILTIN_FACTORS
    exported = export_schemas("catalog")["catalog"]["stage1_factors"]
    for rows in (_core.list_builtin_factors(), get_stage1_catalog(), exported):
        assert [(r["name"], r["group"], r["requires_lob"]) for r in rows] == expected
        assert all(isinstance(r["requires_lob"], bool) for r in rows)


def test_market_presets_sync_rust_python_yaml():
    directory = ROOT / "configs" / "markets"
    native = _core.list_market_presets()
    names = tf.list_market_presets()
    assert len(names) == len(native) == len(MARKETS)
    assert {row["name"] for row in native} == set(names) == MARKETS
    assert {path.stem for path in directory.glob("*.yaml")} == MARKETS
    for row in native:
        name = row["name"]
        preset = tf.MarketProfile.preset(name).model_dump(mode="json")
        config = yaml.safe_load((directory / f"{name}.yaml").read_text(encoding="utf-8"))
        assert row == preset == config, name


@pytest.mark.parametrize("name", SKILLS)
def test_bundled_skills_exact_mirror_and_frontmatter(name):
    source = ROOT / "skills" / name / "SKILL.md"
    bundled = ROOT / "python" / "tickforge" / "bundled_skills" / name / "SKILL.md"
    assert source.read_bytes() == bundled.read_bytes()
    lines = source.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "---"
    frontmatter = yaml.safe_load("\n".join(lines[1 : lines.index("---", 1)]))
    assert frontmatter["name"] == name
    assert isinstance(frontmatter["description"], str) and frontmatter["description"].strip()


def test_agent_docs_referenced_paths_exist():
    docs = ["AGENTS.md", "CLAUDE.md", "llms.txt", *(f"skills/{s}/SKILL.md" for s in SKILLS)]
    missing = []
    for doc in docs:
        path = ROOT / doc
        contents = path.read_text(encoding="utf-8")
        # Inline paths start at the repository root. Recipe links start at the document.
        inline = re.findall(r"(?<!`)`([^`\n]+)`(?!`)", contents)
        links = re.findall(r"\]\(([\w./-]+)(?:#[\w-]+)?\)", contents)
        for link in links:
            if not (path.parent / link).exists():
                missing.append(f"{doc}: {link}")
        for ref in inline:
            ref = ref.replace("\\", "/").removeprefix("./")
            if ref.startswith(("data/", "reports/", "my_project/")):
                continue
            # Exclude globs, placeholders, shell commands, dotted API names and versions.
            if not re.fullmatch(
                r"(?:[\w.-]+/)+[\w.-]+\.\w+|[\w.-]+\.(?:md|txt|toml|lock)|Makefile|LICENSE", ref
            ):
                continue
            if not (ROOT / ref).is_file():
                missing.append(f"{doc}: {ref}")
    assert not missing, missing


def _reject_constant(value):
    pytest.fail(f"Non-standard JSON number: {value}")


def _invoke_json(*args, exit_code=0, output_env=None):
    argv = list(map(str, args))
    if output_env is None:
        argv.append("--json")
    result = runner.invoke(app, argv, env={"TICKFORGE_OUTPUT": output_env})
    assert result.exit_code == exit_code, (argv, result.output, result.exception)
    assert not result.stderr_bytes, result.stderr
    output = result.stdout_bytes.decode(encoding="utf-8")
    assert "\x1b" not in output
    payload = json.loads(output, parse_constant=_reject_constant)
    assert isinstance(payload, dict)
    assert payload["command"] == args[0]
    assert payload["version"] == tf.__version__
    assert payload["ok"] is (exit_code == 0)
    if exit_code == 0:
        assert isinstance(payload["data"], dict)
    else:
        error = payload["error"]
        for key in ("code", "type", "message", "hint"):
            assert isinstance(error[key], str) and error[key].strip()
    return payload


def test_doctor_json_envelope():
    data = _invoke_json("doctor")["data"]
    assert data["ready"] is True
    checks = {check["name"]: check["status"] for check in data["checks"]}
    for name in ("python_version", "native_core", "tzdata_zoneinfo", "bundled_skills"):
        assert checks[name] == "ok"
    for name in ("rust_toolchain", "maturin"):
        assert checks[name] in {"ok", "warn"}


def test_schema_json_all_and_targets():
    data = _invoke_json("schema")["data"]
    for enum in (tf.EventType, tf.Side, tf.OrderType, ExitCode):
        assert data["enums"][enum.__name__] == {entry.name: entry.value for entry in enum}
    for model in (tf.MarketProfile, tf.PipelineConfig, tf.SchemaMapping, tf.NeutralizationConfig):
        assert data["json_schemas"][model.__name__] == model.model_json_schema()
    assert set(data["arrow_schemas"]) == {"l2_events", "atomic_bars", "stage1_daily", "symbols"}
    events = data["arrow_schemas"]["l2_events"]
    assert [(c["name"], c["arrow_type"]) for c in events] == [
        (name, str(dtype)) for name, dtype in SCHEMA.items()
    ]
    assert all(c["description"] for c in events)
    assert {profile["name"] for profile in data["catalog"]["markets"]} == MARKETS
    for target, section, key in (
        ("events", "arrow_schemas", "l2_events"),
        ("market", "json_schemas", "MarketProfile"),
        ("mapping", "json_schemas", "SchemaMapping"),
    ):
        selected = _invoke_json("schema", "--target", target)["data"]
        assert selected == {section: {key: data[section][key]}}
    assert _invoke_json("schema", "--target", "catalog")["data"] == {"catalog": data["catalog"]}


@pytest.mark.parametrize(
    ("market", "timestamp_format"),
    [("cn_a_share", "hhmmss_mmm"), ("crypto_24x7", "epoch_ms")],
)
def test_probe_parquet_and_csv_infers_valid_mapping(tmp_path, market, timestamp_format):
    if market == "cn_a_share":
        source = tmp_path / "vendor.parquet"
        pl.DataFrame(
            {
                "code": ["600000.SH", "600000.SH"],
                "trade_time": [93_000_123, 93_001_456],
                "msg_type": ["T", "T"],
                "bs_flag": ["B", "S"],
                "px": [10.01, 10.02],
                "qty": [100, 200],
                "appl_seq_num": [101, 102],
            }
        ).write_parquet(source)
        expected = [
            (600000, 34_200_123, 3, 1, 100_100, 100),
            (600000, 34_201_456, 3, 2, 100_200, 200),
        ]
    else:
        source = tmp_path / "btc.csv"
        source.write_text(
            "symbol_id,timestamp,type,side,price,qty\n"
            "1,1740960000123,trade,buy,85500.25,0.0123\n"
            "1,1740960001456,trade,sell,85499.50,0.0007\n",
            encoding="utf-8",
        )
        expected = [(1, 123, 3, 1, 855_002_500, 123), (1, 1456, 3, 2, 854_995_000, 7)]

    data = _invoke_json("probe", source, "--market", market)["data"]
    assert data["file_format"] == source.suffix[1:]
    assert data["row_count"] == 2
    inferred = data["inferred"]
    assert inferred["table_role"] == "events"
    assert inferred["timestamp_format"] == timestamp_format
    assert inferred["qty_multiplier"] == (10_000 if market == "crypto_24x7" else 1)
    assert inferred["price_multiplier"] == 10_000
    mapping = tf.SchemaMapping.model_validate(inferred["suggested_mapping"])
    if market == "cn_a_share":
        assert mapping.columns["appl_seq_num"] == "biz_seq"
    engine = tf.Engine(market, data_dir=tmp_path)
    paths = engine.ingest(DATE, events=source, mapping=mapping, shards=1)
    frame = pl.read_parquet(paths)
    assert frame.schema == pl.Schema(SCHEMA)
    assert (
        frame.select(
            "symbol_id", "timestamp_ms", "event_type", "side", "price_ticks", "volume"
        ).rows()
        == expected
    )


@pytest.mark.parametrize("output_env", [None, "json"], ids=["flag", "env"])
def test_all_commands_json_envelope_and_env_toggle(tmp_path, output_env):
    def invoke(*args):
        return _invoke_json(*args, output_env=output_env)["data"]

    for command in ("info", "markets", "factors"):
        invoke(command)
    if output_env:
        _invoke_json("info", output_env="JsOn")
    invoke("init", tmp_path / "starter project")
    invoke("skill", "list")
    invoke("skill", "show", "tickforge-operate")
    invoke(
        "sim",
        "--output",
        tmp_path,
        "--date",
        DATE,
        "--symbols",
        10,
        "--events-per-symbol",
        300,
        "--shards",
        1,
        "--threads",
        1,
    )
    common = ["--data-dir", tmp_path, "--date", DATE]
    invoke("run", *common, "--threads", 1)
    assert invoke("parity", *common, "--symbols", 2)["all_passed"] is True
    daily = pl.read_parquet(tmp_path / "stage1_daily" / f"date={DATE}.parquet")
    invoke("inspect", *common, "--symbol-id", daily["symbol_id"][0], "--snapshots", 2)
    invoke("sweep", *common, "--grid-json", json.dumps(GRID), "--factors", "big_order_net_ratio")

    csv = tmp_path / "events.csv"
    csv.write_text(
        "symbol_id,timestamp_ms,event_type,price_ticks,volume\n1,34200000,3,123400,100\n",
        encoding="utf-8",
    )
    invoke("convert", "--events", csv, "--date", DATE, "--output", tmp_path / "converted")


def test_semantic_exit_codes_json_errors(tmp_path, monkeypatch):
    assert ExitCode.VALIDATION_ERROR == 2
    assert ExitCode.PARITY_FAILED == 3
    config = tmp_path / "invalid.yaml"
    config.write_text("stage1: {num_threads: -1}\n", encoding="utf-8")
    for option, value in (("--market", "invalid_market"), ("--config", config)):
        payload = _invoke_json("run", option, value, "--data-dir", tmp_path, exit_code=2)
        assert payload["error"]["code"] == "VALIDATION_ERROR"

    tf.Engine(data_dir=tmp_path, threads=1).simulate(
        DATE, symbols=2, events_per_symbol=200, shards=1
    )
    reference = parity.compute_stage1_pandas

    def mismatched_reference(*args, **kwargs):
        frame = reference(*args, **kwargs)
        frame["n_events"] += 1
        return frame

    monkeypatch.setattr(parity, "compute_stage1_pandas", mismatched_reference)
    payload = _invoke_json(
        "parity", "--data-dir", tmp_path, "--date", DATE, "--symbols", 1, exit_code=3
    )
    assert payload["error"]["code"] == "PARITY_FAILED"
    assert payload["data"]["all_passed"] is False


def test_skill_install_and_force_guard(tmp_path):
    args = ["skill", "install", "--target", "dir", "--dir", tmp_path]
    _invoke_json(*args)
    for name in SKILLS:
        installed = tmp_path / name / "SKILL.md"
        assert installed.read_bytes() == (ROOT / "skills" / name / "SKILL.md").read_bytes()
        installed.write_text("local edits", encoding="utf-8")

    blocked = _invoke_json(*args, exit_code=2)
    assert blocked["error"]["code"] == "VALIDATION_ERROR"
    for name in SKILLS:
        assert (tmp_path / name / "SKILL.md").read_text(encoding="utf-8") == "local edits"

    _invoke_json(*args, "--force")
    for name in SKILLS:
        source = ROOT / "skills" / name / "SKILL.md"
        assert (tmp_path / name / "SKILL.md").read_bytes() == source.read_bytes()


def test_sweep_cli_json(tmp_path):
    tf.Engine(data_dir=tmp_path, threads=1).simulate(
        DATE, symbols=10, events_per_symbol=300, shards=1
    )
    data = _invoke_json(
        "sweep",
        "--data-dir",
        tmp_path,
        "--date",
        DATE,
        "--grid-json",
        json.dumps(GRID),
        "--factors",
        "big_order_net_ratio",
    )["data"]
    rows = data["rows"]
    assert [row["run_id"] for row in rows] == [0, 1]
    assert [row["big_order_threshold"] for row in rows] == [100_000, 300_000]
    for row in rows:
        assert row["factor"] == "big_order_net_ratio"
        assert {"ic", "rank_ic", "q5_minus_q1_bps"} <= row.keys()
