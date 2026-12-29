"""Machine-readable CLI output, environment checks and vendor feed discovery."""

import json
import math
import os
import platform
import re
import shlex
import shutil
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path, PurePath
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import numpy as np
import polars as pl
import psutil
import yaml
from pydantic import BaseModel

from . import __version__
from .adapters import EVENT_SCHEMA, SchemaMapping
from .baselines import CORE_COLUMNS
from .config import NeutralizationConfig, PipelineConfig
from .contracts import (
    L2_EVENTS_SCHEMA_VERSION,
    STAGE1_ENGINE_VERSION,
    EventType,
    ExitCode,
    OrderType,
    Side,
)
from .factors import STAGE2_REGISTRY, TRANSFORM_REGISTRY, get_stage1_catalog
from .market import MarketProfile, list_market_presets

_SKILLS = ("tickforge-operate", "tickforge-extend")
_PRESETS = ("canonical", "cn_sse_merged", "cn_szse_split", "us_itch_csv", "crypto_l2")


def json_mode(flag: bool) -> bool:
    return flag or os.environ.get("TICKFORGE_OUTPUT", "").strip().lower() == "json"


def sanitize_json(obj: Any) -> Any:
    """Convert pipeline objects and sampled values to strict JSON primitives."""
    if isinstance(obj, np.floating):
        obj = float(obj)
    elif isinstance(obj, np.generic):
        obj = obj.item()
    if obj is None or isinstance(obj, str | int | bool):
        return obj
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, Decimal):
        return str(obj) if obj.is_finite() else None
    if isinstance(obj, PurePath):
        return str(obj)
    if isinstance(obj, date | time):
        return obj.isoformat()
    if isinstance(obj, BaseModel):
        obj = obj.model_dump()
    elif is_dataclass(obj) and not isinstance(obj, type):
        obj = {field.name: getattr(obj, field.name) for field in fields(obj)}
    elif isinstance(obj, pl.DataFrame):
        obj = obj.to_dicts()
    elif isinstance(obj, pl.Series):
        obj = obj.to_list()
    elif isinstance(obj, np.ndarray):
        return sanitize_json(obj.tolist())
    elif isinstance(obj, set | frozenset):
        obj = sorted(obj, key=str)
    if isinstance(obj, Mapping):
        return {str(key): sanitize_json(value) for key, value in obj.items()}
    if isinstance(obj, list | tuple):
        return [sanitize_json(value) for value in obj]
    return str(obj)


def _emit(payload: Any) -> str:
    # Escaped Unicode also survives legacy Windows console and pipe encodings.
    line = json.dumps(sanitize_json(payload), allow_nan=False, separators=(",", ":"))
    sys.stdout.write(line + "\n")
    return line


def emit_json_ok(command: str, data: Any) -> str:
    return _emit({"ok": True, "command": command, "version": __version__, "data": data})


def emit_json_error(
    command: str, code: str, exc_type: str, message: str, hint: str | None = None, data: Any = None
) -> str:
    payload = {
        "ok": False,
        "command": command,
        "version": __version__,
        "error": {"code": code, "type": exc_type, "message": message, "hint": hint},
    }
    if data is not None:
        payload["data"] = data
    return _emit(payload)


def run_doctor() -> dict[str, Any]:
    """Check runtime requirements and optional build tools independently."""
    checks = []

    def check(name: str, passed: bool, detail: str, fix: str, *, optional: bool = False) -> None:
        checks.append(
            {
                "name": name,
                "status": "ok" if passed else ("warn" if optional else "fail"),
                "detail": detail,
                "fix_command": None if passed else fix,
            }
        )

    python = platform.python_version()
    check("python_version", (3, 11) <= sys.version_info < (3, 14), python, "uv python install 3.12")
    core = {}
    try:
        from . import _core

        core = _core.engine_info()
        matches = (
            core.get("version") == __version__
            and core.get("stage1_engine_version") == STAGE1_ENGINE_VERSION
        )
        detail = f"Core {core.get('version')}, Stage 1 {core.get('stage1_engine_version')}"
        if not matches:
            detail += f" (expected {__version__}, {STAGE1_ENGINE_VERSION})"
    except (ImportError, OSError, AttributeError, RuntimeError) as exc:
        matches, detail = False, str(exc)
    check("native_core", matches, detail, "maturin develop --release")

    zones = ("Asia/Shanghai", "America/New_York", "UTC")
    missing = []
    for zone in zones:
        try:
            ZoneInfo(zone)
        except (ZoneInfoNotFoundError, OSError):
            missing.append(zone)
    check(
        "tzdata_zoneinfo",
        not missing,
        "Missing: " + ", ".join(missing) if missing else ", ".join(zones),
        "python -m pip install tzdata",
    )
    cargo, rustc = shutil.which("cargo"), shutil.which("rustc")
    check(
        "rust_toolchain",
        bool(cargo and rustc),
        f"cargo={cargo}, rustc={rustc}",
        "rustup toolchain install stable",
        optional=True,
    )
    maturin = shutil.which("maturin") or shutil.which("maturin", path=str(Path(sys.executable).parent))
    check(
        "maturin",
        bool(maturin),
        maturin or "maturin missing from PATH",
        "python -m pip install maturin",
        optional=True,
    )
    try:
        names = [skill["name"] for skill in discover_skills()]
        available = set(_SKILLS).issubset(names)
        detail = (
            ", ".join(names)
            if available
            else f"Missing: {', '.join(sorted(set(_SKILLS) - set(names)))}"
        )
    except (OSError, ValueError, yaml.YAMLError) as exc:
        available, detail = False, str(exc)
    check(
        "bundled_skills",
        available,
        detail,
        f"python -m pip install --force-reinstall tickforge=={__version__}",
    )
    return {
        "ready": all(item["status"] != "fail" for item in checks),
        "platform": {
            "os": platform.system(),
            "machine": platform.machine(),
            "python_version": python,
            "cpu_count": os.cpu_count(),
            "ram_gb": round(psutil.virtual_memory().total / 2**30, 2),
        },
        "versions": {
            "package": __version__,
            "rust_core": core.get("version"),
            "stage1_engine": core.get("stage1_engine_version", STAGE1_ENGINE_VERSION),
            "schema": core.get("schema_version", L2_EVENTS_SCHEMA_VERSION),
        },
        "checks": checks,
    }


# Non-event column order and physical types follow tickforge-core/src/schema.rs.
_BAR_COLUMNS = [
    "date",
    "symbol_id",
    "bucket_idx",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "active_buy_amt",
    "active_sell_amt",
    "big_buy_amt",
    "big_sell_amt",
    "n_trades",
    "n_orders",
    "n_cancels",
    "cancel_vol",
    "add_vol",
    "end_bid1",
    "end_ask1",
    "end_bid1_vol",
    "end_ask1_vol",
    "bucket_ofi_l1",
    "avg_spread_bps",
]
_SYMBOL_COLUMNS = ["symbol_id", "symbol", "exchange", "sector", "prev_close_ticks", "mkt_cap"]
_TYPES = {
    **{name: str(dtype) for name, dtype in EVENT_SCHEMA.items()},
    **dict.fromkeys(("date", "symbol", "exchange", "sector"), "Utf8"),
    **dict.fromkeys(("bucket_idx", "n_trades", "n_orders", "n_cancels"), "UInt32"),
    **dict.fromkeys(
        ("total_volume", "cancel_vol", "add_vol", "end_bid1_vol", "end_ask1_vol"), "Int64"
    ),
    "prev_close_ticks": "Int32",
}
_DESCRIPTIONS = {
    "date": "Local trading date (YYYY-MM-DD)",
    "symbol_id": "Numeric instrument identifier",
    "biz_seq": "Replay sequence within the instrument",
    "timestamp_ms": "Local milliseconds since midnight",
    "event_type": "EventType code",
    "side": "Side code",
    "order_type": "OrderType code",
    "price_ticks": "Integer price in market price units",
    "volume": "Quantity in market quantity units",
    "order_id": "Added or cancelled order identifier",
    "bid_order_id": "Buy order identifier on a trade",
    "ask_order_id": "Sell order identifier on a trade",
    "bucket_idx": "Zero-based trading session bucket",
    "bucket_ofi_l1": "Best-quote order flow imbalance in the bucket",
    "avg_spread_bps": "Mean quoted spread in basis points",
    "mkt_cap": "Market capitalization",
    "prev_close_ticks": "Previous closing price in ticks",
    "vwap": "Volume-weighted average trade price",
}


def _arrow_schemas(target: str) -> dict[str, Any]:
    factors = {item["name"]: item["description"] for item in get_stage1_catalog()}
    schemas = {
        "l2_events": list(EVENT_SCHEMA),
        "atomic_bars": _BAR_COLUMNS,
        "stage1_daily": [*CORE_COLUMNS, *factors],
        "symbols": _SYMBOL_COLUMNS,
    }
    result = {}
    for table, names in schemas.items():
        if target not in ("all", "events" if table == "l2_events" else table):
            continue
        result[table] = [
            {
                "name": name,
                "arrow_type": "UInt64"
                if table == "stage1_daily" and name.startswith("n_")
                else _TYPES.get(name, "Float64"),
                "description": factors.get(name)
                or _DESCRIPTIONS.get(name)
                or name.replace("_", " ").capitalize(),
            }
            for name in names
        ]
    return result


def export_schemas(target: str = "all") -> dict[str, Any]:
    """Export the current model, Arrow and registry contracts, including user plugins."""
    result = {}
    if target in ("all", "enums"):
        result["enums"] = {
            cls.__name__: {member.name: member.value for member in cls}
            for cls in (EventType, Side, OrderType, ExitCode)
        }
    if target in ("all", "events", "atomic_bars", "stage1_daily"):
        result["arrow_schemas"] = _arrow_schemas(target)
    models = {
        "market": (MarketProfile,),
        "config": (PipelineConfig, NeutralizationConfig),
        "mapping": (SchemaMapping,),
    }
    if target == "all" or target in models:
        result["json_schemas"] = {
            model.__name__: model.model_json_schema()
            for key, group in models.items()
            if target in ("all", key)
            for model in group
        }
    if target in ("all", "catalog"):
        result["catalog"] = {
            "markets": [
                MarketProfile.preset(name).model_dump(mode="json") for name in list_market_presets()
            ],
            "stage1_factors": get_stage1_catalog(),
            "stage2_factors": [
                {
                    "name": spec.name,
                    "description": spec.description,
                    "requires_atomic_bars": spec.requires_atomic_bars,
                    "requires_lob": spec.requires_lob,
                }
                for spec in STAGE2_REGISTRY.values()
            ],
            "transforms": list(TRANSFORM_REGISTRY),
            "mapping_presets": list(_PRESETS),
        }
    if not result:
        raise ValueError(f"Unknown schema target: {target!r}")
    return result


def _sample(path: Path, rows: int) -> tuple[str, int, pl.DataFrame]:
    if path.suffix.lower() in (".parquet", ".pq"):
        import pyarrow.parquet as pq

        with pq.ParquetFile(path) as source:
            count = source.metadata.num_rows
            batch = next(source.iter_batches(batch_size=rows), None)
            sample = pl.from_arrow(
                batch if batch is not None else source.schema_arrow.empty_table()
            )
            return "parquet", count, sample
    if str(path).lower().endswith((".csv", ".csv.gz")):
        frame = pl.scan_csv(path, glob=False, infer_schema_length=rows).head(rows).collect()
        return "csv.gz" if path.suffix.lower() == ".gz" else "csv", frame.height, frame
    raise ValueError("Expected a .csv, .csv.gz, .parquet or .pq file")


# Compare normalized tokens so snake_case, CamelCase and spaced headers agree.
_ALIASES = {
    "symbol_id": "security_id code ticker symbol stock_code stock_locate",
    "biz_seq": "biz_index seq sequence tick_index appl_seq_num",
    "timestamp_ms": "timestamp time ts trade_time order_time transact_time tick_time",
    "event_type": "type msg_type message_type action exec_type tick_type",
    "side": "bs_flag direction tick_bs_flag buy_sell_indicator",
    "order_type": "ord_type",
    "price_ticks": "price px trade_price order_price last_px",
    "volume": "qty vol size trade_qty order_qty quantity shares last_qty",
    "order_id": "order_no order_ref id order_reference_number appl_seq_num",
    "bid_order_id": "bid_id buyer bid_appl_seq_num buy_no",
    "ask_order_id": "ask_id seller offer_appl_seq_num ask_appl_seq_num sell_no",
}


def _token(name: str) -> str:
    return re.sub("[^a-z0-9]", "", name.lower())


def _match_columns(columns: list[str]) -> dict[str, str]:
    available = {_token(column): column for column in columns}
    matched = {}
    for canonical, aliases in _ALIASES.items():
        for alias in (canonical, *aliases.split()):
            raw = available.get(_token(alias))
            if raw is not None and raw not in matched:
                matched[raw] = canonical
                break
    return matched


def _role(columns: dict[str, str]) -> str:
    names = {_token(name) for name in columns.values()}
    if "event_type" in columns and "exectype" not in names:
        return "events"
    if {"bid_order_id", "ask_order_id"} & columns.keys() or names & {
        "tradeprice",
        "tradeqty",
        "tradetime",
        "exectype",
        "lastpx",
        "lastqty",
    }:
        return "trades"
    if {"order_id", "order_type"} & columns.keys() or names & {
        "orderprice",
        "orderqty",
        "ordertime",
        "applseqnum",
    }:
        return "orders"
    return "unknown"


def _time_format(values: list[Any]) -> str | None:
    for value in values:
        text = str(value).strip()
        if "-" in text and ":" in text:
            return "iso_datetime"
        if text.isdecimal():
            number = int(text)
            if number >= 1_000_000_000_000:
                return "epoch_ms"
            if 90_000_000 <= number <= 235_959_999:
                return "hhmmss_mmm"
            if number <= 86_399_999:
                return "ms_since_midnight"
    return None


def _multiplier(values: list[Any], scale: float, *, quantity: bool = False) -> float:
    for value in values:
        if isinstance(value, float | Decimal):
            return max(1, round(1 / scale))
        if (
            isinstance(value, str)
            and re.fullmatch(r"[+-]?\d*\.\d+", value.strip())
            and (not quantity or Decimal(value) != int(Decimal(value)))
        ):
            return max(1, round(1 / scale))
    return 1


def _trading_date(path: Path, times: list[Any], fmt: str | None, timezone: str) -> str | None:
    # Match the adapter's local date, including offset-aware instants crossing midnight.
    if times and fmt in ("iso_datetime", "epoch_ms"):
        try:
            if fmt == "epoch_ms":
                stamp = datetime.fromtimestamp(int(times[0]) / 1000, ZoneInfo(timezone))
            else:
                stamp = datetime.fromisoformat(str(times[0]))
                if stamp.tzinfo:
                    stamp = stamp.astimezone(ZoneInfo(timezone))
            return stamp.date().isoformat()
        except (ValueError, OverflowError, OSError):
            pass
    match = re.search(r"\d{4}-\d{2}-\d{2}", str(path))
    return match[0] if match else None


def _convert_command(
    path: Path, role: str, market: str, day: str | None, warnings: list[str]
) -> str:
    if not day:
        warnings.append("Replace the example --date with the local trading date.")
    args = [
        "tickforge",
        "convert",
        "--date",
        day or "2025-03-03",
        "--market",
        market,
        "--mapping",
        "mapping.yaml",
    ]
    if role in ("orders", "trades"):
        other = "orders" if role == "trades" else "trades"
        suffix = ".csv.gz" if str(path).lower().endswith(".csv.gz") else path.suffix
        args.extend([f"--{role}", str(path), f"--{other}", str(path.with_name(other + suffix))])
        warnings.append(f"Check the companion --{other} path and its column mapping.")
    else:
        args.extend(["--events", str(path)])
    return subprocess.list2cmdline(args) if os.name == "nt" else shlex.join(args)


def probe_file(
    path: str | Path, *, market: str | Path | MarketProfile | None = None, sample_rows: int = 2000
) -> dict[str, Any]:
    """Read a bounded sample. Only Parquet row counts describe the entire file."""
    if sample_rows < 1:
        raise ValueError("sample_rows must be positive")
    path = Path(path)
    profile = MarketProfile.resolve(market)
    file_format, count, frame = _sample(path, sample_rows)
    mapping = _match_columns(frame.columns)
    columns = {dst: src for src, dst in mapping.items()}
    role = _role(columns)
    warnings = []
    summaries = []
    for series in frame:
        nulls = series.null_count()
        if nulls:
            warnings.append(f"{series.name}: {nulls} null values in sample.")
        summaries.append(
            {
                "name": series.name,
                "dtype": str(series.dtype),
                "null_count": nulls,
                "sample_values": series.drop_nulls().head(5).to_list(),
            }
        )

    def values(key: str) -> list[Any]:
        return frame[columns[key]].drop_nulls().to_list() if key in columns else []

    times = values("timestamp_ms")
    timestamp_format = _time_format(times)
    price = (
        _multiplier(values("price_ticks"), profile.price_scale)
        if "price_ticks" in columns
        else None
    )
    qty = (
        _multiplier(values("volume"), profile.qty_scale, quantity=True)
        if "volume" in columns
        else None
    )
    if "biz_seq" not in columns:
        warnings.append("Missing biz_seq. Verify replay ordering before conversion.")
    if timestamp_format is None and "timestamp_ms" in columns:
        warnings.append("Unknown timestamp format. Check the ms_since_midnight default.")
    required = {"symbol_id", "timestamp_ms", "price_ticks", "volume"}
    if role in ("events", "unknown"):
        required.add("event_type")
    if missing := required.difference(columns):
        warnings.append("Unmapped required columns: " + ", ".join(sorted(missing)))
    if any(not re.fullmatch(r"\d+(?:\.(?:SZ|SH|BJ))?", str(v), re.I) for v in values("symbol_id")):
        warnings.append("Non-numeric symbol IDs require conversion to numeric symbol_id.")
    for key in ("price_ticks", "volume"):
        if key in columns:
            numeric = frame[columns[key]].cast(pl.Float64, strict=False)
            if (numeric <= 0).any():
                warnings.append(f"Non-positive {key} values in {columns[key]}.")
    # Reuse the named presets' code translations, including string add/cancel/trade codes.
    common = SchemaMapping.preset("crypto_l2", market=profile)
    event_codes = common.event_type_map.copy()
    if profile.name == "us_equity":
        event_codes.update(SchemaMapping.preset("us_itch_csv", market=profile).event_type_map)
    elif profile.name == "cn_a_share":
        vendor = "cn_szse_split" if role in ("orders", "trades") else "cn_sse_merged"
        event_codes.update(SchemaMapping.preset(vendor, market=profile).event_type_map)
    suggested = SchemaMapping.model_validate(
        {
            "columns": mapping,
            "timezone": profile.timezone,
            "price_multiplier": price or 1,
            "qty_multiplier": qty or 1,
            "timestamp_format": timestamp_format or "ms_since_midnight",
            "event_type_map": event_codes if "event_type" in columns else {},
            "side_map": common.side_map if "side" in columns else {},
        }
    )
    market_arg = str(market) if isinstance(market, str | Path) else profile.name
    day = _trading_date(path, times, timestamp_format, profile.timezone)
    command = _convert_command(path, role, market_arg, day, warnings)
    return sanitize_json(
        {
            "path": path,
            "file_format": file_format,
            "row_count": count,
            "num_columns": frame.width,
            "columns": summaries,
            "inferred": {
                "table_role": role,
                "timestamp_col": columns.get("timestamp_ms"),
                "timestamp_format": timestamp_format,
                "price_col": columns.get("price_ticks"),
                "price_multiplier": price,
                "qty_col": columns.get("volume"),
                "qty_multiplier": qty,
                "suggested_columns_map": mapping,
                "suggested_mapping": suggested.model_dump(mode="json"),
                "warnings": warnings,
                "suggested_convert_command": command,
            },
        }
    )


def discover_skills() -> list[dict[str, Any]]:
    """Find packaged skills first, falling back to source and local checkout copies."""
    here = Path(__file__).resolve()
    roots = (here.parent / "bundled_skills", here.parents[2] / "skills", Path.cwd() / "skills")
    skills = []
    for name in _SKILLS:
        for root in roots:
            path = root / name / "SKILL.md"
            if not path.is_file():
                continue
            text = path.read_text(encoding="utf-8-sig")
            match = re.match(r"^---[ \t]*\n(.*?)^---[ \t]*$", text, re.MULTILINE | re.DOTALL)
            metadata = (yaml.safe_load(match[1]) if match else None) or {}
            if not isinstance(metadata, dict) or metadata.get("name") != name:
                raise ValueError(f"Invalid skill name or frontmatter in {path}")
            skills.append(
                {
                    "name": name,
                    "description": str(metadata.get("description", "")).strip(),
                    "path": str(path),
                }
            )
            break
    return skills


def install_skills(
    target: str,
    *,
    names: list[str] | None = None,
    dest_dir: Path | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Preflight all destinations before replacing any installed skill."""
    roots = {
        "codex": Path.home() / ".codex" / "skills",
        "claude": Path.home() / ".claude" / "skills",
        "gemini": Path.home() / ".gemini" / "antigravity-cli" / "skills",
        "agents": Path.cwd() / ".agents" / "skills",
        "dir": dest_dir,
    }
    if target not in roots:
        raise ValueError(f"Unknown skill target {target!r}. Choose from {', '.join(roots)}")
    root = roots[target]
    if root is None:
        raise ValueError("Supply --dir PATH with --target dir")
    sources = {skill["name"]: Path(skill["path"]).parent for skill in discover_skills()}
    if not sources:
        raise FileNotFoundError("No bundled TickForge skills found")
    copies = {}
    for name in dict.fromkeys(names if names is not None else sources):
        if name not in sources:
            raise ValueError(f"Unknown skill: {name}")
        dest = root.expanduser() / name
        source = sources[name]
        if dest.is_symlink() or (dest.exists() and not dest.is_dir()):
            raise ValueError(f"Expected a regular directory at {dest}")
        if dest.exists() and not force:
            raise ValueError(f"{dest} already exists. Use --force to replace it.")
        if dest.resolve().is_relative_to(source.resolve()) or source.resolve().is_relative_to(
            dest.resolve()
        ):
            raise ValueError(f"Destination overlaps skill source: {dest}")
        copies[dest] = source
    for dest, source in copies.items():
        if force and dest.exists():
            shutil.rmtree(dest)
        shutil.copytree(source, dest)
    return {"target": target, "installed": [str(dest) for dest in copies]}
