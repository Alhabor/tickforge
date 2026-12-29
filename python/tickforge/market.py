"""Market-local clocks and economic units shared with the native replay engine."""

from pathlib import Path
from typing import Annotated, Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_Name = Annotated[str, Field(min_length=1, pattern=r"\S")]
_Millis = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]
_WEIGHTS = [1.0, 0.8, 0.6, 0.4, 0.2]


def validate_timezone(value: str) -> str:
    try:
        ZoneInfo(value)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"Unknown timezone: {value}") from exc
    return value


class SessionWindow(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: _Name
    start_ms: _Millis
    end_ms: _Millis

    @model_validator(mode="after")
    def check_range(self) -> Self:
        if self.start_ms >= self.end_ms:
            raise ValueError("Session start_ms must precede end_ms")
        return self

    def buckets(self, interval: int) -> int:
        return (self.end_ms - self.start_ms + interval - 1) // interval


class MarketProfile(BaseModel):
    """All session bounds are local milliseconds, with exclusive ends."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    name: _Name
    timezone: _Name
    quote_currency: _Name
    price_scale: float = Field(0.0001, gt=0)
    qty_scale: float = Field(1.0, gt=0)
    contract_multiplier: float = Field(1.0, gt=0)
    bar_interval_ms: _Millis = Field(60_000, gt=0)
    day_ms: _Millis = Field(86_400_000, gt=0)
    sessions: list[SessionWindow] = Field(min_length=1)
    pre_open_start_ms: _Millis | None = None
    lot_size: int = Field(1, strict=True, ge=1, le=2**63 - 1)
    price_tick_step: int = Field(1, strict=True, ge=1, le=2**31 - 1)
    price_limit_pct: float | None = Field(None, ge=0)
    lob_depth: int = Field(5, strict=True, ge=1, le=5)
    ofi_weights: list[float] = Field(default_factory=lambda: _WEIGHTS.copy())
    big_order_threshold: float = Field(200_000.0, ge=0)
    small_order_threshold: float = Field(40_000.0, ge=0)
    symbol_suffix: str = ""
    neutralize_categorical: list[_Name] = Field(default_factory=lambda: ["sector"])
    neutralize_log_continuous: list[_Name] = Field(default_factory=lambda: ["mkt_cap"])

    _timezone = field_validator("timezone")(validate_timezone)

    @model_validator(mode="after")
    def validate_market(self) -> Self:
        previous_end = 0
        for window in self.sessions:
            if window.start_ms < previous_end or window.end_ms > self.day_ms:
                raise ValueError("Sessions must be sorted, non-overlapping and within day_ms")
            previous_end = window.end_ms
        if (
            self.pre_open_start_ms is not None
            and self.pre_open_start_ms > self.sessions[0].start_ms
        ):
            raise ValueError("pre_open_start_ms must not follow the first session start")
        if self.total_buckets > 2**32 - 1:
            raise ValueError("total_buckets exceeds UInt32")
        if "ofi_weights" not in self.model_fields_set:
            self.ofi_weights = _WEIGHTS[: self.lob_depth]
        if len(self.ofi_weights) != self.lob_depth:
            raise ValueError("ofi_weights length must equal lob_depth")
        if self.small_order_threshold > self.big_order_threshold:
            raise ValueError("Small order threshold cannot exceed big order threshold")
        return self

    @classmethod
    def preset(cls, name: str) -> Self:
        if name not in _PRESETS:
            raise ValueError(f"Unknown market preset {name!r}. Choose from {', '.join(_PRESETS)}")
        return cls(name=name, **_PRESETS[name])

    @classmethod
    def from_yaml(cls, path: str | Path) -> Self:
        with Path(path).open(encoding="utf-8") as stream:
            return cls.model_validate(yaml.safe_load(stream))

    @classmethod
    def resolve(cls, spec: str | Path | Self | None = None) -> Self:
        if isinstance(spec, cls):
            return spec
        if spec is None:
            return cls.preset("cn_a_share")
        if isinstance(spec, Path) or Path(spec).is_file():
            return cls.from_yaml(spec)
        return cls.preset(spec)

    def to_rust_json(self) -> str:
        return self.model_dump_json()

    @property
    def total_buckets(self) -> int:
        return sum(s.buckets(self.bar_interval_ms) for s in self.sessions)

    def is_active(self, ts_ms: int) -> bool:
        return self.bucket_index(ts_ms) is not None

    def bucket_index(self, ts_ms: int) -> int | None:
        offset = 0
        for window in self.sessions:
            if ts_ms < window.start_ms:
                return None
            if ts_ms < window.end_ms:
                return offset + (ts_ms - window.start_ms) // self.bar_interval_ms
            offset += window.buckets(self.bar_interval_ms)
        return None

    @property
    def open_window_end_bucket(self) -> int:
        return max(1, min(round(1_800_000 / self.bar_interval_ms), self.total_buckets // 6))

    @property
    def close_window_start_bucket(self) -> int:
        return self.total_buckets - self.open_window_end_bucket

    @property
    def first_half_end_bucket(self) -> int:
        if len(self.sessions) > 1:
            return self.sessions[0].buckets(self.bar_interval_ms)
        return self.total_buckets // 2

    def price(self, ticks: int) -> float:
        return float(ticks) * self.price_scale

    def qty(self, vol: int) -> float:
        return float(vol) * self.qty_scale

    def notional(self, ticks: int, vol: int) -> float:
        return self.price(ticks) * self.qty(vol) * self.contract_multiplier


def _window(name: str, start: int, end: int) -> dict[str, str | int]:
    return {"name": name, "start_ms": start, "end_ms": end}


# Packaged Python installations can resolve presets without a checkout or native build.
_PRESETS = {
    "cn_a_share": dict(
        timezone="Asia/Shanghai",
        quote_currency="CNY",
        symbol_suffix="CN",
        sessions=[
            _window("morning", 34_200_000, 41_400_000),
            _window("afternoon", 46_800_000, 53_820_000),
        ],
        pre_open_start_ms=33_300_000,
        lot_size=100,
        price_tick_step=100,
        price_limit_pct=0.10,
        neutralize_categorical=["industry"],
    ),
    "us_equity": dict(
        timezone="America/New_York",
        quote_currency="USD",
        symbol_suffix="US",
        sessions=[_window("regular", 34_200_000, 57_600_000)],
        pre_open_start_ms=32_400_000,
        price_tick_step=100,
        big_order_threshold=50_000,
        small_order_threshold=10_000,
    ),
    "hk_equity": dict(
        timezone="Asia/Hong_Kong",
        quote_currency="HKD",
        symbol_suffix="HK",
        sessions=[
            _window("morning", 34_200_000, 43_200_000),
            _window("afternoon", 46_800_000, 57_600_000),
        ],
        pre_open_start_ms=32_400_000,
        lot_size=100,
        price_tick_step=100,
    ),
    "crypto_24x7": dict(
        timezone="UTC",
        quote_currency="USDT",
        symbol_suffix="USDT",
        sessions=[_window("continuous", 0, 86_400_000)],
        qty_scale=0.0001,
        big_order_threshold=100_000,
        small_order_threshold=5_000,
    ),
    "cn_futures": dict(
        timezone="Asia/Shanghai",
        quote_currency="CNY",
        symbol_suffix="CFE",
        sessions=[
            _window("morning", 34_200_000, 41_400_000),
            _window("afternoon", 46_800_000, 54_000_000),
        ],
        pre_open_start_ms=33_900_000,
        price_tick_step=2000,
        price_limit_pct=0.10,
        contract_multiplier=300.0,
        big_order_threshold=5_000_000,
        small_order_threshold=500_000,
    ),
}


def list_market_presets() -> list[str]:
    return list(_PRESETS)
