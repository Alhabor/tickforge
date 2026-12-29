"""Validated pipeline configuration. Relative paths resolve from the working directory."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from os import getpid
from pathlib import Path
from threading import local
from typing import Self

import yaml
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator

from .factors.registry import (
    BUILTIN_STAGE2_FACTORS,
    FACTOR_GROUPS,
    STAGE2_REGISTRY,
    expand_factors,
)
from .factors.stage2 import TRANSFORM_REGISTRY
from .market import MarketProfile


class _Config(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


def canonical_date(value: str | date) -> str:
    parsed = date.fromisoformat(str(value)).isoformat()
    if parsed != str(value):
        raise ValueError("Expected a YYYY-MM-DD date")
    return parsed


_locks = local()


@contextmanager
def date_lock(data_dir: Path, date: str) -> Iterator[None]:
    """Serialize raw publication and Stage 1 for one trading day across POSIX and Windows."""
    path = data_dir.resolve() / ".locks" / f"date={canonical_date(date)}.lock"
    # A lazy adapter may convert its raw feed during Stage 1 shard discovery.
    if not hasattr(_locks, "held"):
        _locks.held = set()
    key = (getpid(), path)
    if key in _locks.held:
        yield
        return
    path.parent.mkdir(parents=True, exist_ok=True)

    try:
        import fcntl
    except ImportError:
        fcntl = None

    if fcntl is not None:
        with path.open("a+b") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            _locks.held.add(key)
            try:
                yield
            finally:
                _locks.held.remove(key)
                fcntl.flock(stream, fcntl.LOCK_UN)
        return

    import msvcrt
    from time import sleep

    with path.open("a+b") as stream:
        if stream.tell() == 0:
            stream.write(b"\0")
            stream.flush()
        while True:
            stream.seek(0)
            try:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                break
            except OSError:
                sleep(0.01)
        _locks.held.add(key)
        try:
            yield
        finally:
            _locks.held.remove(key)
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)


class DataConfig(_Config):
    data_dir: Path = Path("data")
    dates: list[str] = Field(default_factory=list)

    @field_validator("dates", mode="before")
    @classmethod
    def normalize_dates(cls, values: list[str | date]) -> list[str]:
        if not isinstance(values, list):
            raise ValueError("dates must be a list of YYYY-MM-DD values")
        return list(dict.fromkeys(canonical_date(v) for v in values))


class Stage1Config(_Config):
    selected_factors: list[str] | None = None
    big_order_threshold: float | None = Field(
        None, ge=0, validation_alias=AliasChoices("big_order_threshold", "big_order_threshold_rmb")
    )
    small_order_threshold: float | None = Field(
        None,
        ge=0,
        validation_alias=AliasChoices("small_order_threshold", "small_order_threshold_rmb"),
    )
    num_threads: int | None = Field(None, gt=0)
    enable_lob: bool | None = None
    cache_atomic_bars: bool = Field(
        True, validation_alias=AliasChoices("cache_atomic_bars", "cache_atomic_1m")
    )

    @model_validator(mode="after")
    def check_selection(self) -> Self:
        if (
            self.small_order_threshold is not None
            and self.big_order_threshold is not None
            and self.small_order_threshold > self.big_order_threshold
        ):
            raise ValueError("Small order threshold cannot exceed big order threshold")
        if set(self.factor_names).intersection(FACTOR_GROUPS["lob"]) and self.enable_lob is False:
            raise ValueError("LOB factors require enable_lob=true or null")
        return self

    @property
    def factor_names(self) -> list[str]:
        return expand_factors(self.selected_factors)


class NeutralizationConfig(_Config):
    categorical_cols: list[str] = Field(default_factory=list)
    continuous_cols: list[str] = Field(default_factory=list)
    log_continuous_cols: list[str] = Field(default_factory=list)

    def resolved(self, market: MarketProfile) -> Self:
        """Apply profile defaults independently, preserving explicit empty lists."""
        values = self.model_dump(exclude_unset=True)
        values.setdefault("categorical_cols", market.neutralize_categorical)
        values.setdefault("log_continuous_cols", market.neutralize_log_continuous)
        return type(self).model_validate(values)


class Stage2Config(_Config):
    enabled: bool = True
    derived_factors: list[str] = Field(default_factory=lambda: list(BUILTIN_STAGE2_FACTORS))
    transforms: list[str] = Field(
        default_factory=lambda: [
            "winsorize_mad",
            "cs_rank",
            "cs_zscore",
            "neutralize_exposures",
        ]
    )
    neutralize: NeutralizationConfig = Field(default_factory=NeutralizationConfig)
    transform_factors: list[str] | None = None
    mad_k: float = Field(3.0, gt=0)

    @field_validator("transforms")
    @classmethod
    def registered_transforms(cls, names: list[str]) -> list[str]:
        if unknown := set(names).difference(TRANSFORM_REGISTRY):
            raise ValueError(f"Unknown Stage 2 transforms: {sorted(unknown)}")
        return list(dict.fromkeys(names))

    @field_validator("derived_factors")
    @classmethod
    def registered(cls, names: list[str]) -> list[str]:
        if unknown := set(names).difference(STAGE2_REGISTRY):
            raise ValueError(f"Unknown Stage 2 factors: {sorted(unknown)}")
        return list(dict.fromkeys(names))

    @property
    def needs_atomic(self) -> bool:
        return self.enabled and any(
            STAGE2_REGISTRY[n].requires_atomic_bars for n in self.derived_factors
        )


class DiagnosticsConfig(_Config):
    enabled: bool = True
    factor_cols: list[str] | None = None
    report_path: Path | None = None


class PipelineConfig(_Config):
    market: MarketProfile = Field(default_factory=MarketProfile.resolve)
    data: DataConfig = Field(default_factory=DataConfig)
    stage1: Stage1Config = Field(default_factory=Stage1Config)
    stage2: Stage2Config = Field(default_factory=Stage2Config)
    diagnostics: DiagnosticsConfig = Field(default_factory=DiagnosticsConfig)

    @field_validator("market", mode="before")
    @classmethod
    def resolve_market(cls, value):
        if isinstance(value, dict):
            return MarketProfile.model_validate(value)
        if value is not None and not isinstance(value, str | Path | MarketProfile):
            raise ValueError("Expected a market preset, YAML path or profile")
        return MarketProfile.resolve(value)

    @model_validator(mode="after")
    def check_market(self) -> Self:
        big, small = self.stage1.big_order_threshold, self.stage1.small_order_threshold
        if big is None:
            big = self.market.big_order_threshold
        if small is None:
            small = self.market.small_order_threshold
        if small > big:
            raise ValueError("Small order threshold cannot exceed big order threshold")
        resolved = self.stage2.neutralize.resolved(self.market)
        self.stage2 = self.stage2.model_copy(update={"neutralize": resolved})
        if self.stage1.enable_lob is False and self.needs_lob_bars:
            raise ValueError("Stage 2 OFI/spread factors require enable_lob=true or null")
        return self

    @property
    def needs_lob_bars(self) -> bool:
        return self.stage2.enabled and any(
            STAGE2_REGISTRY[name].requires_lob for name in self.stage2.derived_factors
        )

    @classmethod
    def from_yaml(
        cls, path: str | Path, *, market: str | Path | MarketProfile | None = None
    ) -> Self:
        with Path(path).open(encoding="utf-8") as stream:
            data = yaml.safe_load(stream)
        if data is None:
            data = {}
        if market is not None and isinstance(data, dict):
            data["market"] = market
        return cls.model_validate(data)
