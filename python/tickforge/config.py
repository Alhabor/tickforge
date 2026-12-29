"""Validated pipeline configuration. Relative paths resolve from the working directory."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from os import getpid
from pathlib import Path
from threading import local
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .factors.registry import (
    BUILTIN_STAGE2_FACTORS,
    FACTOR_GROUPS,
    LOB_STAGE2_FACTORS,
    STAGE2_REGISTRY,
    expand_factors,
)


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
    """Serialize raw publication and Stage 1 for one trading day on POSIX."""
    try:
        import fcntl
    except ImportError:  # Windows
        yield
        return

    path = data_dir.resolve() / ".locks" / f"date={canonical_date(date)}.lock"
    # A lazy adapter may convert its raw feed during Stage 1 shard discovery.
    if not hasattr(_locks, "held"):
        _locks.held = set()
    key = (getpid(), path)
    if key in _locks.held:
        yield
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        _locks.held.add(key)
        try:
            yield
        finally:
            _locks.held.remove(key)
            fcntl.flock(stream, fcntl.LOCK_UN)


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
    big_order_threshold_rmb: float = Field(200_000, gt=0)
    small_order_threshold_rmb: float = Field(40_000, ge=0)
    num_threads: int | None = Field(None, gt=0)
    enable_lob: bool | None = None
    cache_atomic_1m: bool = True

    @model_validator(mode="after")
    def check_selection(self) -> Self:
        if self.small_order_threshold_rmb > self.big_order_threshold_rmb:
            raise ValueError("Small order threshold cannot exceed big order threshold")
        if self.enable_lob is False and set(self.factor_names).intersection(FACTOR_GROUPS["lob"]):
            raise ValueError("LOB factors require enable_lob=true or null")
        return self

    @property
    def factor_names(self) -> list[str]:
        return expand_factors(self.selected_factors)


Transform = Literal["winsorize_mad", "cs_rank", "cs_zscore", "neutralize_industry_mktcap"]


class Stage2Config(_Config):
    enabled: bool = True
    derived_factors: list[str] = Field(default_factory=lambda: list(BUILTIN_STAGE2_FACTORS))
    transforms: list[Transform] = Field(
        default_factory=lambda: [
            "winsorize_mad",
            "cs_rank",
            "cs_zscore",
            "neutralize_industry_mktcap",
        ]
    )
    transform_factors: list[str] | None = None
    mad_k: float = Field(3.0, gt=0)

    @field_validator("derived_factors")
    @classmethod
    def registered(cls, names: list[str]) -> list[str]:
        if unknown := set(names).difference(STAGE2_REGISTRY):
            raise ValueError(f"Unknown Stage 2 factors: {sorted(unknown)}")
        return list(dict.fromkeys(names))

    @property
    def needs_atomic(self) -> bool:
        return self.enabled and any(
            STAGE2_REGISTRY[n].requires_atomic_1m for n in self.derived_factors
        )


class DiagnosticsConfig(_Config):
    enabled: bool = True
    factor_cols: list[str] | None = None
    report_path: Path | None = None


class PipelineConfig(_Config):
    data: DataConfig = Field(default_factory=DataConfig)
    stage1: Stage1Config = Field(default_factory=Stage1Config)
    stage2: Stage2Config = Field(default_factory=Stage2Config)
    diagnostics: DiagnosticsConfig = Field(default_factory=DiagnosticsConfig)

    @model_validator(mode="after")
    def check_lob(self) -> Self:
        if self.stage1.enable_lob is False and self.needs_lob_minutes:
            raise ValueError("Stage 2 OFI/spread factors require enable_lob=true or null")
        return self

    @property
    def needs_lob_minutes(self) -> bool:
        return self.stage2.enabled and bool(
            LOB_STAGE2_FACTORS.intersection(self.stage2.derived_factors)
        )

    @classmethod
    def from_yaml(cls, path: str | Path) -> Self:
        with Path(path).open(encoding="utf-8") as stream:
            data = yaml.safe_load(stream)
        return cls.model_validate({} if data is None else data)
