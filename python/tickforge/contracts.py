"""Stable event codes, schema identifiers and structural plugin interfaces."""

from collections.abc import Sequence
from enum import IntEnum
from pathlib import Path
from typing import Protocol, runtime_checkable

import polars as pl

from .market import MarketProfile

L2_EVENTS_SCHEMA_VERSION = "tickforge.l2_events.v1"
ATOMIC_BARS_SCHEMA_VERSION = "tickforge.atomic_bars.v1"
STAGE1_DAILY_SCHEMA_VERSION = "tickforge.stage1_daily.v1"
STAGE1_ENGINE_VERSION = "0.3.0-v1"


class ExitCode(IntEnum):
    OK = 0
    RUNTIME_ERROR = 1
    VALIDATION_ERROR = 2
    PARITY_FAILED = 3
    MISSING_NATIVE_CORE = 4


class EventType(IntEnum):
    ADD_ORDER = 1
    CANCEL_ORDER = 2
    TRADE = 3


class Side(IntEnum):
    UNKNOWN = 0
    BID = 1
    ASK = 2


class OrderType(IntEnum):
    NONE = 0
    LIMIT = 1
    MARKET = 2


@runtime_checkable
class FeedAdapterProtocol(Protocol):
    def discover_dates(self) -> list[str]: ...
    def get_shard_paths(self, date: str) -> list[Path]: ...
    def load_symbols(self, date: str | None = None) -> pl.DataFrame: ...
    def load_forward_returns(self, date: str) -> pl.DataFrame: ...


@runtime_checkable
class Stage2FactorProtocol(Protocol):
    def __call__(
        self, atomic: pl.DataFrame | None, daily: pl.DataFrame, market: MarketProfile, /
    ) -> pl.Expr | pl.DataFrame: ...


@runtime_checkable
class CrossSectionalTransformProtocol(Protocol):
    def __call__(self, df: pl.DataFrame, factor_cols: Sequence[str], /) -> pl.DataFrame: ...
